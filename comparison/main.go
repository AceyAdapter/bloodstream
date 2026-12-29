// Command jetstream-replay measures single-worker Jetstream conversion on a local capture.
package main

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"runtime"
	"slices"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest/live"
	"github.com/bluesky-social/jetstream/internal/subscribe"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/streaming"
)

const epochUS = 1_700_000_000_000_000

var relayTime = flag.Bool("relay-time", false, "use relay time as witness in both converters")

type wire struct {
	v1     bool
	wants  func(*segment.Event) bool
	encode func(*segment.Event) ([]byte, error)
}

func newWire(version string) (wire, error) {
	switch version {
	case "v2":
		f, err := subscribe.ParseQueryV2(nil)
		return wire{false, f.Wants, subscribe.EncodeV2}, err
	case "v1":
		f, err := subscribe.ParseQuery(nil)
		return wire{true, f.Wants, subscribe.Encode}, err
	default:
		return wire{}, fmt.Errorf("unknown schema %q (use v2 or v1)", version)
	}
}

type counts struct {
	Frames        int `json:"frames"`
	Events        int `json:"events"`
	Info          int `json:"info"`
	SkippedSync   int `json:"skipped_sync"`
	InvalidFrames int `json:"invalid_frames"`
	DroppedOps    int `json:"dropped_ops"`
	InvalidRows   int `json:"invalid_rows"`
}

func (w wire) replay(input, dst []byte) ([]byte, counts, error) {
	var c counts
	var seq uint64
	for len(input) != 0 {
		if len(input) < 4 {
			return nil, c, errors.New("truncated length prefix")
		}
		size := binary.BigEndian.Uint32(input)
		input = input[4:]
		if size == 0 || size > 4<<20 || int(size) > len(input) {
			return nil, c, fmt.Errorf("invalid or truncated frame of %d bytes", size)
		}
		event, err := streaming.DecodeCapturedFrame(input[:size:size])
		if err != nil {
			return nil, c, err
		}
		input = input[size:]
		witness := epochUS + int64(c.Frames)
		if *relayTime && event.Info == nil {
			var raw string
			switch {
			case event.Commit != nil:
				raw = event.Commit.Time
			case event.Identity != nil:
				raw = event.Identity.Time
			case event.Account != nil:
				raw = event.Account.Time
			case event.Sync != nil:
				raw = event.Sync.Time
			}
			ts, err := time.Parse(time.RFC3339Nano, raw)
			if err != nil {
				return nil, c, err
			}
			witness = ts.UnixMicro()
		}
		rows, err := live.ConvertEvent(event, witness)
		if err != nil {
			if dropped, ok := errors.AsType[*live.DroppedOpsError](err); ok {
				c.DroppedOps += len(dropped.Dropped)
			} else if _, ok := errors.AsType[*live.InvalidEventError](err); ok {
				c.InvalidFrames++
			} else {
				return nil, c, err
			}
		}
		if event.Info != nil {
			c.Info++
		}
		for i := range rows {
			row := &rows[i]
			if segment.ValidateEvent(*row) != nil {
				c.InvalidRows++
				continue
			}
			seq++
			row.Seq = seq
			if !w.wants(row) {
				continue
			}
			// Encode's skip sentinel is private. Sync consumes an archive
			// sequence number even though v1 subscribers never receive it.
			if w.v1 && row.Kind == segment.KindSync {
				c.SkippedSync++
				continue
			}
			line, err := w.encode(row)
			if err != nil {
				return nil, c, err
			}
			dst = append(dst, line...)
			dst = append(dst, '\n')
			c.Events++
		}
		c.Frames++
	}
	return dst, c, nil
}

func run() error {
	schema := flag.String("schema", "v2", "Jetstream wire schema: v2 or v1")
	warmup := flag.Int("warmup", 2, "untimed passes")
	runs := flag.Int("runs", 7, "timed passes")
	flag.Parse()
	if flag.NArg() != 2 || *warmup < 0 || *runs < 1 {
		return errors.New("usage: comparison/run [-schema v2|v1] [-warmup 2] [-runs 7] INPUT.frames OUTPUT.ndjson")
	}
	w, err := newWire(*schema)
	if err != nil {
		return err
	}
	input, err := os.ReadFile(flag.Arg(0))
	if err != nil {
		return err
	}
	if len(input) == 0 {
		return errors.New("empty capture")
	}
	src, err := os.Stat(flag.Arg(0))
	if err != nil {
		return err
	}
	if out, err := os.Stat(flag.Arg(1)); err == nil && os.SameFile(src, out) {
		return errors.New("input and output refer to the same file")
	}

	var output []byte
	var c counts
	samples := make([]int64, 0, *runs)
	for i := -*warmup; i < *runs; i++ {
		start := time.Now()
		data, pass, err := w.replay(input, output[:0])
		ns := time.Since(start).Nanoseconds()
		if err != nil {
			return fmt.Errorf("frame %d: %w", pass.Frames+1, err)
		}
		if i != -*warmup && (pass != c || len(data) != len(output)) {
			return errors.New("event counts or output length changed between passes")
		}
		output, c = data, pass
		if i >= 0 {
			samples = append(samples, ns)
		}
	}
	if flag.Arg(1) == "-" {
		if _, err := os.Stdout.Write(output); err != nil {
			return err
		}
	} else if err := os.WriteFile(flag.Arg(1), output, 0600); err != nil {
		return err
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	median := (sorted[(*runs-1)/2] + sorted[*runs/2]) / 2
	report := struct {
		counts
		Schema       string  `json:"schema"`
		Go           string  `json:"go"`
		Procs        int     `json:"gomaxprocs"`
		InputBytes   int     `json:"input_bytes"`
		OutputBytes  int     `json:"output_bytes"`
		Warmup       int     `json:"warmup"`
		Samples      []int64 `json:"samples_ns"`
		Median       int64   `json:"median_ns"`
		FramesPerSec float64 `json:"frames_per_sec"`
		EventsPerSec float64 `json:"events_per_sec"`
	}{c, *schema, runtime.Version(), runtime.GOMAXPROCS(0), len(input), len(output),
		*warmup, samples, median, 1e9 * float64(c.Frames) / float64(median), 1e9 * float64(c.Events) / float64(median)}
	return json.NewEncoder(os.Stderr).Encode(report)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
