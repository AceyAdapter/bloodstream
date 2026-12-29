// Loopback interoperability test only. Use the upstream public client and
// inspect its real upgrade so a silent fallback to plain text fails the test.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	js "github.com/bluesky-social/jetstream"
)

type observer struct {
	host string
	zstd bool
}

func (o observer) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Host != o.host || req.URL.Scheme != "http" {
		return nil, fmt.Errorf("non-fixture request")
	}
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err == nil && resp.StatusCode == http.StatusSwitchingProtocols {
		if (req.URL.Query().Get("zstdDictionary") != "") != o.zstd {
			resp.Body.Close()
			return nil, fmt.Errorf("unexpected dictionary negotiation")
		}
		fmt.Println("ready")
	}
	return resp, err
}

func run() error {
	port := flag.Uint("port", 0, "local fixture port")
	n := flag.Int("n", 0, "number of events")
	cursor := flag.Uint64("cursor", 0, "live cursor")
	did := flag.String("did", "", "restrict to one DID's posts")
	zstd := flag.Bool("zstd", false, "require dictionary compression")
	flag.Parse()
	if *port == 0 || *port > 65535 || *n < 1 {
		return fmt.Errorf("invalid test parameters")
	}
	host := fmt.Sprintf("127.0.0.1:%d", *port)
	opts := []js.Option{
		js.WithHTTPClient(&http.Client{Transport: observer{host, *zstd}}),
		js.WithLiveCursor(*cursor), js.WithZstdCompression(*zstd), js.WithBatchSize(1),
	}
	if *did != "" {
		opts = append(opts, js.WithDID(*did), js.WithCollection("app.bsky.feed.post"), js.WithKinds([]js.Kind{js.KindCommit}))
	}
	client, err := js.Subscribe("http://"+host, opts...)
	if err != nil {
		return err
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	out := json.NewEncoder(os.Stdout)
	seen := 0
	for batch, err := range client.Events(ctx) {
		if err != nil {
			return err
		}
		for _, e := range batch.Events() {
			if e.Seq == 0 || e.Seq != batch.LastCursor() {
				return fmt.Errorf("unexpected client cursor")
			}
			if err := out.Encode(e); err != nil {
				return err
			}
			seen++
			if seen == *n {
				return nil
			}
		}
	}
	return fmt.Errorf("received %d of %d events", seen, *n)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
