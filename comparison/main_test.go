package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"testing"

	"github.com/jcalabro/atmos/car"
	"github.com/jcalabro/atmos/cbor"
)

func sample(t *testing.T, corrupt bool) []byte {
	t.Helper()
	type object = map[string]any
	marshal := func(v object) []byte {
		b, err := cbor.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	var data []byte
	add := func(kind string, body object) {
		raw := append(marshal(object{"op": 1, "t": kind}), marshal(body)...)
		data = binary.BigEndian.AppendUint32(data, uint32(len(raw)))
		data = append(data, raw...)
	}
	const did, rev, ts = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "3l3qo2vutsw2b", "2026-01-01T00:00:00Z"
	record := marshal(object{"$type": "test.example.post", "text": "a\nb", "bytes": []byte{255}})
	cid := cbor.ComputeCID(cbor.CodecDagCBOR, record)
	other := marshal(object{"n": 1})
	root := cbor.ComputeCID(cbor.CodecDagCBOR, other)
	var blocks bytes.Buffer
	err := car.WriteAll(&blocks, []cbor.CID{root}, []car.Block{{CID: cid, Data: record}, {CID: root, Data: other}})
	if err != nil {
		t.Fatal(err)
	}
	if corrupt {
		// Change a block that no operation references.
		blocks.Bytes()[blocks.Len()-1] ^= 1
	}
	add("#commit", object{
		"repo": did, "rev": rev, "seq": 77, "time": ts, "blocks": blocks.Bytes(), "commit": root,
		"rebase": false, "tooBig": false, "blobs": []any{}, "since": nil,
		"ops": []any{
			object{"action": "create", "path": "test.example.post/1", "cid": cid},
			object{"action": "update", "path": "test.example.post/2", "cid": cid},
			object{"action": "delete", "path": "test.example.other/3", "cid": nil},
			object{"action": "create", "path": "test.example.post/4", "cid": cbor.ComputeCID(cbor.CodecDagCBOR, nil)},
		},
	})
	add("#info", object{"name": "OutdatedCursor"})
	add("#sync", object{"did": did, "rev": rev, "seq": 78, "time": ts, "blocks": blocks.Bytes()})
	add("#identity", object{"did": did, "handle": "alice.test", "seq": 79, "time": ts})
	add("#account", object{"did": did, "active": false, "status": "deactivated", "seq": 80, "time": ts})
	return data
}

func TestReplay(t *testing.T) {
	input := sample(t, false)
	for _, version := range []string{"v2", "v1"} {
		t.Run(version, func(t *testing.T) {
			w, err := newWire(version)
			if err != nil {
				t.Fatal(err)
			}
			out, got, err := w.replay(input, nil)
			want := counts{Frames: 5, Events: 6, Info: 1, DroppedOps: 1}
			if version == "v1" {
				want.SkippedSync++
				want.Events--
			}
			if err != nil || got != want {
				t.Fatalf("got %+v, %v; want %+v", got, err, want)
			}
			lines := bytes.Split(bytes.TrimSuffix(out, []byte("\n")), []byte("\n"))
			if len(lines) != want.Events || out[len(out)-1] != '\n' {
				t.Fatal("wrong NDJSON framing")
			}
			for i, line := range lines {
				var msg map[string]any
				if err := json.Unmarshal(line, &msg); err != nil {
					t.Fatal(err)
				}
				if version == "v2" {
					payload := msg["payload"].(map[string]any)
					if msg["$type"] != "message" || payload["seq"] != float64(i+1) || payload["time"] != payload["witnessedAt"] {
						t.Fatalf("bad v2 envelope: %s", line)
					}
					if i < 3 && payload["time"] != "2023-11-14T22:13:20.000000Z" {
						t.Fatal("multi-op timestamps must agree")
					}
				} else if i == 3 && (msg["kind"] != "identity" || msg["cursor"] != float64(5) || msg["time_us"] != float64(epochUS+3)) {
					t.Fatalf("bad v1 cursor or witness: %s", line)
				}
			}
			if !bytes.Contains(lines[0], []byte(`"$bytes":"/w"`)) || bytes.Contains(lines[2], []byte(`"cid"`)) || bytes.Contains(lines[2], []byte(`"record"`)) {
				t.Fatal("incorrect record encoding or delete fields")
			}
		})
	}
}

func TestRejectBadFrames(t *testing.T) {
	w, err := newWire("v2")
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range [][]byte{{1}, {0, 0, 0, 0}, {0, 0, 0, 2, 1}, {0, 0, 0, 1, 1}, sample(t, true)} {
		if _, _, err := w.replay(b, nil); err == nil {
			t.Fatal("accepted malformed capture or corrupted CAR")
		}
	}
}
