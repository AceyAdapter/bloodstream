# Jetstream offline conversion baseline

From the Bloodstream root (see [benchmarks](../benchmarks/README.md) for the live sample and server comparisons):

```sh
comparison/build
comparison/run INPUT.frames OUTPUT.ndjson
comparison/run -schema v1 INPUT.frames LEGACY.ndjson
comparison/run -relay-time INPUT.frames -
taskset -c 8 comparison/run -schema v2 -warmup 2 -runs 7 INPUT.frames /dev/null
```

`run` builds automatically when needed. `build` also runs the synthetic tests. The
first build needs network access for the modules and, on Linux x86-64 without
Go 1.27.5, a checksum-verified [Go archive](https://go.dev/dl/). Elsewhere,
install Go 1.27.5 first. All generated files live in `comparison/.cache/`.
With a populated cache, `GOPROXY=off comparison/build` rebuilds offline.
The built executable `.cache/jetstream-replay` can run independently; set
`GOMAXPROCS=1` to match the default wrapper. No relay connection is opened.

## Jetstream client interoperability

Run `make test-client` from the project root after `make test`. The first
build needs the Go modules and toolchain described above. The test itself
uses only loopback. The [Go program](subscriber/main.go) imports the
unmodified v0.4.9 Jetstream client. The [fixture](../server/jetstream-client.mjs)
starts a verified Bloodstream server, checks the client's decoded events
against independent CAR and AT Protocol decoders, then reconnects with
sequence and timestamp cursors. It checks dictionary negotiation, filters,
account and identity events, edits and deletes. This covers the tested
live subscription API; it does not exercise Jetstream's bulk archive API.

## Conversion input

Input is a sequence of **u32 big-endian length + binary subscribeRepos
message** pairs, 1 byte to 4 MiB per message. The runner keeps the capture
and the uncompressed NDJSON output in RAM. Each line is one upstream JSON
message in frame/operation order, without a sorting or normalization pass.
The output path is overwritten after successful conversion; use `/dev/null`
for measurements without retaining records, or `-` to write to stdout. The runner prints one JSON
summary to stderr, including byte counts, drop counts, elapsed nanoseconds
per timed pass, median elapsed time and rates based on the median.

## Code under test

[bluesky-social/jetstream v0.4.9](https://github.com/bluesky-social/jetstream/tree/ac0b08fbc23dba3a101d7b6253b31fadd3d3858b)
(`ac0b08fbc23dba3a101d7b6253b31fadd3d3858b`, 2026-12-28) and its
`github.com/jcalabro/atmos` v0.8.0 dependency are pinned by `go.mod` and
`go.sum`. The local module uses a path below Jetstream's module path for
Go's `internal` import rule. The build vendors dependencies into an ignored
directory and adds exactly one wrapper, `decode.go.in`, in the vendored
`streaming` package to call its private frame decoder. The Go module cache
and Jetstream source stay unchanged.

Timed work, from the first length prefix to the last newline:

1. Read the length from memory and call atmos
   [`decodeFrame`](https://github.com/jcalabro/atmos/blob/v0.8.0/streaming/event.go)
   on the complete frame, including its CBOR header, body boundary check and
   generated body decoder.
2. Call Jetstream
   [`live.ConvertEvent`](https://github.com/bluesky-social/jetstream/blob/v0.4.9/internal/ingest/live/events.go).
   Its unverified [`Event.Operations`](https://github.com/jcalabro/atmos/blob/v0.8.0/streaming/operation.go)
   path reads the commit CAR and indexes blocks by CID.
   [`car.Reader.Next`](https://github.com/jcalabro/atmos/blob/v0.8.0/car/car.go)
   recomputes and checks **every commit CAR block CID**, including blocks
   unrelated to the selected records. Conversion validates rev, collection
   and record key, checks the record data model, and copies record bytes.
   Account, identity and sync bodies are re-encoded to CBOR.
3. Call `segment.ValidateEvent`, assign a local sequence number, and apply
   `FilterV2.Wants` or `Filter.Wants` using an empty subscription query
   (all collections, all DIDs, no size cap). The v1 runner skips sync before
   encoding, mirroring the private skip result in `Encode`.
4. Call the official
   [`subscribe.EncodeV2` or `subscribe.Encode`](https://github.com/bluesky-social/jetstream/blob/v0.4.9/internal/subscribe/encoder.go).
   This includes decoding the record again, producing AT JSON, recomputing
   its CID for creates and updates, formatting timestamps, and serializing
   the complete wire envelope. Append each result and LF to a reusable byte
   slice. Allocations and any in-pass Go GC count toward elapsed time.

The default is one serial worker, `GOMAXPROCS=1`, two warmup passes, then
seven timed wall-clock passes. Every pass starts from the raw capture.
Output buffer capacity carries over. Passes must agree on counts and output
length. Only the last pass is written, after timing. Build, process startup,
file input/output, query parsing, summary generation and the consistency
checks between passes are excluded.

## Offline semantics and limits

- Default **v2** uses `network.bsky.jetstream.subscribeEvents`, with the
  `{"$type":"message","payload":...}` wrapper. **v1** uses `/subscribe`,
  with `kind` and a nested object. Both emit one commit event per surviving
  operation, omit record and CID for deletes, preserve nested relay metadata
  for account/identity, and ignore `#info`. V2 also emits `#sync` envelopes.
  Bytes are `{"$bytes":"..."}` with unpadded standard base64; links use
  `{"$link":"..."}`. Compare parsed JSON values when key order or escaping differs.
- `-relay-time` uses the upstream timestamp as a stand-in for the witness clock.
  This is the mode used by `../compare.mjs` for exact comparison with Blood.
  By default, since the capture has no Jetstream clock or archive sequence, witness
  time is `1700000000000000 + zero-based input frame index` Unix microseconds,
  shared by operations in a frame. V2 `time` and `witnessedAt` use UTC with
  six fractional digits; v1 has integer `time_us`. V2 `seq` and v1 `cursor`
  start at 1 per pass and advance per accepted segment row, including sync
  rows hidden from v1. Nested event `seq` and `time` remain the relay's.
- A subscriber's conversion costs are isolated from the rest of the
  service. No WebSocket, compression, database/segment writer, replay
  suppression, fanout, verification of repository signatures or MST proofs,
  DID resolution, or sync repair runs. Production uses a Sync 1.1 verifier
  and can reuse its operations. This benchmark takes the atmos CAR-reading
  path directly. Sync blocks are carried through as bytes, without fetching
  replacement records. Results describe local conversion throughput only.
- Invalid revisions and invalid-width rows are counted and skipped. Typed
  operation drops (including missing blocks) preserve surviving siblings.
  Other decoding, CAR, or encoding errors stop the benchmark with the
  1-based frame number. The tests exercise multiple operations, missing
  blocks, skipped info, both sync behaviors, account/identity, malformed
  framing, and corruption of an unreferenced CAR block.

## Measurement on the supplied capture

AMD Ryzen 7 6800H, Linux, CPU 8, Go 1.27.5, `GOMAXPROCS=1`, defaults above.
One invocation per schema, **18,000 frames / 95,523,118 framed bytes**.

| Schema | Events | NDJSON bytes | Median | Input frames/s | Output events/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| v2 | 18,909 | 12,798,025 | 262.66 ms | 68,530 | 71,991 |
| v1 | 18,909 | 10,717,023 | 287.60 ms | 62,586 | 65,747 |

The capture contained 18,099 creates, 202 updates, 516 deletes, 47 account
and 45 identity events. Neither schema dropped any events or operations.
There were no sync or info frames. A separate in-memory comparison of all
18,909 parsed event pairs matched DIDs, sequence, timestamps and full
mutation/control payloads after accounting for the wire layouts. No captured
records are stored with these results.
