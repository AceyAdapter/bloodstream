# Firehose to Jetstream JSON

These are historical measurements of the standalone converter. See the [Bloodstream server benchmark](../SERVERS.md) for the integrated service.

**The Blood converter emitted 326,511 v2 events/s, 4.55× the throughput of the upstream Go conversion path on this capture.** The test starts with binary relay frames in memory and ends with complete JSON lines in memory. It does not time a production Jetstream server.

## Paired measurement

Source: `bsky.network` relay, 2026-12-29 04:23:17–04:24:10 UTC. The 95,523,118-byte input contained 18,000 frames. Its 18,909 events were 18,099 creates, 202 updates, 516 deletes, 45 identities and 47 account events. There were no sync messages in this sample; synthetic tests cover those separately.

| Wire format | Jetstream v0.4.9 | Bloodstream (original converter) | Speedup | Parsed JSON matches |
| --- | ---: | ---: | ---: | ---: |
| v2 `subscribeEvents` | 263.29 ms | 57.91 ms | 4.55× | 18,909 / 18,909 |
| v1 `/subscribe` | 299.42 ms | 57.73 ms | 5.19× | 18,909 / 18,909 |

The [raw timings](conversion-results.json) include 28 passes per implementation and format. Even the slowest Blood v2 pass (61.69 ms) finished before the fastest Go v2 time (260.45 ms). Key order and escaping differ: Blood wrote 12,790,720 bytes and Go wrote 12,798,025 for v2. `compare.mjs` parses every line and requires complete, ordered equality including nested records, control payloads, CIDs, timestamps and sequences. `oracle.mjs` independently decodes the capture using Bluesky and IPLD libraries.

A [second, disjoint relay window](holdout-results.json), 03:59:17–03:59:51 UTC, used 12,000 frames (64,861,369 bytes). V2 took 38.77 ms vs 180.02 ms (**4.64×**); V1 took 38.29 ms vs 194.32 ms (**5.08×**). All 12,215 output events matched in each format. Across both samples, 31,124 events per format matched in order. Both windows are from the same hour; this does not measure long-term stability or unusual network conditions.

### What we measured

- AMD Ryzen 7 6800H, Linux, both processes pinned to logical CPU 8. One worker, `GOMAXPROCS=1`, Go 1.27.5, Blood 0.0.26 `--opt 3`, Clang 20. Four pairs per wire format, switching order each pair. Each process discarded two warmups and timed seven passes. Rates use the median elapsed time across all 28 samples. No concurrent pair members.
- [Upstream Go harness](../comparison/README.md): actual atmos v0.8.0 frame decoder and `live.ConvertEvent`, `segment.ValidateEvent`, subscription filter and `subscribe.EncodeV2` or `subscribe.Encode` from [Jetstream v0.4.9](https://github.com/bluesky-social/jetstream/tree/v0.4.9). All collections, no compression. `-relay-time` gives both converters the same deterministic witness clock. Production archives assign their own sequences and timestamps.
- Both implementations check every commit CAR block CID using SHA-256, validate paths and revisions, decode records and build full NDJSON in reusable memory. Blood skips building an archive row and writes JSON directly during record validation. It reuses the checked CID and reads the common single-create frame with bounded spans. The generic path handles other layouts. This is an implementation and architecture comparison; it cannot isolate the effect of the language.
- Neither timed path includes subprocess startup, file I/O, TLS, compression, signature/MST verification, replay repair, storage, WebSocket delivery or downstream work. Upstream's production verifier can reuse operations. The harness uses its standalone CAR-reading path. Invalid input policies differ: Blood rejects a bad commit; upstream can drop individual operations. The benchmark rejects upstream drops. Valid sample agreement does not establish equivalent behavior on arbitrary inputs.

## Stream conversion on the second window

The [Zig comparison](stream-results.json) used the same unmodified 12,000-frame holdout. The integrated Bloodstream executable's `measure` command handled 12,215 events in **39.31 ms** (310,767/s). A [single-format harness](../comparison/stream/replay.zig) using ZAT's decoder and Stream's v2 commit encoder took **71.30 ms** (171,320/s). Bloodstream delivered 1.81× the conversion throughput. Stream's stock converter produced both formats and archive data in **91.52 ms** (133,466 events/s); that path does additional work.

Both Zig paths used Stream commit `b3d43bfdc63941e1cbc1208bcdde31f35c05df37`, ZAT v0.7.0-beta.7 and Zig 0.17.1 ReleaseFast. The single-format path uses the stock converter for controls. Four alternating rounds on CPU 8, two warmups and seven measured passes each, median of 28. The [comparison script](../comparison/stream/compare.mjs) checked all rows in order. Parsed values matched after excluding `witnessedAt` from the 12,215 Bloodstream v2 events and `cursor` from 44 legacy controls, fields absent in Stream's output.

On the 18,000-frame primary capture, nine operations contained uppercase letters in the NSID authority. ZAT rejects those paths. The direct harness aborted with `BadPath`, and the stock harness detected drops. No timing from that capture is included for Zig.

To repeat with a [Stream checkout and Zig on PATH](../SERVERS.md), set `src` to the absolute checkout path and `sample` to the capture directory. Use a clean checkout for this optional benchmark.

```sh
curl -fsSL https://tangled.org/zat.dev/zat/archive/v0.7.0-beta.7.tar.gz -o "$sample/zat.tar.gz"
echo "f747fac363bb5c22c6d5fbbef20cfd42ea219d6a9ce0972d3bef06497b44c870  $sample/zat.tar.gz" | sha256sum -c -
mkdir "$sample/zat"
tar xf "$sample/zat.tar.gz" --strip-components=1 -C "$sample/zat"
cp comparison/stream/replay.zig "$src/src/replay.zig"
zig build-exe -O ReleaseFast -lc --dep zat -Mroot="$src/src/replay.zig" -Mzat="$sample/zat/src/root.zig" -femit-bin="$sample/stream-replay"
node comparison/stream/compare.mjs "$sample/holdout.frames" "$sample/stream-replay" 8
```

## Local delivery

The [delivery test](delivery-results.json) starts after all subscribers connect. It includes launching the converter, copying the captured frames through pipes, conversion, fanout, loopback transport, Node clients hashing every message, and closing the sockets. After a warmup, five timed passes gave:

| Clients | Messages delivered per pass | Median | Deliveries/s |
| --- | ---: | ---: | ---: |
| 1 unfiltered | 18,909 | 87.17 ms | 216,929 |
| 8 mixed | 46,606 | 114.00 ms | 408,810 |

The eight clients were two each for all events, post commits, `app.bsky.graph.*` with controls, and account/identity only. All counts and ordered message hashes matched the converter's output on each pass. Zero skipped messages or slow-client drops. Deliveries count multiple copies of a single event. No competing server was timed in this test.

## Reproduce

Build with `make native` and install the two sets of test dependencies per the [README](../README.md). Use an unused private scratch directory for the capture. Public relay events can contain personal information; keep captures out of source control.

```sh
comparison/build
umask 077
sample=$(mktemp -d)
target/relay 18000 36961300263 > "$sample/live.frames"
node compare.mjs "$sample/live.frames" 8
node server/replay.mjs "$sample/live.frames"
```

The native relay client reproduced the original capture's exact SHA-256 during testing. Compare the digest to `conversion-results.json`. The requested sequence expires from the public relay, so omit the sequence argument for a fresh capture if necessary. Choose a permitted CPU number on your machine. Repeat with `target/relay 12000 36960800000` for the second window while available.

## Competing tools and boundaries

| Project | Relevant comparison |
| --- | --- |
| [Jetstream](https://bsky.network/docs/jetstream/) | Current live JSON API plus a persisted archive, replay and snapshots. Its converter is the measured baseline here. |
| [Stream (Zig)](https://tangled.org/zat.dev/stream) | Native Jetstream implementation with [parity tests](https://tangled.org/zat.dev/stream/blob/main/docs/semantic-parity.md). Included in the [server comparison](../SERVERS.md). |
| [Dagr Jetstream (Go)](https://tangled.org/mzaks.bsky.social/atproto-dagr) | Independent firehose bridge and archive with both Jetstream wire formats and dictionary compression. Its [measurements, §31](https://codeberg.org/mzaks/dagr/src/branch/main/spec/46-atproto-on-dagr.md) include a 103,649-event comparison. |
| [Terrarium (TypeScript)](https://github.com/Saeris/terrarium/blob/main/src/jetstream.ts) | Sandbox with direct PDS ingestion and both WebSocket formats. Its [1,000-subscriber test](https://github.com/Saeris/terrarium/pull/62) measures package-level fanout. |
| [Hydrant (Rust)](https://hydrant.klbr.net/api/jetstream/) | Alternative verified ingestion and indexing service with a Jetstream-compatible endpoint. |
| [Ramjet (Rust)](https://tangled.org/ngerakines.me/ramjet) | Ingests the firehose and serves its own subscription protocol. |
| [Jetrelay (Rust)](https://www.asayers.com/jetrelay/) | Rebroadcasts already-converted Jetstream messages. The author reports 20,000 local connections. |
| [Tap](https://atproto.com/blog/introducing-tap) | Verified repository synchronization and durable downstream work distribution. Backfill rates measure a different task. |
| [Rainbow](https://github.com/bluesky-social/indigo/tree/main/cmd/rainbow) | Raw relay fanout; it does not perform the JSON conversion measured here. |

The [July 2026 upstream Jetstream performance report, §2](https://github.com/bluesky-social/jetstream/blob/17a0241b1325a0ba50b624c69dfe728961a51cd2/specs/notes/2026-07-08-performance-exploration-cpu2-pop3.md#L66-L118) reports 336,000 average deliveries/s at 1,000 connections. Its live legacy endpoint, four load generators and 128-core EPYC server differ from this local v2 workload. The [SDK benchmarks](https://tangled.org/zzstoatzz.io/atproto-bench/blob/main/docs/benchmark-results.md) also describe different work. Neither comparison establishes a ranking against this build.

### Earlier Blood projects

The closest public Blood code found in December 2026 was [Blood-Fabushi's RelayJetstream](https://github.com/bhrumom/blood-fabushi/blob/9e66d05ee2a03e1e49d558a9879f3f17a619d43c/packages/fabushi_atproto/services.blood#L654-L857). Its [tests](https://github.com/bhrumom/blood-fabushi/blob/9e66d05ee2a03e1e49d558a9879f3f17a619d43c/packages/fabushi_atproto/atproto_tests.blood#L274-L292) inject decoded commits into a filtered in-memory sequence log with cursor polling. [Ichor](https://github.com/CrowderSoup/ichor/blob/8b430b25920970316edb5d0280f594a90475b166/app/collect/networks.blood) uses Bluesky HTTP APIs. NATS JetStream is a different protocol.

The search found no other publicly documented Anomaly Blood server converting raw `subscribeRepos` messages into both Jetstream WebSocket formats. Coverage included GitHub, Tangled listings, web results and X. Tangled full-text search and the Bluesky search API were unavailable. Private, recent or unindexed projects may exist.
