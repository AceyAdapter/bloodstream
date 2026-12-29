# Bloodstream, Go Jetstream and Zig Stream at 1,000 subscribers

Bloodstream delivered one million messages in **0.804 seconds** in the median burst run. That is **3.58×** Jetstream's throughput and **5.09×** Stream's on this host. At 200 commits/s, Bloodstream used one CPU core on average and 16.9 MiB peak server RSS. All **18 million** deliveries passed validation across the two three-server comparisons.

This compares three Linux executables on a local feed of signed post creates. Bloodstream implements a smaller service: it checks signed-tree paths and the declared chain, while the other servers support more complete repository verification and recovery. These results describe this workload. They do not establish equivalent safety, public relay capacity or a general language ranking.

## Burst: 1,000 commits sent as quickly as possible

Medians of three runs per implementation, computed independently for each column. A delivery is one event at one subscriber. All 1,000 clients received all 1,000 distinct expected record keys and CIDs in each run. [Raw results](benchmarks/comparison-burst.json).

| Server | Deliveries/s | CPU seconds | Avg. cores | Peak RSS (MiB) | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Bloodstream | 1,244,144 | 1.13 | 1.41 | 16.9 | 438 | 748 | 786 |
| Jetstream v0.4.9 (Go) | 347,748 | 11.04 | 3.85 | 133.3 | 1,468 | 2,737 | 2,841 |
| Stream (Zig) | 244,569 | 14.71 | 3.60 | 877.4 | 2,062 | 3,871 | 4,047 |

Burst latency includes queueing behind earlier commits. Throughput ranged from 1.239 to 1.258 million deliveries/s for Bloodstream, 346–355 thousand for Go and 237–254 thousand for Zig.

### Smaller audience: 64 subscribers

We repeated the same 1,000-commit burst with 64 subscribers and one Node worker. All 576,000 expected deliveries passed across nine runs. Both other implementations finished faster. Bloodstream used less memory but more CPU time. The advantage at 1,000 subscribers is specific to distributing the same events to many clients. [Raw results](benchmarks/comparison-small.json).

| Server | Deliveries/s | CPU seconds | Peak RSS (MiB) | p95 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Bloodstream | 115,043 | 0.69 | 12.8 | 524 |
| Jetstream v0.4.9 (Go) | 291,793 | 0.48 | 67.7 | 207 |
| Stream (Zig) | 284,172 | 0.46 | 114.5 | 210 |

In a [separate 64-client diagnostic](benchmarks/small-diagnostic.json), Bloodstream delivered 115,695/s with both features enabled, 115,456/s without the archive and 341,841/s without verification. That points to the serial verification stage as the next place to investigate. This test does not isolate key discovery, signature checking and tree traversal from one another. To repeat it, use the 64-client command below with `bloodstream,bloodstream-no-archive,bloodstream-no-verify`.

### Bloodstream at the connection limit

The [4,096-subscriber test](benchmarks/shared-capacity.json) used 1,000 signed commits per burst and 33 Node workers. All **12,288,000 deliveries** across three runs passed the key, CID and sequence checks. Median throughput was **1,238,688 deliveries/s**, with 2.78 CPU seconds and 3.26 s p99 burst latency. Peak RSS varied widely: 30.3, 83.3 and 166.1 MiB. When consumers fall behind, each can accumulate up to 2 MiB of queued data. Only Bloodstream was measured above 1,000 subscribers.

### What changed in Bloodstream

The server now [frames each batch once](server/app/input.blood) for live, unfiltered text subscribers with empty queues. After archive sync, a nonblocking send reuses those bytes for each eligible socket. Only the unsent suffix needs copying when a write stalls. Filtered, compressed and replay clients still use individual queues.

In a separate [alternating burst comparison](benchmarks/shared.json), median peak server RSS fell from **59.7 to 16.9 MiB (72%)**. Throughput was similar: 1.299 vs 1.312 million deliveries/s. The first pair overlapped briefly with integration tests. In [paced trials](benchmarks/shared-paced.json), RSS fell from 22.7 to 16.9 MiB and p99 moved from 29.5 to 28.5 ms. The clearest gain is memory. The earlier build's [4,096-client trials](benchmarks/capacity-final-results.json) measured 351.8 MiB median peak RSS. Those runs were separate, with no alternating baseline at 4,096.

## Paced: 200 commits/s for five seconds

Same fixtures, clients and three rotated trials. Each send is scheduled relative to the first frame. Roughly 200,000 deliveries/s were offered, with elapsed time including the final drain. [Raw results](benchmarks/comparison-paced.json).

| Server | Deliveries/s | CPU seconds | Avg. cores | Peak RSS (MiB) | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Bloodstream | 199,240 | 5.04 | 1.00 | 16.9 | 14.8 | 23.0 | 29.6 |
| Jetstream v0.4.9 (Go) | 199,286 | 12.39 | 2.47 | 127.0 | 21.1 | 37.8 | 45.4 |
| Stream (Zig) | 192,604 | 15.37 | 2.97 | 857.9 | 241.5 | 332.1 | 378.6 |

Bloodstream's p99 ranged from 27.4 to 33.0 ms; Jetstream's ranged from 45.0 to 48.4 ms. In an [earlier comparison](benchmarks/paced-results.json), Jetstream had the better median p99 (49.3 vs 68.1 ms), with Bloodstream ranging from 30.3 to 128.1 ms. The new paired experiment found little difference in p99, so the earlier spikes remain unexplained. Bloodstream syncs each archive input batch and can coalesce many deliveries into a single socket write during a burst. With spaced commits it spends more CPU per delivery.

### Investigating latency

In a [separate diagnostic run](benchmarks/latency-results.json) at 200 commits/s, the original Bloodstream executable recorded median p50/p95/p99 of 17.5/27.8/35.0 ms. Omitting archive writes yielded 10.2/16.9/21.4 ms; omitting signature and tree verification yielded 16.0/26.3/32.2 ms. Each configuration ran three times. The archive had the larger effect in this experiment. Builds were running during part of the diagnostic series, so use the main comparison for head-to-head results.

An [earlier scheduling experiment](benchmarks/poll-results.json) tried sending individual queues immediately after a durable append. Median p95 was 24.0 ms in both builds; p99 moved from 30.4 to 29.4 ms and individual trial ranges overlapped. The current implementation retains full file sync and uses immediate sends only for shared batches.

To run diagnostics, set `LATENCY_DETAIL=1 COMMITS_PER_SECOND=200` and use the server list `bloodstream,bloodstream-no-archive,bloodstream-no-verify`. The optional `trace` field includes CPU seconds per process (reader first, fanout second). Each event's `first`, `middle` and `last` measure receipt time across subscribers; `spread` is the gap between first and last. Arrays summarize those values across events at p50, p95, p99 and max. `BLOODSTREAM_BIN` selects a candidate and `BLOODSTREAM_BASELINE` selects a previous executable for `bloodstream-baseline,bloodstream` trials.

## How far can it go?

Each longer Bloodstream trial delivered **10,000 signed creates to 1,000 subscribers** with the same verification, archive and per-client JSON checks. All **140 million** expected deliveries passed across 14 runs. The first two rates have one trial each. The remaining rates have three trials each, summarized by independent medians. Click a rate for raw data.

| Input commits/s | Deliveries/s | Avg. cores | Peak RSS (MiB) | p50 (ms) | p95 (ms) | p99 (ms) | Final drain (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| [200](benchmarks/load-200.json) | 199,965 | 1.01 | 17.2 | 14.7 | 22.2 | 25.8 | 14.6 |
| [400](benchmarks/load-400.json) | 399,766 | 1.11 | 17.1 | 14.9 | 22.6 | 25.9 | 17.6 |
| [800](benchmarks/load-800.json) | 798,764 | 1.28 | 17.1 | 17.0 | 26.5 | 43.1 | 20.0 |
| [1,000](benchmarks/load-1000.json) | 997,712 | 1.40 | 17.1 | 19.3 | 30.6 | 68.1 | 23.6 |
| [1,200](benchmarks/load-1200.json) | 1,196,521 | 1.62 | 17.2 | 23.7 | 85.8 | 139.5 | 24.8 |
| [1,600](benchmarks/load-1600.json) | 1,428,887 | 1.81 | 17.2 | 369.1 | 725.7 | 754.0 | 748.7 |

At 800 commits/s, p99 stayed below 50 ms in all three runs. At 1,200 commits/s the system still caught up quickly by the end, but p99 ranged from 134 to 363 ms. At 1,600 commits/s, the median run needed another 749 ms to deliver the last message after the final relay send. These 6–50 second trials include client scheduling and processing. They cannot establish a sustainable production limit.

Client work accounted for much of the backlog. At the same 1,600 commits/s, [checking full payload bytes](benchmarks/bytes-1600.json) instead of parsing JSON in every subscriber gave **1,592,442 deliveries/s**, **49.3 ms p99** and **30.0 ms final drain**. All 30 million payloads matched across three runs. The server executable, input, verification and storage settings were unchanged. This [diagnostic](#isolating-subscriber-work) uses Bloodstream's own wire format and is excluded from the cross-server comparison.

With those lighter clients, [2,400 commits/s](benchmarks/bytes-2400.json) overloaded the system. It delivered 1,774,873 messages/s and took 1.47 seconds to drain, with p99 of 1.44 seconds. An [unpaced burst](benchmarks/bytes-0.json) reached a similar 1,757,486 deliveries/s. Both used three runs of ten million deliveries each. Around **1.76 million deliveries/s** appears to be the limit of this specific setup. Separating the server and subscribers onto different machines would help locate the next bottleneck.

We ran 200, 400, 800, 1,200 and 1,600 commits/s, then 1,000, 1,600, 1,200, 1,000, 800, 1,000, 800, 1,200 and 1,600. The reports group those trials by rate. The 10,000-frame input SHA-256 is `2463e365a0a61d0b924b383801914e08d36e057f8cf3c49d303c50dd3150de0c`.

## Method and limitations

- AMD Ryzen 7 6800H, Linux 6.8, ext4. Server affinity `8,10,12,14` (one hardware thread per physical core), `GOMAXPROCS=4`. Node 24.19.0 upstream, PLC and clients on `0-7` (the other four physical cores). No simultaneous competing servers. Each run starts fresh with empty local storage. Order rotates ABC, BCA, CAB.
- [Generator](comparison/servers/fixture.go.in): pinned Jetstream simulator, seed 42, 64 accounts, two initial records each, round-robin signed `app.bsky.feed.post` creates. Two independent builds of the fixture produced identical bytes. SHA-256 of the first 1,000 framed commits: `d84939c4245c3a1449e185ec1c092b3892e4ee4cf4fec36827cffaf7476c4524`. An earlier exploratory eight-account burst produced verification failures in Go; that workload was excluded. The measurements here use 64 accounts for all three servers.
- [Harness](server/load.mjs) and [clients](server/load-client.mjs): loopback WebSockets for relay and subscribers, HTTP for synthetic PLC documents and empty backfill. V2, no filters, no compression. Bloodstream runs with `--verify --archive`; both competitors use their default verification and local data directories, with failed-repository retries disabled. See the harness for exact flags. The live servers have different storage, buffering, metadata and durability policies. The benchmark stops after receipt; it does not time shutdown, later background work or recovery.
- Start after the upstream and all subscribers are ready. End at the last subscriber's final message callback. Latency starts immediately before the relay's `send` and ends on receipt in Node, including transport, scheduling and queueing. Eight workers parse JSON and check operation, unique record key, CID and increasing local sequence for every client. The server test permits cross-repository reordering and does not compare every JSON field. Bloodstream and Go each sent 574,308,000 payload bytes per trial. Zig sent 530,308,000 and omits `witnessedAt`. See [conversion parity](benchmarks/CONVERSION.md) for detailed schema checks.
- Server CPU is the change in Linux `/proc` user plus system ticks at 100 Hz. Average cores = CPU seconds divided by wall seconds. Peak RSS is the largest sampled sum of `VmRSS` (start, nominal 10 ms intervals, finish), including both Bloodstream processes. Shared pages may count twice and a brief spike can be missed. CPU and memory exclude the load generator, clients and fixture. Client-side throughput can limit all three servers.
- Only signed creates with repeated DIDs were timed. WAN TLS, remote PLC latency, large archives, reconnects, slow clients, compression and sustained operation are outside the measurement. Bloodstream verifies signatures and inclusion/absence but cannot detect all omitted changes or reconstruct a previous tree from a diff. It does not persist repository heads. See [scope](README.md#scope).

## Reproduce

Start at the Bloodstream root after the [native build and Node setup](README.md#build-from-source). Install [Zig 0.17.1](https://ziglang.org/download/) on PATH. The comparison uses [Jetstream v0.4.9](https://github.com/bluesky-social/jetstream/tree/ac0b08fbc23dba3a101d7b6253b31fadd3d3858b) with Go 1.27.5 and [Stream](https://tangled.org/zat.dev/stream) at the revision below. Build Stream once before adding the optional standalone conversion harness. Use a fresh private directory and a file descriptor limit of at least 8,192. Adjust both CPU sets for your topology.

```sh
umask 077
comparison/servers/build
src="$PWD/comparison/.cache/stream"
git clone https://tangled.org/zat.dev/stream "$src"
git -C "$src" checkout --detach b3d43bfdc63941e1cbc1208bcdde31f35c05df37
(cd "$src" && zig build -Doptimize=ReleaseFast -j4)
fixture=$(mktemp -d)
comparison/.cache/fixture "$fixture" 1200
node server/verification.mjs "$fixture"
export SERVER_CPUS=8,10,12,14
taskset -c 0-7 node server/load.mjs "$fixture" bloodstream,jetstream,stream 64 1000 3 > "$fixture/small.json"
taskset -c 0-7 node server/load.mjs "$fixture" bloodstream,jetstream,stream 1000 1000 3 > "$fixture/burst.json"
COMMITS_PER_SECOND=200 taskset -c 0-7 node server/load.mjs "$fixture" bloodstream,jetstream,stream 1000 1000 3 > "$fixture/paced.json"
taskset -c 0-7 node server/load.mjs "$fixture" bloodstream 4096 1000 3 > "$fixture/capacity.json"
node server/summary.mjs "$fixture"/{small,burst,paced,capacity}.json
```

Use `STREAM_BIN=/absolute/path/to/stream` for an existing checkout. To summarize the checked-in results without building any servers, run `node server/summary.mjs benchmarks/{comparison-,shared,load-,bytes-,small-}*.json` in Bash with Node 24.

To repeat the longer Bloodstream runs, reuse the fixture generator with a **new** directory and 10,000 commits. This part requires no Zig installation. The runner checks a million distinct client/record pairs per 1,000 commits. `drain_ms` measures the time from the last upstream send to the last client receipt.

```sh
long=$(mktemp -d)
comparison/.cache/fixture "$long" 10000
for rate in 200 400 800 1000 1200 1600; do
  runs=3
  if [ "$rate" -lt 800 ]; then runs=1; fi
  COMMITS_PER_SECOND="$rate" taskset -c 0-7 node server/load.mjs "$long" bloodstream 1000 10000 "$runs" > "$long/load-$rate.json"
done
node server/summary.mjs "$long"/load-*.json
```

### Isolating subscriber work

By default, every subscriber parses every JSON message and checks its key, CID, operation and sequence. For a Bloodstream-only diagnostic, `CHECK_BYTES=1` checks each entire WebSocket payload against an ordered reference instead. The harness generates that reference with `bloodstream events` before timing and checks the record keys and CIDs against the input. This verifies byte-for-byte agreement with our own converter, which shares code with the server. It would be inappropriate for comparison with other implementations that produce different JSON encodings or deliver independent repositories in a different order.

```sh
for rate in 1600 2400 0; do
  CHECK_BYTES=1 COMMITS_PER_SECOND="$rate" taskset -c 0-7 node server/load.mjs "$long" bloodstream 1000 10000 3 > "$long/bytes-$rate.json"
done
node server/summary.mjs "$long"/bytes-*.json
```

### Binary hashes

| Measured binary | SHA-256 |
| --- | --- |
| Bloodstream (Blood 0.0.26, Clang 20, `--opt 3`) | `47a1a5f2e02a6539fe5f87e7d59adef88f9bc0995039854179d39313ea2ec31b` |
| Jetstream | `ec04d632b8150c3b22aa5ddb02b06e7651b108150fb0d8a5f92fcb08963df2bc` |
| Stream | `b26e66c07dc0005e0b93ef991a1c839c7f417e836d65425b1e00e5d5e34cc432` |

The [original burst](benchmarks/server-results.json), [2,048-client](benchmarks/scale-results.json) and [initial 4,096-client](benchmarks/capacity-results.json) runs used `4c5a7594cfbc28ce82bacb49f90a7b66ff451c114bb9537b61d0465d1d90046b`. The alternating baseline `d32ae3d119166f7d3e9d44be0e9b3c0c59231c906b135989cc8b3d056846d8be` added a parent directory sync and file-type checks on archive open.
