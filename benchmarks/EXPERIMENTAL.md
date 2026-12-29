# Experimental build: burst and paced replays

These are local replays. The [simultaneous live comparison](live/REPORT.md) used the same executables with a different workload.

At 1,000 subscribers, Bloodstream cleared two short bursts **2.46× and 2.54× as fast as Go Jetstream**, and **4.70× and 5.07× as fast as Zig Stream**. Go had the shorter worst pause in both bursts. At 64 subscribers the advantage over Go shrank to 1% and 7%, and several rotations favored Go.

The burst comparison checked **19,764,864 deliveries in 144 trials**, including **18,576,000** at 1,000 subscribers. Each delivery is one event at one reader. All three servers reached 32 simultaneous identity requests in every burst. Bloodstream used signed commit verification, [repository diff inversion](../server/README.md#diff-validation) and an ordinary `BLDSTRM2` archive. The resumable journal, adaptive retries, repair and bootstrap are separate opt-ins and were off during timing.

## Burst results

Click a capture for all 36 trials, including the slowest runs. Each column is the median of 12 trials per server. CPU is in seconds, peak sampled RSS in MiB, and times in milliseconds. First is the first receipt by any subscriber. Gap is each trial's longest pause between consecutive receipts on any one connection, excluding startup.

| Capture | Readers | Server | Deliveries/s | CPU | RSS | p50 | p99 | First | Gap |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| [Primary](experimental-primary-1000-10.json) | 1,000 | Bloodstream | 795,842 | 0.155 | 18.8 | 196.9 | 311.8 | 25.2 | 248.0 |
| [Primary](experimental-primary-1000-10.json) | 1,000 | Go | 323,710.5 | 2.900 | 128.6 | 421.4 | 782.4 | 28.5 | 205.4 |
| [Primary](experimental-primary-1000-10.json) | 1,000 | Zig | 169,370 | 3.880 | 863.5 | 611.2 | 1488.5 | 58.0 | 522.3 |
| [Second](experimental-holdout-1000-10.json) | 1,000 | Bloodstream | 811,377.5 | 0.155 | 18.9 | 200.2 | 313.3 | 23.8 | 252.1 |
| [Second](experimental-holdout-1000-10.json) | 1,000 | Go | 319,629 | 2.985 | 128.0 | 432.3 | 805.3 | 28.7 | 202.7 |
| [Second](experimental-holdout-1000-10.json) | 1,000 | Zig | 160,173 | 3.965 | 862.1 | 623.6 | 1603.4 | 59.2 | 536.2 |
| [Primary](experimental-primary-64-10.json) | 64 | Bloodstream | 131,994 | 0.060 | 14.7 | 67.4 | 122.1 | 17.4 | 11.5 |
| [Primary](experimental-primary-64-10.json) | 64 | Go | 130,564.5 | 0.260 | 61.7 | 73.4 | 123.0 | 25.9 | 22.6 |
| [Primary](experimental-primary-64-10.json) | 64 | Zig | 26,697.5 | 0.260 | 99.9 | 83.5 | 610.1 | 42.5 | 501.5 |
| [Second](experimental-holdout-64-10.json) | 64 | Bloodstream | 139,176 | 0.055 | 14.8 | 64.9 | 117.6 | 17.4 | 11.7 |
| [Second](experimental-holdout-64-10.json) | 64 | Go | 130,388.5 | 0.260 | 61.3 | 73.9 | 125.6 | 25.7 | 23.3 |
| [Second](experimental-holdout-64-10.json) | 64 | Zig | 27,042.5 | 0.275 | 100.0 | 83.4 | 612.2 | 42.6 | 500.5 |

The primary burst at 1,000 readers ranged from 731,831 to 831,410 deliveries/s for Bloodstream, 306,756 to 332,894 for Go and 157,510 to 190,163 for Zig. Each rotation ran all three servers, cycling through ABC, BCA and CAB. Bloodstream led both peers on throughput, CPU, RSS and p99 together in 24 of 24 rotations at 1,000 readers. It had the shortest worst pause in only 3 of those 24. At 64 readers it led all four measures together in 6 of 12 primary and 10 of 12 second rotations.

## Paced replay

The local relay sent 2,153 signed commits at 100 commits/s over 21.52 seconds. The commits contained 0–50 operations each, producing 4,493 events. All **40,437,000 deliveries in nine trials** passed the same reader checks. The tables together cover **60,201,864 deliveries in 153 trials** across the three servers.

| Capture | Readers | Server | Deliveries/s | CPU | RSS | p50 | p99 | First | Gap |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| [Paced](experimental-paced.json) | 1,000 | Bloodstream | 208,627 | 16.430 | 17.7 | 15.4 | 37.2 | 29.1 | 58.2 |
| [Paced](experimental-paced.json) | 1,000 | Go | 205,581 | 62.690 | 181.6 | 665.0 | 1873.3 | 13.1 | 171.0 |
| [Paced](experimental-paced.json) | 1,000 | Zig | 191,182 | 62.960 | 943.4 | 1630.5 | 3969.6 | 509.7 | 2906.4 |

Medians of three trials per server, using the same units as the burst table. Throughput includes the time to finish after the final relay send: 17.4 ms for Bloodstream, 335.6 ms for Go and 1982.1 ms for Zig. Bloodstream delivered 1.5% more events per second than Go. Go reached its first reader sooner in all three rotations. The input rate limits throughput here.

This sample came from the [305.6-second capture](#correctness-checks-outside-timing) on December 29, 2026 (16:32–16:37 UTC). The collector admitted at most one new PLC repository per second and kept subsequent activity from those repositories. We replayed the entire resulting sample, including a revision-only commit, with the original signatures and relay sequences. Input timing was accelerated. The 304 identities produced peak concurrent requests of two for Bloodstream, one for Go and two for Zig. Sampling left **2,101 sequence gaps**. Go can log a warning for each gap, so this workload can include extra logging overhead. The two burst inputs have no gaps.

## How to read these numbers

- **Burst inputs.** Two [nonoverlapping windows](TRAFFIC.md) of 256 consecutive signed `did:plc` commits from December 29, 2026 at 05:27 and 05:38 UTC, with 252 and 249 identities and 256 and 260 events. Both were reused during development. The second window is labeled `holdout` in filenames for consistency with the [published tests](TRAFFIC.md#equal-lookup-concurrency). It is no longer unseen data.
- **Timing.** A fresh process and empty data directory for each server, one at a time, unfiltered v2 text, 10 ms added per local identity response. The timer starts with the first relay send after all subscribers connect and stops on the last expected message callback. Per-event latency runs from its commit's send through receipt, including queueing and client scheduling. These figures exclude startup, shutdown and later background work.
- **Validation.** Before timing, the [oracle](../oracle.mjs) independently decodes each operation and compares the complete expected JSON with Bloodstream's conversion. Each [reader](../server/load-client.mjs) parses every delivery, checks DID, revision, action, collection, key, CID and increasing local sequence, and rejects duplicate operations. This allows cross-repository reordering and differences in metadata. Timed readers do not compare every field. Zig omits `witnessedAt`.
- **Host.** Linux, Ryzen 7 6800H. Servers on `8,10,12,14` (four physical cores), Go `GOMAXPROCS=4`. Node 24.19.0 on `0-7` for the relay, local identity responses and eight subscriber workers at 1,000 readers, one at 64. CPU uses `/proc` ticks at 100 Hz. RSS is sampled at start, approximately every 10 ms and finish. Both Bloodstream processes are counted. RSS excludes kernel socket buffers, can double-count shared pages and can miss brief peaks. Clients are excluded from server CPU and RSS.
- **Scope.** The [runner](../server/load.mjs) uses each executable's own storage and verification policies. Bloodstream syncs batches before delivery. Go and Zig have empty backfill fixtures and failed-repository retries disabled. All three read identical frames and keys over loopback. The artificial delay excludes remote DNS, TLS, throttling and production directory behavior. These results describe this host and workload. They do not establish sustained public capacity or equal recovery guarantees.

## Reproduction and build identity

Use Node 24 to recompute and check the tables offline:

```sh
node server/summary.mjs benchmarks/experimental-*.json
node server/check-reports.mjs
```

To repeat the burst method, follow the [build instructions](../SERVERS.md#reproduce) and [capture format](TRAFFIC.md#reproducing-the-comparison). Use two private, disjoint 256-commit directories and an unused output name. The original posts and identity documents are private. New captures will differ.

```sh
SERVER_CPUS=8,10,12,14 taskset -c 0-7 node server/real-suite.mjs \
  "$work/primary" "$work/holdout" "$work/results" 12 --matched
node server/summary.mjs "$work/results"/sweep-matched-*.json
```

For a paced run, use a private directory containing `captured.frames` and one document per DID in the same format. Keep each repository's chain intact. The first and last frames must emit events. The command below runs three rotations. For the saved measurements we invoked `load.mjs` separately for each server and rotation, in the same order, retaining every trial.

```sh
CAPTURED=1 PLC_DELAY_MS=10 LOOKUP_WORKERS=32 COMMITS_PER_SECOND=100 \
  SERVER_CPUS=8,10,12,14 CLIENTS_PER_WORKER=125 taskset -c 0-7 \
  node server/load.mjs "$work/sample" bloodstream,jetstream,stream 1000 2153 3 \
  > "$work/results/paced.json"
node server/summary.mjs "$work/results/paced.json"
```

| Executable | SHA-256 |
| --- | --- |
| Bloodstream, Blood 0.0.26, Clang 18, `--opt 3` | `e5378c3d6efbe581f9c773754bbcca68df46e7ea15666f268e8b6d5e5e897068` |
| [Go Jetstream v0.4.9](https://github.com/bluesky-social/jetstream/tree/v0.4.9) | `ec04d632b8150c3b22aa5ddb02b06e7651b108150fb0d8a5f92fcb08963df2bc` |
| [Zig Stream](https://tangled.org/zat.dev/stream) `b3d43bfdc63941e1cbc1208bcdde31f35c05df37` | `b26e66c07dc0005e0b93ef991a1c839c7f417e836d65425b1e00e5d5e34cc432` |

## Correctness checks outside timing

The same Bloodstream executable replayed a separate 305.6-second capture. It passed the structural audit of 142,505 consecutive relay frames and reproduced all 149,629 converted events. Signature checks covered 2,153 commits from 304 repositories with saved public keys, yielding 4,493 events. The full capture had no `#sync` events, so repair tests used synthetic sync envelopes and signed fixtures.

In a 1,000-reader [restart test](../server/resume.mjs), 4,407,304 deliveries matched the expected bytes. A damaged CAR stopped verified ingestion at frame 139. Restarting with the corrected frame reproduced the uninterrupted archive. With [repository isolation](../server/isolation.mjs) enabled in a separate test, the server withheld 53 frames across two affected repositories and delivered 4,440 healthy events to each reader. The [upstream Go client test](../comparison/README.md#jetstream-client-interoperability) covers compression, replay, filters and account changes.

The 305.6-second capture SHA-256 is `16685624408d69b41cfcc2be6bb559cd2e3742d69a8a706a9c6d8599631f4272`. Recording ended early. In a later ten-minute capture, [the structural audit stopped on a frame outside the timed sample](live/REPORT.md#full-capture-separate-offline-checks). See [verification limits](../server/usage.md#what-verification-covers) and [tests and fault injection](../server/README.md#test-coverage).
