# Bloodstream benchmarks

There are two useful questions here. How much of the machine does a server use while it keeps up with live traffic? How fast can it catch up when events are already waiting?

## Experimental build

- [Ten minutes of live traffic](live/REPORT.md). All three servers ran at once. Each had two physical cores, the same sample of signed commits and 1,000 local subscribers. The [method](live/METHOD.md) explains how sampling affects the results. The [full capture check](live/REPORT.md#full-capture-separate-offline-checks) covers the frames Bloodstream rejected outside the sample.
- [Burst and paced replays](EXPERIMENTAL.md). One server at a time, four cores, two short bursts and a longer paced sample. The tables include all 153 trials, with links to the individual runs. A delivery is one event received by one subscriber.

For the first burst, 256 events went to 1,000 subscribers each. Median time to finish those 256,000 deliveries over 12 runs: **0.32 s** for Bloodstream, **0.79 s** for Go Jetstream and **1.51 s** for Zig Stream. Go had shorter pauses between messages in most of the 1,000-subscriber runs. At 64 subscribers the first burst was close: 131,994/s for Bloodstream and 130,564.5/s for Go.

In the [paced replay](EXPERIMENTAL.md#paced-replay), the sender set the pace at 100 commits/s. Throughput was 208,627/s for Bloodstream, 205,581/s for Go and 191,182/s for Zig.

To check the tables from the included results, run `node server/check-reports.mjs` from the project root with Node 24. The check works offline. Raw posts, identity documents and server logs stay private.

## Earlier build: ffbe30e

The [published build](https://github.com/AceyAdapter/bloodstream/tree/ffbe30e8dbd85df694d990a556370c03b6a0ec6b) checked each listed record. The experimental verifier also [reconstructs the previous tree](../server/README.md#diff-validation). Keep the figures below separate from the current build.

**761k deliveries/s, 2.48× Go Jetstream and 4.68× Zig Stream** on the first burst of 256 consecutive signed commits. Each server started cold and fetched the same 252 identity documents with 10 ms added to each response. Bloodstream allowed 64 concurrent lookups and reached 63. Go and Zig reached 32. Each cell is the median of 12 runs at 1,000 subscribers.

| Metric | Bloodstream (Blood) | [Jetstream v0.4.9 (Go)](https://github.com/bluesky-social/jetstream/tree/v0.4.9) | [Stream (Zig)](https://tangled.org/zat.dev/stream) |
| --- | ---: | ---: | ---: |
| Burst deliveries/s | **761,243.5** | 307,363 | 162,559.5 |
| Burst CPU seconds | **0.130** | 3.065 | 3.930 |
| Burst peak RSS | **18.7 MiB** | 128.1 MiB | 863.5 MiB |
| Burst p99 latency | **327.1 ms** | 824.0 ms | 1554.1 ms |
| Paced p99 latency | **44.6 ms** | 145.3 ms | 848.9 ms |
| Holdout burst deliveries/s | **800,152.5** | 320,905 | 164,269.5 |

In the [12-rotation repeat](REPLICATION.md), Bloodstream led on all four medians in all 20 conditions. All 77,435,136 expected deliveries passed validation.

Bloodstream led on all four metrics together in 226 of 240 rotations, including 84 of 84 at 1,000 subscribers.

In the [original three-rotation run](RESULTS.md), Bloodstream led 18 of 20 conditions on median throughput, 20 on CPU time, 20 on peak RSS and 19 on p99 latency. All 19,358,784 expected deliveries passed validation. Go led on throughput and p99 at [128 readers](traffic-primary-128-10.json) and throughput in the [paced 64-reader test](traffic-primary-64-10-paced.json).

With [32 concurrent lookups for all three servers](TRAFFIC.md#equal-lookup-concurrency), the 1,000-subscriber burst medians were **786,564/s** for Bloodstream, **309,863.5/s** for Go and **164,677/s** for Zig. Bloodstream and Go split the 12 rotations evenly at 64 subscribers. Go reached the first reader sooner in the [original repeat](REPLICATION.md#time-to-first-delivery-and-gaps-between-deliveries).

## Other measurements

- [Captured traffic, limits, failures and repeat runs](TRAFFIC.md)
- [Synthetic signed commits and up to 4,096 subscribers](../SERVERS.md)
- [Conversion and related projects](CONVERSION.md)
- [Raw firehose filtering](FILTER.md)
