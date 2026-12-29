# Ten minutes on the Bluesky relay

Bloodstream used **65% less CPU time** and **92% less peak resident memory** than Go Jetstream on the live sample. Go had a 0.28 ms lower median latency. Bloodstream had the lowest p99. All three kept up with the offered traffic.

December 29, 2026, 18:05:04–18:15:04 UTC. Three servers ran simultaneously with **1,000 local subscribers each**, two physical cores each, and the same signed commits from 597 repositories. The sample covered **2.43% of relay events**. Bloodstream's separate structural audit of the complete capture stopped on a frame outside the sample.

| Server | Deliveries/s by cutoff | CPU seconds | Peak RSS (MiB) | p50 (ms) | p95 (ms) | p99 (ms) | p99 including preparation (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Bloodstream | 11,896.7 | 70.30 | 20.586 | 16.84 | 130.17 | 443.66 | 483.29 |
| Go Jetstream | 11,896.7 | 201.28 | 267.863 | 16.56 | 182.70 | 759.36 | 787.88 |
| Zig Stream | 11,891.7 | 219.76 | 953.625 | 362.81 | 903.81 | 1858.99 | 1889.02 |

Latency starts just before local dispatch. The last column starts when the shared collector receives the relay frame, including any directory lookup and queueing. Peak RSS is sampled. CPU includes the fanout child for Bloodstream. The input rate limits the throughput in this run.

The slowest deliveries clustered around two commits with 200 and 179 operations in minute nine. For all three servers, every event that reached the overall p99 latency threshold was dispatched between 490.90 and 492.62 seconds into the test. Using a different measure, time until **all 1,000 readers** received each event, Go had a lower p99 than Bloodstream in 6 of the 10 individual minutes.

## Delivery and ordering

All **21,417,000** expected deliveries passed. There were no invalid payloads, duplicate events, subscriber disconnects or outstanding deliveries after the drain.

| Server | Validated | Received before cutoff | During drain | Last receipt after cutoff (ms) | First to reach all 1,000 readers (events) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Bloodstream | 7,139,000 | 7,138,000 | 1,000 | 16.97 | 3,652 |
| Go Jetstream | 7,139,000 | 7,138,000 | 1,000 | 23.91 | 3,485 |
| Zig Stream | 7,139,000 | 7,135,000 | 4,000 | 451.87 | 0 |

Each subscriber received 7,139 events. All local sequence numbers were consecutive. There were no order reversals within a repository. In the final column, the first server whose last subscriber received a given event gets one count. Ties at 0.001 ms precision: 2.

## Coverage and checks

- One uninterrupted [Bluesky relay](https://bsky.network) connection supplied 279,627 consecutive frames, containing 277,911 commits and 1,716 controls. The sample included 6,298 commits and no controls. Its 7,139 events comprised 5,997 creates, 611 updates and 531 deletes.
- To bound public directory traffic the collector admitted at most one new PLC repository per second and followed subsequent activity. Directory requests: 711; errors: 0. Selected frames excluded before dispatch: 0; still waiting at cutoff: 0.
- All 6,093 Go gap warnings match deliberate sampling boundaries. The warning overhead is included. Verified sample events matched the independent decoder after accounting for each server's cursor and timestamp conventions. Bloodstream's archive also matched all 7,139 rows.
- All processes stopped after delivery. The harness closed Bloodstream's upstream with reconnect disabled, producing the expected exit code 1. Go and Zig exited with code 0. Zig logged a compactor shutdown warning.

## Full capture: separate offline checks

**The complete capture failed Bloodstream's structural audit** at frame 15,569. A follow-up grouped frames by repository, preserving the order within each one. The checks passed for 279,556 frames across 61,095 repositories. Ten other repositories accounted for 71 frames. Testing each of those frames separately reproduced 13 rejections: nine updates with unchanged record CIDs, two sync messages without a matching prior revision in this window, and two tree-height mismatches. None of those repositories entered the timed comparison. These rejections limit what we can claim about continuous verified ingestion of the full feed.

Untimed offline conversion with Bloodstream and Go matched the independent decoder on all 293,352 events. The first reference pass stopped on an integer beyond JavaScript's safe range; the repeat preserved the exact integer in both JSON outputs. Conversion and structural checks do not authenticate the complete capture. The signature-verifying three-way comparison covered only the live sample.

[Method and versions](METHOD.md) · [Aggregate data](aggregate.json) · [Minute breakdown](minutes.csv) · [Paired timing](pairs.json) · [Offline conversion](conversion.json) · [Structural checks](structure.json)
