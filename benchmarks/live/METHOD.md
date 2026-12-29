# Method: simultaneous live comparison

Three local servers subscribed to one sample of live traffic from Bluesky's [public relay](https://bsky.network). Each had 1,000 loopback WebSocket subscribers requesting the unfiltered v2 text feed. Each delivery is one event received by one subscriber. The public relay supplied the input; all 3,000 subscriber connections were local.

## Input

The ten-minute clock started when the relay opened, after all subscribers were ready. The collector recorded the binary `com.atproto.sync.subscribeRepos` messages. It admitted the first eligible new PLC repository with a commit at least one second after the previous admission. It retained further activity from admitted repositories. This produces an evolving sample biased toward active repositories. The input rate can rise as the sample grows.

The collector fetched current identity documents from `plc.directory`, making one request at a time, at least 350 ms apart, with a cap of 1,250 requests. It refreshed documents on demand after 295 seconds or an identity or account change. It validated the declared HTTPS PDS endpoint and replaced it with an inert loopback address. The local directory served the same keys to each server. This limits directory traffic and excludes public repository downloads, independent wide-area lookups and PLC history validation.

Admission paused during directory backoff or when more than 12 selected frames were queued. A failed lookup excluded the affected repository from further dispatch. Input still awaiting preparation at cutoff is counted separately. The `offered_events` denominator includes only frames dispatched to the servers; an empty commit adds zero events, a control adds one, and a multi-operation commit adds one per operation.

Before dispatch the collector decoded each selected message and waited for any required identity document, keeping relay order. Dispatch used identical signed bytes, rotating which of the three servers received the first send on each frame. Native relay sequence numbers were preserved. Go logs warnings for the resulting gaps; comparison with the source sequence distinguishes deliberate skips from relay interruption. Warning costs are included in CPU time.

## What was measured

- **Throughput:** validated deliveries before the cutoff divided by 600 seconds. The drain allowed up to 15 seconds for outstanding messages. Deliveries during the drain count toward completeness separately. The offered load limits throughput; these rates do not measure maximum capacity.
- **Latency:** from a common timestamp immediately before dispatch to each subscriber's message callback. This includes local key lookups, server work, socket delivery and client scheduling. The second clock starts in the collector's public WebSocket callback, including any shared preparation and queueing. Neither measures time from post creation. Percentiles use nearest ranks over matched deliveries, including any drain, rounded up to 0.01 ms bins. Per-minute p99 in the CSV uses the **last of 1,000 readers per event** grouped by dispatch minute, a different statistic.
- **Resources:** Linux process CPU ticks at 100 Hz from the opening through cutoff. A single logical CPU fully occupied for 600 seconds uses 600 CPU seconds. Peak RSS uses `/proc` samples approximately every 250 ms, counting both Bloodstream processes. Sampling may miss short spikes and count shared pages twice. Kernel socket buffers, the collector, client workers, startup and shutdown are outside the server figures.
- **Correctness:** each client tracks its own message position. For each position within a server the worker compares all 1,000 messages byte for byte. The collector parses the common message, checks its increasing cursor, and matches it against an independent CAR and AT Protocol decoder. A second pass reconstructs the sample from the full capture and checks payloads, subscriber counts, byte totals, order, timing, and Bloodstream's checksummed archive. The main latency clock does not include this later audit.

Servers assign their own cursors and may order different repositories differently. Comparison allows these differences and normalizes locally assigned display times after checking their format. Bloodstream uses relay time, Go includes its local `witnessedAt`, and Zig omits that field. Record contents, operations, CIDs, revisions and repository identities must match. A structural audit and untimed conversion of the complete relay capture are separate checks; the signature-verifying live comparison covers the sampled input only.

## Configuration

Ubuntu Linux, AMD Ryzen 7 6800H. Each server had two distinct physical cores with both hardware threads enabled. The collector and one Node 24.19.0 subscriber worker per server shared the remaining two physical cores. Pinning limits overlap but cannot eliminate shared system load. These are single-window measurements.

| Server | Logical CPUs | Configuration |
| --- | --- | --- |
| Experimental Bloodstream, Blood 0.0.26 | 4–7 | `--verify --lookup-workers 8`, ordinary `BLDSTRM2` archive, reconnect off |
| [Go Jetstream v0.4.9](https://github.com/bluesky-social/jetstream/tree/v0.4.9) | 8–11 | `GOMAXPROCS=4`, failed-repository retries off |
| [Zig Stream](https://tangled.org/zat.dev/stream), `b3d43bfdc63941e1cbc1208bcdde31f35c05df37` | 12–15 | Local upstream and directory, failed-repository retries off |

Each used its own verification, scheduling and storage policies with a fresh data directory. Backfill listings were empty. At shutdown the harness closed Bloodstream's local upstream and sent SIGTERM to Go and Zig. In this mode Bloodstream returns 1 on upstream closure; the harness records the time, diagnostics, client counters and archive independently. Zig can log a compactor timer exit during shutdown. Full executable hashes and metrics accompany the report. The raw capture, identity documents, server archives and logs remain private.
