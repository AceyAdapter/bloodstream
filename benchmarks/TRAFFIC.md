# Real Bluesky traffic and stress tests

## Replaying two live capture windows

[720-trial repeat](REPLICATION.md) · [Original 180 trials](RESULTS.md) · [Benchmark runner](../server/real-suite.mjs)

The primary comparison uses **two distinct samples of 256 consecutive signed commits**. The first came from the beginning of the 5,000-frame capture below. The holdout was a new connection to the same public relay over ten minutes later. Neither sample was edited. Every trial starts with an empty archive and no cached keys. Cache restart measurements are separate.

The [12-rotation repeat](REPLICATION.md) used the same three executables, subscriber layout and signed frames as the [original three-rotation run](RESULTS.md). Bloodstream's SHA-256 was `4f487cae6f384131fa584208560f80b699000f6da82e30619f9cdf4036ab587e`. The [offline checks](../server/check-reports.mjs) compare all settings, hashes, lookup counts and delivered byte counts between the two runs. The two suites are reported separately.

| Bloodstream leads by condition | Trials | Checked deliveries | Throughput | CPU time | Peak RSS | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [Three rotations](RESULTS.md) | 180 | 19,358,784 | 18/20 | 20/20 | 20/20 | 19/20 |
| [12 rotations](replication.json) | 720 | 77,435,136 | 20/20 | 20/20 | 20/20 | 20/20 |

In the original run, Go led throughput in the [paced 64-reader test](traffic-primary-64-10-paced.json) by 39 deliveries/s and in the [128-reader burst](traffic-primary-128-10.json) by 3,564 deliveries/s. It also led p99 at 128 readers by 3.6 ms. The 12-rotation repeat covered **all 20 conditions**, including these two. Bloodstream led throughput in 11 of 12 rotations in each. The paced throughput medians were within 0.5% of each other.

In the repeat, Bloodstream led on all four metrics in [226 of 240 rotations](REPLICATION.md#variation-between-rotations). At 1,000 readers it led all 84 rotations across seven conditions. On the primary burst with 10 ms added per lookup, Bloodstream ranged from 621,644 to 806,701 deliveries/s, Go from 219,917 to 323,288, and Zig from 138,044 to 230,404. The median for Bloodstream was **761,243.5/s**, 8.11× the [earlier serial build](#earlier-verified-server-replay). The two builds ran at different times.

The smallest differences varied most. Without added delay at 64 readers, Bloodstream led just eight of 12 rotations on each window. The original primary trial took 223.7 ms just to reach one subscriber. The median time to reach one subscriber in the [separate follow-up](sweep-final-repeat-primary.json) was 6.8 ms. We kept the slow trial.

| Window (UTC, Dec 29 2026) | First sequence | Last sequence | Identities | Collections | Creates | Updates | Deletes | Events |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Primary, 05:27:44–45 | 36962534443 | 36962534698 | 252 | 7 | 242 | 4 | 10 | 256 |
| Holdout, 05:38:04–05 | 36962717553 | 36962717808 | 249 | 12 | 251 | 2 | 7 | 260 |

The [runner](../server/real-suite.mjs) defines 20 conditions before timing: two windows at 64 and 1,000 subscribers with 0 or 10 ms added to each PLC response, six other subscriber counts on the primary window at 10 ms, plus 50 ms delays, filtered delivery and pacing at 300 commits/s at both 64 and 1,000 subscribers. Filters select all commits so the servers deliver the same number of messages. Each rotation tests all three servers in turn. Order cycles through ABC, BCA and CAB. The [report generator](../server/real-report.mjs) checks for missing trials, balanced rotations, consistent binary hashes, disjoint sequences, payload sizes and delivery counts. Each metric uses its own median (the average of the two middle observations for 12 samples). A lead requires a strictly better value, even when the difference is within run-to-run noise.

The [subscriber harness](../server/load-client.mjs) checks each operation against the input DID, revision, action, collection, key and CID, rejects duplicates and checks that subscriber sequences increase. All operations of a multi-operation commit are timed from the same relay send. This permits reordering across repositories. Public signing keys are fetched once per identity outside timing and served to all three implementations locally. Each response delay is artificial. The harness records the maximum number of concurrent PLC requests observed at that server. This excludes remote DNS and TLS work, PLC rate limiting, backfill and repair. The same [server CPU sets, storage and timing rules](../SERVERS.md#method-and-limitations) apply as in the simulated benchmark.

The latest runner also measures how long readers wait to see their first event and the longest pause between consecutive deliveries. It reconstructs receipt order for each socket after the timed section, using the relay send time plus the measured latency of each operation. This accounts for reordering and for multiple events with one send timestamp. The largest gap includes scheduling and JSON processing in the load generator. It excludes startup. A run with only one event per reader records a missing gap as `null`. Earlier runs lack these measurements.

The [repeat](REPLICATION.md#time-to-first-delivery-and-gaps-between-deliveries) gave Bloodstream the lowest median time to first delivery in 11 of 20 conditions, the lowest time to reach every reader in 20, and the shortest worst gap in 14. The [original counts](RESULTS.md#time-to-first-delivery-and-gaps-between-deliveries) were 10, 19 and 13. In the repeated primary 1,000-reader burst at 10 ms, the median worst gap was 259.8 ms for Bloodstream versus Go's 215.4 ms. At 300 commits/s these gaps fell to 23.6 and 144.4 ms. The input rate matters even with the same commits.

Bloodstream used Blood 0.0.26 with Clang 18, `--opt 3`, `--verify`, `--archive` and **`--lookup-workers 64`**. This is higher than its default of 32 for local fixtures and 8 for the public relay. Go and Zig used their standard ingest settings, reaching 32 simultaneous lookups in delayed trials. Each report includes binary hashes and observed peak request counts. All servers were pinned to the same four cores. The 512 frames cover two short intervals and use only `did:plc` commits. Long-running live ingestion, multi-host networking, other DID methods and recovery after outages require separate tests. Verification and recovery coverage differ between implementations.

### Reproducing the comparison

From the project root, follow the [build instructions](../SERVERS.md#reproduce) for all three executables and dependencies. Store captures and DID documents in private directories. The two relay cursors expire. If necessary, omit the cursor to record two new, nonoverlapping 256-frame windows. A fresh window containing non-commit events, empty operations or unsupported identities will stop this comparison. Never drop individual incompatible messages to obtain a favorable timing.

```sh
umask 077
work=$(mktemp -d)
mkdir "$work/primary" "$work/holdout"
target/relay 256 36962534442 > "$work/primary/live.frames"
target/relay 256 36962717552 > "$work/holdout/live.frames"
for dir in "$work/primary" "$work/holdout"; do
  node server/capture-keys.mjs "$dir"
  node oracle.mjs "$dir/captured.frames"
done
LOOKUP_WORKERS=64 taskset -c 0-7 node server/real-suite.mjs "$work/primary" "$work/holdout" "$work/results"
node server/real-report.mjs "$work/results"
node server/summary.mjs "$work/results"/traffic-*.json

# Separate repeat with the same fixtures, binary hashes and client layout.
LOOKUP_WORKERS=64 taskset -c 0-7 node server/real-suite.mjs "$work/primary" "$work/holdout" "$work/repeat" 12
node server/real-report.mjs "$work/repeat" --archive > "$work/replication.json"
node server/real-report.mjs "$work/replication.json"
```

Use `node server/check-reports.mjs` to verify the checked-in reports offline. To regenerate the two tables, run `node server/real-report.mjs benchmarks` and `node server/real-report.mjs benchmarks/replication.json`. Append `--headline` for the README figures. Only aggregate timings, counts and hashes are stored in the reports. Replaying new captures will produce different numbers.

## What changed during optimization

The [serial build](#earlier-verified-server-replay) fetched one document at a time. On the primary capture, 252 identities at 10 ms each put a 2.52-second floor on a burst. Increasing the lookup window lets independent requests overlap. The reader coalesces requests for the same DID, stops reading ahead at control events, and verifies and publishes frames in relay order.

In the [first concurrent run](parallel-first.json), Bloodstream led throughput and p99 in 16 of 20 conditions. Go won both 64-reader bursts without added delay and the primary 64- and 128-reader bursts at 10 ms. At 1,000 readers and 10 ms, Bloodstream delivered 755,055/s versus 305,056/s for Go and 165,995/s for Zig. The corresponding Bloodstream binary SHA-256 was `802329d4e63f8873cf9cf3683358889c6c6d63a8552057d1f893b4deadfba9b2`.

That version waited for a batch of later directory responses before publishing earlier verified frames. The next version starts the batch in the background. A [regression test](../server/verification.mjs) holds back the seventh response until a subscriber receives the first verified frame. Other tests deliberately return a wrong key, check that no later frame is archived or cached, and exercise out-of-order responses.

The [second full suite](parallel-second.json) used executable `5fc249e3706c4191590c6707aae2638c4630b7c32f7da121814d21a4ee8feea0`. Throughput on the primary 64-reader burst at 10 ms rose from 126,467 to 155,134/s. At 1,000 readers it fell from 755,055 to 736,859/s on the primary sample and rose from 761,197 to 774,473/s on the holdout. The suites ran separately, so these changes include host and client variation. We reused both windows during development; the second window is no longer an unseen sample.

```sh
node server/real-report.mjs benchmarks/parallel-first.json
node server/real-report.mjs benchmarks/parallel-second.json
node server/check-reports.mjs
ORDER_CHECK=1 node server/verification.mjs
BLOOD_THREADS=1 ORDER_CHECK=1 node server/verification.mjs
```

### Repeatability at 64 readers

The second suite put Bloodstream ahead in 19 of 20 throughput and p99 comparisons. We repeated **both** 64-reader zero-delay bursts for 12 rotations each. Go led both on throughput and p99. After updating the reader to prioritize the earliest available result, we repeated the same tests on the latest build. Bloodstream had the fastest median and beat Go on throughput in 9 of 12 rotations on each window. The primary medians were just 2.1% apart. Each set of 72 extra trials validated 1,188,864 deliveries. They remain separate from the main suite.

| Window | Deliveries/s: Bloodstream | Go | Zig | p99 ms: Bloodstream | Go | Zig |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [Second build, primary](sweep-primary-confirm.json) | 175,056.5 | 180,493.5 | 29,534 | 90.9 | 87.5 | 551.6 |
| [Second build, holdout](sweep-holdout-confirm.json) | 177,721 | 183,774 | 29,940 | 91.5 | 87.8 | 552.4 |
| [Latest, primary](sweep-final-repeat-primary.json) | 185,227.5 | 181,487.5 | 29,447.5 | 85.6 | 86.7 | 553.0 |
| [Latest, holdout](sweep-final-repeat-holdout.json) | 208,061.5 | 189,675 | 30,032.5 | 78.4 | 84.8 | 550.7 |

```sh
for dir in "$work/primary" "$work/holdout"; do
  CAPTURED=1 LOOKUP_WORKERS=64 PLC_DELAY_MS=0 taskset -c 0-7 node server/load.mjs "$dir" bloodstream,jetstream,stream 64 256 12
done
```

### Rechecking the two narrow losses

Go led throughput in two tests in the latest three-rotation suite. In separate 12-rotation repeats, Bloodstream beat Go in 10 of 12 rotations at 128 readers and 11 of 12 in the paced test. Both paced medians were within 1% of each other. At 300 commits/s the sender sets most of the elapsed time; median time from the last send until all readers finished was 15.6 ms for Bloodstream and 21.7 ms for Go.

| Primary, +10 ms PLC | Deliveries/s: Bloodstream | Go | Zig | p99 ms: Bloodstream | Go | Zig |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [128, burst](sweep-final-repeat-128.json) | 199,667.5 | 185,121.5 | 51,403.5 | 160.8 | 173.8 | 633.2 |
| [64, paced](sweep-final-repeat-64-paced.json) | 18,929 | 18,818 | 12,112.5 | 19.0 | 25.1 | 511.4 |
| [128, balanced clients](sweep-final-balanced-128.json) | 271,662.5 | 185,563 | 50,687 | 117.4 | 171.6 | 642.7 |

The last row changes one setting for all three servers. Normally each Node worker handles up to 125 sockets, so two workers get **125 and 3** sockets at 128 readers. Splitting them **64 and 64** reduced Bloodstream's median longest gap from 96.8 to 26.0 ms. Go's fell from 44.5 to 38.1 ms. The load generator affects these end-to-end results. Both full suites use the original split throughout. At 1,000 readers all eight workers already have equal loads.

```sh
for spec in '128 0 125' '64 300 125' '128 0 64'; do
  set -- $spec
  CAPTURED=1 LOOKUP_WORKERS=64 PLC_DELAY_MS=10 COMMITS_PER_SECOND="$2" CLIENTS_PER_WORKER="$3" \
    taskset -c 0-7 node server/load.mjs "$work/primary" bloodstream,jetstream,stream "$1" 256 12
done
```

### Idle wakeups and repeated work

The delivery loop used to wake every 250 ms to recheck all clients. It now waits for I/O or the earliest handshake, write or shutdown deadline. Replay and cleanup can still request an immediate turn. In [three alternating pairs](idle.json), with **1,000 idle sockets for three seconds**, median voluntary context switches on the fanout thread fell from **12 to 1**. A [repeat on the latest build](final-idle.json) gave the same medians. This is a proxy for returns to `poll`. The process used one CPU tick before and zero after at 100 ticks/s, too coarse to quantify a CPU saving. All 12,000 post-idle deliveries passed across the two tests. The [integration tests](../server/test.mjs) separately exercise timeout, ping, input, close, replay, socket reuse and stalled readers.

The same intermediate build (`b439fbe95404b1abf19c4c171e00cbcbce3b476ce3eb859724d8c65e93524212`) replaced repeated front removals with a bounded deque for pending frames, drained bulk results in order, reused CBOR and tree-path buffers, and combined three archive writes per event into one `write_all`. It retained strict decoding and sync before delivery. Both builds produced an identical 4,005,193-byte archive from the 5,055 captured events. The [archive test](../server/test.mjs) independently reconstructs the format.

| Paired bursts | Pairs | Before, deliveries/s | After | Before p99, ms | After |
| --- | ---: | ---: | ---: | ---: | ---: |
| [64 primary, 0 ms](sweep-queues-primary.json) | 10 | 178,155.5 | 182,442.5 | 88.9 | 87.9 |
| [64 holdout, 0 ms](sweep-queues-holdout.json) | 10 | 170,552.5 | 171,312.5 | 94.6 | 95.3 |
| [64 primary, 10 ms](sweep-queues-delay.json) | 6 | 148,638 | 147,412 | 108.1 | 109.3 |
| [1,000 primary, 10 ms](sweep-queues-scale.json) | 6 | 817,936 | 808,669 | 305.7 | 306.9 |

Active throughput moved in both directions. The clear effect was fewer idle wakeups. The final reader also stops reading ahead as soon as the first asynchronous result is ready, even if it has queued a later batch.

We checked the actual system calls with `strace -c` on the 256-event primary sample, with no subscribers. The second build made **771 `write` calls** including startup and logging. The latest build made **259**, a reduction of two calls per event. Both issued five `fsync` calls in this run and produced byte-identical archives. The sync count depends on how the pipe splits input into batches. Traced calls are excluded from the timed comparisons.

```sh
# Before = second suite; after = intermediate build. Both used 64 lookup slots.
BLOODSTREAM_BASELINE="$before" BLOODSTREAM_BIN="$after" taskset -c 0-7 node server/idle.mjs 1000
CAPTURED=1 PLC_DELAY_MS=10 BLOODSTREAM_BASELINE="$before" BLOODSTREAM_BIN="$after" \
  BASELINE_LOOKUP_WORKERS=64 LOOKUP_WORKERS=64 taskset -c 0-7 \
  node server/load.mjs "$work/primary" bloodstream-baseline,bloodstream 1000 256 6

# Use fresh archive paths for each pair.
target/bloodstream events < "$work/primary/captured.frames" > "$work/events.ndjson"
for version in before latest; do
  bin=target/bloodstream
  if [ "$version" = before ]; then bin=$before; fi
  strace -c -e trace=write,fsync,fdatasync "$bin" fanout --port 0 --v2 \
    --archive "$work/$version.bstream" < "$work/events.ndjson"
done
cmp "$work/before.bstream" "$work/latest.bstream"
```

## Equal lookup concurrency

With `--lookup-workers 32`, **all three servers reached 32 concurrent requests in all 144 trials**. We repeated the 10 ms cold bursts at 64 and 1,000 readers on both windows, 12 rotations each. These runs used the same binaries and client layout as the full repeat and checked **19,764,864 deliveries**. They are separate from the 20-condition results.

| Sample and readers | Deliveries/s: Bloodstream | Go | Zig | p99 ms: Bloodstream | Go | Zig |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [Primary, 64](sweep-matched-primary-64-10.json) | 129,422.5 | 127,249.5 | 26,718 | 124.7 | 126.3 | 610.1 |
| [Primary, 1,000](sweep-matched-primary-1000-10.json) | 786,564 | 309,863.5 | 164,677 | 316.8 | 817.4 | 1535.0 |
| [Holdout, 64](sweep-matched-holdout-64-10.json) | 130,912 | 129,063 | 27,088 | 125.3 | 127.0 | 610.9 |
| [Holdout, 1,000](sweep-matched-holdout-1000-10.json) | 785,921 | 317,742.5 | 167,299 | 322.6 | 808.5 | 1534.2 |

Bloodstream led all four metrics in **24 of 24 rotations at 1,000 readers**. On the primary window the respective CPU medians were 0.150, 2.985 and 3.915 seconds; sampled peak RSS was 18.6, 129.0 and 863.5 MiB. The two sets of bursts were timed separately. The throughput difference between 32 and 64 slots at 1,000 readers falls within the range of individual trials.

At 64 readers Bloodstream led median throughput by 1.7% on the primary and 1.4% on the holdout. It led only **6 of 12** primary rotations and **8 of 12** holdout rotations. This is a close result. Go led the shorter primary comparison below.

```sh
taskset -c 0-7 node server/real-suite.mjs "$work/primary" "$work/holdout" "$work/matched" 12 --matched
node server/summary.mjs "$work/matched"/sweep-matched-*.json
```

### Three-rotation comparisons

With the same build, all three servers reached 32 concurrent requests in the first two rows. Go led at 64 readers. Bloodstream led at 1,000, including when limited to eight requests in the last row. The reports use three rotated trials per server, with the same primary sample, empty caches and 10 ms added per lookup.

| Readers and Bloodstream limit | Deliveries/s: Bloodstream | Go | Zig | p99 ms: Bloodstream | Go | Zig |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [64, limit 32](sweep-final-match-64.json) | 124,804 | 126,631 | 26,614 | 129.2 | 126.2 | 611.5 |
| [1,000, limit 32](sweep-final-match-1000.json) | 777,814 | 299,362 | 164,837 | 322.0 | 846.5 | 1531.6 |
| [1,000, limit 8](sweep-final-public-1000.json) | 605,767 | 309,415 | 162,406 | 416.6 | 818.3 | 1557.5 |

At 1,000 readers, Bloodstream's median longest gap was 262.0 ms at 32 slots and 31.7 ms at eight. With fewer parallel requests, the verified input arrived more gradually. That run took longer to complete. Both competitors retained their usual limits.

### Earlier lookup comparisons

The first concurrent build was also tested with its **default loopback limit of 32**. All three servers reached 32 concurrent requests. These are three rotated bursts per implementation on the primary capture, with 10 ms per lookup. Go led at 64 subscribers and Bloodstream led at 1,000. Some development work overlapped the 1,000-reader comparison, so use the differences as approximate.

| Subscribers | Deliveries/s: Bloodstream | Go | Zig | p99 ms: Bloodstream | Go | Zig |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| [64](sweep-matched-64.json) | 122,961 | 127,581 | 26,808 | 131.1 | 126.1 | 607.9 |
| [1,000](sweep-matched-1000.json) | 643,353 | 263,573 | 169,919 | 387.6 | 959.4 | 1487.3 |

The second concurrent build showed the same split. With only eight slots for Bloodstream, matching its public default, it still led the 1,000-reader replay. These are local runs with 10 ms added per lookup. The eight-slot test keeps both competitors at their usual 32.

| Readers and Bloodstream limit | Deliveries/s: Bloodstream | Go | Zig | p99 ms: Bloodstream | Go | Zig |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [64, limit 32](sweep-equal-64.json) | 126,590 | 131,598 | 26,379 | 127.3 | 122.1 | 617.3 |
| [1,000, limit 32](sweep-equal-1000.json) | 789,599 | 320,281 | 157,256 | 315.4 | 790.1 | 1605.9 |
| [1,000, limit 8](sweep-public-limit.json) | 602,255 | 317,134 | 166,081 | 417.9 | 797.4 | 1517.6 |

```sh
for n in 64 1000; do
  CAPTURED=1 PLC_DELAY_MS=10 LOOKUP_WORKERS=32 taskset -c 0-7 node server/load.mjs "$work/primary" bloodstream,jetstream,stream "$n" 256 3
done
CAPTURED=1 PLC_DELAY_MS=10 LOOKUP_WORKERS=8 taskset -c 0-7 node server/load.mjs "$work/primary" bloodstream,jetstream,stream 1000 256 3
```

## Cache and direct relay checks

In [three cold and warm process pairs](final-restart.json), the latest build verified the primary sample for one reader with a new archive each time. The cold runs made 252 lookups with 10 ms added to each response. The warm runs made zero. Median time from first send through last receipt was **148.1 ms cold and 26.6 ms warm**. The [first concurrent build](real-cache.json) measured **157.6 ms cold and 28.1 ms warm**. The [restart test](../server/restart.mjs) compares every event byte for byte and uses the default 32-request local limit.

Four [live checks](../server/live-check.mjs) compared every subscriber's ordered bytes with the synced archive. All used `--reconnect`; none experienced an outage. The [loopback disconnect tests](../server/reconnect.mjs) force an abrupt reset, a clean close and a second reset during recovery. They check the upstream cursor, continuity on the existing subscriber, the bytes persisted to disk and rejection of duplicate, skipped, expired or malformed continuations. A signed multi-operation case requires relay cursor 2 after three downstream events.

| Public relay, Dec 29 UTC | Verification | Subscribers | Frames | Events | Checked deliveries | Wall time |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| [Latest, 06:13:53](final-live-verified.json) | Public PLC, 8 lookup slots | 64 | 30 | 30 | 1,920 | 1.24 s |
| [Latest, 06:13:54](final-live-plain.json) | Off | 1,000 | 5,000 | 5,196 | 5,196,000 | 18.42 s |
| [First concurrent, 05:52:29](live-concurrent.json) | Public PLC, 8 lookup slots | 64 | 30 | 31 | 1,984 | 1.03 s |
| [First concurrent, 05:52:30](live-current.json) | Off | 1,000 | 5,000 | 5,065 | 5,065,000 | 18.37 s |

The public relay sets the pace. These checks include startup and use different windows. The verified sample is deliberately short to limit public PLC requests. Long-term verified ingestion remains untested.

```sh
taskset -c 0-7 node server/restart.mjs "$work/primary"
taskset -c 0-7 node server/live-check.mjs "$work" 64 30 verify
taskset -c 0-7 node server/live-check.mjs "$work" 1000 5000
node server/reconnect.mjs
```

## Shared filtered batches

To isolate the delivery change, two Clang 18 builds used the same serial identity resolver. In four alternating pairs with 1,000 subscribers, the [real replay](sweep-groups-real.json) delivered every commit to each `kinds=commit` subscription. Median peak RSS fell from **93.6 to 15.7 MiB**, CPU from 0.25 to 0.18 seconds, and p99 from 362 to 316 ms. Throughput rose from 694,325 to 785,841 deliveries/s. On [1,000 simulated posts](sweep-groups-sim.json) with both a kind and collection filter, peak RSS fell from 94.4 to 15.7 MiB. Each report records both executable hashes.

The [latest build](final-mixed.json) checked all 581,256 healthy deliveries and evicted four paused readers per trial at a median 105,661 deliveries/s. The [grouped build](real-mixed-grouped.json) and [first concurrent build](real-mixed-current.json) passed the same checks at 100,942 and 99,396 deliveries/s respectively. The earlier, separately timed test reached 105,150/s. This test includes independent Zstd checks after timing and uses the [reader groups described below](#mixed-websocket-readers).

## Earlier build

The remaining measurements predate concurrent lookups and shared filtered batches. The [simulator](../SERVERS.md) uses 64 accounts sending only post creates. The live sample had **3,310 distinct identities in 5,000 frames**.

## Direct live subscriptions

Two separate Bloodstream runs connected to `wss://bsky.network` with archive sync enabled. Subscribers used `cursor=1` to include any events received during connection setup. The [live check](../server/live-check.mjs) validated archive checksums and contiguous sequences, then compared each reader's count and ordered SHA-256 digest against the archive.

| Run | Subscribers | Relay frames | Events | Deliveries | Wall time |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Verification off](live-1000.json) | 1,000 | 5,000 | 5,091 | 5,091,000 | 16.87 s |
| [Verification on, public PLC](live-verified.json) | 64 | 30 | 31 | 1,984 | 5.67 s |

Every subscriber matched the archive. These short checks used different live windows and include startup and connection time. They measure whether clients receive what Bloodstream archived; they cannot detect messages missing upstream of that archive. The verified run was deliberately short to limit public directory requests. Its elapsed time is a warning about cold lookups. It does not demonstrate keeping up with the firehose.

## Captured relay traffic

`bsky.network`, 2026-12-29 05:27:44–05:28:01 UTC by relay timestamps. Sequences 36962534443–36962539442, 26,422,199 framed bytes. The 5,000 consecutive frames included 49 multi-operation commits and produced 5,055 events across 41 record collections: 4,777 creates, 88 updates, 173 deletes, eight identity events and nine account events. Likes accounted for 3,352 operations; only 489 were post operations.

### Standalone conversion

| Paired run | Bloodstream | Other converter | Speedup |
| --- | ---: | ---: | ---: |
| [Go Jetstream v2](real-go.json) | 16.30 ms | 78.93 ms | 4.84× |
| [Go Jetstream legacy](real-go.json) | 16.02 ms | 87.39 ms | 5.46× |
| [Zig Stream v2](real-zig.json) | 16.24 ms | 29.55 ms | 1.82× |

All 5,055 events in each format matched Go in order as parsed JSON with relay timestamps. Zig matched after accounting for omitted `witnessedAt` and 17 legacy control cursors. The [independent oracle](../oracle.mjs) also checked all events against the original CBOR and CAR records. Each time is the median of 28 passes on CPU 8, using the [conversion method](CONVERSION.md). This test excludes network, signature and tree verification, storage and delivery. Five frames referenced `did:web`. A separate development build replayed those five frames through the verifier using public HTTPS for both identities, producing all six expected events. Four commits populated the nullable signed `prev` link.

### Earlier verified server replay

We used the **first 256 consecutive commits** from that capture, through relay sequence 36962534698. This bounded the public PLC requests and gave all servers the same unmodified signed input: 242 creates, 10 deletes and 4 updates across seven collections. Each commit had one operation. The [fixture script](../server/capture-keys.mjs) fetched 252 distinct public PLC documents once, preserving their secp256k1 keys and replacing PDS endpoints with an unused local address. All three servers fetched all 252 documents from the local fixture in each run. No real PDS backfill was attempted.

Medians of three rotated bursts per server, in deliveries/s. The added delay applies to each PLC response independently. It models one source of latency and excludes Internet routing, DNS and TLS. We used the [same CPU assignments, verification and storage settings](../SERVERS.md#method-and-limitations) as the simulated runs. Every client's parsed messages had to match the input DID, revision, operation, collection, key and CID, without duplicates and with increasing sequence. Independent repositories can arrive in different orders.

| Subscribers | Added PLC delay | Bloodstream | Go Jetstream | Zig Stream |
| ---: | ---: | ---: | ---: | ---: |
| [64](sweep-real-64-0.json) | 0 ms | 205,054 | 186,124 | 29,418 |
| [1,000](sweep-real-1000-0.json) | 0 ms | 810,781 | 314,881 | 161,310 |
| [64](sweep-real-64-10.json) | 10 ms | 5,850 | 124,222 | 26,422 |
| [1,000](sweep-real-1000-10.json) | 10 ms | 93,878 | 318,246 | 164,829 |

All **4,902,912 deliveries** passed across the 36 runs. At 1,000 clients, adding 10 ms per lookup raised Bloodstream's p99 from 308 ms to 2,705 ms. Go and Zig recorded 796 ms and 1,526 ms respectively with the same added delay.

The 64-client result without added delay was variable: Bloodstream ranged from 93,228 to 208,801/s and lost the first rotation. At 1,000 clients without added delay, Bloodstream used 0.15 CPU seconds and 15.5 MiB peak RSS, versus 2.99 s and 129.0 MiB for Go and 4.04 s and 860.7 MiB for Zig. With 10 ms added, Bloodstream's serial lookups alone cost at least 2.52 seconds. At 64 clients, p99 rose from 78 ms to 2.78 seconds. The servers differ in repository verification, repair and storage semantics.

### Mixed WebSocket readers

The [mixed test](../server/mixed.mjs) feeds preconverted JSON through the archiving fanout process. It repeats the sample three times per trial to fill stalled readers' buffers. Four clients each get the full text feed, posts only, `app.bsky.graph.*` plus controls, and dictionary-compressed frames. Four more join at cursor 1 after the first copy starts arriving, while four deliberately stop reading.

All **581,256 expected deliveries** to healthy readers passed across [three trials](real-mixed.json). All four paused readers were evicted in every trial. Median throughput was **105,150 deliveries/s** including archive sync, replay connections and client processing. Text is checked byte for byte in order; the `zstd` CLI decompresses each compressed stream after timing for comparison with the complete ordered reference. This exercises the delivery process separately from upstream ingestion.

## Where the synthetic results change

Same signed 1,000-create burst and four server cores as the [main comparison](../SERVERS.md). Throughput in deliveries/s, independent medians of three rotations except six at 64. The harness starts one Node worker per 125 sockets, rounded up. The 512-subscriber runs spanned a harness update that added a PLC request counter.

| Subscribers | Bloodstream | Go Jetstream | Zig Stream |
| ---: | ---: | ---: | ---: |
| [1](sweep-1.json) | 15,550 | 16,489 | 19,410 |
| [8](sweep-8.json) | 120,850 | 109,245 | 121,731 |
| [16](sweep-16.json) | 231,117 | 173,810 | 186,986 |
| [64](verify-64.json) | 326,779 | 288,888 | 282,112 |
| [128](sweep-128.json) | 359,319 | 319,643 | 306,530 |
| [256](sweep-256.json) | 652,201 | 396,529 | 334,258 |
| [512](sweep-512.json) | 1,078,467 | 363,204 | 276,756 |
| [1,000](verify-compare-burst.json) | 1,275,760 | 352,243 | 244,720 |

**Filters:** With every subscriber requesting post commits, all events still match but each subscriber uses its own queue. At [1,000 clients](sweep-filter1000.json), throughput was 1,231,466/s and peak RSS was **94.5 MiB**, compared with 15.6 MiB unfiltered. At [64](sweep-filter64.json), throughput was 323,353/s and peak RSS was 16.8 MiB. These were separate batches of three trials.

**Cold identity lookups:** With 64 subscribers and 200 commits/s, the first 64 commits each need a new PLC document. A fixed delay on every lookup changed p99 from [6.2 ms](sweep-plc0.json) to [374 ms at +10 ms](sweep-plc10.json) and [2.94 s at +50 ms](sweep-plc50.json). All runs caught up by the end because the remaining 936 commits reused those keys. Average throughput alone hides that backlog.

## Reproduce

Use a private scratch directory. Public relay traffic can include deleted posts and personal data. Only aggregate measurements are included here. Follow the [server build instructions](../SERVERS.md#reproduce), including the Node clients and comparison tools. For the direct Zig converter, build `stream-replay` as in [the conversion guide](CONVERSION.md#stream-conversion-on-the-second-window).

```sh
umask 077
sample=$(mktemp -d)
target/relay 5000 36962534442 > "$sample/live.frames"
node oracle.mjs "$sample/live.frames"
node compare.mjs "$sample/live.frames" 8
node comparison/stream/compare.mjs "$sample/live.frames" "$sample/stream-replay" 8
node server/mixed.mjs "$sample/live.frames"
```

To test the verified prefix, use a fresh sample directory as above. The next command contacts `plc.directory` for each distinct PLC identity. The prefix must contain only `did:plc` commits with at least one operation each. The harness stops on incompatible input; keys can change after capture.

```sh
node server/capture-keys.mjs "$sample" 256
node oracle.mjs "$sample/captured.frames"
for n in 64 1000; do
  for lag in 0 10; do
    CAPTURED=1 PLC_DELAY_MS="$lag" taskset -c 0-7 node server/load.mjs "$sample" bloodstream,jetstream,stream "$n" 256 3
  done
done
```

For a new live window, the following commands contact the public relay directly. Only the second uses public PLC lookups:

```sh
taskset -c 0-7 node server/live-check.mjs "$sample" 1000 5000
taskset -c 0-7 node server/live-check.mjs "$sample" 64 30 verify
```

If the cursor has expired, omit it for a new sample. Check the input hash before comparing results. For the synthetic sweep, use the `$fixture` directory from the server guide:

```sh
for n in 1 8 16 128 256 512; do
  taskset -c 0-7 node server/load.mjs "$fixture" bloodstream,jetstream,stream "$n" 1000 3
done
for n in 64 1000; do
  MATCH_FILTER=1 taskset -c 0-7 node server/load.mjs "$fixture" bloodstream "$n" 1000 3
done
for lag in 0 10 50; do
  PLC_DELAY_MS="$lag" COMMITS_PER_SECOND=200 taskset -c 0-7 node server/load.mjs "$fixture" bloodstream 64 1000 3
done
```
