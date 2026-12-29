# Whole-commit filter

The `filter` command lets a feed indexer decide which **whole commits** to decode before it opens the CAR files in `blocks`. Its timings below measure much less work than the [JSON service](../README.md).

The [20,000-event post sample](feed-results.json) from `bsky.network` contained 107,265,500 framed bytes. The filter passed 2,052 frames (11,337,622 bytes, **89.4% less**), preserving 2,001 matching operations and 72 control messages. Both Blood implementations matched the ordered bytes selected by Bluesky's `@atproto/lex-cbor` 0.1.13.

| Local replay, Ryzen 7 6800H | Baseline median | Optimized median | Result |
| --- | ---: | ---: | --- |
| Node reader: direct vs Blood filter + Node | 144.43 ms | 56.88 ms | 2.54× faster |
| Blood routing in memory: general vs specialized | 6.20 ms | 2.60 ms | 2.38× faster |
| Blood routing through pipes: general vs specialized | 38.00 ms | 38.28 ms | No measurable win |

The Node reader decodes CBOR envelopes and counts matching operations and control messages. The filtered timing includes starting the Blood process, sending it the sample, collecting the selected bytes, then decoding those in Node. Eight alternating pairs, first two discarded. Neither reader does CAR parsing, database writes or network I/O. The specialization handled 94.6% of the input; the per-message speedup matters most for in-process integration. In a separate [earlier routing run](results.json) the in-memory gain was 2.29× and pipe times were again essentially equal. The two live collection windows overlap by nine seconds.

The feed benchmark ran with `taskset -c 8,10 node bench.mjs 20000` on Linux, Blood 0.0.26, Clang 20, `--opt 3`, Node 24.19.0. These results depend on collection frequency and message layout. They measure local backlog processing. During capture the public relay delivered about 342 messages/s; filtering cannot increase that rate.

### Try the filter

```sh
set -o pipefail
target/relay 5000 | target/sieve stats app.bsky.feed.post
```

`stats` prints one summary at EOF. `bytes` and `kept_bytes` include framing. `specialized` counts messages handled by the common-layout parser. `controls` counts non-commit messages. `last_seq` is the last nonzero **input** sequence seen. `ns` is populated only by the replay benchmark.

For a downstream reader, replace `stats` with `filter`:

```sh
target/relay 5000 | target/sieve filter app.bsky.feed.post | target/sieve stats app.bsky.feed.post
```

The input and filtered output use a four-byte unsigned big-endian length followed by one complete binary WebSocket message. The length excludes the prefix; the maximum message size is 4 MiB. The filter writes matching frames as they arrive. Input errors stop the process with a nonzero status; earlier frames may already have been delivered.

### Routing contract

- Match the exact collection followed by `/` and a nonempty record key. Include updates and deletes. If any operation matches, forward the original commit once, including unrelated operations. A downstream reader must still check individual paths.
- Always forward non-commit messages (including sync, identity, account, info and error), and legacy `tooBig` commits. A normal empty commit is skipped.
- The optimized reader recognizes a common single-create encoding, checks field boundaries and UTF-8, and jumps over the CAR by its declared length. Any different layout falls back to a reusable Blood `cbor.Doc`. `--full` forces this general decoder for every frame. Both leave CAR contents opaque.
- Use with a trusted relay as an early filter. This is a routing decision, **not** schema, signature, CID, repository or MST verification. A filtered stream omits repository history and cannot support full sync. It also cannot serve as an access-control boundary.
- This prototype has no reconnect, persistent cursor, or backfill. The sample client fails on timeout, early close or sustained output backlog. The filter reads the entire upstream stream. Bandwidth savings apply after the filter; deploy it alongside an existing ingestion process to avoid another public relay connection.

### Reproduce the filter-only comparison

From the project root, follow the [build instructions](../README.md#build-from-source), then run:

```sh
npm ci --ignore-scripts
npm test
node bench.mjs 20000 app.bsky.feed.post
```

Use Node 24. The tests and benchmark use Bluesky's `@atproto/lex-cbor` as an independent reference. The benchmark collects a fresh public sample in memory, compares both modes' ordered output byte for byte with the reference, and saves no records. The sample limit is 192 MiB. The Blood-only replay uses six pairs, alternating order. Each process makes twelve in-memory passes, discards the first four and reports the median over 48 timed passes per mode. Local pipe measurements include launching the child, transferring the input, filtering, and collecting the output. They exclude the public network.
