# Bloodstream

Turn the [AT Protocol firehose](https://docs.bsky.app/docs/advanced-guides/firehose) into filtered JSON WebSocket feeds. Bloodstream reads the relay once and serves local subscribers using the [Jetstream](https://bsky.network/docs/jetstream/) v2 or legacy protocol. Written in [Blood](https://github.com/anomalyco/blood) for Linux.

## Real Bluesky traffic at 1,000 subscribers

**761k deliveries/s, 2.48× Go Jetstream and 4.68× Zig Stream** in a local replay of 256 consecutive signed Bluesky commits. Each server started cold and fetched the same 252 identity documents, with 10 ms added to each response. Bloodstream allowed 64 concurrent lookups and reached 63 in this burst. Go and Zig reached 32. See the [comparison at 32](benchmarks/TRAFFIC.md#equal-lookup-concurrency).

One delivery is one event received by one subscriber. Each rotation ran all three servers once, changing the order each time. The table shows the median of 12 runs per server.

| Metric | Bloodstream (Blood) | [Jetstream v0.4.9 (Go)](https://github.com/bluesky-social/jetstream/tree/v0.4.9) | [Stream (Zig)](https://tangled.org/zat.dev/stream) |
| --- | ---: | ---: | ---: |
| Burst deliveries/s | **761,243.5** | 307,363 | 162,559.5 |
| Burst CPU seconds | **0.130** | 3.065 | 3.930 |
| Burst peak RSS | **18.7 MiB** | 128.1 MiB | 863.5 MiB |
| Burst p99 latency | **327.1 ms** | 824.0 ms | 1554.1 ms |
| Paced p99 latency | **44.6 ms** | 145.3 ms | 848.9 ms |
| Holdout burst deliveries/s | **800,152.5** | 320,905 | 164,269.5 |

In the [12-rotation repeat](benchmarks/REPLICATION.md), Bloodstream led on all four medians in all 20 conditions. All 77,435,136 expected deliveries passed validation.

Bloodstream led on all four metrics together in 226 of 240 rotations, including 84 of 84 at 1,000 subscribers.

In the [original three-rotation run](benchmarks/RESULTS.md), Bloodstream led 18 of 20 conditions on median throughput, 20 on CPU time, 20 on peak RSS and 19 on p99 latency. All 19,358,784 expected deliveries passed validation. Go won [throughput and p99 at 128 readers](benchmarks/traffic-primary-128-10.json) and had a 0.2% throughput edge in the [paced 64-reader test](benchmarks/traffic-primary-64-10-paced.json). Both suites used identical binaries, inputs and client layouts.

**Time to first event.** In the repeated 1,000-reader burst, Go reached one subscriber sooner (27.3 vs 30.8 ms). [Every subscriber had received an event](benchmarks/REPLICATION.md#time-to-first-delivery-and-gaps-between-deliveries) by 50.6 ms for Bloodstream, 135.7 ms for Go and 159.8 ms for Zig. The longest gap on any connection was 259.8 ms for Bloodstream, 215.4 ms for Go and 541.9 ms for Zig.

**Test conditions.** Unfiltered v2 JSON on four Ryzen 7 6800H cores. Bursts include queueing; the paced test sent 300 commits/s. The holdout was a second capture of 256 commits with 260 events. Bloodstream verified commits and synced its archive before delivery. CPU and sampled RSS include both server processes and exclude clients. RSS excludes kernel socket buffers.

**At equal lookup concurrency**, all three servers reached 32 simultaneous requests. In the [1,000-subscriber burst](benchmarks/sweep-matched-primary-1000-10.json), the medians were **786,564/s** for Bloodstream, **309,863.5/s** for Go and **164,677/s** for Zig. At [64 subscribers](benchmarks/sweep-matched-primary-64-10.json) Bloodstream and Go split the 12 rotations evenly on throughput. Go led the [shorter 64-reader run](benchmarks/sweep-final-match-64.json).

Bloodstream defaults to 8 lookups on the public relay. In a [separate local run at that limit](benchmarks/sweep-final-public-1000.json) it delivered 605,767/s. These short replays exclude remote DNS, TLS, rate limiting and backfill. Go and Zig support more complete repository verification and recovery.

In a [separate paired replay](benchmarks/TRAFFIC.md#shared-filtered-batches), sharing frames across 1,000 subscribers with the same filter cut median peak RSS from **93.6 to 15.7 MiB**.

[Real traffic and reproduction](benchmarks/TRAFFIC.md) · [Earlier synthetic tests and 4,096 subscribers](SERVERS.md) · [Other implementations](benchmarks/CONVERSION.md#competing-tools-and-boundaries) · [Limitations](#scope)

To check the tables from the raw trial reports with Node 24, run `node server/check-reports.mjs`. No relay connection or captured posts are needed.

## Build from source

Linux x86-64, Haswell or Zen or newer. Install Git, GNU Make, CMake 3.22+, Clang 16+, OpenSSL 3 development headers, curl and CA certificates. For example, on Ubuntu 24.04:

```sh
sudo apt install git make cmake clang libssl-dev curl ca-certificates
git clone https://github.com/AceyAdapter/bloodstream.git
cd bloodstream
make toolchain
make build dictionary
./bloodstream serve
```

`make toolchain` installs the checksum-pinned [Blood 0.0.26 release](https://github.com/anomalyco/blood/releases/tag/v0.0.26) under `.toolchain/`. The first build downloads pinned Blood libraries and builds [libsecp256k1 0.7.1](https://github.com/bitcoin-core/secp256k1/tree/v0.7.1) locally as a static library. `make dictionary` fetches Jetstream's v2 dictionary. The executable links libc and OpenSSL 3's `libcrypto` for P-256. WebSocket handling, TLS, JSON conversion, storage and Zstandard compression run in Blood.

## Subscribe

In another terminal, read post commits with Node 24 or any command-line WebSocket client:

```sh
node -e '
  const socket = new WebSocket("ws://127.0.0.1:6008/xrpc/network.bsky.jetstream.subscribeEvents?collections=app.bsky.feed.post&kinds=commit")
  socket.onmessage = ({data}) => console.log(JSON.parse(data).payload.record?.text)
'
```

One server serves one format. To run the legacy endpoint on a second port, use `./bloodstream serve --legacy --port 6009` and subscribe to `ws://127.0.0.1:6009/subscribe?wantedCollections=app.bsky.feed.post`.

### Archive, compression and verification

```sh
mkdir -m 700 keys
./bloodstream serve --archive history.bstream --compress --verify --key-cache keys --reconnect
```

| Option | Behavior |
| --- | --- |
| `--archive FILE` | Append checksummed v2 events and sync before delivery. `?cursor=123` replays from local sequence 123 inclusive. `cursor=0` starts at the beginning. Omit the cursor for live events. |
| `--compress` | Load `target/v2.zdict`. Use `--dictionary FILE` for another path. Clients opt into binary frames with `?zstdDictionary=ID`. |
| `--verify` | Check signed v3 commits, record membership or absence, and declared repository continuity. See [verification limits](#scope). |
| `--lookup-workers N` | With `--verify`, allow 1–64 outstanding identity lookups. Defaults to 8 on the public relay and 32 for loopback fixtures. |
| `--key-cache DIR` | With `--verify`, reuse public PLC documents across restarts. Supply an existing, owner-only `0700` directory. Entries expire five minutes after lookup, even after a restart. |
| `--reconnect` | Retry a disconnected upstream socket while preserving subscribers, the archive writer and in-memory verifier state. |
| `--limit N` | Allow 1–4,096 sockets, including incomplete handshakes. Raise the descriptor limit for high concurrency. |
| `--count N` | Stop after N upstream frames. |

Fetch the dictionary from `http://127.0.0.1:6008/xrpc/network.bsky.jetstream.getZstdDictionary` and read `X-Zstd-Dictionary-Id`. Text clients and compressed clients can subscribe simultaneously. Archive and compression options require v2. [Filters, replay and queue limits →](server/README.md)

## Scope

**Experimental, loopback only.** Use public data. Local processes can subscribe without authentication. Browser origins are rejected. Blood's [TLS implementation](https://github.com/anomalyco/blood/tree/v0.0.26/pkg/http) and [libsecp256k1 bindings](https://github.com/anomalyco/blood/tree/v0.0.26/pkg/secp256k1) are pre-alpha and unaudited. The server uses `/proc/self/exe` to run a second copy of itself for storage and delivery.

- **Replay:** Subscriber sequences are local. `--reconnect` resumes an established relay connection from the last upstream sequence, with up to six retries (250 ms to 8 s between attempts). The first resumed sequence must be the next one. Invalid frames and expired cursors stop the feed. The cursor lives in memory; restarting the process connects at the live tip and can leave gaps. There is no backfill, repair or retention policy. Keep archives private: they can contain deleted posts. `time`, `witnessedAt` and legacy `time_us` use relay time.
- **Verification:** Opt-in. Bloodstream trusts relay controls and current identity documents from `plc.directory` or `https://DOMAIN/.well-known/did.json` for domain-only `did:web`. Web domains must be lowercase ASCII; paths, ports, IP literals, private DNS answers and redirects are rejected. The verifier checks CAR roots, DID, revision, ECDSA signatures (secp256k1 or P-256) and Merkle search tree paths. After the first commit it checks `since`, `prevData`, increasing revisions and any signed `prev` link against the last observed head.
- **Keys:** Concurrent lookups share an HTTP connection pool. The verifier processes frames in relay order and checks every signature. Identity and account events invalidate keys. The optional disk cache is for `did:plc` only. Use a trusted private directory per instance. Entries are checksummed and atomically replaced; a crash can lose recent cache writes. An unavailable or unsafe cache falls back to network lookups. Expired files can remain on disk.
- **Limits:** The verifier cannot establish completeness of the change set or distinguish every create from an update. It does not invert the full tree diff, verify PLC history or persist repository heads. Missing proofs, unsupported DIDs, sync requests, unavailable keys and the one-million-repository limit stop the verified feed. A slow or rate-limited directory can still stall ingestion.

## Development

The [Linux test suite](https://github.com/AceyAdapter/bloodstream/actions/workflows/test.yml) uses Node 24, the `zstd` CLI and local synthetic data. `make test` builds the server, standalone relay and fanout tools, runs Blood tests and checks conversion, WebSockets, archive recovery and compression against independent decoders. It also tests both signature backends, out-of-order identity responses, disk cache safety, `did:web`, invalid commits and relay reconnects.

```sh
npm ci --ignore-scripts
npm --prefix server ci --ignore-scripts
make test
```

For a finite sample from the public relay after `make native`:

```sh
set -o pipefail
target/relay 1000 | ./bloodstream events app.bsky.feed.post
```

`relay [COUNT] [RELAY_SEQ]` writes length-prefixed binary frames. `events` emits JSON lines, with optional `--legacy` and an exact collection. `filter` selects whole commits. The legacy `live` wrapper and `target/sieve` alias remain available.

To package a tested Linux build locally, run `comparison/servers/build` to fetch the upstream dictionary licenses and build the Go comparison tools, then `make package`. The archive at `target/bloodstream-linux-x86_64.tar.gz` contains the existing Linux binaries, dictionary, sources, tests and reports. Go is only needed for comparison tooling.

- [Full server measurements and signed fixture tests](SERVERS.md)
- [Conversion benchmarks and related projects](benchmarks/CONVERSION.md)
- [Raw firehose filtering](benchmarks/FILTER.md)
- [WebSocket protocol and persistence](server/README.md)

The vendored CBOR library comes from Blood 0.0.26 under its [MIT license](pkg/cbor/LICENSE). The optional dictionary comes from [Bluesky Jetstream](https://github.com/bluesky-social/jetstream/tree/v0.4.9). This is an independent project.
