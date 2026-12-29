# Bloodstream

Turn the [AT Protocol firehose](https://docs.bsky.app/docs/advanced-guides/firehose) into filtered JSON WebSocket feeds. Bloodstream reads the relay once and serves local subscribers using the [Jetstream](https://bsky.network/docs/jetstream/) v2 or legacy protocol. Written in [Blood](https://github.com/anomalyco/blood) for Linux.

## Performance at 1,000 subscribers

**1 million WebSocket deliveries in 0.804 seconds, with 16.9 MiB peak server RSS.** In a local burst test, Bloodstream delivered **3.58×** as many messages per second as Go Jetstream and **5.09×** as many as Zig Stream.

| Metric | Bloodstream (Blood) | [Jetstream v0.4.9 (Go)](https://github.com/bluesky-social/jetstream/tree/v0.4.9) | [Stream (Zig)](https://tangled.org/zat.dev/stream) |
| --- | ---: | ---: | ---: |
| Burst deliveries/s | **1,244,144** | 347,748 | 244,569 |
| Burst CPU seconds | **1.13** | 11.04 | 14.71 |
| Burst peak RSS | **16.9 MiB** | 133.3 MiB | 877.4 MiB |
| Paced average CPU cores | **1.00** | 2.47 | 2.97 |
| Paced p50 latency | **14.8 ms** | 21.1 ms | 241.5 ms |
| Paced p95 latency | **23.0 ms** | 37.8 ms | 332.1 ms |
| Paced p99 latency | **29.6 ms** | 45.4 ms | 378.6 ms |

Each trial sent 1,000 signed post creates to 1,000 subscribers. One post reaching all subscribers counts as 1,000 deliveries. The paced test sent 200 commits/s for five seconds. Numbers are medians of three trials per server on a Ryzen 7 6800H, using local relay and identity endpoints, unfiltered v2 text and four server cores. Bloodstream had verification and durable storage enabled. RSS covers both server processes and excludes kernel socket buffers and test clients.

**Subscriber count changes the result.** At [64 subscribers](SERVERS.md#smaller-audience-64-subscribers), Go and Zig were both faster: 292k and 284k deliveries/s versus Bloodstream's 115k. At **4,096 subscribers**, Bloodstream delivered all **12,288,000** expected messages across three bursts, with median throughput of **1.24 million deliveries/s**. Only Bloodstream was tested at that scale.

In [longer runs with 1,000 subscribers](SERVERS.md#how-far-can-it-go), 800 posts/s kept p99 under 50 ms in all three trials. At 1,600 posts/s, client work mattered: median p99 was 754 ms when each subscriber parsed every JSON message and 49 ms when subscribers checked the same messages byte for byte against a prepared reference.

Bloodstream is experimental. Go and Zig support more complete repository verification and recovery, and tail latency varied in earlier runs. [Method, raw trials and reproduction](SERVERS.md) · [Other implementations](benchmarks/CONVERSION.md#competing-tools-and-boundaries) · [Limitations](#scope)

## Build from source

Linux x86-64, Haswell or Zen or newer. Install Git, GNU Make, Clang 16+, OpenSSL 3 development headers, curl and CA certificates. For example, on Ubuntu 24.04:

```sh
sudo apt install git make clang libssl-dev curl ca-certificates
git clone https://github.com/AceyAdapter/bloodstream.git
cd bloodstream
make toolchain
make build dictionary
./bloodstream serve
```

`make toolchain` installs the checksum-pinned [Blood 0.0.26 release](https://github.com/anomalyco/blood/releases/tag/v0.0.26) under `.toolchain/`. The first build downloads pinned Blood libraries. `make dictionary` fetches Jetstream's v2 dictionary. The executable links libc and OpenSSL 3's `libcrypto`. WebSocket handling, TLS, JSON conversion, storage and Zstandard compression run in Blood.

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
./bloodstream serve --archive history.bstream --compress --verify
```

| Option | Behavior |
| --- | --- |
| `--archive FILE` | Append checksummed v2 events and sync before delivery. `?cursor=123` replays from local sequence 123 inclusive. `cursor=0` starts at the beginning. Omit the cursor for live events. |
| `--compress` | Load `target/v2.zdict`. Use `--dictionary FILE` for another path. Clients opt into binary frames with `?zstdDictionary=ID`. |
| `--verify` | Check signed v3 commits, record membership or absence, and declared repository continuity. See [verification limits](#scope). |
| `--limit N` | Allow 1–4,096 sockets, including incomplete handshakes. Raise the descriptor limit for high concurrency. |
| `--count N` | Stop after N upstream frames. |

Fetch the dictionary from `http://127.0.0.1:6008/xrpc/network.bsky.jetstream.getZstdDictionary` and read `X-Zstd-Dictionary-Id`. Text clients and compressed clients can subscribe simultaneously. Archive and compression options require v2. [Filters, replay and queue limits →](server/README.md)

## Scope

**Experimental, loopback only.** Use public data. Local processes can subscribe without authentication. Browser origins are rejected. Blood's [TLS implementation](https://github.com/anomalyco/blood/tree/v0.0.26/pkg/http) is pre-alpha and unaudited. The server uses `/proc/self/exe` to run a second copy of itself for storage and delivery.

- **Replay:** Subscriber sequences are local. Restarting the server reconnects at the relay's live tip, so downtime can leave gaps. There is no automatic upstream reconnect, backfill, repair or retention policy. Keep archives private: they can contain deleted posts. `time`, `witnessedAt` and legacy `time_us` use relay time.
- **Verification:** Opt-in. The verifier trusts the current `did:plc` document from `plc.directory` and relay controls. It checks CAR roots, DID, revision, ECDSA signatures (secp256k1 or P-256) and Merkle search tree paths. After the first commit it checks `since`, `prevData` and increasing revisions against the last observed head. Identity and account notifications invalidate cached keys.
- **Limits:** The verifier cannot establish completeness of the change set or distinguish every create from an update. It does not invert the full tree diff, verify PLC history or persist repository heads. Missing proofs, unsupported DIDs, sync requests, unavailable keys and the one-million-repository limit stop the verified feed. Serial key lookups can fall behind on a busy public relay.

## Development

The [Linux test suite](https://github.com/AceyAdapter/bloodstream/actions/workflows/test.yml) uses Node 24, the `zstd` CLI and local synthetic data. `make test` builds the server, standalone relay and fanout tools, runs Blood tests and checks conversion, WebSockets, archive recovery and compression against independent decoders.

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
