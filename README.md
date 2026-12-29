# ![Bloodstream](assets/bloodstream.svg)

> **Experimental.** Linux x86-64, localhost only. Signature checks are opt-in. The verifier still [rejects some events on the public firehose](benchmarks/live/REPORT.md#full-capture-separate-offline-checks).

Bloodstream is a [Jetstream](https://bsky.network/docs/jetstream/) alternative written in [Blood](https://github.com/anomalyco/blood). It reads the [atproto firehose](https://atproto.com/specs/event-stream) from the relay at `bsky.network` and serves filtered JSON over WebSockets. A search index can follow posts while a feed generator watches likes, both sharing one relay connection.

## Benchmarks

All three servers kept up with the same ten-minute sample of live atproto traffic and **1,000 local subscribers** each. Bloodstream used **65% less CPU time** and **92% less peak memory** than Go Jetstream.

| Server | CPU time | Peak RAM |
| --- | ---: | ---: |
| Bloodstream | **70.3 s** | **20.6 MiB** |
| [Go Jetstream](https://github.com/bluesky-social/jetstream/tree/v0.4.9) | 201.3 s | 267.9 MiB |
| [Zig Stream](https://tangled.org/zat.dev/stream) | 219.8 s | 953.6 MiB |

Bloodstream averaged **12% of one CPU core** with verification and archiving enabled. Go had slightly lower median latency (16.56 ms vs 16.84 ms). [99% of deliveries](benchmarks/live/REPORT.md) arrived within 444 ms for Bloodstream, 759 ms for Go and 1,859 ms for Zig.

The [live test](benchmarks/live/METHOD.md) covered 2.43% of relay events. All three servers looked up keys locally. I sampled memory every 250 ms. I haven't measured hosting costs or sustained performance on the full firehose.

In a separate [burst replay](benchmarks/EXPERIMENTAL.md), 256 events went to 1,000 subscribers. Bloodstream finished in **0.32 s**, Go in **0.79 s** and Zig in **1.51 s** (medians of 12 runs each). That's about **2.5×** Go's delivery rate and **4.7×** Zig's. At 64 subscribers, Bloodstream and Go were nearly tied on the same replay.

[All benchmarks, test conditions and earlier builds](benchmarks/README.md)

## Build from source

Use Linux x86-64 with an Intel Haswell or AMD Zen CPU or newer. From the repository root on Ubuntu 24.04:

```sh
sudo apt install build-essential cmake clang-18 libssl-dev curl ca-certificates
export BLOOD_CC=clang-18
make
./bloodstream serve
```

The first build downloads and checks the pinned Blood 0.0.26 toolchain and libraries, and builds libsecp256k1 locally. `serve` opens a live relay connection and listens on `127.0.0.1:6008`. It saves no history by default.

## Subscribe

In a second terminal, try this with Node 24. It prints the text of incoming posts. The server itself runs without Node.

```sh
node -e '
  const ws = new WebSocket("ws://127.0.0.1:6008/xrpc/network.bsky.jetstream.subscribeEvents?collections=app.bsky.feed.post&kinds=commit")
  ws.onmessage = ({data}) => {
    const text = JSON.parse(data).payload.record?.text
    if (text !== undefined) console.log(JSON.stringify(text))
  }
'
```

Press Ctrl+C in each terminal to stop. To try it without connecting to a relay, use the [one-post offline example](deploy/README.md#check-the-feed).

## Running your own

`make runtime` builds a small [Linux package](deploy/README.md) with the server, notices and an optional systemd user service. Any local process can subscribe. Keep the port private.

Bloodstream supports a [subset of Jetstream v2 and legacy subscriptions](server/README.md#supported-subset). I tested v2 filters, replay and compression with the [upstream Go client](comparison/README.md#jetstream-client-interoperability). Reconnect to change filters. There's no bulk archive API.

Use `--verify` to check signed commits. To pick up where you left off after a restart, follow the [verified archive guide](server/usage.md#restart-a-verified-feed). The [command reference](server/usage.md) covers replay, compression, backfill and the limits of verification.

## Development

With Node 24.2+, the `zstd` CLI and the build dependencies above:

```sh
npm ci --ignore-scripts
npm --prefix server ci --ignore-scripts
make test BLOOD_CC=clang-18
node server/check-reports.mjs
```

The [tests](server/README.md#test-coverage) use local fixtures. The report check works from the included measurements. See [AGENTS.md](AGENTS.md) for a short guide to the source tree and optional tools.
