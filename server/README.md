# Bloodstream WebSocket server

`fanout` binds only to IPv4 `127.0.0.1`. It reads UTF-8 JSONL from stdin and sends
each matching line as one WebSocket text message, without the line ending. One
process serves one wire format. It preserves the JSON bytes and order. Archive
mode reassigns the envelope sequence; compressed subscribers get binary frames.
`bloodstream fanout` and `server/target/fanout` share this implementation.

## Build and test

Run from the project root:

```sh
make toolchain dictionary
make -C server check build
npm --prefix server ci --ignore-scripts
make -C server test
```

See the [build requirements](../README.md#build-from-source). The standalone Blood
workspace has no package dependencies. One nonblocking loop uses `std.os`,
`std.json.Doc`, `std.url`, `std.crypto` and `std.enc`, plus a Blood declaration
for libc `poll(2)` to fit 4,098 descriptors. No C source or Node runtime is needed
for the server.

## Try it

In `server/`, run this finite example. `--wait` delays the first stdin read until
the first successful upgrade, so a subscriber can connect before the file ends.

```sh
printf '%s\n' '{"did":"did:plc:alice","time_us":123,"kind":"commit","commit":{"rev":"r1","operation":"delete","collection":"app.bsky.feed.post","rkey":"abc"}}' |
  ./target/fanout --wait
```

In another terminal in `server/`:

```sh
node --input-type=module -e '
  import WebSocket from "ws"
  const ws = new WebSocket("ws://127.0.0.1:6008/subscribe?wantedCollections=app.bsky.feed.*")
  ws.on("message", data => console.log(data.toString()))
'
```

With the parent `sieve` CLI built, choose one of these pipelines for a
length-prefixed relay capture:

```sh
../target/sieve events --legacy < capture.frames | ./target/fanout --wait
../target/sieve events < capture.frames | ./target/fanout --v2 --wait --port 6009
```

For the second command, use a URL such as
`ws://127.0.0.1:6009/xrpc/network.bsky.jetstream.subscribeEvents?collections=app.bsky.feed.post&kinds=commit&dids=did:plc:alice`.
`--port 0` selects an ephemeral port. The listening URL goes to stderr. Without
`--wait` input is consumed immediately, even with no subscribers. EOF flushes a
final unterminated line, sends close code 1000 to active clients and allows up to
five seconds for pending writes. Stderr reports valid events, skipped lines and
subscribers dropped on event queue overflow.

## Supported subset

| Mode | Path | JSON routing fields | Query parameters |
| --- | --- | --- | --- |
| Default | `/subscribe` | `did`, `kind`, `commit.collection` | `wantedCollections`, `wantedDids` |
| `--v2` | `/xrpc/network.bsky.jetstream.subscribeEvents` | `$type: "message"` with `payload.did`, `payload.$type` (`network.bsky.jetstream.subscribeEvents#` + kind), `payload.collection` | `collections`, `dids`, `kinds` |

- Repeat a parameter for alternatives. Different parameters combine with AND.
  Omitted filters match all. Values are URL-decoded. Collection matching is
  case-sensitive, exact or `namespace.*` (the dot is required). Only commits
  need a collection. `identity`, `account`, and `sync` pass collection filters;
  DID and v2 kind restrictions still apply. See the [live-tail API](https://bsky.network/docs/jetstream/).
- Limits: 100 collections, 256 DIDs, four kinds and 16 KiB total HTTP upgrade
  request. Unknown options, empty values and unsupported wildcards fail before
  upgrade. Local CLI clients must use Host `127.0.0.1` or `localhost`; requests
  carrying `Origin` are rejected to keep web pages from opening the local feed.
  Any local process may subscribe. There is no authentication or TLS.
- Lines over 1 MiB, malformed JSON and unsupported or missing routing fields are
  skipped. Empty lines are ignored. Record bodies and other fields are passed
  through without schema validation. With `--archive FILE`, malformed and
  oversized events fail closed. No subscription updates or cross-format translation.
- Up to 4,096 sockets including incomplete upgrades. A full server attempts HTTP
  503. A handshake or pending write with no progress for five seconds expires.
  Each client has a 2 MiB outgoing queue cap; overflow disconnects that reader.
  Masked ping, pong and close frames are supported; client data frames are rejected.

For each input read, live subscribers with empty queues are grouped by decoded
filters and compression mode. Matching runs once per group and frames are built
once per wire format. A bitmap records which groups need each event. One
reusable buffer assembles noncontiguous matches. After archive sync, a partial
write copies only the unsent tail to that client's queue. Readers with pending
data or replay keep their own ordered queues.

## Persistent v2 and compression

`--archive FILE` expects the canonical envelope prefix emitted by Bloodstream.
It locks one local file, writes a header and SHA-256-protected records, and
syncs each input batch before any of those events can be sent. On restart it
checks each entry, truncates a torn final append, and refuses a corrupt
complete record. Startup is linear in archive size. Keep the file on a local
filesystem in a private directory. Startup opens a regular file relative to
its parent directory descriptor, refuses a symlink at the leaf and syncs the
parent directory before listening. The offset index costs eight bytes per event plus capacity;
disk use and the index grow with the history. Replay uses bounded batches
of 64 records per client, reads from disk, and rejoins live delivery when
caught up. The five-second EOF drain also applies to replay clients.

The archive writer assembles the 16-byte header, JSON and 32-byte checksum
in one reusable buffer and calls `write_all` once per record. Subscribers
receive only the JSON. The event loop blocks in `poll` until a descriptor
is ready or the next handshake, write or drain deadline expires. Queued
replay and stalled sockets request an immediate turn.

With `--dictionary FILE`, v2 clients can request `zstdDictionary=ID`. The server
compresses once per live event when needed, reusing the encoder's buffers.
See [usage and protocol limits](../README.md).

## Upstream verification and recovery

`bloodstream serve` owns the relay connection. Its child runs `fanout` and
owns the archive and downstream sockets. A bounded pipe connects the two.
When `--verify` is enabled, the reader keeps at most `--lookup-workers`
frames in its lookup window and stops reading ahead at 4 MiB of raw frames
plus one incoming message. A single message is limited to 4 MiB.

The first six cold PLC lookups can run independently. Blood's HTTP reactor
multiplexes the remaining requests and reuses connections. A slow response
can delay later commits. The verifier consumes results in relay order, checks
the document's DID and signing method, then checks the signed commit and
record proofs. It buffers the converted JSON until verification succeeds.
Account and identity controls end the window before any later lookups.

`--key-cache DIR` stores validated public PLC documents. Files are bound to
the DID and resolver, created with mode `0600`, and replaced by rename.
The directory must belong to the current user and have mode `0700`; path
components cannot be symlinks. A checksum detects accidental corruption.
Trust the directory owner and use a separate directory for each instance.
After a key rotation while offline, a stale entry may cause verification to
stop until it expires. Removing the cache while stopped forces fresh lookups.

`--reconnect` handles upstream disconnects and transport timeouts after
the first connection. Already received frames drain before redial. Each
retry requests the last accepted **relay** sequence, and the next sequence
must be exactly one greater. An ordinary forward gap on an uninterrupted
connection is allowed. The downstream `cursor` uses **local** archive
sequences and is inclusive. A single upstream commit may produce multiple
local sequences. Restarting the process loses the upstream cursor and
verification heads.

For local tests, `--local PORT` points both the relay and identity resolver
at a trusted HTTP fixture on `127.0.0.1`. It disables upstream TLS and uses
a separate, port-specific cache namespace. It is only intended for fixtures.

## Test coverage

Tested on Linux with Node 24 and `ws`: sixteen integration tests cover both modes,
concurrent filtering, byte preservation and frame sizes through 1 MiB, invalid
input and requests, ping/close, stalled handshakes, socket reuse and a paused
reader alongside a healthy subscriber, safe archive creation, recovery after
SIGKILL and incomplete writes, and decoding compressed
frames with the independent `zstd` CLI. Also checked both `sieve events` pipelines
with synthetic identity, delete and account frames. No public endpoint is needed.

`make test` at the project root runs the verification and ordering checks
with the default worker pool and with `BLOOD_THREADS=1`. The test delays a
later identity response until the first verified event reaches a subscriber.
An invalid frame must leave only the verified prefix in the archive and
the key cache. A signed reconnect fixture drops the relay after two commits
that produced three events. The next request must use relay cursor 2, the
next local event must have sequence 4 and both keys must remain available.
The fixture also checks rejection of an incorrect signed `prev` link after
a reset. An [independent reader](archive-check.mjs) checks the archive
header, lengths, sequences and checksums and compares each saved message
with the bytes the subscriber received. These tests generate keys locally
and need no external directory.
