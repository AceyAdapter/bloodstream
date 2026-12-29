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

`serve` uses v2 unless you pass `--legacy`. The standalone `fanout` command starts in legacy mode unless you pass `--v2`.

| `fanout` mode | Path | JSON routing fields | Query parameters |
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
parent directory before listening. The offset index costs eight bytes per event
and another eight bytes per 64 events for timestamps, plus capacity;
disk use and the index grow with the history. Replay uses bounded batches
of 64 records per client, reads from disk, and rejoins live delivery when
caught up. The five-second EOF drain also applies to replay clients.

The archive writer assembles the 16-byte header, JSON and 32-byte checksum
in one reusable buffer. Complete rows from one input read share a 64 KiB
write buffer. Larger rows bypass the buffer. The writer flushes and syncs
before delivery. Subscribers receive only the JSON.

With `serve --verify` and an ordinary archive, the writer reports the
recovered local event count before the reader connects to the relay.
This lets the reader check the full JSON size with the actual sequence
number, even when the next event needs another digit. To restore the
upstream position and repository state, use [verified restarts](#verified-restarts).

The event loop blocks in `poll` until a descriptor
is ready or the next handshake, write or drain deadline expires. Queued
replay and stalled sockets request an immediate turn.

With `--dictionary FILE`, v2 clients can request `zstdDictionary=ID`. The server
compresses once per live event when needed, reusing the encoder's buffers.
See [compression setup](usage.md#compression).

### Subscriber cursors

All v2 archive formats accept one `cursor` query parameter. Omit it for
live events. Use `cursor=0` for all retained events. Values below `10^15`
are inclusive local sequences; the sequence immediately after the last
event starts live. Larger sequence gaps and explicit sequences expired
by [compaction](#archive-size-and-compaction) return HTTP 400.

Values from `10^15` through `2^63 − 1` are Unix microseconds. For example,
`?cursor=1767225600000000` starts at the first `payload.witnessedAt` on or
after 2026-01-01 00:00:00 UTC. Relay events use relay time. Bootstrap
snapshots and automatic replacements use the local import or recovery time.
Filters apply after finding the boundary. Replay follows sequence order
from then on, including ties, older times and rows without a timestamp.
A past timestamp beyond a delayed archive waits for the first qualifying
append. A timestamp in the future relative to the server joins live events.
Time searches cover only the retained rows. The server sends no notice
when the requested time predates the archive.

Startup parses stored JSON to rebuild a running maximum per 64 rows.
Binary search finds the first candidate block. At most 64 rows in that
block need inspection to find the exact boundary. Missing or invalid
timestamps cannot establish it. Use a saved local sequence when you
need to resume in the middle of a group with the same timestamp.

## Upstream verification and recovery

`bloodstream serve` owns the relay connection. Its child runs `fanout` and
owns the archive and downstream sockets. A bounded pipe connects the two.
When `--verify` is enabled, `--lookup-workers` bounds outstanding requests.
The reader can keep a completed batch alongside the next lookup window,
up to twice that many frames in total. It stops reading ahead at 4 MiB of
raw frames plus one incoming message. A single message is limited to 4 MiB.

Up to six cold PLC lookups can start independently. Blood's HTTP reactor
multiplexes the remaining requests and reuses connections. If every remaining
frame in a batch has a completed lookup, the reader can spend up to one
millisecond reading ahead to start the next batch. A failed HTTP response
in a completed batch prevents starting another window. Already issued
requests may still finish. A slow response can delay later commits. The
verifier processes frames in relay order. It checks the diff, the
document's DID and signing method, and the signature
before passing the converted JSON to the archive and subscriber process.
Account and identity controls end the window before any later lookups.
An inactive account remains inactive through identity notices. A subsequent
active account notice permits a new lookup, retaining the previous head.

`--key-cache DIR` stores validated public PLC documents. Files are bound to
the DID and resolver, created with mode `0600`, and replaced by rename.
The directory must belong to the current user and have mode `0700`; path
components cannot be symlinks. A checksum detects accidental corruption.
Trust the directory owner and use a separate directory for each instance.
If verification fails with a cached key, the reader fetches the current
document once and verifies the same signed bytes again. A bad response,
outage or second mismatch stops ingestion. Only a verified replacement
can overwrite the old entry. A freshly fetched key is never retried.

`--lookup-retries N` accepts 0–3 additional attempts. Without adaptive mode,
zero keeps the default concurrent path. Positive values process one identity
lookup at a time, with a new connection per attempt. This can reduce throughput.
Retryable request failures and HTTP 502/503/504 wait 250 ms, then 500 ms,
then one second. HTTP 429 waits one, two and four seconds. A single valid
`Retry-After` value can increase a delay to at most five seconds. A longer,
ambiguous or invalid hint stops the feed. Certificate and address policy
failures, truncated bodies, invalid documents and invalid fresh signatures
are terminal. These retries also apply to the identity lookup for a selected
`--repair-sync`. Standalone exports have no application retry loop.

`--adaptive-lookups` starts with up to four concurrent requests. One
successful window adds one slot up to `--lookup-workers`. Retryable failures
reduce concurrency; a 429 brings it down to one. New requests across DIDs,
key refreshes and automatic repair share the cooldown, even after a relay
reconnect. Automatic repair uses its own attempt budget. The default in
adaptive mode is two retries; set `--lookup-retries 0` to keep throttling
without retrying the same lookup. With both `--adaptive-lookups` and
`--reconnect`, temporary network failures on the initial relay connection
also use the reconnect budget.

`--reconnect` handles upstream disconnects and transport timeouts after
the first connection. Already received frames drain before redial. Each
retry requests the last accepted **relay** sequence, and the next sequence
must be exactly one greater. An ordinary forward gap on an uninterrupted
connection is allowed except in a bootstrapped archive. Verified sequences
must increase and lie between 1 and 2^53 − 1, including when reconnect
is disabled. The downstream
`cursor` uses local archive sequences or timestamps and is inclusive. A single
upstream commit may produce zero, one or many local sequences.

For local tests, `--local PORT` points both the relay and identity resolver
at a trusted HTTP fixture on `127.0.0.1`. It disables upstream TLS and uses
a separate, port-specific cache namespace. Only this mode accepts the
inert PDS declaration `http://127.0.0.1:1` in place of an HTTPS origin.
In this mode repository downloads always use the same loopback port.

### Verified restarts

Use [`serve --verify --archive FILE --init-resume`](usage.md#restart-a-verified-feed)
once to start at the live tip. Use `--resume` in its place to restore an
existing history. Both modes use v2 JSON. The private archive directory
must already exist, belong to the effective user and have mode `0700`.
The file must be a single-link regular file with mode `0600` belonging
to that user. The writer refuses symlink path components and holds an
exclusive lock. Use a trusted local filesystem and separate directories
for the archive and the optional key cache.

The `BLDSTRM3` header binds the archive to the relay URL. Each transaction
stores the upstream position, the next local sequence at the start of
the frame, and a verifier update followed by all the frame's event rows.
Updates contain the DID, the kind of change and, for commits and repairs, the revision,
data root and commit CID. A hash chain covers the header and transactions.
Rows retain the ordinary archive's individual checksums and sequence
headers. The writer buffers a whole frame, syncs completed transactions
before publication and confirms the synced position before a reconnect.
Large frames use the bounded replay queue for live delivery.

Startup scans the file, rebuilds local replay offsets and streams verifier
updates back to the parent in bounded batches. Known inactive accounts
stay inactive, including through identity notices. A restored repository
requires a fresh key lookup on first use. No signing keys or directory
responses are restored from the archive. The writer syncs both the
recovered prefix and the directory before the parent requests the relay
cursor. The first incoming sequence must be exactly one greater; this
conservative rule can also reject a legitimate gap. `--count N` counts
new relay frames only.

The writer discards an incomplete final transaction only after the verifier
accepts the full preceding history. A corrupt complete transaction, a missing
archive, a history without a complete frame or checkpoint, or a source
mismatch prevents recovery. If the first start ended before any complete
frame, use a fresh file to start again. The old `BLDSTRM2` format has no
verifier state. Opening a file in a different mode cannot convert it.

Trust the local owner. Checksums detect accidental damage; they cannot
detect replacement with an earlier valid copy or protect against someone
who can rewrite the file. Recovery trusts previously verified updates
without rechecking historical signatures. Archive growth and restore time
are linear. A crash after sync and before delivery can leave an event on
disk that a subscriber missed. Save the last processed **local** sequence
and use `?cursor=LAST+1` (computed as a number) for replay. Clients must
handle duplicates if their own checkpoint lags.

If a write or sync fails, ingestion stops. Check the filesystem before
restarting. A completed transaction can remain readable after a failed
sync. Startup validates and syncs the recovered prefix again before using
its last relay sequence.

To inspect a stopped instance, run `bloodstream audit-archive FILE`. This
opens the log read-only with a shared lock. It checks the source, hash
chain, per-event checksums, sequence numbers and verifier updates using
the recovery parser. Both paths match each JSON envelope's type, DID and
local sequence to its transaction. They check commit revisions, embedded
control DIDs and upstream sequences, and account activity against the
stored update. The audit retains the latest state per DID and only the
current transaction's replay offsets. A successful scan prints JSON with
`frames`, `commits`, `events`, `tracked_dids`, `last_relay_seq` and
`signatures_checked:false`. The DID count includes accounts seen only in
controls. For a fixture, append `--local PORT` to select the original
source URL. The audit makes no network requests. A running writer, empty
history without a checkpoint, torn tail or failed check yields a nonzero
exit and no summary.

### Archive size and compaction

`--archive-max-bytes N` counts stored bytes, including the header (8 bytes
for an ordinary archive, 40 for a resumable archive). The writer exits
with an error before the next ordinary **row** or resumable **transaction**
would exceed the limit. An ordinary archive may therefore end partway
through a multi-operation commit. Use a resumable archive for atomic
commits. The limit does not rotate or delete files, bound memory or limit
disk usage outside that archive.

With the writer stopped and enough space for two archives:

```sh
./bloodstream audit-archive state/feed.bstream
./bloodstream compact-archive state/feed.bstream state/recent.bstream --keep-frames 10000
./bloodstream audit-archive state/recent.bstream
./bloodstream serve --verify --archive state/recent.bstream --resume --reconnect
```

Choose a count smaller than `frames` in the first audit. Zero keeps the
checkpoint alone. A frame can have zero or many subscriber rows; each
replacement stays together. Compaction reads a locked `BLDSTRM3` or
`BLDSTRM4` source, validates the result and creates a new `BLDSTRM4` file.
It never replaces an existing path. Keep the old archive until you have
checked the new one. Resume only one of the two histories. A checkpoint
saves verified heads, account status, pending isolation targets and
bootstrap boundaries. Resume with an isolation
policy if `quarantined` is nonzero. Earlier event bodies are unavailable
in the new file, and their sequence numbers are never reused. `first_seq`
and `last_seq` describe the retained range; an empty range has `first_seq`
one greater than `last_seq`. Compaction preserves the relay position.
Older binaries cannot open this format.

### Bootstrap and expired cursors

`serve --verify --archive NEW --init-resume --bootstrap` builds a new
archive before starting the listener. This is a small-network experiment.
It can issue requests to **every listed host and active repository**.
Test with `--local PORT` and a controlled fixture. A full public inventory
exceeds the one-million-repository limit. Use `--bootstrap-workers 1..4`
to bound parallel downloads (default two, capped by `--lookup-workers`).
Isolation, repair, adaptive lookups and positive retry counts cannot be
combined with the initial bootstrap.

The reader observes a relay position, pages through `listHosts` and
`listRepos`, checks active repositories against their declared PDS and
signed exports, checks the host roster again and observes a second position.
It requires consecutive relay frames between the two positions, verifies
overlapping commits up to the exact snapshot head and suppresses duplicate
rows. It syncs a seal and restores the archive before serving subscribers.
Afterward a missing relay sequence stops ingestion. Previously unknown
repositories need an initial commit or a verified replacement.

Use `?cursor=0` to read the initial inventory before any compaction.
Snapshot creates have `payload.bloodstreamBootstrap` fields `index`
(one-based), `records`, `watermark` and `gapAfter`. Empty and inactive
repositories have no snapshot rows. `audit-archive` reports the watermark,
repository count, cutover, overlap count and `gap_after`. A compaction
boundary within the inventory or overlap interval is refused.

The relay must retain the interval until the reader catches up. A changed
head during download, failed listing or expired starting position can stop
the run. There is no durable live spool during discovery. An unsealed archive
cannot resume; retry discovery with a fresh path. Limits include 10,000
hosts, 100,000 pages overall, 4,096 per listing, 1 MiB and 1,000 entries
per page, and 32,768 records or 16 MiB including row overhead per snapshot.

If an old resumable archive has fallen behind the relay's lookback,
`--recover-expired OLD` on a new bootstrap explicitly accepts a **history
gap**. The old archive is opened read-only. The reader requires an
`OutdatedCursor` response before creating the new archive and reports the
missing interval on stderr. `gap_after` records the old relay position.
Local sequences restart at 1. Reset subscriber state for the new archive;
snapshots cannot reconstruct every intervening edit or deletion.

### Repository repair

[`bloodstream backfill`](usage.md#backfill-one-repository) verifies a
full CAR with either a supplied DID document or an explicit lookup and
download. Use trusted document files: the offline verifier checks the
signature against the public key you provide. Files must be nonempty and
regular, with no symlink at the leaf. The document limit is 64 KiB.
Network downloads require an unambiguous `#atproto_pds` service, a public
HTTPS origin and a 200 response. The client does not follow redirects.
The repository request has a 30-second total timeout. The CAR and expanded
paths each have a 64 MiB limit. The verifier hashes all supplied blocks
and traverses the signed tree in order, requiring every node and record.
Multiple paths may reference the same record. The output cap is 128 MiB
for the export and 1 MiB per event. Media blobs are outside the snapshot.

`serve --verify --archive FILE --resume --repair-sync DID` authorizes
repair for **one** repository. You can also use `--init-resume` on first
start. A `#sync` at the known head follows the ordinary confirmation
path. For an unknown or strictly newer revision, the verifier obtains a fresh
identity document and authenticates the sync commit before fetching the
repository. To supply the precise export for an older sync, add
`--repair-car FILE`. It reads that file at repair time, never falls back to
the PDS and still requires the relay and a fresh identity lookup.
The export must authenticate to the same DID, revision, data root
and commit CID. An inactive account, rollback, conflicting commit at the
same revision, incomplete export or PDS that has already advanced stops
the feed. A failed verification leaves the last accepted cursor in place.
The repair runs in relay order and blocks other repositories while it runs.
It cannot bridge an expired cursor or a broken ordinary commit diff.

A successful repair writes a single resumable transaction (kind 6) with
the sync event followed by up to 32,767 `create` events. The total for
JSON lines and row headers/checksums must fit in 16 MiB. Each row uses
the relay sync time and a new local sequence. The previous archive history
remains available. Older binaries that do not recognize kind 6 will reject
an archive containing a repair. `audit-archive` counts it as one frame;
`commits` counts ordinary relay commit frames only.

Each repair event adds `payload.bloodstreamBackfill` with `index` and
`records`. Index 0 is the sync, and 1 through `records` are the replacement
rows for that DID and revision. An empty repository has only index 0.
To maintain a full mirror, consume every kind and collection for that DID,
stage the complete replacement, then swap it into place. Older records
absent from the snapshot have no individual delete event. Filtered readers
can miss the marker or entire collections. Network delivery can stop midway;
save the position before the sync until you finish processing the group,
then advance your own checkpoint. Handle duplicate deliveries on replay.

### Repository isolation

The default verifier stops on failure. `--isolate-repos` and `--auto-repair`
are alternative policies for verified resumable archives. Both require an
unambiguous commit or sync envelope with a valid DID, revision, timestamp,
relay sequence and target commit CID. A missing proof, damaged block or
failed key lookup can isolate that repository. Malformed routing, a bad
control, an unexpected restart sequence or a storage failure stops the feed.
`--max-quarantined` bounds the backlog. Exceeding it stops at the last
accepted frame. Neither policy can be combined with `--repair-sync`.

Each withheld frame gets a zero-event journal transaction (kind 7).
It records an **untrusted** target and advances the relay cursor while
leaving the verified head and subscriber sequence alone. All following
commits for the affected DID are withheld. Identity and account events
still pass through and invalidate outstanding work. Restart with either
policy if any targets remain. `audit-archive` reports `quarantined` when
nonzero. Run with `--isolate-repos` to leave downloads disabled.

`--auto-repair` authorizes fresh identity and PDS requests in the background.
The worker verifies a complete repository at the exact latest target CID
and revision. A different export, a rollback, an inactive account, or a
conflicting target at the same revision cannot unlock the repository.
A superseding target invalidates an in-flight response. The worker makes
up to three attempts per target in a session, waiting five and then thirty
seconds after failures. A newer revision, identity or account change, or
process restart can re-enable attempts. There is one outstanding download.
Finite `--count` runs can finish with work pending.

The writer stores a successful replacement as one transaction (kind 8)
without consuming another upstream sequence. The synthetic sync marker has
`payload.bloodstreamRecovery: true`, a CAR containing the signed commit,
the original target's `sync.seq`, and the recovery time. The marker and
all replacement records follow the same `bloodstreamBackfill` rules and
limits as selected repair. Subscriber sequences reflect publication order.
This restores a current state; intervening edits can be unavailable.
Old binaries will refuse archives that use these new transaction kinds.

Run `node server/isolation.mjs` from the root. Set `ISOLATION_CLIENTS=1000`
for the larger crash and replay exercise. Passing a signed capture directory
also tests a damaged CAR and an unavailable identity against the independently
decoded healthy events.

### Diff validation

For each signed commit the reader checks the [Sync 1.1 repository diff](https://atproto.com/specs/sync#reliable-repository-synchronization).
The common single-create layout uses a bounded decoder. Other layouts use
the generic CBOR decoder, including messages with extra fields. Both paths
check the same commit, records and proof. Extensions must use the AT Protocol
data model. Relay handles are checked for syntax only. Timestamps must use
Lexicon datetime syntax and normalize to a four-digit UTC year.
The reader indexes the CAR blocks by CID and expands disclosed tree nodes in sorted
order. The verifier checks key grammar, exact prefix lengths, ordering across
node boundaries, and heights derived from SHA-256. Undisclosed subtrees
remain references at a specific height. Missing blocks cannot prove a
deletion or supply context for splitting or merging subtrees.

The reader sorts a private copy of the operations and rejects duplicate
paths. Creates must have a matching new record and no `prev`; updates must
have a matching new record and a different `prev`; deletes require a proven
absence and `prev`. Undoing those changes must reproduce `prevData` or the
empty tree for a null `since`. An unchanged root can accompany a revision-only
commit with no tree blocks. Downstream order always follows the original
operation list. Limits include 200 operations, 1,000,000 bytes per record,
2,000,000 bytes per CAR, 1,024 entries per node, heights 0–32 and 4 MiB of
expanded paths per commit.

Records must be canonical CBOR maps with a `$type` equal to the operation's
collection. Nested `$type` values must be nonempty strings. Following the
[AT Protocol data model](https://atproto.com/specs/data-model), a modern
`blob` needs a raw CID link, a nonempty `mimeType` string and a nonnegative
integer `size`. Legacy untyped references pass through as ordinary maps.
Bytes and links must use their CBOR encodings; literal `$bytes` and `$link`
map keys would be ambiguous in JSON. Bloodstream does not validate
application-specific fields or fetch media.

The converter allows 128 levels including the record root and leaf. Both
live delivery and archive replay allow two extra levels for the envelope.
The verified reader checks the 1 MiB JSON limit per event and the 16 MiB
limit per commit before sending anything from that frame. A record can
fit the binary limit and still exceed the JSON limit after escaping or
base64 encoding. Unverified `events` conversion remains schema-agnostic.

Only a previously observed signed head independently anchors `prevData` and
`since`. A first observation can establish consistency with a supplied root
but cannot establish the preceding repository history. By default a `#sync`
requires the exact known revision and commit CID. The verifier checks the
CAR and signature again. A different or unknown head stops the feed unless
eligible for the [opt-in repair](#repository-repair).

`audit-diffs` applies
the structural checks offline, without identity, signature or local wall-clock
checks. It emits no subscriber data. A successful result explicitly includes
`"signatures_checked":false`.

## Test coverage

Tested on Linux with Node 24 and `ws`: the fanout integration tests cover both modes,
concurrent filtering, byte preservation and frame sizes through 1 MiB, invalid
input and requests, ping/close, stalled handshakes, socket reuse and a paused
reader alongside a healthy subscriber, safe archive creation, recovery after
SIGKILL and incomplete writes, and decoding compressed
frames with the independent `zstd` CLI. Also checked both `sieve events` pipelines
with synthetic identity, delete and account frames. No public endpoint is needed.

`make test` at the project root runs the verification and ordering checks
with the default worker pool and with `BLOOD_THREADS=1`. The test delays a
later identity response until the preceding verified events reach a subscriber.
An invalid frame must leave only the verified prefix in the archive and
the key cache. A simulated HTTP 429 at the end of a bulk request must
stop new lookup batches. A signed reconnect fixture drops the relay after two commits
that produced three events. The next request must use relay cursor 2, the
next local event must have sequence 4 and both keys must remain available.
The fixture also checks rejection of an incorrect signed `prev` link after
a reset. An [independent reader](archive-check.mjs) checks the archive
header, lengths, sequences and checksums and compares each saved message
with the bytes the subscriber received. These tests generate keys locally
and need no external directory.

[`node server/inversion.mjs`](inversion.mjs) constructs signed full trees
independently, applies mixed changes, removes unchanged CAR blocks and
checks both formats against independent AT Protocol decoders and the v2
archive against the actual subscriber bytes. It also changes operation
lists without changing signatures and signs malformed trees and records. Optional
arguments are local capture directories containing `captured.frames` and
public PLC documents, in the [benchmark format](../benchmarks/TRAFFIC.md#reproducing-the-comparison).

[`node server/reliability.mjs`](reliability.mjs) tests the verified relay
reader and archive writer together. It interrupts a fragmented message,
injects a text frame and checks shutdown at `--count`. It also rotates a
signing key, stalls a subscriber and sends an obsolete signature followed
by valid commits. Healthy subscribers must receive just the accepted
prefix, including over dictionary compression and filtered replay. A
normal downstream close marks the end of delivery. Check the process exit
status to distinguish the count limit from an upstream failure.

[`node server/resume.mjs`](resume.mjs) runs clean and forced restarts,
interrupts transactions, tests account controls and compares replayed
messages with an independent parser. The test reconstructs each expected
message directly from relay data using the IPLD CAR and AT Protocol codecs.
It also damages a captured CAR, checks that the archive stops before that
frame, then restarts with the original bytes and compares the complete logs.
Optional arguments are capture directories or a simulator directory
containing `signed.frames`. Set `RESTART_CLIENTS=1000` to check delivery
after restart and rejection of a damaged CAR with a mix of inclusive
cursors and live subscriptions. Each reader's messages must
match the uninterrupted conversion byte for byte. On Linux with `prlimit`
and `strace` fault injection available, set `JOURNAL_FAULTS=1` to force
a partial append and failures syncing the file, directory and next
transaction. These checks use disposable local archives.

[`node server/backfill.mjs`](backfill.mjs) checks signed exports on both
curves, missing blocks, head conflicts, rollback, large transactions and
recovery through the next verified diff. Set `BACKFILL_LIMITS=1` for large
CAR, JSON expansion and maximum record-count checks. [`node server/retry.mjs`](retry.mjs)
checks bounded retries and failure ordering against a local directory.
[`adaptive.mjs`](adaptive.mjs) checks shared cooldowns and concurrency.
[`retention.mjs`](retention.mjs) checks storage ceilings, checkpoint
recovery, replay bounds and repeated compaction. [`bootstrap.mjs`](bootstrap.mjs)
checks paginated inventories, overlapping commits, cutover, incomplete
seals and expired cursors. [The Go interoperability test](../comparison/README.md#jetstream-client-interoperability)
uses a real upstream subscriber against a local signed fixture.

For captured load tests, `server/load.mjs` independently reconstructs
the expected JSON from the relay frames before timing. The default
subscriber checks each operation, record CID and increasing sequence.
For Bloodstream-only trials, `CHECK_BYTES=1` compares every message with
the reference bytes in order. This changes client CPU cost, so report
these results separately. `bloodstream-resume` creates a fresh resumable
archive per trial and checks the completed log after the last timed delivery.
