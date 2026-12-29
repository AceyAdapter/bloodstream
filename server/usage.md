# Running Bloodstream

Run commands from the [source root](../README.md#build-from-source) or the directory containing the [Linux executable](../deploy/README.md). `./bloodstream --help` prints the options without connecting.

## Choose a feed

| If you want to… | Run |
| --- | --- |
| Watch new events | `./bloodstream serve` |
| Retry a dropped relay connection | `./bloodstream serve --reconnect` |
| Check signed commits and repository changes | `./bloodstream serve --verify` |
| Serve the legacy endpoint on another port | `./bloodstream serve --legacy --port 6009` |
| Replay local events to subscribers | `./bloodstream serve --archive state/events.bstream` |
| Recover the relay position after a restart | [Create a resumable archive](#restart-a-verified-feed) |

The default v2 URL is `ws://127.0.0.1:6008/xrpc/network.bsky.jetstream.subscribeEvents`. The legacy example above serves `ws://127.0.0.1:6009/subscribe?wantedCollections=app.bsky.feed.post`. Each instance serves one format. Only v2 supports archives and compression. See [filters and socket limits](README.md#supported-subset) for the query parameters.

`--port N` sets the local port. `--port 0` picks an available port and prints it on stderr. `--limit N` caps sockets, including incomplete handshakes (1–4,096, default 4,096). Allow enough file descriptors for sockets and files. `--count N` stops after N incoming relay frames. One frame can produce zero or many events.

`--reconnect` retries an established connection up to six times, waiting 250 ms to 8 s between attempts. The first new relay sequence must immediately follow the last accepted one. An expired cursor stops the feed. Subscribers need their own reconnect logic if the server exits.

## Save and replay events

Create a private directory first, for example `mkdir -m 700 state`. Keep archives on a trusted local filesystem. They can contain posts that have since been deleted. Monitor disk use or set `--archive-max-bytes N` to stop before a write would exceed your limit.

An ordinary `--archive FILE` stores checksummed subscriber events (`BLDSTRM2`) and syncs each batch before delivery. On restart the server appends to that file starting at the current live tip. Changes during the outage can be missing.

Subscribers can set [an inclusive cursor](README.md#subscriber-cursors) to a local sequence (`?cursor=123`) or Unix microseconds (`?cursor=1767225600000000`). `cursor=0` starts at the first retained event. Omit the cursor for live events. A local sequence is specific to one archive. Save progress after processing an event and handle duplicates on replay.

### Restart a verified feed

Use a **new** archive. For the first start only:

```sh
mkdir -m 700 state
./bloodstream serve --verify --archive state/feed.bstream --init-resume --reconnect
```

After stopping the server, inspect the archive and resume:

```sh
./bloodstream audit-archive state/feed.bstream
./bloodstream serve --verify --archive state/feed.bstream --resume --reconnect
```

`--init-resume` starts at the live tip. The [resumable archive](README.md#verified-restarts) (`BLDSTRM3`) also stores verified heads, account state and the upstream position, including for frames with no subscriber events. `--resume` needs a complete transaction or checkpoint from the same source. Use it for every subsequent start.

`audit-archive` checks saved history offline and prints counts and the last relay sequence. It trusts previously verified updates. An incomplete tail causes a read-only audit to fail; `--resume` can discard that incomplete transaction after checking the preceding history. [Compaction](README.md#archive-size-and-compaction) creates a separate `BLDSTRM4` file with a checkpoint and your chosen replay history.

## Compression

Run `make dictionary` in the source tree, then start `./bloodstream serve --compress` from that directory. This loads `target/v2.zdict`. For another location use `--dictionary FILE`.

Fetch the dictionary from `http://127.0.0.1:6008/xrpc/network.bsky.jetstream.getZstdDictionary` and read `X-Zstd-Dictionary-Id`. Clients that request `?zstdDictionary=ID` receive binary frames. Other clients keep receiving text.

## What verification covers

`--verify` checks the CAR root and blocks, the repository identity, revision and ECDSA signature (secp256k1 or P-256). It [undoes the declared changes](README.md#diff-validation) to check the prior tree root. For an initial commit it expects the empty tree. For a repository seen earlier it checks continuity against the previous verified head.

On first sight the relay supplies the prior root and revision. A consistent change alone cannot establish earlier history. Account status and identity notices also depend on the relay. Bloodstream rejects known inactive accounts and revisions more than five minutes ahead of the local clock. It checks record types and blob references but skips application-specific Lexicon validation and media downloads.

By default a failed check stops ingestion. This can happen with missing proofs, an unknown `#sync` head, an unsupported DID, a failed identity request or an event over 1 MiB. See the [failures on real traffic](../benchmarks/live/REPORT.md#full-capture-separate-offline-checks). The one-million-repository ceiling rules out a complete public-network bootstrap. Blood's [TLS and cryptography](https://github.com/anomalyco/blood/tree/v0.0.26) are pre-alpha and unaudited. Use this build for experiments with public data.

### Identity lookups

Current keys come from `plc.directory` or `https://DOMAIN/.well-known/did.json` for domain-only `did:web`. The latter requires lowercase ASCII and rejects paths, ports, IP literals, private DNS answers and redirects. Live documents must declare an HTTPS personal data server (PDS). Bloodstream doesn't verify PLC history, independently establish hosting or resolve handles.

Identity and account events invalidate cached keys. A signature mismatch on a cached key triggers one refresh. A missed rotation can leave a key trusted for up to five minutes. [Lookup and retry behavior](README.md#upstream-verification-and-recovery) depends on these `--verify` options:

| Option | Effect |
| --- | --- |
| `--lookup-workers N` | Allow 1–64 outstanding lookups, default 8 on the public relay and 32 for loopback fixtures. |
| `--lookup-retries N` | Retry transient failures 0–3 times, default 0. Positive values serialize lookups unless adaptive mode is enabled. |
| `--adaptive-lookups` | Share throttling delays across concurrent requests. Defaults to two retries. |
| `--key-cache DIR` | Reuse public PLC documents across restarts. Use a separate, existing directory owned by this user with mode `0700`. The five-minute expiry still applies. Expired files can remain on disk. |

### Repair and bootstrap

With a verified resumable archive, choose at most one of these policies:

- `--isolate-repos` withholds failed repositories while continuing healthy ones. Pending targets survive restart.
- `--auto-repair` also allows one background worker to fetch signed snapshots from affected hosts. Both [isolation policies](README.md#repository-isolation) accept `--max-quarantined N` (1–4,096, default 4,096). Exceeding the limit stops ingestion.
- `--repair-sync DID` lets a signed sync for one repository trigger [a verified replacement](README.md#repository-repair). Supply `--repair-car FILE` to use a complete local export. The relay and identity checks still run.

Replacements can leave gaps in the history. Subscribers maintaining a mirror must understand `payload.bloodstreamBackfill` and receive the whole replacement. Filters can hide part of it.

`--bootstrap` on a new resumable archive can contact every listed host and repository. Test only on a small, controlled inventory. Read [bootstrap and expired cursors](README.md#bootstrap-and-expired-cursors) before using it. Recovery from an expired cursor explicitly accepts a history gap.

## Backfill one repository

To export the records at a signed head offline, supply a complete repository CAR and a trusted DID document:

```sh
./bloodstream backfill "$DID" --car repo.car --document did.json \
  --expect-commit "$COMMIT_CID" > records.ndjson
```

`--expect-commit` is optional. Pin the head when you know which commit to expect; a valid signature alone cannot tell you how current the export is. In place of both files, `--fetch` explicitly requests a current DID document and a full `com.atproto.sync.getRepo` from the declared PDS.

Bloodstream checks the full tree and records, then writes v2 `create` events in path order. Sequence numbers start at 1 and timestamps use the time of import. Stderr reports the record count, revision and commit CID. Check the exit status before consuming the output. The snapshot omits past changes and deleted records. This command leaves running feeds and archives alone.

## Other commands

From the source tree after `make native`, read a finite sample from the public relay:

```sh
set -o pipefail
target/relay 1000 | ./bloodstream events app.bsky.feed.post
```

`relay [COUNT] [RELAY_SEQ]` writes [length-prefixed binary frames](../comparison/README.md#conversion-input). `events` emits JSON lines, with optional `--legacy` and an exact collection. `filter` selects whole commits. The `live` wrapper and `target/sieve` alias are still available.

`./bloodstream audit-diffs < capture.frames` checks changes and continuity offline. It prints counts, makes no network requests and **does not verify signatures**. Use `serve --verify` for authenticated commits.
