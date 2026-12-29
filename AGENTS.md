# Working on Bloodstream

Start with the [README](README.md). Run commands from the project root on Linux x86-64.

- `make` builds `./bloodstream`. The first build downloads pinned dependencies. Use `BLOOD_CC=clang-18` if `clang` is unavailable. `./bloodstream --help` and the [offline example](deploy/README.md#check-the-feed) work without a relay.
- For a local install, `make runtime` creates the [standalone package](deploy/README.md). The server listens only on `127.0.0.1`. `serve` connects to a public relay; `--verify` adds identity requests. Use local fixtures for tests. Ask before starting live collection, bulk downloads, a service or a deployment.
- [app/main.blood](app/main.blood) dispatches commands. [app/live.blood](app/live.blood) reads the relay and launches `fanout` from the same binary. [app/events.blood](app/events.blood) converts frames. [server/app](server/app) handles subscriptions, compression and storage. [server/usage.md](server/usage.md) explains the flags and [server/README.md](server/README.md) describes the wire and recovery rules.
- Follow [Development](README.md#development) for the two npm installs and `make test`. `make test-client` also builds the [upstream Go subscriber](comparison/README.md#jetstream-client-interoperability). Node, Go and Zig are development tools. The server uses Blood 0.0.26, [vendored CBOR](pkg/cbor/LICENSE), libsecp256k1 0.7.1 and OpenSSL 3's `libcrypto`.
- Keep captures, identity documents, archives, logs and keys out of Git. Store them outside this tree in a private directory. Keep old trials intact, including failures. Check published numbers with `node server/check-reports.mjs`. [Live samples and replays](benchmarks/README.md) measure different things.

For a full source and test bundle, run `make test`, `comparison/servers/build` (fetches Jetstream and its dictionary licenses), then `make package`. This uses the already built executables. The small runtime package needs none of the comparison tools.
