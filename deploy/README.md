# Run Bloodstream on a Linux host

Use a trusted machine where your app can connect to `127.0.0.1:6008`. Anyone on that machine can subscribe. Keep the port private. Bloodstream is experimental and serves plain WebSockets without authentication.

## Copy the server

If you've built from source, you can run `./bloodstream serve` from the project root. To move it to a second machine, run `make runtime` there. On Ubuntu 24.04 use `make runtime BLOOD_CC=clang-18`. Copy `target/bloodstream-runtime-linux-x86_64.tar.gz` and compare its `sha256sum` with the one printed by Make.

The host needs Linux x86-64 (Haswell or Zen or newer), a compatible glibc, OpenSSL 3's `libcrypto.so.3`, CA certificates and `/proc`. Build on the same distribution as the host if possible. On Ubuntu 24.04 the runtime packages are `libssl3t64` and `ca-certificates`.

Extract the archive in an empty directory:

```sh
tar -xzf bloodstream-runtime-linux-x86_64.tar.gz
cd bloodstream
./bloodstream --help
```

The server starts a second copy of itself via `/proc/self/exe` to handle subscribers. The package includes both roles in one executable. Compression is optional: if needed, run `make dictionary` in the source tree, copy `target/v2.zdict` to the host and pass `--dictionary /path/to/v2.zdict`.

## Check the feed

For a live feed, run `./bloodstream serve --reconnect`. It opens an outbound connection to `wss://bsky.network` and prints the local WebSocket URL on stderr.

For an **offline** check, run this instead. It waits for a subscriber, sends one synthetic post and exits.

```sh
printf '%s\n' '{"$type":"message","payload":{"$type":"network.bsky.jetstream.subscribeEvents#commit","did":"did:plc:example","collection":"app.bsky.feed.post","record":{"text":"Hello from Bloodstream"}}}' |
  ./bloodstream fanout --v2 --wait
```

In another terminal on the same host, use Node 24 as a client. The offline check should print `Hello from Bloodstream` once.

```sh
node -e '
  const ws = new WebSocket("ws://127.0.0.1:6008/xrpc/network.bsky.jetstream.subscribeEvents?collections=app.bsky.feed.post&kinds=commit")
  ws.onmessage = ({data}) => {
    const text = JSON.parse(data).payload.record?.text
    if (text !== undefined) console.log(JSON.stringify(text))
  }
'
```

If the socket opens but no live events arrive, check stderr for upstream errors. The listening URL alone only confirms that the local port opened. Browser clients send an `Origin` header and are rejected. If another process owns port 6008, use `--port 6009` and change the URL to match.

## Optional systemd user service

Stop the foreground server first. From the source root or extracted directory, review [the unit](bloodstream.service) and install it as your own user:

```sh
install -Dm755 ./bloodstream ~/.local/bin/bloodstream
install -Dm644 deploy/bloodstream.service ~/.config/systemd/user/bloodstream.service
systemctl --user daemon-reload
systemctl --user start bloodstream
journalctl --user -u bloodstream -n 20
```

Run the subscriber above to check delivery. `systemctl --user stop bloodstream` stops it. To start it with your user session, use `systemctl --user enable bloodstream`; undo that with `systemctl --user disable --now bloodstream`.

The unit runs `serve --reconnect` with signature checks and storage off. A process restart starts at the live tip, so your app can miss events. Subscribers need to reconnect too. If you need history, read the verified restart instructions in `server/usage.md` in the source tree before enabling persistence. Never put `--init-resume` in a restarting service.
