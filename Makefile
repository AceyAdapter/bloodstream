BLOOD ?= .toolchain/blood
BIN = target/bloodstream

.PHONY: build check test relay native dictionary package toolchain
toolchain: .toolchain/blood

.toolchain/blood:
	test "$$(uname -sm)" = 'Linux x86_64'
	mkdir -p .toolchain
	curl --retry 2 -fsSL https://github.com/anomalyco/blood/releases/download/v0.0.26/blood-0.0.26-linux-x86_64.tar.gz -o .toolchain/linux.tar.gz
	echo '48d8559540831112ae35d5699db990eec5176566eee8e3ac29505fd34e62c1e6  .toolchain/linux.tar.gz' | sha256sum -c -
	tar -xzf .toolchain/linux.tar.gz -C .toolchain
	rm .toolchain/linux.tar.gz

dictionary: target/v2.zdict

target/v2.zdict:
	mkdir -p target
	curl -fsSL https://raw.githubusercontent.com/bluesky-social/jetstream/ac0b08fbc23dba3a101d7b6253b31fadd3d3858b/internal/subscribe/dictionaries/subscribe_events_20260811.zdict -o $@.tmp
	echo "f631a689a829b84b042ba45bcd7a7c2f792467192c5832fcfc1fc48afbec96aa  $@.tmp" | sha256sum -c -
	mv $@.tmp $@

.DEFAULT_GOAL := build

# Package the tested executables and source tree using an explicit file list.
# Only rewrite archive member names; preserve relative symlink targets.
package: dictionary
	echo "f631a689a829b84b042ba45bcd7a7c2f792467192c5832fcfc1fc48afbec96aa  target/v2.zdict" | sha256sum -c -
	tar --sort=name --owner=0 --group=0 --numeric-owner --mtime=@0 \
	  --transform='flags=r;s|^\.toolchain/|licenses/blood/|;s|^comparison/\.cache/upstream/|licenses/jetstream/|;s|^|bloodstream/|' \
	  -czf target/bloodstream-linux-x86_64.tar.gz.tmp \
	  Makefile .gitignore workspace.blood bloodstream live app/*.blood pkg/cbor/*.blood pkg/cbor/LICENSE pkg/cbor/README.md \
	  ingest/client/*.blood ingest/setup server/app/*.blood server/workspace.blood server/Makefile \
	  server/*.mjs server/package*.json server/README.md *.mjs *.md package*.json benchmarks/*.json benchmarks/*.md \
	  comparison/.gitignore comparison/README.md comparison/build comparison/run comparison/go-local \
	  comparison/go.mod comparison/go.sum comparison/*.go comparison/decode.go.in comparison/servers/build \
	  comparison/servers/fixture.go.in comparison/stream/replay.zig comparison/stream/compare.mjs \
	  .toolchain/LICENSE .toolchain/THIRD-PARTY-NOTICES.md .toolchain/UNICODE-LICENSE.txt \
	  comparison/.cache/upstream/LICENSE-DUAL comparison/.cache/upstream/LICENSE-MIT comparison/.cache/upstream/LICENSE-APACHE \
	  target/bloodstream target/relay target/sieve target/v2.zdict server/target/fanout
	mv target/bloodstream-linux-x86_64.tar.gz.tmp target/bloodstream-linux-x86_64.tar.gz
	sha256sum target/bloodstream-linux-x86_64.tar.gz

build: pkg/http/package.blood
	mkdir -p target
	$(BLOOD) build sieve.main --opt 3 -o $(BIN)
	ln -sf bloodstream target/sieve
	ln -sf target/bloodstream bloodstream

check: pkg/http/package.blood
	$(BLOOD) check app
	$(BLOOD) lint app

test: check native dictionary
	$(BLOOD) test --release app
	npm test
	$(MAKE) -C server test

pkg/http/package.blood:
	bash ingest/setup

relay: pkg/http/package.blood
	mkdir -p target
	$(BLOOD) build relay.main --opt 3 -o target/relay

native: build relay
	$(BLOOD) check ingest/client
	$(BLOOD) lint ingest/client
	$(MAKE) -C server BLOOD="$(if $(findstring /,$(BLOOD)),$(abspath $(BLOOD)),$(BLOOD))" check build
