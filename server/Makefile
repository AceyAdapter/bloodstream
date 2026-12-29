BLOOD ?= ../.toolchain/blood
BIN = target/fanout

.PHONY: check build test
check:
	$(BLOOD) check app
	$(BLOOD) lint app

build:
	mkdir -p target
	$(BLOOD) build fanout.main --opt 3 -o $(BIN)

test:
	node --test test.mjs
