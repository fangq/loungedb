# loungedb developer tasks.
#
#   make pretty        format all Rust code (cargo fmt)
#   make check-format  fail if anything is not formatted (used by the pre-commit hook and CI)
#   make lint          clippy, warnings as errors
#   make test          all tests
#   make build         debug build of the workspace
#   make hooks         use .githooks/ (format check before each commit)
#   make coverage      test coverage report (scripts/coverage.sh)
#
# Rust tools: the first rustfmt/clippy found on PATH, else RUST_TOOLS (a directory with rustfmt,
# cargo-fmt, cargo-clippy and clippy-driver; default: the distro packages unpacked in ~/.local).
# The distro's rustdoc (/usr/lib/rust-1.91/bin) is used for doctests when it is not on PATH.

RUST_TOOLS ?= $(HOME)/.local/opt/rust-1.91-tools/usr/lib/rust-1.91/bin
RUST_LIBEXEC ?= /usr/lib/rust-1.91/bin

ifeq ($(shell command -v rustfmt 2>/dev/null),)
  ifneq ($(wildcard $(RUST_TOOLS)/rustfmt),)
    export PATH := $(RUST_TOOLS):$(PATH)
  endif
endif
ifeq ($(shell command -v rustdoc 2>/dev/null),)
  ifneq ($(wildcard $(RUST_LIBEXEC)/rustdoc),)
    export RUSTDOC := $(RUST_LIBEXEC)/rustdoc
  endif
endif

CARGO ?= cargo

.PHONY: all pretty check-format lint test build hooks clean coverage

all: check-format lint test

pretty:
	$(CARGO) fmt --all

check-format:
	$(CARGO) fmt --all -- --check

lint:
	$(CARGO) clippy --workspace --all-targets -- -D warnings

test:
	$(CARGO) test --workspace

build:
	$(CARGO) build --workspace

coverage:
	scripts/coverage.sh

hooks:
	git config core.hooksPath .githooks

clean:
	$(CARGO) clean
