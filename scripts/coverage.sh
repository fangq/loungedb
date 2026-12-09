#!/bin/sh
# Line and region coverage of the workspace's own code by its tests (not doctests), with the
# LLVM tools that come with the Rust toolchain (they must match rustc's LLVM).
#
#   scripts/coverage.sh            # summary per file and in total
#   scripts/coverage.sh html       # also an HTML report in target/cov/html
#   scripts/coverage.sh show FILE  # uncovered lines of one file (of the last run)
#   scripts/coverage.sh missed     # uncovered lines of every file (of the last run)
#   scripts/coverage.sh last       # the summary of the last run, without running again
set -eu
cd "$(dirname "$0")/.."
SYSROOT=$(rustc --print sysroot)
HOST=$(rustc -vV | sed -n 's/^host: //p')
BIN=${LLVM_BIN:-$SYSROOT/lib/rustlib/$HOST/bin}
[ -x "$BIN/llvm-profdata" ] || BIN=$(dirname "$(readlink -f "$(command -v rustc)")")/../lib/rustlib/$HOST/bin
OUT=target/cov
export CARGO_TARGET_DIR=$OUT/build
export RUSTFLAGS="-C instrument-coverage"
export LLVM_PROFILE_FILE="$PWD/$OUT/prof/%p-%m.profraw"
if { [ "${1:-}" != show ] && [ "${1:-}" != missed ] && [ "${1:-}" != last ]; } || [ ! -f "$OUT/merged.profdata" ]; then
    rm -rf "$OUT/prof"
    mkdir -p "$OUT/prof"
    cargo test -q --workspace --tests >/dev/null 2>"$OUT/test.log" || { tail -30 "$OUT/test.log"; exit 1; }
    "$BIN/llvm-profdata" merge -sparse "$OUT"/prof/*.profraw -o "$OUT/merged.profdata"
fi
objects=$(cargo test -q --workspace --tests --no-run --message-format=json 2>/dev/null |
    python3 -I -c 'import json,sys
first = True
for l in sys.stdin:
    m = json.loads(l)
    if m.get("reason") == "compiler-artifact" and m.get("executable") and (m["profile"]["test"] or "bin" in m["target"]["kind"]):
        print(m["executable"] if first else "-object " + m["executable"])
        first = False')
IGNORE='(\.cargo/registry|/rustc/|rustc-[0-9]|/lib/rust|/tests/|/target/)'
case "${1:-}" in
    missed)
        # every uncovered line, under its file's name
        # shellcheck disable=SC2086
        "$BIN/llvm-cov" show -instr-profile="$OUT/merged.profdata" $objects -ignore-filename-regex="$IGNORE" \
            -show-line-counts -format=text | grep -E '^/|^ +[0-9]+\| +0\|' | grep -B1 -E '^ +[0-9]' | grep -v '^--$' || true ;;
    show)
        # shellcheck disable=SC2086
        "$BIN/llvm-cov" show -instr-profile="$OUT/merged.profdata" $objects -ignore-filename-regex="$IGNORE" \
            -show-line-counts -format=text "$PWD/$2" | grep -E '^ +[0-9]+\| +0\|' || true ;;
    html)
        # shellcheck disable=SC2086
        "$BIN/llvm-cov" show -instr-profile="$OUT/merged.profdata" $objects -ignore-filename-regex="$IGNORE" \
            -format=html -output-dir="$OUT/html"
        echo "report: $OUT/html/index.html" ;;
    *)
        # shellcheck disable=SC2086
        "$BIN/llvm-cov" report -instr-profile="$OUT/merged.profdata" $objects -ignore-filename-regex="$IGNORE" ;;
esac
