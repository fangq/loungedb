#!/bin/sh
# Fuzzes loungedb's parsers with cargo-fuzz (libFuzzer) in a nightly-Rust Docker container.
#
#   compat/run-fuzz.sh                 # every target, 60 s each
#   compat/run-fuzz.sh http 600        # one target, 600 s
#   SECS=300 compat/run-fuzz.sh        # every target, 300 s each
#
# Targets are in fuzz/fuzz_targets. The corpus grows in target/fuzz/corpus/<target> (seeded
# from fixtures/ on the first run); inputs that crash land in fuzz/artifacts/<target>, to be
# turned into regression tests. cargo-fuzz and the toolchain's downloads are cached in
# target/fuzz/cargo. Needs Docker, and network access the first time.
set -eu
cd "$(dirname "$0")/.."
ROOT=$PWD
IMAGE=${FUZZ_IMAGE:-rustlang/rust:nightly}
ALL="bjdata_decode json_doc stored jdata lenient http collate"
TARGETS=${1:-$ALL}
SECS=${2:-${SECS:-60}}
W=$ROOT/target/fuzz
mkdir -p "$W/cargo" "$W/corpus" fuzz/artifacts

# seeds: the BJData and JData fixtures, and a few documents and requests
for t in $ALL; do mkdir -p "$W/corpus/$t"; done
seed() { printf '%s' "$2" >"$W/corpus/$1/seed-$3"; }
if [ -z "$(ls -A "$W/corpus/bjdata_decode")" ]; then
    cp fixtures/bjdata/out/*.bjd "$W/corpus/bjdata_decode/" 2>/dev/null || true
    cp fixtures/jdata/*.bjd "$W/corpus/bjdata_decode/" 2>/dev/null || true
    for f in fixtures/bjdata/src/*.json fixtures/jdata/*.json; do
        [ -f "$f" ] && cp "$f" "$W/corpus/json_doc/$(basename "$f")"
    done
    for f in fixtures/jdata/*.json; do
        [ -f "$f" ] && { tr -d '\n' <"$f"; printf '\n'; } >"$W/corpus/jdata/$(basename "$f")"
    done
    seed json_doc '{"_id":"a","_rev":"1-abc","_attachments":{"t":{"data":"aGk="}},"x":{"$gt":1}}' 1
    seed collate '[1,"a",{"b":null}]
["A",2.5,true]' 1
    seed collate '"é"
"e"' 2
    seed lenient 'GET /db/_all_docs?key="a" HTTP/1.1
Content-Length: 3

abcPUT /x?<y> HTTP/1.1

' 1
    seed http 'doc
accept: application/json

' 1
    seed http '_find
content-type: application/json

{"selector":{"a":{"$gt":0}},"sort":["a"],"fields":["a"]}' 2
    seed http '_design/d/_view/v?group=true&startkey=0' 3
    seed http '_bulk_docs
content-type: application/json

{"docs":[{"_id":"x","_attachments":{"t.txt":{"content_type":"text/plain","data":"aGVsbG8="}}}]}' 4
fi

docker run --rm -v "$ROOT:/src" -w /src/fuzz -e CARGO_HOME=/src/target/fuzz/cargo \
    -e CARGO_TARGET_DIR=/src/target/fuzz/build -u "$(id -u):$(id -g)" "$IMAGE" sh -euc '
        [ -x "$CARGO_HOME/bin/cargo-fuzz" ] || cargo install --locked cargo-fuzz
        export PATH="$CARGO_HOME/bin:$PATH"
        for t in '"$TARGETS"'; do
            echo "== $t ('"$SECS"' s)"
            mkdir -p "artifacts/$t"
            dict=""
            [ -f "$t.dict" ] && dict="-dict=$t.dict"
            cargo fuzz run "$t" "/src/target/fuzz/corpus/$t" -- $dict \
                -max_total_time='"$SECS"' -rss_limit_mb=2048 -timeout=20 -max_len=65536 \
                -artifact_prefix="artifacts/$t/" -print_final_stats=1 2>&1 | grep -E "^error|stat::number_of_executed_units|ERROR|panicked|SUMMARY|Test unit written|crash-|leak-|oom-|timeout-" || true
        done
    '
echo "artifacts:"; find fuzz/artifacts -type f | head -50
