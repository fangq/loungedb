#!/bin/sh
# PouchDB's own test suites pointed at loungedb, as PouchDB's CI points them at CouchDB
# (SERVER=couchdb-master, CLIENT=node).
#
#   compat/run-pouchdb.sh                   # integration, find and mapreduce
#   compat/run-pouchdb.sh integration       # one of them
#   GREP='replication' compat/run-pouchdb.sh integration   # only matching tests
#   POUCHDB_REF=master KEEP=1 compat/run-pouchdb.sh
#   Q=4 compat/run-pouchdb.sh               # databases of 4 shards
#
# Needs Docker and network access the first time (the node image, a PouchDB clone and its
# npm packages, cached in target/pouchdb). loungedb runs in a container on a private network,
# as in run-elixir.sh. Results: target/pouchdb/<suite>.log, summarized at the end.
set -eu
cd "$(dirname "$0")/.."
ROOT=$PWD
IMAGE=${NODE_IMAGE:-node:22}
HOST_IMAGE=${COUCHDB_IMAGE:-couchdb:3}
REF=${POUCHDB_REF:-master}
NET=lounge-pouch
LOUNGE=lounge-pouch-lounge
RUNNER=lounge-pouch-node
W=$ROOT/target/pouchdb
SUITES=${1:-integration find mapreduce}

cleanup() {
    if [ "${KEEP:-0}" != 1 ]; then
        docker rm -f "$LOUNGE" "$RUNNER" >/dev/null 2>&1 || true
        docker network rm "$NET" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

cargo build -q --release -p loungedb
mkdir -p "$W"
[ -d "$W/pouchdb" ] || git -c advice.detachedHead=false clone -q --depth 1 -b "$REF" https://github.com/pouchdb/pouchdb.git "$W/pouchdb"

# a fresh server per run, with CouchDB's docker defaults (an admin, admin-only new databases)
docker rm -f "$LOUNGE" "$RUNNER" >/dev/null 2>&1 || true
docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
docker run -d --name "$LOUNGE" --network "$NET" --network-alias lounge -e LOUNGEDB_Q="${Q:-}" \
    -v "$ROOT/target/release/loungedb:/usr/local/bin/loungedb:ro" \
    --entrypoint /usr/local/bin/loungedb "$HOST_IMAGE" \
    --data /tmp/lounge-data --bind 0.0.0.0:5984 --admin admin:password ${LOUNGE_LOG:+--log} >/dev/null

for suite in $SUITES; do
    case $suite in
        integration) cmd="npm test" ;;
        find) cmd="TYPE=find PLUGINS=pouchdb-find ADAPTERS=http npm test" ;;
        mapreduce) cmd="TYPE=mapreduce ADAPTERS=http npm test" ;;
        *) echo "unknown suite $suite" >&2; exit 2 ;;
    esac
    echo "== $suite"
    docker run --rm --name "$RUNNER" --network "$NET" -v "$W/pouchdb:/w" -w /w \
        -e HOME=/w/.home -e CI=true -e CLIENT=node -e SERVER=couchdb-master \
        -e COUCH_HOST=http://admin:password@lounge:5984 -e SKIP_MIGRATION=1 -e BAIL=0 \
        -e REPORTER=dot -e GREP="${GREP:-}" -e PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1 \
        -u "$(id -u):$(id -g)" "$IMAGE" sh -euc '
            [ -d node_modules ] || npm clean-install --no-audit --no-fund >/dev/null 2>&1
            [ -f packages/node_modules/pouchdb/lib/index.js ] || npm run build >/dev/null 2>&1
            '"$cmd"'
        ' >"$W/$suite.log" 2>&1 || true
    grep -E "^ +[0-9]+ (passing|failing|pending)" "$W/$suite.log" || tail -5 "$W/$suite.log"
done
