#!/bin/sh
# Head-to-head benchmark of CouchDB 3 and loungedb over HTTP (crates/http/examples/h2h.rs),
# and their file sizes before and after compaction.
#
#   compat/run-h2h.sh                 # 3 rounds; results in target/h2h/results.jsonl
#   ROUNDS=1 compat/run-h2h.sh
#
# Both servers run in the same image (couchdb:3; loungedb's binary mounted into it) on the
# same CPUs, with the same limits (compat/h2h.ini), and the client runs in a third container
# on other CPUs, all on one private Docker network: no published ports, no proxy. Only the
# server under test runs; the other is paused. Each round runs every test on CouchDB, then
# on loungedb; compat/h2h-report.py keeps the best of the rounds.
set -eu
cd "$(dirname "$0")/.."
IMAGE=${COUCHDB_IMAGE:-couchdb:3}
NET=lounge-h2h
COUCH=lounge-h2h-couch
LOUNGE=lounge-h2h-lounge
CLIENT=lounge-h2h-client
SERVER_CPUS=${SERVER_CPUS:-0-3,8-11}
CLIENT_CPUS=${CLIENT_CPUS:-4-7,12-15}
ROUNDS=${ROUNDS:-3}
OUT=target/h2h/results.jsonl

cleanup() {
    docker rm -f "$COUCH" "$LOUNGE" "$CLIENT" >/dev/null 2>&1 || true
    docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT

cargo build -q --release -p loungedb
cargo build -q --release -p lounge-http --example h2h
mkdir -p target/h2h/bin
# copies, so that a rebuild during the run does not change what is measured
cp target/release/loungedb target/release/examples/h2h target/h2h/bin/
: >"$OUT"
cleanup
docker network create "$NET" >/dev/null
docker run -d --name "$COUCH" --network "$NET" --cpuset-cpus "$SERVER_CPUS" \
    -e COUCHDB_USER=adm -e COUCHDB_PASSWORD=pass \
    -v "$PWD/compat/h2h.ini:/h2h.ini:ro" --entrypoint sh "$IMAGE" \
    -c 'cp /h2h.ini /opt/couchdb/etc/local.d/zz-h2h.ini && exec /docker-entrypoint.sh /opt/couchdb/bin/couchdb' >/dev/null
docker run -d --name "$LOUNGE" --network "$NET" --cpuset-cpus "$SERVER_CPUS" \
    -v "$PWD/target/h2h/bin/loungedb:/usr/local/bin/loungedb:ro" \
    -v "$PWD/compat/h2h.ini:/etc/h2h.ini:ro" \
    --entrypoint /usr/local/bin/loungedb "$IMAGE" \
    --config /etc/h2h.ini --data /tmp/lounge-data --bind 0.0.0.0:5984 --admin adm:pass >/dev/null
docker run -d --name "$CLIENT" --network "$NET" --cpuset-cpus "$CLIENT_CPUS" \
    -v "$PWD/target/h2h/bin/h2h:/usr/local/bin/h2h:ro" --entrypoint sleep "$IMAGE" infinity >/dev/null
for host in "$COUCH" "$LOUNGE"; do
    for i in $(seq 1 60); do
        docker exec "$CLIENT" curl -sf "http://$host:5984/_up" >/dev/null 2>&1 && break
        sleep 1
    done
done
for db in _users _replicator; do
    docker exec "$CLIENT" curl -s -u adm:pass -X PUT "http://$COUCH:5984/$db" >/dev/null
done
docker exec "$CLIENT" curl -s "http://$COUCH:5984/" && docker exec "$CLIENT" curl -s "http://$LOUNGE:5984/"

# only the server under test runs
only() {
    for c in "$COUCH" "$LOUNGE"; do
        if [ "$c" = "$1" ]; then docker unpause "$c" >/dev/null 2>&1 || true
        else docker pause "$c" >/dev/null 2>&1 || true; fi
    done
    sleep 2
}
only "$COUCH"; docker exec "$CLIENT" h2h load couchdb "http://$COUCH:5984" >>"$OUT"
only "$LOUNGE"; docker exec "$CLIENT" h2h load loungedb "http://$LOUNGE:5984" >>"$OUT"
# compaction, after the load and again after the rounds' updates
only "$COUCH"; docker exec "$CLIENT" h2h compact couchdb "http://$COUCH:5984" "after the load" >>"$OUT"
only "$LOUNGE"; docker exec "$CLIENT" h2h compact loungedb "http://$LOUNGE:5984" "after the load" >>"$OUT"
for r in $(seq 1 "$ROUNDS"); do
    only "$COUCH"; docker exec "$CLIENT" h2h run couchdb "http://$COUCH:5984" "$r" >>"$OUT"
    only "$LOUNGE"; docker exec "$CLIENT" h2h run loungedb "http://$LOUNGE:5984" "$r" >>"$OUT"
done
only "$COUCH"; docker exec "$CLIENT" h2h compact couchdb "http://$COUCH:5984" "after the rounds" >>"$OUT"
only "$LOUNGE"; docker exec "$CLIENT" h2h compact loungedb "http://$LOUNGE:5984" "after the rounds" >>"$OUT"
python3 -I compat/h2h-report.py "$OUT"
