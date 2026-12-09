#!/bin/sh
# Replication between a real CouchDB 3 and loungedb, in two Docker containers on a private
# network (ports published on 127.0.0.1 only), then torn down.
#
#   compat/run-interop.sh            # builds loungedb, runs compat/interop.py
#   KEEP=1 compat/run-interop.sh     # leave the containers running afterwards
#
# loungedb runs in a container too (the binary mounted read-only into the couchdb image) so
# that CouchDB reaches it whatever the host firewall does with the Docker bridge.
set -eu
cd "$(dirname "$0")/.."
IMAGE=${COUCHDB_IMAGE:-couchdb:3}
NET=lounge-interop
COUCH=lounge-interop-couch
LOUNGE=lounge-interop-lounge
CPORT=${COUCH_PORT:-15984}
LPORT=${LOUNGE_PORT:-15985}

cleanup() {
    if [ "${KEEP:-0}" != 1 ]; then
        docker rm -f "$COUCH" "$LOUNGE" >/dev/null 2>&1 || true
        docker network rm "$NET" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

cargo build -q -p loungedb
docker rm -f "$COUCH" "$LOUNGE" >/dev/null 2>&1 || true
docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
docker run -d --name "$COUCH" --network "$NET" --network-alias couch -p "127.0.0.1:$CPORT:5984" \
    -e COUCHDB_USER=adm -e COUCHDB_PASSWORD=pass "$IMAGE" >/dev/null
docker run -d --name "$LOUNGE" --network "$NET" --network-alias lounge -p "127.0.0.1:$LPORT:5985" \
    -v "$PWD/target/debug/loungedb:/usr/local/bin/loungedb:ro" --entrypoint /usr/local/bin/loungedb "$IMAGE" \
    --data /tmp/lounge-data --bind 0.0.0.0:5985 --admin adm:pass --log >/dev/null
for i in $(seq 1 60); do
    curl -sf "http://127.0.0.1:$CPORT/_up" >/dev/null && curl -sf "http://127.0.0.1:$LPORT/_up" >/dev/null && break
    sleep 1
done
for db in _users _replicator; do
    curl -s -u adm:pass -X PUT "http://127.0.0.1:$CPORT/$db" >/dev/null
done
python3 -I compat/interop.py "http://adm:pass@127.0.0.1:$CPORT" "http://adm:pass@127.0.0.1:$LPORT" "http://adm:pass@lounge:5985" "http://adm:pass@couch:5984"
