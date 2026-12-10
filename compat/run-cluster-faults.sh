#!/bin/sh
# Three loungedb nodes in Docker, a database with three copies of each shard, and a node
# stopped while writes go on (docs/clustering.md, step 3):
#
#   1. a database of 4 shards, 3 copies (one on each node); 100 documents through node 1
#   2. node 3 stopped (its container); 50 more documents and 10 updates through node 1;
#      reads through node 2
#   3. node 3 started again; internal replication brings its copies up to date
#   4. nodes 1 and 2 stopped: node 3 alone has every document and update
#
#   compat/run-cluster-faults.sh            # KEEP=1 leaves the containers
set -eu
cd "$(dirname "$0")/.."
ROOT=$PWD
HOST_IMAGE=${COUCHDB_IMAGE:-couchdb:3}
NET=lounge-faults
W=$ROOT/target/faults
SECRET="faults-$(date +%s)"

cleanup() {
    if [ "${KEEP:-0}" != 1 ]; then
        docker rm -f lounge-f1 lounge-f2 lounge-f3 lounge-fc >/dev/null 2>&1 || true
        docker network rm "$NET" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

cargo build -q --release -p loungedb
mkdir -p "$W"
docker rm -f lounge-f1 lounge-f2 lounge-f3 lounge-fc >/dev/null 2>&1 || true
docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
for i in 1 2 3; do
    cat >"$W/node$i.ini" <<EOF
[couchdb]
node_name = n$i@faults

[cluster]
nodes = n1@faults=http://f1:5984, n2@faults=http://f2:5984, n3@faults=http://f3:5984
secret = $SECRET
sync_interval_ms = 500
EOF
    docker run -d --name "lounge-f$i" --network "$NET" --network-alias "f$i" \
        -v "$ROOT/target/release/loungedb:/usr/local/bin/loungedb:ro" -v "$W/node$i.ini:/etc/lounge.ini:ro" \
        --entrypoint /usr/local/bin/loungedb "$HOST_IMAGE" \
        --config /etc/lounge.ini --data /tmp/data --bind 0.0.0.0:5984 --admin adm:pass >/dev/null
done
# a client next to them
docker run -d --name lounge-fc --network "$NET" --entrypoint sleep "$HOST_IMAGE" 3600 >/dev/null

c() { docker exec lounge-fc curl -s -u adm:pass "$@"; }
wait_up() { until c -o /dev/null -f "http://$1:5984/_up"; do sleep 0.3; done; }
field() { python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }
fail() { echo "FAIL: $*"; exit 1; }

for h in f1 f2 f3; do wait_up $h; done
echo "== 1. a database of 4 shards, 3 copies; 100 documents through node 1"
c -X PUT "http://f1:5984/r?q=4&n=3" >/dev/null
docs=$(python3 -c "import json; print(json.dumps({'docs': [{'_id': 'd%03d' % i, 'n': i} for i in range(100)]}))")
c -X POST -H 'content-type: application/json' -d "$docs" http://f1:5984/r/_bulk_docs >/dev/null
for i in 1 2 3; do
    n=$(docker exec "lounge-f$i" sh -c 'ls /tmp/data/shards/*/ | grep -c redb')
    echo "   node $i holds $n shard files"
    [ "$n" = 4 ] || fail "node $i should hold a copy of every range"
done

echo "== 2. node 3 stopped; 50 more documents and 10 updates through node 1"
docker stop -t 1 lounge-f3 >/dev/null
more=$(python3 -c "import json; print(json.dumps({'docs': [{'_id': 'd%03d' % i, 'n': i} for i in range(100, 150)]}))")
c -X POST -H 'content-type: application/json' -d "$more" http://f1:5984/r/_bulk_docs >/dev/null
for i in 0 1 2 3 4 5 6 7 8 9; do
    rev=$(c "http://f1:5984/r/d00$i" | field '["_rev"]')
    c -X PUT -H 'content-type: application/json' -d "{\"_rev\":\"$rev\",\"n\":\"updated\"}" "http://f1:5984/r/d00$i" >/dev/null
done
count=$(c http://f2:5984/r | field '["doc_count"]')
echo "   node 2 counts $count documents"
[ "$count" = 150 ] || fail "node 2 should count 150"

echo "== 3. node 3 back; internal replication"
docker start lounge-f3 >/dev/null
wait_up f3
sleep 4

echo "== 4. nodes 1 and 2 stopped: node 3 alone"
docker stop -t 1 lounge-f1 lounge-f2 >/dev/null
count=$(c http://f3:5984/r | field '["doc_count"]')
echo "   node 3 counts $count documents"
[ "$count" = 150 ] || fail "node 3 should count 150 on its own"
v=$(c http://f3:5984/r/d005 | field '["n"]')
[ "$v" = updated ] || fail "node 3 should have the update of d005 (has $v)"
v=$(c http://f3:5984/r/d149 | field '["n"]')
[ "$v" = 149 ] || fail "node 3 should have d149 (has $v)"
rows=$(c "http://f3:5984/r/_all_docs" | field '["total_rows"]')
[ "$rows" = 150 ] || fail "node 3 should list 150 (lists $rows)"
echo "PASS: node 3 caught up with everything written while it was stopped"
