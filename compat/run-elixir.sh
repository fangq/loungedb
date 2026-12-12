#!/bin/sh
# CouchDB's own HTTP integration suite (test/elixir, ExUnit) pointed at loungedb.
#
#   compat/run-elixir.sh                      # every test in suite.elixir minus our skip list
#   compat/run-elixir.sh test/elixir/test/basics_test.exs   # extra args go to `mix test`
#   COUCHDB_SRC=/path/to/couchdb KEEP=1 compat/run-elixir.sh
#   Q=4 compat/run-elixir.sh                  # databases of 4 shards
#   CLUSTER=3 Q=6 compat/run-elixir.sh        # three nodes, shards spread over them; the
#                                             # suite talks to the first
#   SUITE=search compat/run-elixir.sh         # the search tests (search.elixir: _search,
#   SUITE=nouveau compat/run-elixir.sh        # Mango text indexes) or nouveau.elixir
#
# Needs Docker and network access the first time (elixir image, hex packages, the gun and jiffy
# sources). The suite is copied from a CouchDB checkout into target/elixir, so the checkout is
# not written to. loungedb runs in a container on a private network, as in run-interop.sh.
set -eu
cd "$(dirname "$0")/.."
ROOT=$PWD
SRC=${COUCHDB_SRC:-/drives/bixi1/users/fangq/git/Temp/couchdb}
IMAGE=${ELIXIR_IMAGE:-elixir:1.18}
HOST_IMAGE=${COUCHDB_IMAGE:-couchdb:3}
NET=lounge-elixir
LOUNGE=lounge-elixir-lounge
RUNNER=lounge-elixir-mix
W=$ROOT/target/elixir

CLUSTER=${CLUSTER:-1}
# the containers of the other nodes
others() {
    i=2
    while [ "$i" -le "$CLUSTER" ]; do
        echo "$LOUNGE-$i"
        i=$((i + 1))
    done
}

cleanup() {
    if [ "${KEEP:-0}" != 1 ]; then
        docker rm -f "$LOUNGE" "$RUNNER" $(others) >/dev/null 2>&1 || true
        docker network rm "$NET" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

cargo build -q --release -p loungedb

# The suite and its mix project, refreshed on every run; dependencies are cached.
mkdir -p "$W/src"
rm -rf "$W/test"
mkdir -p "$W/test"
cp -r "$SRC/test/elixir" "$W/test/elixir"
cp "$ROOT/compat/skip-loungedb.elixir" "$W/test/elixir/test/config/skip-loungedb.elixir"
# test/elixir/lib/utils.ex extracts records from this header at compile time.
mkdir -p "$W/src/couch"
rm -rf "$W/src/couch/include"
cp -r "$SRC/src/couch/include" "$W/src/couch/include"
# credo and excoveralls are only for linting and coverage of CouchDB itself.
sed -e '/:excoveralls/d' -e '/:credo,/d' -e 's/{:junit_formatter, "~> 3.4", only: \[:dev, :test, :integration\]},/{:junit_formatter, "~> 3.4", only: [:dev, :test, :integration]}/' \
    "$SRC/mix.exs" >"$W/mix.exs"
[ -d "$W/src/gun" ] || git -c advice.detachedHead=false clone -q --depth 1 -b CouchDB-2.8.0-1 https://github.com/apache/couchdb-gun.git "$W/src/gun"
[ -d "$W/src/cowlib" ] || git -c advice.detachedHead=false clone -q --depth 1 -b 2.22.0 https://github.com/apache/couchdb-cowlib.git "$W/src/cowlib"
[ -d "$W/src/jiffy" ] || git -c advice.detachedHead=false clone -q --depth 1 -b 2.1.0 https://github.com/apache/couchdb-jiffy.git "$W/src/jiffy"
# JwtAuthTest signs its tokens with CouchDB's own jwtf (and b64url), from the checkout
for app in b64url jwtf; do
    [ -d "$W/src/$app" ] || cp -r "$SRC/src/$app" "$W/src/$app"
done

# the suite addresses /_node/node1@127.0.0.1, the node name of CouchDB's dev cluster, and
# CouchDB's `make elixir` runs it with default_security=admin_local and iterations=9, and
# test/elixir/test/config/test-config.ini turns on the jwt and proxy handlers
cat >"$W/lounge.ini" <<'EOF'
[couchdb]
node_name = node1@127.0.0.1
default_security = admin_local

[chttpd]
authentication_handlers = jwt, proxy, cookie, default

[chttpd_auth]
iterations = 9
EOF
# Q=4: new databases get 4 shards (as CouchDB's cluster gives them q=2 by default)
if [ -n "${Q:-}" ] || [ "$CLUSTER" -gt 1 ]; then printf '\n[cluster]\nq = %s\n' "${Q:-$CLUSTER}" >>"$W/lounge.ini"; fi
# CLUSTER=3: nodes node1@127.0.0.1 (alias lounge), node2@127.0.0.1 (lounge2), ... as CouchDB's
# dev cluster names them, each with the others in [cluster] nodes
if [ "$CLUSTER" -gt 1 ]; then
    nodes=""
    i=1
    while [ "$i" -le "$CLUSTER" ]; do
        host=lounge; [ "$i" -gt 1 ] && host=lounge$i
        nodes="$nodes${nodes:+, }node$i@127.0.0.1=http://$host:15984"
        i=$((i + 1))
    done
    printf 'nodes = %s\nsecret = %s\n' "$nodes" "elixir-cluster-$(date +%s)" >>"$W/lounge.ini"
fi

docker rm -f "$LOUNGE" "$RUNNER" $(others) >/dev/null 2>&1 || true
docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
i=1
while [ "$i" -le "$CLUSTER" ]; do
    name=$LOUNGE; host=lounge
    if [ "$i" -gt 1 ]; then name=$LOUNGE-$i; host=lounge$i; fi
    sed "s/^node_name = .*/node_name = node$i@127.0.0.1/" "$W/lounge.ini" >"$W/lounge$i.ini"
    docker run -d --name "$name" --network "$NET" --network-alias "$host" \
        -v "$ROOT/target/release/loungedb:/usr/local/bin/loungedb:ro" -v "$W/lounge$i.ini:/etc/lounge.ini:ro" \
        --entrypoint /usr/local/bin/loungedb "$HOST_IMAGE" \
        --config /etc/lounge.ini --data /tmp/lounge-data --bind 0.0.0.0:15984 --admin adm:pass ${LOUNGE_LOG:+--log} >/dev/null
    i=$((i + 1))
done

docker run --rm --name "$RUNNER" --network "$NET" -v "$W:/w" -w /w \
    -e MIX_ENV=integration -e ELIXIR_ERL_OPTIONS=+fnu -e EX_COUCH_URL=http://lounge:15984 \
    -e EX_USERNAME=adm -e EX_PASSWORD=pass -e SUITE="${SUITE:-suite}" -e HOME=/w/.home -u "$(id -u):$(id -g)" "$IMAGE" sh -euc '
        mix local.hex --force --if-missing >/dev/null
        mix local.rebar --force --if-missing >/dev/null
        # gun and cowlib go on the code path as plain ebin dirs (see mix.exs).
        for app in cowlib gun; do
            if [ ! -f src/$app/ebin/$app.beam ]; then
                mkdir -p src/$app/ebin
                erlc -o src/$app/ebin -I src/$app/include -pa src/cowlib/ebin src/$app/src/*.erl
                [ -f src/$app/ebin/$app.app ] || erl -noshell -eval "
                    {ok,[{application,A,P}]} = file:consult(\"src/$app/src/$app.app.src\"),
                    Ms = [list_to_atom(filename:basename(F, \".beam\")) || F <- filelib:wildcard(\"src/$app/ebin/*.beam\")],
                    P2 = lists:keystore(modules, 1, P, {modules, Ms}),
                    file:write_file(\"src/$app/ebin/$app.app\", io_lib:format(\"~p.~n\", [{application,A,P2}])),
                    halt()."
            fi
        done
        mix deps.get >/dev/null
        mix compile >/dev/null
        until curl -sf http://lounge:15984/_up >/dev/null 2>&1; do sleep 0.5; done
        # --trace alone makes the test timeout infinite: a hung test would stop the run
        mix test --trace --timeout 120000 --include test/elixir/test/config/$SUITE.elixir \
            --exclude test/elixir/test/config/skip-loungedb.elixir "$@"
    ' mix "$@"
