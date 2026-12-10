#!/usr/bin/env bash
# Builds Apache Fauxton, CouchDB's web interface, into share/www, which loungedb serves at
# /_utils (`[chttpd] docroot`, or COUCHDB_FAUXTON_DOCROOT, else ./share/www).
#
#   scripts/build-fauxton.sh            # the version CouchDB pins (FAUXTON_VERSION to change)
#
# The source is cloned into target/fauxton and built in a node:20 container (Fauxton needs
# Node 20 or later), as CouchDB's `make fauxton` builds it (npm install, grunt release).
set -euo pipefail
VERSION=${FAUXTON_VERSION:-v1.3.9}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
SRC=$ROOT/target/fauxton
OUT=$ROOT/share/www
if [ ! -d "$SRC/.git" ]; then
    git clone --quiet --depth 1 --branch "$VERSION" https://github.com/apache/couchdb-fauxton "$SRC"
fi
docker run --rm -u "$(id -u):$(id -g)" -e HOME=/tmp -v "$SRC:/src" -w /src node:20 \
    sh -c 'npm install --no-audit --no-fund && ./node_modules/grunt-cli/bin/grunt release'
rm -rf "$OUT"
mkdir -p "$OUT"
cp -r "$SRC/dist/release/." "$OUT/"
echo "Fauxton $VERSION built into $OUT"
