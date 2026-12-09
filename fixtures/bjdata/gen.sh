#!/bin/sh
# Regenerates the BJData conformance fixtures from src/*.json with jdai's jdaiconv (the oracle).
# Usage: JDAICONV=/path/to/jdaiconv ./gen.sh
#   NAME.raw.bjd      jdaiconv --raw           (JSON numbers as jdai reads them)
#   NAME.compact.bjd  jdaiconv --raw --compact (smallest integer types)
#   NAME.nd.bjd       jdaiconv --raw -n        (rectangular numeric lists as N-D typed arrays)
#   typed.bjd         jdaiconv (JData annotations decoded into typed N-D arrays)
#   *.expect.json     jdaiconv's own JSON reading of each .bjd, with --raw
set -e
J=${JDAICONV:-jdaiconv}
cd "$(dirname "$0")"
python3 -c 'import json; print(json.dumps({"long": "a" * 66000, "list": list(range(300))}))' > src/large.json
rm -f out/*; mkdir -p out
for f in src/*.json; do
  n=$(basename "$f" .json)
  if [ "$n" = typed ]; then
    "$J" "$f" out/typed.bjd
  elif [ "$n" = large ]; then
    "$J" --raw "$f" "out/$n.raw.bjd"
  else
    "$J" --raw "$f" "out/$n.raw.bjd"
    "$J" --raw --compact "$f" "out/$n.compact.bjd"
    "$J" --raw -n "$f" "out/$n.nd.bjd"
  fi
done
for b in out/*.bjd; do
  "$J" --raw -t json "$b" "${b%.bjd}.expect.json"
done
# jdai's JData JSON of the typed arrays (annotations, not --raw lists)
"$J" -t json out/typed.bjd out/typed.jdata.json
"$J" --version > out/VERSION
