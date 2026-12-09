#!/bin/sh
# JData documents written by jdai's jdaiconv, for loungedb's round-trip tests.
# Usage: JDAICONV=/path/to/jdaiconv ./gen.sh
set -e
J=${JDAICONV:-jdaiconv}
cd "$(dirname "$0")"
python3 -c '
import json, math
n = 32
vol = [[[round(math.sin(i * 0.3) * math.cos(j * 0.2) * 100 + k) for k in range(n)] for j in range(n)] for i in range(n)]
json.dump({"_id": "vol", "subject": "sub-01", "meta": {"units": "mm", "voxel": [1, 1, 1.5]}, "vol": vol}, open("plain.json", "w"))
'
"$J" -n -z zlib --chunks 16,16,16 plain.json vol_zlib_chunks.json
"$J" -n -z zstd --chunks 16,16,16 --shuffle plain.json vol_zstd_chunks.json
"$J" -n -z zlib -m 0 plain.json vol_zlib_single.json
# the same document in BJData: _ArrayZipData_ as byte arrays instead of base64
"$J" -n -z zlib --chunks 16,16,16 plain.json vol_zlib_chunks.bjd
rm plain.json
"$J" --version > VERSION
