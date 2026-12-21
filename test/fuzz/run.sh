#!/bin/bash
#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Builds the fuzzers and runs each for the given number of seconds.

set -euo pipefail

seconds=${1:-60}
cd "$(dirname "$0")/../.."
out=$PWD/build/fuzz
jobs=$(( ($(nproc) + 1) / 2 ))
mkdir -p "$out"/{failures,parquet,json}

flags=(-std=gnu++26 -O1 -g -fsanitize=fuzzer,address,undefined -fno-sanitize-recover=undefined -I. -Iseastar/include
    -DSEASTAR_SSTRING -DSEASTAR_API_LEVEL=10 -DSEASTAR_SCHEDULING_GROUPS_COUNT=27 -DXXH_PRIVATE_API -ffunction-sections -fdata-sections -Wl,--gc-sections)
for target in parquet json; do
    clang++ "${flags[@]}" test/fuzz/ingest_${target}_fuzzer.cc test/lib/ingest_checks.cc ingest/parquet.cc ingest/parquet_nested.cc utils/utf8.cc \
        -o "$out/ingest_${target}_fuzzer" -llz4 -lzstd -lsnappy -ldeflate -lz &
done
wait -n
wait -n

# Files to start from
cp test/resource/ingest/*.parquet test/resource/ingest/same_rows/*.parquet "$out/parquet/"
for f in test/resource/ingest/nested/*.parquet; do
    cp "$f" "$out/parquet/nested_$(basename "$f")"
done
head -n 5 test/resource/ingest/values.jsonl | split -l 1 - "$out/json/seed-"
echo '{"a":null , "b" : "\ud83d\ude00","key":[1,{"z":null}],"q\"x":-1.5e3,"é":true}' > "$out/json/seed"

cd "$out/failures"
status=0
../ingest_parquet_fuzzer -max_total_time="$seconds" -fork="$jobs" -rss_limit_mb=4096 -max_len=65536 ../parquet > ../parquet.log 2>&1 & parquet=$!
../ingest_json_fuzzer -max_total_time="$seconds" -fork="$jobs" -max_len=2000 ../json > ../json.log 2>&1 & json=$!
wait $parquet || status=1
wait $json || status=1
grep -hE "^#[0-9]+: cov" ../parquet.log | tail -n 1 || true
grep -hE "^#[0-9]+: cov" ../json.log | tail -n 1 || true
if [ $status -ne 0 ]; then
    echo "A fuzzer failed. See $out/*.log and $out/failures."
fi
exit $status
