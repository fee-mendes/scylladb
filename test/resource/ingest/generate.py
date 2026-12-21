#!/usr/bin/env python3
# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

"""Generates the files of this directory. They are checked in because the
toolchain has no library that writes Parquet. To regenerate them:

    pip install pyarrow duckdb && ./generate.py

values.jsonl holds the rows, one per line, as INSERT JSON takes them. Each
file in same_rows/ holds the same rows in another variant of Parquet.
nested.jsonl and nested/ are the same for lists, maps and structures."""

import datetime
import decimal
import json
import os
import random
import uuid

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

here = os.path.dirname(os.path.abspath(__file__))
os.makedirs(f"{here}/same_rows", exist_ok=True)
rnd = random.Random(7)
ROWS = 150

words = ["plain", "comma, inside", 'quote " here', "line\nbreak", "tab\tx", "back\\slash", "é漢字🙂", "}{][", '\\"', "",
         " lead", "null", "x" * 300, "\\\\\\", "\u0001ctl", "a\r\nb"]
# Where the length of a varint changes.
varints = [0, -1, 127, 128, -128, -129, 255, 256, -256, -257, 32767, 32768, -32768, -32769, 2**62, -2**62]
epoch = datetime.datetime(1970, 1, 1)


def maybe(value):
    return None if rnd.random() < .12 else value


def row(i):
    return dict(
        pk=i // 3,
        ck=f"{rnd.choice(words)}-{i}",
        i8=maybe(rnd.choice([-128, 127, rnd.randrange(-128, 128)])),
        i16=maybe(rnd.choice([-2**15, 2**15 - 1, rnd.randrange(-2**15, 2**15)])),
        i32=maybe(rnd.choice([-2**31, 2**31 - 1, rnd.randrange(-2**31, 2**31)])),
        i64=maybe(rnd.choice([-2**63, 2**63 - 1, rnd.randrange(-2**63, 2**63)])),
        vi=varints[i] if i < len(varints) else maybe(rnd.randrange(-2**62, 2**62)),
        f=maybe(rnd.randrange(-2**20, 2**20) / 256),
        d=maybe(rnd.choice([0.0, 1e300, 5e-324, rnd.random() * 10 ** rnd.randrange(-20, 20)])),
        de=maybe(decimal.Decimal(rnd.randrange(-10**17, 10**17)).scaleb(-4)),
        b=maybe(rnd.random() < .5),
        t=maybe(rnd.choice(words)),
        a=maybe(f"ascii {rnd.randrange(50)}"),
        bl=maybe(rnd.randbytes(rnd.randrange(1, 20))),
        u=maybe(uuid.UUID(int=rnd.getrandbits(128))),
        ts=maybe(epoch + datetime.timedelta(milliseconds=rnd.randrange(-10**12, 4 * 10**12))),
        dd=maybe(datetime.date(1900, 1, 1) + datetime.timedelta(days=rnd.randrange(60000))),
        tm=maybe((datetime.datetime.min + datetime.timedelta(microseconds=rnd.randrange(86400 * 10**6))).time()),
        ip=maybe(rnd.choice([f"10.0.0.{rnd.randrange(255)}", f"2001:db8::{rnd.randrange(1, 9999):x}"])))


rows = [row(i) for i in range(ROWS)]


def as_json(v):
    if isinstance(v, bytes):
        return "0x" + v.hex()
    if isinstance(v, datetime.datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S.") + f"{v.microsecond // 1000:03}Z"
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    return str(v)


with open(f"{here}/values.jsonl", "w") as f:
    for r in rows:
        f.write(json.dumps({k: as_json(v) for k, v in r.items()}) + "\n")

types = dict(pk=pa.int64(), ck=pa.string(), i8=pa.int8(), i16=pa.int16(), i32=pa.int32(), i64=pa.int64(), vi=pa.int64(), f=pa.float32(),
             d=pa.float64(), de=pa.decimal128(18, 4), b=pa.bool_(), t=pa.string(), a=pa.string(), bl=pa.binary(), u=pa.binary(16),
             ts=pa.timestamp("us"), dd=pa.date32(), tm=pa.time64("us"), ip=pa.string())


def table(**other_types):
    def convert(v):
        return v.bytes if isinstance(v, uuid.UUID) else v
    return pa.table({k: pa.array([convert(r[k]) for r in rows], other_types.get(k, t)) for k, t in types.items()})


base = table()


def write(name, t=base, **options):
    pq.write_table(t, f"{here}/same_rows/{name}.parquet", **options)


for codec in ("none", "snappy", "gzip", "zstd", "lz4"):
    for version in ("1.0", "2.0"):
        write(f"{codec}_page_v{version[0]}", compression=codec, data_page_version=version, write_page_checksum=codec == "zstd")

integers = ["pk", "i8", "i16", "i32", "i64", "vi", "ts", "dd", "tm"]
strings = ["ck", "t", "a", "bl", "ip"]


def encode(encoding, columns):
    return {c: encoding for c in columns}


write("plain", use_dictionary=False, compression="none")
write("small_pages", data_page_size=300, dictionary_pagesize_limit=600)
write("row_groups", row_group_size=37)
write("page_index", use_dictionary=False, write_page_index=True, data_page_size=1000)
write("delta_byte_array", use_dictionary=False, column_encoding={
    **encode("DELTA_BINARY_PACKED", integers), **encode("DELTA_BYTE_ARRAY", strings + ["u", "de"]), "b": "RLE"})
write("delta_length_byte_array", use_dictionary=False, data_page_version="2.0", data_page_size=1000, column_encoding={
    **encode("DELTA_BINARY_PACKED", integers), **encode("DELTA_LENGTH_BYTE_ARRAY", strings), "b": "RLE"})
write("byte_stream_split", use_dictionary=False, column_encoding=encode("BYTE_STREAM_SPLIT", ["i32", "i64", "f", "d", "u", "de", "ts"]))
write("int96_timestamps", use_deprecated_int96_timestamps=True)
write("other_time_units", table(ts=pa.timestamp("ms"), tm=pa.time64("ns")))
write("integer_decimals", store_decimal_as_integer=True)
write("wider_types", table(i8=pa.int64(), i16=pa.int64(), i32=pa.int64(), f=pa.float64(), de=pa.decimal256(50, 4), t=pa.large_string()))

db = duckdb.connect()
db.execute("SET TimeZone='UTC'")
db.register("base", base)
hex_uuid = "||'-'||".join(f"substr(h, {at}, {n})" for at, n in ((1, 8), (9, 4), (13, 4), (17, 4), (21, 12)))
query = f"SELECT * EXCLUDE (h) REPLACE (CAST(({hex_uuid}) AS UUID) AS u) FROM (SELECT *, lower(hex(u)) AS h FROM base)"
for name, options in (("duckdb_v1", "PARQUET_VERSION v1"), ("duckdb_v2", "PARQUET_VERSION v2, COMPRESSION zstd"), ("duckdb_lz4", "COMPRESSION lz4_raw")):
    db.execute(f"COPY ({query}) TO '{here}/same_rows/{name}.parquet' (FORMAT parquet, {options})")


def write_other(name, columns, **options):
    pq.write_table(pa.table(columns), f"{here}/{name}.parquet", **options)


ids = pa.array([1, 2, 3], pa.int32())
write_other("nested_column", dict(id=ids, a=pa.array([[1], [2], None])))
# One value in each of rows 2 to 4 has no place in the type of its column.
write_other("bad_nested_rows", dict(
    id=pa.array(range(1, 6), pa.int32()), l=pa.array([[1, 2], [1, None], [3], [4], []], pa.list_(pa.int32())),
    v=pa.array([[1, 2, 3], [1, 2, 3], [1, 2], [1, 2, 3], None], pa.list_(pa.float32())),
    s=pa.array([["a"], ["b"], ["c"], [None], ["e", "d", "e"]], pa.list_(pa.string()))))
write_other("empty_vector_element", dict(id=ids, v=pa.array([["a", "b"], ["a", ""], None], pa.list_(pa.string()))))
write_other("repeated_map_keys", dict(id=ids, m=pa.array([[(2, "a"), (1, "b"), (2, "c")], [(1, "x"), (1, "y"), (1, "z")], []], pa.map_(pa.int32(), pa.string()))))
write_other("double_column", dict(id=ids, a=pa.array([1.5, 2.5, 3.5])))
write_other("brotli", dict(id=ids), compression="brotli")
# Row 2 doesn't fit the int column a, and the last row has no key.
write_other("bad_rows", dict(id=pa.array([1, 2, 3, None], pa.int32()), a=pa.array([1, 2**40, 3, 4], pa.int64())))
write_other("checksums", dict(id=pa.array(range(2000), pa.int32())), compression="none", use_dictionary=False, write_page_checksum=True)
# One row group that is large enough to be divided between shards.
n = 135_000
write_other("large_row_group", dict(id=pa.array(range(n), pa.int32()), a=pa.array([i % 7 for i in range(n)], pa.int32())), row_group_size=n,
            use_dictionary=["a"], column_encoding=dict(id="DELTA_BINARY_PACKED"))

# Nested columns

NESTED_ROWS = 200


def some(make, most=4):
    return [make() for _ in range(rnd.choice([0, 1, 1, 2, most]))]


def number():
    return rnd.randrange(-2**31, 2**31)


def address():
    return dict(street=maybe(rnd.choice(words)), zip=maybe(number()), tags=maybe(some(lambda: rnd.choice(words))))


def nested_row(i):
    return dict(
        id=i,
        l=maybe(some(number, 40)),
        s=maybe(some(lambda: rnd.choice(words), 9)),
        si=maybe(some(lambda: rnd.randrange(-5, 5), 9)),
        m=maybe({rnd.choice(words): rnd.randrange(-2**20, 2**20) / 256 for _ in range(rnd.randrange(6))}),
        ml=maybe({rnd.randrange(-9, 9): some(lambda: rnd.choice(words)) for _ in range(rnd.randrange(4))}),
        u=maybe(address()),
        lu=maybe(some(address)),
        t=maybe([number(), rnd.choice(words)]), # INSERT JSON takes no null in a tuple
        v=maybe([rnd.randrange(-999, 999) / 8 for _ in range(3)]),
        vt=maybe([rnd.choice(words) or "-", "y" * rnd.choice([127, 128, 5])]),
        ll=maybe(some(lambda: some(number))),
        deep=maybe({rnd.randrange(99): some(address) for _ in range(rnd.randrange(3))}),
        st=maybe(some(lambda: (epoch + datetime.timedelta(milliseconds=rnd.randrange(10**12))))))


nested_rows = [nested_row(i) for i in range(NESTED_ROWS)]
text, i32 = pa.string(), pa.int32()
address_type = pa.struct([("street", text), ("zip", i32), ("tags", pa.list_(text))])
nested_types = dict(id=i32, l=pa.list_(i32), s=pa.list_(text), si=pa.list_(i32), m=pa.map_(text, pa.float64()), ml=pa.map_(i32, pa.list_(text)),
                    u=address_type, lu=pa.list_(address_type), t=pa.struct([("a", i32), ("b", text)]), v=pa.list_(pa.float32()), vt=pa.list_(text),
                    ll=pa.list_(pa.list_(i32)), deep=pa.map_(i32, pa.list_(address_type)), st=pa.list_(pa.timestamp("us")))


def nested_json(v):
    if isinstance(v, dict):
        return {str(k): nested_json(x) for k, x in v.items()}
    if isinstance(v, list):
        return [nested_json(x) for x in v]
    return as_json(v)


with open(f"{here}/nested.jsonl", "w") as f:
    for r in nested_rows:
        f.write(json.dumps({k: nested_json(v) for k, v in r.items()}) + "\n")


def nested_value(k, v):
    if v is None:
        return None
    return list(v.items()) if k in ("m", "ml", "deep") else dict(a=v[0], b=v[1]) if k == "t" else v


nested = pa.table({k: pa.array([nested_value(k, r[k]) for r in nested_rows], t) for k, t in nested_types.items()})
os.makedirs(f"{here}/nested", exist_ok=True)


def write_nested(name, t=nested, **options):
    pq.write_table(t, f"{here}/nested/{name}.parquet", **options)


for version in ("1.0", "2.0"):
    v = version[0]
    write_nested(f"page_v{v}", data_page_version=version, compression="zstd")
    write_nested(f"small_pages_v{v}", data_page_version=version, data_page_size=200, write_batch_size=7, use_dictionary=False)
write_nested("row_groups", row_group_size=37)
write_nested("older_names", use_compliant_nested_type=False)
write_nested("plain", use_dictionary=False, compression="none")
write_nested("delta", use_dictionary=False, column_encoding={
    "l.list.element": "DELTA_BINARY_PACKED", "s.list.element": "DELTA_BYTE_ARRAY", "v.list.element": "BYTE_STREAM_SPLIT", "u.street": "DELTA_LENGTH_BYTE_ARRAY"})
write_nested("fixed_size_lists", nested.set_column(nested.schema.get_field_index("v"), "v", nested["v"].cast(pa.list_(pa.float32(), 3))))
db.register("nested_base", nested)
for version in ("v1", "v2"):
    db.execute(f"COPY nested_base TO '{here}/nested/duckdb_{version}.parquet' (FORMAT parquet, PARQUET_VERSION {version})")

# One row group for several shards, with lists that cross pages of version 1.
for version in ("1.0", "2.0"):
    write_other(f"large_nested_row_group_v{version[0]}", dict(
        id=pa.array(range(n), pa.int32()), l=pa.array([None if i % 11 == 0 else [i % 7] * (i % 5) for i in range(n)], pa.list_(pa.int32())),
        u=pa.array([None if i % 13 == 0 else dict(x=i % 3) for i in range(n)], pa.struct([("x", pa.int32())]))),
        row_group_size=n, data_page_version=version, data_page_size=20000, compression="zstd", column_encoding=dict(id="DELTA_BINARY_PACKED"), use_dictionary=["l.list.element", "u.x"])
write_other("long_lists", dict(
    id=pa.array(range(6), pa.int32()), l=pa.array([list(range(i * 30000)) for i in range(6)], pa.list_(pa.int32()))),
    data_page_size=5000, write_batch_size=1000, compression="zstd", use_dictionary=False, column_encoding={"id": "PLAIN", "l.list.element": "DELTA_BINARY_PACKED"})
