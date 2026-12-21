# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Writes Parquet files with a layout that the tests choose, without a Parquet library.

import array
import zlib


def _varint(n):
    out = b""
    while n > 127:
        out += bytes([n & 127 | 128])
        n >>= 7
    return out + bytes([n])


# Structures of Thrift's compact protocol: {field: value}
def _struct(fields):
    out, last = b"", 0
    for k, v in fields.items():
        kind, data = _encode(v)
        out += bytes([(k - last) << 4 | kind]) + data
        last = k
    return out + b"\0"


def _encode(v):
    if isinstance(v, int):
        return 5, _varint(v << 1)
    if isinstance(v, str):
        return 8, _varint(len(v)) + v.encode()
    if isinstance(v, dict):
        return 12, _struct(v)
    items = [_encode(x) for x in v]
    count = bytes([len(items) << 4 | items[0][0]]) if len(items) < 15 else bytes([0xf0 | items[0][0]]) + _varint(len(items))
    return 9, count + b"".join(d for _, d in items)


INT32, BYTE_ARRAY = 1, 6
PLAIN, RLE = 0, 3
UNCOMPRESSED, GZIP = 0, 2


def _page(values, raw, codec):
    data = raw
    if codec == GZIP:
        c = zlib.compressobj(1, zlib.DEFLATED, 31)
        data = c.compress(raw) + c.flush()
    return _struct({1: 0, 2: len(raw), 3: len(data), 5: {1: values, 2: PLAIN, 3: RLE, 4: RLE}}) + data, len(raw)


def int_page(values):
    return _page(len(values), array.array("i", values).tobytes(), UNCOMPRESSED)


def text_page(values):
    return _page(len(values), b"".join(len(v).to_bytes(4, "little") + v for v in values), GZIP)


def write_parquet(f, columns, groups):
    """Writes a file with the columns {name: (type, codec)}. A group is (rows, {name: pages}), with pages from int_page() or text_page()."""
    f.write(b"PAR1")
    position, total, described = 4, 0, []
    for rows, pages in groups:
        chunks, first = [], position
        for name, (kind, codec) in columns.items():
            start, raw = position, 0
            for data, size in pages[name]:
                f.write(data)
                position += len(data)
                raw += size
            chunks.append({2: start, 3: {1: kind, 2: [PLAIN], 3: [name], 4: codec, 5: rows, 6: raw, 7: position - start, 9: start}})
        described.append({1: chunks, 2: position - first, 3: rows})
        total += rows
    schema = [{4: "schema", 5: len(columns)}] + [{1: kind, 3: 0, 4: name} for name, (kind, _) in columns.items()]
    footer = _struct({1: 1, 2: schema, 3: total, 4: described})
    f.write(footer + len(footer).to_bytes(4, "little") + b"PAR1")
