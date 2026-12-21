# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for bulk ingestion of files: POST /storage_service/ingest, the IMPORT
# statement and system.imports.
#
# The expected values come from writing the same rows with regular CQL, or are
# worked out here, and never from the loader itself. The parsers also have
# unit tests in test/boost/ingest_test.cc and fuzzers in test/fuzz.
#############################################################################

import csv
import glob
import io
import json
import os
import random
import tempfile
import threading
import time

import pytest
from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement
import requests
from cassandra import Unauthorized
from cassandra.protocol import ConfigurationException, InvalidRequest, SyntaxException

from test.pylib.skip_types import skip_env
from . import nodetool
from .rest_api import scylla_inject_error, wait_for_injection_enter, message_injection
from .util import new_session, new_test_keyspace, new_test_table, new_type, new_user, ScyllaMetrics

pytestmark = pytest.mark.usefixtures("skip_without_ingest")

RESOURCES = os.path.join(os.path.dirname(__file__), "..", "resource", "ingest")
SAME_ROWS = sorted(glob.glob(f"{RESOURCES}/same_rows/*.parquet"))
NESTED = sorted(glob.glob(f"{RESOURCES}/nested/*.parquet"))

# The columns of the files in SAME_ROWS
SCHEMA = """pk bigint, ck text, i8 tinyint, i16 smallint, i32 int, i64 bigint, vi varint, f float, d double, de decimal, b boolean,
    t text, a ascii, bl blob, u uuid, ts timestamp, dd date, tm time, ip inet, PRIMARY KEY (pk, ck)"""

# Memory in MiB that is small enough for the test server, and the rest of the
# parameters that select each way to sort.
STRATEGIES = {"runs": dict(strategy="runs", buffer_mb=64), "spill": dict(strategy="spill", buffer_mb=64)}


@pytest.fixture(scope="module")
def skip_without_ingest(cql, scylla_only, test_keyspace_tablets):
    if not nodetool.has_rest_api(cql):
        skip_env("REST API not available")
    if not test_keyspace_tablets:
        skip_env("Ingestion needs tablets")


@pytest.fixture(params=STRATEGIES)
def strategy(request):
    return STRATEGIES[request.param]


class IngestError(Exception):
    pass


# Starts a load and returns the id of its task. Raises IngestError with the
# message of the server if it refuses the file.
def start_ingest(cql, table, path, **params):
    keyspace, name = table.split(".")
    params = {"keyspace": keyspace, "table": name, "source": os.path.abspath(path), **{"buffer_mb": 64}, **params}
    response = requests.post(f"{nodetool.rest_api_url(cql)}/storage_service/ingest", params=params, timeout=60)
    if response.status_code != 200:
        raise IngestError(response.json()["message"])
    return response.json()


# The row of a load in system.imports
def import_status(cql, task):
    return cql.execute(f"SELECT * FROM system.imports WHERE task_id = {task}").one()


# Waits for a load and returns its statistics. Raises IngestError if it failed.
# A load that hangs fails the test.
def finish_ingest(cql, task):
    response = requests.get(f"{nodetool.rest_api_url(cql)}/task_manager/wait_task/{task}", params={"timeout": 300}, timeout=310)
    assert response.status_code == 200, response.text
    status = import_status(cql, task)
    assert (status.state == "done") == (response.json()["state"] == "done")
    if status.state != "done":
        assert status.error
        raise IngestError(status.error)
    assert status.progress == 100
    statistics = json.loads(status.statistics)
    assert (status.rows, status.rejected_rows) == (statistics["rows"], statistics["rejected"])
    return statistics


def abort(cql, task):
    requests.post(f"{nodetool.rest_api_url(cql)}/task_manager/abort_task/{task}", timeout=60).raise_for_status()


def ingest(cql, table, path, **params):
    return finish_ingest(cql, start_ingest(cql, table, path, **params))


def ingest_text(cql, table, directory, name, text, **params):
    path = os.path.join(directory, name)
    with open(path, "wb") as f:
        f.write(text if isinstance(text, bytes) else text.encode())
    return ingest(cql, table, path, **params)


def content(cql, table, columns="*"):
    return sorted(map(repr, cql.execute(f"SELECT {columns} FROM {table}")))


# Writes rows of SCHEMA with INSERT JSON. Doubles go in as strings, because
# INSERT JSON rounds JSON numbers like 202.78939168663902 wrongly: rjson
# doesn't use RapidJSON's kParseFullPrecisionFlag.
def insert_same_rows(cql, table, rows):
    insert = cql.prepare(f"INSERT INTO {table} JSON ?")
    for r in rows:
        cql.execute(insert, [json.dumps({**r, "d": None if r["d"] is None else repr(r["d"])})])


# The rows of values.jsonl, and what a table has after INSERT JSON of each.
@pytest.fixture(scope="module")
def same_rows(cql, test_keyspace_tablets):
    with open(f"{RESOURCES}/values.jsonl") as f:
        rows = [json.loads(line) for line in f]
    with new_test_table(cql, test_keyspace_tablets, SCHEMA) as table:
        insert_same_rows(cql, table, rows)
        yield rows, content(cql, table)


@pytest.mark.parametrize("path", SAME_ROWS, ids=lambda p: os.path.basename(p).removesuffix(".parquet"))
def test_parquet(cql, test_keyspace_tablets, same_rows, strategy, path):
    _, expected = same_rows
    with new_test_table(cql, test_keyspace_tablets, SCHEMA) as table:
        stats = ingest(cql, table, path, **strategy)
        assert stats["rows"] == len(expected)
        assert content(cql, table) == expected


def to_csv(rows, delimiter):
    def text(v):
        return "" if v is None else v[2:] if isinstance(v, str) and v.startswith("0x") else str(v)
    out = io.StringIO()
    writer = csv.writer(out, delimiter=delimiter, lineterminator="\n")
    writer.writerow(rows[0])
    for r in rows:
        writer.writerow([text(v) for v in r.values()])
    return out.getvalue()


def shuffled_lines(rows):
    rnd = random.Random(1)
    out = []
    for r in rows:
        items = [(k, v) for k, v in r.items() if v is not None]
        rnd.shuffle(items)
        out.append(json.dumps(dict(items), ensure_ascii=False))
    return "\r\n\n".join(out)


TEXT_LAYOUTS = {
    "csv": lambda rows: to_csv(rows, ","),
    "tsv": lambda rows: to_csv(rows, "\t"),
    "jsonl": lambda rows: "\n".join(map(json.dumps, rows)),
    "shuffled.ndjson": shuffled_lines,
    "array.json": json.dumps,
    "pretty.json": lambda rows: "\ufeff " + json.dumps(rows, indent=3, ensure_ascii=False) + "\n\n",
    "objects.json": lambda rows: "\n".join(json.dumps(r, indent=1) for r in rows),
    "one_line_objects.json": lambda rows: "".join(map(json.dumps, rows)),
}


@pytest.mark.parametrize("layout", TEXT_LAYOUTS)
def test_text_formats(cql, test_keyspace_tablets, same_rows, strategy, layout, temp_workdir):
    rows, expected = same_rows
    if layout in ("csv", "tsv"):
        # An empty field is null in CSV, and csv.writer doesn't quote empty strings.
        rows = [{k: v if v != "" else None for k, v in r.items()} for r in rows]
        with new_test_table(cql, test_keyspace_tablets, SCHEMA) as table:
            insert_same_rows(cql, table, rows)
            expected = content(cql, table)
    with new_test_table(cql, test_keyspace_tablets, SCHEMA) as table:
        stats = ingest_text(cql, table, temp_workdir, f"rows.{layout}", TEXT_LAYOUTS[layout](rows), **strategy)
        assert stats["rows"] == len(rows)
        assert content(cql, table) == expected


# Files that shards read in several pieces of 8 MiB. Strings have newlines,
# quotes and brackets, so most positions in the file look like the start of a
# row. Some keys repeat: for each column the largest value wins, and null loses.
@pytest.fixture(scope="module")
def large_rows():
    rnd = random.Random(2)
    pieces = ['"', '""', "\n", "\\", '\\"', "{", "}", "[", "]", '{"pk":1}', ",", "\n1,2,3\n", " text ", "é"]
    rows = []
    for i in range(60000):
        key = rnd.randrange(i) if i and i % 10 == 0 else i
        text = None if rnd.random() < .05 else "x" + "".join(rnd.choices(pieces, k=rnd.randrange(1, 12))) + "y" * rnd.randrange(700)
        rows.append(dict(pk=key // 5, ck=key, a=text, b=None if rnd.random() < .2 else rnd.randrange(1000)))
    expected = {}
    for r in rows:
        old = expected.setdefault((r["pk"], r["ck"]), [None, None])
        for i, (column, order) in enumerate((("a", lambda v: v.encode()), ("b", lambda v: v))):
            old[i] = max((v for v in (old[i], r[column]) if v is not None), key=order, default=None)
    return rows, expected


# One object in a thousand is padded so that it is longer than what the server
# reads past the end of a piece.
def padded(text, i, space):
    return text[:-1] + space * 100_000 + text[-1] if i % 1000 == 999 else text


LARGE_LAYOUTS = {
    "csv": lambda rows: to_csv(rows, ","),
    "jsonl": lambda rows: "\n".join(padded(json.dumps(r), i, " ") for i, r in enumerate(rows)),
    "array.json": lambda rows: "[" + ",".join(padded(json.dumps(r, ensure_ascii=False), i, "\n ") for i, r in enumerate(rows)) + "]",
    "objects.json": lambda rows: "\n".join(json.dumps(r, indent=1) for r in rows),
}


@pytest.mark.parametrize("layout", LARGE_LAYOUTS)
def test_large_text_files(cql, test_keyspace_tablets, large_rows, strategy, layout, temp_workdir):
    rows, expected = large_rows
    text = LARGE_LAYOUTS[layout](rows).encode()
    assert len(text) > 2 * 8 * 2**20
    with new_test_table(cql, test_keyspace_tablets, "pk int, ck int, a text, b int, PRIMARY KEY (pk, ck)") as table:
        # So little memory that rows can't all stay in it
        stats = ingest_text(cql, table, temp_workdir, f"rows.{layout}", text, **{**strategy, "buffer_mb": 8, "bucket_mb": 2})
        assert stats["rows"] == len(rows)
        assert stats["merged"] <= len(rows) - len(expected)
        if strategy["strategy"] == "spill":
            assert stats["spilled_bytes"] > 0
            assert stats["merged"] == len(rows) - len(expected)
        else:
            assert stats["sstables"] > stats["tablets"]
        found = {(r.pk, r.ck): [r.a, r.b] for r in cql.execute(f"SELECT * FROM {table}")}
        assert found == expected


# Shards read a file in pieces of 8 MiB. Here the second one starts inside of
# 1000 escaped characters, between the two bytes of one or right before one.
@pytest.mark.parametrize("shift", [0, 1])
@pytest.mark.parametrize("name", ["rows.json", "rows.csv"])
def test_piece_starts_at_escape(cql, simple_table, strategy, temp_workdir, name, shift):
    def encode(i, value):
        if name == "rows.csv":
            return '%d,"%s"\n' % (i, value.replace('"', '""'))
        return (",\n" if i else "[") + json.dumps(dict(id=i, b=value))
    piece = 8 * 2**20
    text = "id,b\n" if name == "rows.csv" else ""
    values = []

    def add(value):
        nonlocal text
        text += encode(len(values), value)
        values.append(value)
    while len(text) < piece - 4000:
        add("x" * 1000)
    special = '"' if name == "rows.csv" else "\\"
    padding = piece - 1000 + shift - len(text) - encode(len(values), "x").index("x")
    # The closing quote comes right after them, where it matters whether the
    # last character was taken for the start or the end of an escape.
    add("}{" + "x" * (padding - 2) + special * 1000)
    assert text[piece - 1000 + shift - 1] == "x" and text[piece - 1000 + shift:].startswith(special * 2000)
    for _ in range(1000):
        add("y" * 1000)
    if name == "rows.json":
        text += "]"
    assert ingest_text(cql, simple_table, temp_workdir, name, text, **strategy)["rows"] == len(values)
    assert dict(cql.execute(f"SELECT id, b FROM {simple_table}")) == dict(enumerate(values))


# Several shards read different rows of the same row group.
def test_large_parquet_row_group(cql, test_keyspace_tablets, strategy):
    # With several tablets, each shard writes more than one sstable at a time.
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, a int", "WITH tablets = {'min_tablet_count': 16}") as table:
        assert ingest(cql, table, f"{RESOURCES}/large_row_group.parquet", **strategy)["rows"] == 135_000
        found = {r.id: r.a for r in cql.execute(f"SELECT * FROM {table}")}
        assert found == {i: i % 7 for i in range(135_000)}


# Nested values must become exactly what INSERT JSON makes of them.
def test_nested_json(cql, test_keyspace_tablets, strategy, temp_workdir):
    with new_type(cql, test_keyspace_tablets, "(street text, zip int)") as address:
        schema = f"""id int PRIMARY KEY, l frozen<list<int>>, s frozen<set<text>>, m frozen<map<text, double>>, u frozen<{address}>,
            t tuple<int, text>, v vector<float, 3>, deep frozen<map<int, frozen<list<frozen<{address}>>>>>"""
        rows = [
            dict(id=1, l=[3, 1, 2], s=["b", "a", 'é\n"q"'], m={"x": 1.5, "y": 2}, u={"street": 'Main "St"', "zip": 12}, t=[7, "t"], v=[1, 2.5, -3],
                 deep={"1": [{"street": "a", "zip": 1}, {"street": None, "zip": None}]}),
            dict(id=2, l=[], s=[], m={}, u={}, t=[0, ""], deep={}),
            dict(id=3, l=None),
            dict(id=4, l=list(range(1000)), m={str(i): i for i in range(500)}),
        ]
        with new_test_table(cql, test_keyspace_tablets, schema) as inserted, new_test_table(cql, test_keyspace_tablets, schema) as loaded:
            for r in rows:
                cql.execute(f"INSERT INTO {inserted} JSON %s", [json.dumps(r)])
            ingest_text(cql, loaded, temp_workdir, "nested.jsonl", "\n".join(map(json.dumps, rows)), **strategy)
            assert content(cql, loaded, "JSON *") == content(cql, inserted, "JSON *")


# The rows of nested.jsonl, and what a table has after INSERT JSON of each.
@pytest.fixture(scope="module")
def nested_rows(cql, test_keyspace_tablets):
    with new_type(cql, test_keyspace_tablets, "(street text, zip int, tags frozen<list<text>>)") as address:
        schema = f"""id int PRIMARY KEY, l frozen<list<int>>, s frozen<set<text>>, si frozen<set<int>>, m frozen<map<text, double>>,
            ml frozen<map<int, frozen<list<text>>>>, u frozen<{address}>, lu frozen<list<frozen<{address}>>>, t tuple<int, text>, v vector<float, 3>,
            vt vector<text, 2>, ll frozen<list<frozen<list<int>>>>, deep frozen<map<int, frozen<list<frozen<{address}>>>>>, st frozen<list<timestamp>>"""
        with new_test_table(cql, test_keyspace_tablets, schema) as table, open(f"{RESOURCES}/nested.jsonl") as f:
            insert = cql.prepare(f"INSERT INTO {table} JSON ?")
            for line in f:
                cql.execute(insert, [line])
            yield schema, content(cql, table)


# Lists, maps and structures of every variant of Parquet must become exactly
# what INSERT JSON makes of the same values.
@pytest.mark.parametrize("path", NESTED, ids=lambda p: os.path.basename(p).removesuffix(".parquet"))
def test_nested_parquet(cql, test_keyspace_tablets, nested_rows, strategy, path):
    schema, rows = nested_rows
    assert len(rows) == 200
    with new_test_table(cql, test_keyspace_tablets, schema) as table:
        assert ingest(cql, table, path, **strategy)["rejected"] == 0
        assert content(cql, table) == rows


# The row group is divided between shards, which have to find their rows in it.
@pytest.mark.parametrize("version", ["v1", "v2"])
def test_large_nested_row_group(cql, test_keyspace_tablets, strategy, version):
    with new_type(cql, test_keyspace_tablets, "(x int)") as x:
        with new_test_table(cql, test_keyspace_tablets, f"id int PRIMARY KEY, l frozen<list<int>>, u frozen<{x}>") as table:
            assert ingest(cql, table, f"{RESOURCES}/large_nested_row_group_{version}.parquet", **strategy)["rows"] == 135_000
            found = {r.id: (r.l, r.u and r.u.x) for r in cql.execute(f"SELECT * FROM {table}")}
            assert found == {i: (None if i % 11 == 0 else [i % 7] * (i % 5), None if i % 13 == 0 else i % 3) for i in range(135_000)}


def test_nested_parquet_keys(cql, test_keyspace_tablets, strategy):
    with new_test_table(cql, test_keyspace_tablets, "id int, m frozen<map<int, text>>, PRIMARY KEY (m, id)") as table:
        ingest(cql, table, f"{RESOURCES}/repeated_map_keys.parquet", **strategy)
        # The last value of a repeated key counts.
        expected = {1: {1: "b", 2: "c"}, 2: {1: "z"}, 3: {}}
        assert {r.id: dict(r.m) for r in cql.execute(f"SELECT * FROM {table}")} == expected
        insert = cql.prepare(f"INSERT INTO {table} (id, m) VALUES (?, ?)")
        for id, m in expected.items():
            assert len(list(cql.execute(cql.prepare(f"SELECT * FROM {table} WHERE m = ?"), [m]))) == 1
            cql.execute(insert, [id, m])
        assert len(list(cql.execute(f"SELECT * FROM {table}"))) == 3


# A null in a collection, or a vector of the wrong length, has no CQL form.
def test_rejected_nested_rows(cql, test_keyspace_tablets, strategy):
    path = f"{RESOURCES}/bad_nested_rows.parquet"
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, l frozen<list<int>>, v vector<float, 3>, s frozen<set<text>>") as table:
        with pytest.raises(IngestError, match="was rejected on node"):
            ingest(cql, table, path, max_rejected_rows=2, **strategy)
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, l frozen<list<tinyint>>, v vector<double, 3>, s frozen<list<ascii>>") as table:
        assert ingest(cql, table, path, max_rejected_rows=3, **strategy)["rejected"] == 3
        assert sorted(cql.execute(f"SELECT id, l, v, s FROM {table}")) == [(1, [1, 2], [1, 2, 3], ["a"]), (5, [], None, ["e", "d", "e"])]


# CQL doesn't take them. If they got into a table, reads would fail.
def test_empty_vector_element(cql, test_keyspace_tablets, strategy, temp_workdir):
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, v vector<text, 2>") as table:
        assert ingest(cql, table, f"{RESOURCES}/empty_vector_element.parquet", max_rejected_rows=1, **strategy)["rejected"] == 1
        text = '{"id":4,"v":["a","b"]}\n{"id":5,"v":["a",""]}'
        assert ingest_text(cql, table, temp_workdir, "v.jsonl", text, max_rejected_rows=1, **strategy)["rejected"] == 1
        assert sorted(cql.execute(f"SELECT id, v FROM {table}")) == [(1, ["a", "b"]), (3, None), (4, ["a", "b"])]


@pytest.mark.parametrize("column,type,message", [
    ("l", "int", "single value"), ("l", "text", "single value"), ("l", "frozen<map<int, int>>", "no map"), ("l", "frozen<list<text>>", "can't be loaded"),
    ("l", "frozen<list<frozen<list<int>>>>", "no list"), ("m", "frozen<list<int>>", "no list"), ("m", "frozen<set<text>>", "no list"),
    ("u", "frozen<list<text>>", "no list"), ("u", "tuple<text, int>", "lacks"), ("t", "frozen<map<int, text>>", "no map"),
    ("lu", "frozen<list<text>>", "single value"),
])
def test_nested_type_mismatch(cql, test_keyspace_tablets, nested_rows, column, type, message):
    # The table needs all columns of the file, so give them the right types.
    definitions = {d.split()[0]: d for d in split_columns(nested_rows[0])}
    definitions[column] = f"{column} {type}"
    with new_test_table(cql, test_keyspace_tablets, ", ".join(definitions.values())) as table:
        with pytest.raises(IngestError, match=message):
            ingest(cql, table, f"{RESOURCES}/nested/plain.parquet")


# Splits at commas that aren't inside <>.
def split_columns(schema):
    parts, depth = [""], 0
    for c in schema:
        depth += (c == "<") - (c == ">")
        if c == "," and not depth:
            parts.append("")
        else:
            parts[-1] += c
    return [p.strip() for p in parts]


@pytest.fixture
def simple_table(cql, test_keyspace_tablets):
    with new_test_table(cql, test_keyspace_tablets, 'id int PRIMARY KEY, a int, b text, "Up" text') as table:
        yield table


def test_json_in_text_column(cql, simple_table, temp_workdir):
    ingest_text(cql, simple_table, temp_workdir, "t.json", '[{"id":1,"b":{"a":[1,{"b":null}]}},{"id":2,"b":12.50},{"id":3,"b":true}]')
    assert dict(cql.execute(f"SELECT id, b FROM {simple_table}")) == {1: '{"a":[1,{"b":null}]}', 2: "12.50", 3: "true"}


def test_json_keys(cql, simple_table, temp_workdir):
    # SELECT JSON prints names with upper case letters in quotes.
    ingest_text(cql, simple_table, temp_workdir, "keys.jsonl", '{"id":1,"\\"Up\\"":"x"}\n{"id":2,"Up":"y"}\n{"\\u0069d":3,"b":"first","b":"last"}\n')
    assert sorted(cql.execute(f'SELECT id, "Up", b FROM {simple_table}')) == [(1, "x", None), (2, "y", None), (3, None, "last")]


# The fast parser for timestamps must agree with CQL's.
def test_timestamps(cql, test_keyspace_tablets, temp_workdir):
    forms = ["2025-04-05", "2025-04-05 21:39", "2025-04-05T21:39:21", "2025-04-05 21:39:21.3", "2025-04-05 21:39:21.366+0000", "2025-04-05T21:39:21.366Z",
             "2025-04-05 21:39:21+02:00", "2025-04-05 00:10:21-0330", "1960-02-29 23:59:59.999+05", "2025-04-05T21:39Z", 1743889161366, -1]
    schema = "id int PRIMARY KEY, ts timestamp"
    with new_test_table(cql, test_keyspace_tablets, schema) as inserted, new_test_table(cql, test_keyspace_tablets, schema) as loaded:
        lines = [json.dumps(dict(id=i, ts=form)) for i, form in enumerate(forms)]
        for line in lines:
            cql.execute(f"INSERT INTO {inserted} JSON %s", [line])
        ingest_text(cql, loaded, temp_workdir, "ts.jsonl", "\n".join(lines))
        assert content(cql, loaded) == content(cql, inserted)
        # CQL has only milliseconds.
        ingest_text(cql, loaded, temp_workdir, "us.jsonl", '{"id":100,"ts":"2025-04-05T21:39:21.366999Z"}')
        assert cql.execute(f"SELECT ts FROM {loaded} WHERE id = 100").one().ts.microsecond == 366000


BAD_LINES = ['{"id":1,"a":5}', '{"id":2,"a":"x"}', '{"id":3,"a":1.5}', '{"id":4,"nope":1}', '{"id":null}', '{"a":1}', 'garbage', '{"id":5', '{"id":6} {"id":7}',
             '{"id":8,"b":"\\ud800"}', '{"id":9,"a":99999999999}', '{"id":10,"b":[1,2}', '', '{"id":11,"a":"7"}']


def test_rejected_json_rows(cql, simple_table, strategy, temp_workdir):
    stats = ingest_text(cql, simple_table, temp_workdir, "bad.jsonl", "\n".join(BAD_LINES), max_rejected_rows=100, **strategy)
    assert (stats["rows"], stats["rejected"]) == (2, 11)
    assert sorted(cql.execute(f"SELECT id, a FROM {simple_table}")) == [(1, 5), (11, 7)]


def test_rejected_csv_rows(cql, simple_table, strategy, temp_workdir):
    text = "id,a,b\n1,5,x\n2,x,\n3,1\n,1,x\n4,5,6,7\n\n11,7,y"
    stats = ingest_text(cql, simple_table, temp_workdir, "bad.csv", text, max_rejected_rows=100, **strategy)
    assert (stats["rows"], stats["rejected"]) == (2, 4)
    assert sorted(cql.execute(f"SELECT id, a FROM {simple_table}")) == [(1, 5), (11, 7)]


# The keyspace has 3 replicas, even on a single node.
def read_rejects(cql, task, columns="position, reason"):
    return list(cql.execute(SimpleStatement(f"SELECT {columns} FROM system_distributed.import_rejects WHERE task_id = {task}", consistency_level=ConsistencyLevel.ONE)))


def rejects(cql, task):
    return [(r.position, r.reason) for r in read_rejects(cql, task)]


# Each rejected row is recorded with where it starts, the node that read it and the
# reason, which names the column but none of the values.
def test_rejects_are_recorded(cql, simple_table, temp_workdir):
    text = "id,a,b\n1,5,x\n2,x,secret\n3,1\n,1,x\n4,5,6,7\n\n11,7,y"
    task = start_ingest(cql, simple_table, write_file(temp_workdir, "bad.csv", text), max_rejected_rows=100)
    assert finish_ingest(cql, task)["rejected"] == 4
    assert rejects(cql, task) == [
        (text.index("2,x,"), "not a valid int for column a"),
        (text.index("3,1\n"), "2 fields instead of 3"),
        (text.index(",1,x"), "no value for key column id"),
        (text.index("4,5,6,7"), "4 fields instead of 3")]
    [local] = cql.execute("SELECT host_id FROM system.local")
    rows = read_rejects(cql, task, "host_id, ttl(reason) AS ttl")
    assert all(r.host_id == local.host_id and 6 * 86400 < r.ttl <= 7 * 86400 for r in rows)
    # The error of a load that fails says where, but not what.
    task = start_ingest(cql, simple_table, write_file(temp_workdir, "bad.csv", text), max_rejected_rows=1)
    with pytest.raises(IngestError, match=f"the row at byte {text.index('3,1')} was rejected on node .*: 2 fields instead of 3") as error:
        finish_ingest(cql, task)
    assert "secret" not in str(error.value) and "3,1" not in str(error.value)
    assert [p for p, _ in rejects(cql, task)] == [text.index("2,x,")]
    # A Parquet file has row numbers.
    with new_test_table(cql, simple_table.split(".")[0], "id int PRIMARY KEY, a int") as table:
        task = start_ingest(cql, table, f"{RESOURCES}/bad_rows.parquet", max_rejected_rows=10)
        finish_ingest(cql, task)
        assert rejects(cql, task) == [(1, "not a valid int for column a"), (3, "no value for key column id")]


def test_rejected_parquet_rows(cql, test_keyspace_tablets, strategy):
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, a int") as table:
        stats = ingest(cql, table, f"{RESOURCES}/bad_rows.parquet", max_rejected_rows=10, **strategy)
        assert (stats["rows"], stats["rejected"]) == (2, 2)
        assert sorted(cql.execute(f"SELECT id, a FROM {table}")) == [(1, 1), (3, 3)]


def test_max_rejected_rows(cql, simple_table, temp_workdir):
    text = "\n".join(BAD_LINES)
    with pytest.raises(IngestError, match="was rejected on node"):
        ingest_text(cql, simple_table, temp_workdir, "bad.jsonl", text)
    with pytest.raises(IngestError, match="was rejected on node"):
        ingest_text(cql, simple_table, temp_workdir, "bad.jsonl", text, max_rejected_rows=10)
    ingest_text(cql, simple_table, temp_workdir, "bad.jsonl", text, max_rejected_rows=11)


@pytest.mark.parametrize("name,text,message", [
    ("truncated.json", '[{"id":1},{"id":2}', "ends inside"),
    ("trailing.json", '[{"id":1}] x', "after the end"),
    ("number.json", '[{"id":1}, 3]', "expected an object"),
    ("string.json", '["id"]', "expected an object"),
    ("brackets.json", '[{"id":1]', "malformed"),
    ("half.json", '{"id":\n1', "ends inside"),
    ("empty.json", "", "no JSON"),
    ("spaces.json", " \n ", "no JSON"),
    ("text.parquet", "hello world, not parquet", "not a Parquet"),
    ("short.parquet", "PAR1", "not a Parquet"),
    ("unknown_column.csv", "id,zzz\n1,2\n", "no column zzz"),
    ("no_key.csv", "a,b\n1,2\n", "no primary key column id"),
    ("twice.csv", "id,a,a\n1,2,3\n", "two columns a"),
    ("rows.txt", "id\n1\n", "format"),
])
def test_unusable_files(cql, simple_table, temp_workdir, name, text, message):
    with pytest.raises(IngestError, match=message):
        ingest_text(cql, simple_table, temp_workdir, name, text)
    assert content(cql, simple_table) == []


def test_missing_file(cql, simple_table, temp_workdir):
    with pytest.raises(IngestError, match="No such file"):
        ingest(cql, simple_table, f"{temp_workdir}/missing.csv")


# An error in one piece must not leave the shards that read later ones waiting.
@pytest.mark.parametrize("broken", ["end", "middle"])
def test_error_in_large_json_array(cql, simple_table, strategy, temp_workdir, broken):
    text = "[" + ",".join('{"id":%d,"b":"%s"}' % (i, "y" * 900) for i in range(30000))
    if broken == "middle":
        text = text[:13_000_000] + ',{"id":!},' + text[13_000_000:] + "]"
    with pytest.raises(IngestError, match="malformed JSON"):
        ingest_text(cql, simple_table, temp_workdir, "broken.json", text, **strategy)


@pytest.mark.parametrize("name,message", [("nested_column", "nested"), ("double_column", "DOUBLE"), ("brotli", "Brotli")])
def test_unsupported_parquet(cql, test_keyspace_tablets, name, message):
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, a int") as table:
        with pytest.raises(IngestError, match=message):
            ingest(cql, table, f"{RESOURCES}/{name}.parquet")


def test_damaged_parquet(cql, simple_table, temp_workdir):
    with open(f"{RESOURCES}/checksums.parquet", "rb") as f:
        data = bytearray(f.read())
    with pytest.raises(IngestError, match="not a Parquet"):
        ingest_text(cql, simple_table, temp_workdir, "cut.parquet", bytes(data[:-100]))
    data[len(data) // 3] ^= 1
    with pytest.raises(IngestError, match="checksum"):
        ingest_text(cql, simple_table, temp_workdir, "damaged.parquet", bytes(data))


def test_format_and_delimiter(cql, simple_table, temp_workdir):
    ingest_text(cql, simple_table, temp_workdir, "a.txt", "id;a\n1;2\n", format="csv", delimiter=";")
    ingest_text(cql, simple_table, temp_workdir, "b.txt", '{"id":2,"a":3}', format="json")
    ingest_text(cql, simple_table, temp_workdir, "c.tsv", "id\ta\n3\t4\n")
    ingest_text(cql, simple_table, temp_workdir, "d.csv", "\ufeffid,a\r\n4,5\r\n")
    assert sorted(cql.execute(f"SELECT id, a FROM {simple_table}")) == [(1, 2), (2, 3), (3, 4), (4, 5)]


# Loaded rows have the time of the load as their timestamp.
def test_order_with_other_writes(cql, simple_table, temp_workdir):
    cql.execute(f"INSERT INTO {simple_table} (id, a, b) VALUES (1, 1, 'before')")
    ingest_text(cql, simple_table, temp_workdir, "rows.csv", "id,a\n1,2\n2,2\n")
    cql.execute(f"UPDATE {simple_table} SET a = 3 WHERE id = 2")
    assert sorted(cql.execute(f"SELECT id, a, b FROM {simple_table}")) == [(1, 2, "before"), (2, 3, None)]


# By default a null in a file means that there is no value. Unlike a null in
# INSERT, it doesn't delete what the row already has.
def test_null_keeps_old_value(cql, simple_table, temp_workdir):
    for name, text in (("null.csv", "id,a,b\n1,,new\n"), ("null.jsonl", '{"id":1,"a":null,"b":"new"}')):
        cql.execute(f"INSERT INTO {simple_table} (id, a, b) VALUES (1, 5, 'old')")
        ingest_text(cql, simple_table, temp_workdir, name, text)
        assert list(cql.execute(f"SELECT id, a, b FROM {simple_table}")) == [(1, 5, "new")]


# Gives the rows with these keys a value in every column.
def fill_rows(cql, table, rows, key):
    full = {k: next(r[k] for r in rows if r.get(k) is not None) for k in rows[0]}
    insert = cql.prepare(f"INSERT INTO {table} JSON ?")
    for r in rows:
        cql.execute(insert, [json.dumps({**full, **{k: r[k] for k in key}})])


# With nulls=delete a file does the same to rows with other values as INSERT.
@pytest.mark.parametrize("layout", ["parquet", "csv", "jsonl", "shuffled.ndjson"])
def test_delete_nulls(cql, test_keyspace_tablets, same_rows, strategy, layout, temp_workdir):
    rows, expected = same_rows
    if layout == "csv":
        rows = [{k: v if v != "" else None for k, v in r.items()} for r in rows]
    with new_test_table(cql, test_keyspace_tablets, SCHEMA) as table:
        fill_rows(cql, table, rows, ("pk", "ck"))
        if layout == "csv":
            with new_test_table(cql, test_keyspace_tablets, SCHEMA) as inserted:
                insert_same_rows(cql, inserted, rows)
                expected = content(cql, inserted)
        assert len(content(cql, table)) == len(expected) and content(cql, table) != expected
        if layout == "parquet":
            ingest(cql, table, f"{RESOURCES}/same_rows/plain.parquet", nulls="delete", **strategy)
        else:
            ingest_text(cql, table, temp_workdir, f"rows.{layout}", TEXT_LAYOUTS[layout](rows), nulls="delete", **strategy)
        assert content(cql, table) == expected
        # The deleted values must stay away once they meet their tombstones.
        nodetool.flush(cql, table)
        nodetool.compact(cql, table)
        assert content(cql, table) == expected


def test_delete_nested_nulls(cql, test_keyspace_tablets, nested_rows, strategy):
    schema, expected = nested_rows
    with open(f"{RESOURCES}/nested.jsonl") as f:
        rows = [json.loads(line) for line in f]
    with new_test_table(cql, test_keyspace_tablets, schema) as table:
        fill_rows(cql, table, rows, ("id",))
        ingest(cql, table, f"{RESOURCES}/nested/plain.parquet", nulls="delete", **strategy)
        assert content(cql, table) == expected


# A row of a CSV file says nothing about the columns that the file lacks. An
# object lacks a key for the same reasons as in INSERT JSON, where that is null.
def test_delete_nulls_of_missing_columns(cql, simple_table, strategy, temp_workdir):
    for name, text, expected in (("a.csv", "id,a\n1,\n", (1, None, "old")), ("a.jsonl", '{"id":1,"b":"new"}', (1, None, "new"))):
        cql.execute(f"INSERT INTO {simple_table} (id, a, b) VALUES (1, 5, 'old')")
        ingest_text(cql, simple_table, temp_workdir, name, text, nulls="delete", **strategy)
        assert list(cql.execute(f"SELECT id, a, b FROM {simple_table}")) == [expected]


# Rows of one file have the same timestamp, so a null wins over a value.
def test_delete_nulls_of_repeated_keys(cql, test_keyspace_tablets, strategy, temp_workdir):
    rows = [(1, 5, "x"), (1, None, "y"), (1, 7, "z"), (2, None, None), (2, 1, None), (3, 1, "a"), (3, 2, "b")]
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, a int, b text") as table, \
            new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, a int, b text") as inserted:
        insert = cql.prepare(f"INSERT INTO {inserted} (id, a, b) VALUES (?, ?, ?) USING TIMESTAMP 1")
        for r in rows:
            cql.execute(insert, r)
        ingest_text(cql, table, temp_workdir, "rows.jsonl", "\n".join(json.dumps(dict(zip(("id", "a", "b"), r))) for r in rows), nulls="delete", **strategy)
        assert content(cql, table) == content(cql, inserted)
        assert sorted(cql.execute(f"SELECT id, a, b FROM {table}")) == [(1, None, "z"), (2, None, None), (3, 2, "b")]


def test_bad_nulls_option(cql, simple_table, temp_workdir):
    with pytest.raises(IngestError, match="keep or delete"):
        ingest_text(cql, simple_table, temp_workdir, "a.csv", "id,a\n1,\n", nulls="yes")


# Rows that are in the cache, in a memtable and in an sstable before the load
# must all give way to the loaded ones, with no read returning them afterwards.
def test_reads_see_loaded_rows(cql, test_keyspace_tablets, strategy, temp_workdir):
    with new_test_table(cql, test_keyspace_tablets, "p int, c int, v int, PRIMARY KEY (p, c)") as table:
        insert = cql.prepare(f"INSERT INTO {table} (p, c, v) VALUES (?, ?, 0)")
        for p in range(30):
            for c in range(10):
                cql.execute(insert, [p, c])
            if p == 9:
                nodetool.flush(cql, table)
        # Partitions 0 to 4 and 10 to 14 are read, so cached. The file changes
        # half of the rows, adds one to each partition, and adds partitions.
        for p in [*range(5), *range(10, 15)]:
            assert len(list(cql.execute(f"SELECT * FROM {table} WHERE p = {p}"))) == 10
        assert not list(cql.execute(f"SELECT * FROM {table} WHERE p = 35"))
        rows = [(p, c) for p in range(40) for c in (0, 2, 4, 6, 8, 10)]
        ingest_text(cql, table, temp_workdir, "rows.csv", "p,c,v\n" + "".join(f"{p},{c},1\n" for p, c in rows), **strategy)
        expected = {(p, c): 0 for p in range(30) for c in range(10)} | {r: 1 for r in rows}
        for p in range(40):
            assert {(r.p, r.c): r.v for r in cql.execute(f"SELECT * FROM {table} WHERE p = {p}")} == {k: v for k, v in expected.items() if k[0] == p}
        assert {(r.p, r.c): r.v for r in cql.execute(f"SELECT * FROM {table} BYPASS CACHE")} == expected


# A delete that happens during a load is newer than the loaded rows. They must
# stay deleted even if its tombstone is flushed and compacted before they
# arrive. With a single replica, tombstones can be dropped at once.
def test_delete_during_load(cql, test_keyspace_tablets, strategy, temp_workdir):
    with new_test_table(cql, test_keyspace_tablets, "p int, c int, v int, PRIMARY KEY (p, c)") as table:
        errors = []
        def load():
            try:
                ingest_text(cql, table, temp_workdir, "rows.csv", "p,c,v\n" + "".join(f"{p},{c},1\n" for p in range(4) for c in range(4)), **strategy)
            except Exception as e:
                errors.append(e)
        with scylla_inject_error(cql, "ingest_after_timestamp", one_shot=True):
            thread = threading.Thread(target=load)
            thread.start()
            try:
                wait_for_injection_enter(cql, "ingest_after_timestamp")
                cql.execute(f"DELETE FROM {table} WHERE p = 0")
                cql.execute(f"DELETE FROM {table} WHERE p = 1 AND c > 1")
                cql.execute(f"DELETE FROM {table} WHERE p = 2 AND c = 3")
                cql.execute(f"DELETE v FROM {table} WHERE p = 3 AND c = 3")
                time.sleep(2) # A tombstone can be dropped once it is a second old,
                nodetool.flush_all(cql) # and isn't in the commit log.
                nodetool.compact(cql, table)
            finally:
                message_injection(cql, "ingest_after_timestamp")
                thread.join()
        assert not errors
        expected = [(1, 0, 1), (1, 1, 1), (2, 0, 1), (2, 1, 1), (2, 2, 1), (3, 0, 1), (3, 1, 1), (3, 2, 1), (3, 3, None)]
        assert sorted(cql.execute(f"SELECT * FROM {table}")) == expected
        # The tombstones are free to go afterwards, with the rows they cover.
        nodetool.flush(cql, table)
        nodetool.compact(cql, table)
        assert sorted(cql.execute(f"SELECT * FROM {table}")) == expected


@pytest.mark.parametrize("schema,extra", [
    ("id int PRIMARY KEY, a counter", ""),
    ("id int, c int, a int static, PRIMARY KEY (id, c)", ""),
    ("id int PRIMARY KEY, a set<int>", ""),
    ("id int PRIMARY KEY, a int", "WITH default_time_to_live = 100"),
])
def test_unsupported_tables(cql, test_keyspace_tablets, temp_workdir, schema, extra):
    with new_test_table(cql, test_keyspace_tablets, schema, extra) as table:
        with pytest.raises(IngestError, match="doesn't load"):
            ingest_text(cql, table, temp_workdir, "rows.csv", "id\n1\n")


def test_vnodes_unsupported(cql, this_dc, temp_workdir):
    options = f"WITH REPLICATION = {{'class': 'NetworkTopologyStrategy', '{this_dc}': 1}} AND TABLETS = {{'enabled': false}}"
    with new_test_keyspace(cql, options) as keyspace, new_test_table(cql, keyspace, "id int PRIMARY KEY") as table:
        with pytest.raises(IngestError, match="tablets"):
            ingest_text(cql, table, temp_workdir, "rows.csv", "id\n1\n")


def wait_for_state(cql, task, state):
    deadline = time.time() + 60
    while (status := import_status(cql, task)).state != state:
        assert time.time() < deadline, status
        time.sleep(0.01)
    return status


def write_file(directory, name, text):
    path = os.path.join(directory, name)
    with open(path, "w") as f:
        f.write(text)
    return path


# The loads of a node run one after another. One that waits can be cancelled, as
# can one that runs, and neither leaves rows or gets in the way of later loads.
def test_queue_and_cancel(cql, simple_table, temp_workdir):
    paths = [write_file(temp_workdir, f"{i}.csv", f"id,a\n{i},{i}\n") for i in range(3)]
    with scylla_inject_error(cql, "ingest_after_timestamp", one_shot=True):
        running = start_ingest(cql, simple_table, paths[0])
        wait_for_injection_enter(cql, "ingest_after_timestamp")
        waiting, last = (start_ingest(cql, simple_table, p) for p in paths[1:])
        status = import_status(cql, running)
        assert (status.state, f"{status.keyspace_name}.{status.table_name}", status.source, status.ended_at) == ("running", simple_table, paths[0], None)
        assert status.progress < 100 and status.started_at >= status.created_at
        assert import_status(cql, waiting).state == import_status(cql, last).state == "queued"
        abort(cql, waiting)
        assert wait_for_state(cql, waiting, "cancelled").started_at is None
        assert import_status(cql, running).state == "running"
        abort(cql, running)
        wait_for_state(cql, running, "cancelled")
    for task in (running, waiting):
        with pytest.raises(IngestError, match="abort"):
            finish_ingest(cql, task)
    finish_ingest(cql, last)
    assert list(cql.execute(f"SELECT id, a FROM {simple_table}")) == [(2, 2)]


# Cancels loads at different points. The load stops soon, what is in the table
# are rows of the file, and the same file loads completely afterwards.
def test_cancel_anywhere(cql, test_keyspace_tablets, strategy, temp_workdir):
    rows = 300_000
    path = write_file(temp_workdir, "rows.csv", "id,b\n" + "".join(f"{i},{'x' * 200}{i}\n" for i in range(rows)))
    states = set()
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, b text") as table:
        for delay in (0, 0.02, 0.05, 0.1, 0.2, 0.4, 0.8):
            task = start_ingest(cql, table, path, **{**strategy, "bucket_mb": 4})
            time.sleep(delay)
            abort(cql, task)
            try:
                finish_ingest(cql, task)
            except IngestError as e:
                assert "abort" in str(e)
            states.add(import_status(cql, task).state)
            assert all(r.b == "x" * 200 + str(r.id) for r in cql.execute(f"SELECT id, b FROM {table} LIMIT 1000"))
        assert "cancelled" in states and states <= {"cancelled", "done"}
        assert ingest(cql, table, path, **strategy)["rows"] == rows
        assert cql.execute(f"SELECT COUNT(*) FROM {table}").one()[0] == rows


# A table can be dropped during a load, which is then cancelled.
def test_drop_during_load(cql, test_keyspace_tablets, strategy, temp_workdir):
    path = write_file(temp_workdir, "rows.csv", "id,b\n" + "".join(f"{i},{'x' * 200}\n" for i in range(200_000)))
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, b text") as table:
        with scylla_inject_error(cql, "ingest_after_timestamp", one_shot=True):
            task = start_ingest(cql, table, path, **strategy)
            wait_for_injection_enter(cql, "ingest_after_timestamp")
            cql.execute(f"DROP TABLE {table}")
            message_injection(cql, "ingest_after_timestamp")
            with pytest.raises(IngestError, match="dropped"):
                finish_ingest(cql, task)
            assert (import_status(cql, task).state, import_status(cql, task).error) == ("cancelled", "the table was dropped")
        cql.execute(f"CREATE TABLE {table} (id int PRIMARY KEY, b text)")
    for delay in (0, 0.05, 0.1, 0.2, 0.4):
        with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, b text") as table:
            task = start_ingest(cql, table, path, **strategy)
            time.sleep(delay)
            cql.execute(f"DROP TABLE {table}")
            try:
                finish_ingest(cql, task)
            except IngestError as e:
                assert "dropped" in str(e) or "find a column family" in str(e), e
                assert import_status(cql, task).state == "cancelled"
            cql.execute(f"CREATE TABLE {table} (id int PRIMARY KEY)")


# A load that fails while it reads the file adds nothing to the table.
def test_failed_load_adds_nothing(cql, simple_table, temp_workdir):
    text = "id,a\n" + "".join(f"{i},1\n" for i in range(50_000)) + "x,1\n"
    task = start_ingest(cql, simple_table, write_file(temp_workdir, "rows.csv", text))
    with pytest.raises(IngestError, match="was rejected on node"):
        finish_ingest(cql, task)
    status = import_status(cql, task)
    assert (status.state, status.statistics) == ("failed", None) and status.ended_at
    assert list(cql.execute(f"SELECT id FROM {simple_table}")) == []


# The directory that IMPORT may read
@pytest.fixture
def import_directory(cql):
    path = json.loads(cql.execute("SELECT value FROM system.config WHERE name = 'import_directory'").one().value)
    if not path:
        skip_env("import_directory is not set")
    os.makedirs(path, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path) as directory:
        yield directory


def run_import(cql, statement):
    result = cql.execute(statement)
    assert result.column_names == ["task_id"]
    return finish_ingest(cql, result.one().task_id)


def test_import_statement(cql, simple_table, import_directory):
    relative = os.path.join(os.path.basename(import_directory), "a.csv")
    path = write_file(import_directory, "a.csv", "id,a,b\n1,2,x\n")
    assert run_import(cql, f"IMPORT INTO {simple_table} FROM '{relative}'")["rows"] == 1
    write_file(import_directory, "b.txt", "id;a;b\n1;;y\nbad;1;\n2;3;it's\n")
    statistics = run_import(cql, f"import into {simple_table} from '{import_directory}/b.txt' with format = 'csv' and delimiter = ';' and nulls = 'delete' and max_rejected_rows = 1")
    assert (statistics["rows"], statistics["rejected"]) == (2, 1)
    assert sorted(cql.execute(f"SELECT id, a, b FROM {simple_table}")) == [(1, None, "y"), (2, 3, "it's")]
    assert finish_ingest(cql, cql.execute(cql.prepare(f"IMPORT INTO {simple_table} FROM '{path}'")).one().task_id)["rows"] == 1
    assert sorted(cql.execute(f"SELECT id, a, b FROM {simple_table}")) == [(1, 2, "x"), (2, 3, "it's")]


# IMPORT must not be a way to read other files of the server.
def test_import_stays_in_directory(cql, simple_table, import_directory, temp_workdir):
    outside = write_file(temp_workdir, "a.csv", "id\n1\n")
    write_file(import_directory, "a.csv", "id\n1\n")
    os.symlink(outside, f"{import_directory}/link.csv")
    os.symlink(temp_workdir, f"{import_directory}/linked")
    os.mkdir(f"{import_directory}/d.csv")
    root = os.path.dirname(import_directory)
    for path, message in [
        (outside, "not in the import directory"),
        (f"{import_directory}/../../../etc/passwd", "not in the import directory"),
        ("../a.csv", "not in the import directory"),
        ("../../../../../../../../etc/passwd", "not in the import directory"),
        ("/etc/passwd", "not in the import directory"),
        (f"file://{import_directory}/a.csv", "scheme must be"),
        ("file:///etc/passwd", "scheme must be"),
        ("FILE://localhost/etc/passwd", "scheme must be"),
        # These are names of files like any other.
        ("file:/etc/passwd", "No such file"),
        # A backslash escapes the character after it, as in a pattern.
        (r"..\..\etc\passwd", "no file matches"),
        ("%2e%2e/%2e%2e/etc/passwd", "No such file"),
        (root + "2/a.csv", "not in the import directory"),
        ("", "not in the import directory"),
        (".", "not in the import directory"),
        (root, "not in the import directory"),
        (f"{import_directory}/link.csv", "symbolic link"),
        (f"{import_directory}/linked/a.csv", "symbolic link"),
        (f"{import_directory}/d.csv", "not a regular file"),
        (f"{import_directory}/a.csv/b.csv", "cannot read"),
        (f"{import_directory}/missing.csv", "No such file"),
    ]:
        with pytest.raises(InvalidRequest, match=message):
            cql.execute(f"IMPORT INTO {simple_table} FROM '{path}'")
    assert list(cql.execute(f"SELECT id FROM {simple_table}")) == []


def test_bad_import_statements(cql, simple_table, import_directory):
    path = write_file(import_directory, "a.csv", "id\n1\n")
    for options, message in [("nulls = 'no'", "keep or delete"), ("format = 'orc'", "format must be"), ("delimiter = 'ab'", "single character"),
            ("delimiter = ''", "single character"), ("max_rejected_rows = -1", "negative"), ("strategy = 'runs'", "Unknown property"),
            ("max_rejected_rows = 'x'", "max_rejected_rows"), ("format = {'a': 'b'}", "format"), ("format = 'csv' AND format = 'csv'", "format")]:
        with pytest.raises((InvalidRequest, SyntaxException, ConfigurationException), match=message):
            cql.execute(f"IMPORT INTO {simple_table} FROM '{path}' WITH {options}")
    for statement in (f"IMPORT INTO {simple_table}", f"IMPORT {simple_table} FROM '{path}'", f"IMPORT INTO {simple_table} FROM a", f"IMPORT INTO {simple_table} FROM '{path}' WITH"):
        with pytest.raises(SyntaxException):
            cql.execute(statement)
    with pytest.raises(InvalidRequest, match="does not exist"):
        cql.execute(f"IMPORT INTO {simple_table}2 FROM '{path}'")


def test_import_permissions(cql, simple_table, import_directory):
    path = write_file(import_directory, "a.csv", "id\n1\n")
    with new_user(cql) as user, new_session(cql, user) as session:
        cql.execute(f"GRANT SELECT ON {simple_table} TO {user}")
        with pytest.raises(Unauthorized, match="MODIFY"):
            session.execute(f"IMPORT INTO {simple_table} FROM '{path}'")
        cql.execute(f"GRANT MODIFY ON {simple_table} TO {user}")
        deadline = time.time() + 60
        while True:
            try:
                finish_ingest(cql, session.execute(f"IMPORT INTO {simple_table} FROM '{path}'").one().task_id)
                break
            except Unauthorized: # Permissions are cached.
                assert time.time() < deadline
                time.sleep(0.1)
        rows = list(cql.execute("SELECT username, client_address, keyspace_name, table_name FROM system.imports"))
        assert [r for r in rows if r.username == user and f"{r.keyspace_name}.{r.table_name}" == simple_table and r.client_address]
        # Like other system tables, system.imports needs a permission to be read.
        with pytest.raises(Unauthorized, match="SELECT"):
            session.execute("SELECT * FROM system.imports")


# IMPORT is not a reserved word.
def test_import_as_name(cql, test_keyspace_tablets):
    with new_test_table(cql, test_keyspace_tablets, "import int PRIMARY KEY") as table:
        cql.execute(f"INSERT INTO {table} (import) VALUES (1)")
        assert list(cql.execute(f"SELECT import FROM {table}")) == [(1,)]


def start_ingest_files(cql, table, paths, **params):
    return start_ingest(cql, table, "", **{**params, "source": "", "sources": json.dumps(paths)})


# Several files are loaded in the order of the request. A file that comes again, also by
# another name, is loaded at its first place. All rows of a file have one timestamp, and
# those of later files win.
def test_several_files(cql, simple_table, temp_workdir):
    c = write_file(temp_workdir, "c.csv", "id,a,b\n1,3,c\n3,3,c\n")
    a = write_file(temp_workdir, "a.csv", "id,a,b\n1,1,a\n2,1,a\n4,1,a\n")
    b = write_file(temp_workdir, "b.jsonl", '{"id":1,"a":2}\n{"id":2,"a":2,"b":"b"}\nbad\n')
    link = f"{temp_workdir}/link.csv"
    os.symlink(a, link)
    again = f"{temp_workdir}/./a.csv"
    task = start_ingest_files(cql, simple_table, [c, a, b, a, again, link], max_rejected_rows=1)
    statistics = finish_ingest(cql, task)
    assert (statistics["files"], statistics["rows"], statistics["rejected"]) == (3, 7, 1)
    assert [f["file"] for f in statistics["per_file"]] == [c, a, b]
    assert [f["rows"] for f in statistics["per_file"]] == [2, 3, 2]
    status = import_status(cql, task)
    assert (status.files, status.files_done, status.rows, status.rejected_rows) == ([c, a, b], 3, 7, 1)
    assert [(r.file, r.reason) for r in read_rejects(cql, task, "file, reason")] == [(2, "malformed JSON")]
    assert status.source == f"{c}, {a}, {b}, {a}, {again}, {link}"
    assert sorted(cql.execute(f"SELECT id, a, b FROM {simple_table}")) == [(1, 2, "a"), (2, 2, "b"), (3, 3, "c"), (4, 1, "a")]
    times = {r.id: r.t for r in cql.execute(f"SELECT id, WRITETIME(a) AS t FROM {simple_table}")}
    assert times[4] - times[3] == 1 and times[2] - times[4] == 1 and times[1] == times[2]


# Writes made while a load runs are newer than the rows of all its files.
def test_several_files_and_other_writes(cql, simple_table, temp_workdir):
    paths = [write_file(temp_workdir, f"{i}.csv", f"id,a\n{i},{i}\n9,{i}\n") for i in range(3)]
    with scylla_inject_error(cql, "ingest_after_timestamp", one_shot=True):
        task = start_ingest_files(cql, simple_table, paths)
        wait_for_injection_enter(cql, "ingest_after_timestamp")
        cql.execute(f"INSERT INTO {simple_table} (id, a) VALUES (9, 100)")
        message_injection(cql, "ingest_after_timestamp")
        assert finish_ingest(cql, task)["rows"] == 6
    assert dict(cql.execute(f"SELECT id, a FROM {simple_table}")) == {0: 0, 1: 1, 2: 2, 9: 100}


# The matches of a wildcard are in the order of the bytes of their names: 10 comes
# before 9. Names in the request keep their order.
def test_wildcards(cql, simple_table, temp_workdir):
    for name, a in [("9.csv", 9), ("10.csv", 10), ("x9.csv", 0), (".1.csv", 0), ("9.txt", 0)]:
        write_file(temp_workdir, name, f"id,a\n1,{a}\n2,{a}\n")
    write_file(temp_workdir, "only.csv", "id,a\n3,3\n")
    os.mkdir(f"{temp_workdir}/d.csv")
    statistics = ingest(cql, simple_table, f"{temp_workdir}/[0-9]*.csv")
    assert [f["file"] for f in statistics["per_file"]] == [f"{temp_workdir}/10.csv", f"{temp_workdir}/9.csv"]
    assert dict(cql.execute(f"SELECT id, a FROM {simple_table}")) == {1: 9, 2: 9}
    statistics = finish_ingest(cql, start_ingest_files(cql, simple_table, [f"{temp_workdir}/9.csv", f"{temp_workdir}/[0-9]*.csv"]))
    assert [f["file"] for f in statistics["per_file"]] == [f"{temp_workdir}/9.csv", f"{temp_workdir}/10.csv"]
    assert dict(cql.execute(f"SELECT id, a FROM {simple_table}")) == {1: 10, 2: 10}
    # One file is one file.
    assert "per_file" not in ingest(cql, simple_table, f"{temp_workdir}/o?ly.csv")
    for pattern, message in [(f"{temp_workdir}/*.parquet", "no file matches"), (f"{temp_workdir}/*/a.csv", "only the name of the file"),
                             ("*.csv", "not an absolute path"), (f"{temp_workdir}/missing/*.csv", "cannot list"),
                             ("http://127.0.0.1:1/*.csv", "can't list its files")]:
        with pytest.raises(IngestError, match=message):
            start_ingest_files(cql, simple_table, [pattern])


# Only the first file has to fit the table before the load starts. A later one that
# doesn't ends it, and the rows of the files before stay.
def test_bad_later_file(cql, simple_table, temp_workdir):
    a = write_file(temp_workdir, "a.csv", "id,a\n1,1\n")
    b = write_file(temp_workdir, "b.csv", "nope,a\n2,2\n")
    with pytest.raises(IngestError, match="nope"):
        finish_ingest(cql, start_ingest_files(cql, simple_table, [a, b]))
    assert dict(cql.execute(f"SELECT id, a FROM {simple_table}")) == {1: 1}
    with pytest.raises(IngestError, match="No such file"):
        start_ingest_files(cql, simple_table, [a, f"{temp_workdir}/missing.csv"])


# max_rejected_rows counts the rejected rows of all files.
def test_rejected_rows_of_several_files(cql, simple_table, temp_workdir):
    paths = [write_file(temp_workdir, f"{i}.csv", f"id,a\n{i},1\nx,1\n") for i in range(3)]
    task = start_ingest_files(cql, simple_table, paths, max_rejected_rows=2)
    with pytest.raises(IngestError, match="rejected"):
        finish_ingest(cql, task)
    assert [r.file for r in read_rejects(cql, task, "file")] == [0, 1]
    assert finish_ingest(cql, start_ingest_files(cql, simple_table, paths, max_rejected_rows=3))["rejected"] == 3


def test_import_several_files(cql, simple_table, import_directory, temp_workdir):
    base = os.path.basename(import_directory)
    write_file(import_directory, "a.csv", "id,a\n1,1\n")
    os.mkdir(f"{import_directory}/d")
    write_file(import_directory, "d/b1.csv", "id,a\n1,2\n2,2\n")
    write_file(import_directory, "d/b2.csv", "id,a\n2,3\n")
    os.symlink(write_file(temp_workdir, "b3.csv", "id,a\n3,3\n"), f"{import_directory}/d/b3.csv")
    with pytest.raises(InvalidRequest, match="symbolic link"):
        cql.execute(f"IMPORT INTO {simple_table} FROM '{base}/a.csv', '{base}/d/b*.csv'")
    os.unlink(f"{import_directory}/d/b3.csv")
    statistics = run_import(cql, f"IMPORT INTO {simple_table} FROM '{base}/d/b*.csv', '{base}/a.csv' WITH format = 'csv'")
    assert statistics["files"] == 3
    # a.csv is last.
    assert dict(cql.execute(f"SELECT id, a FROM {simple_table}")) == {1: 1, 2: 3}
    for path, message in [(f"{base}/../../*.csv", "not in the import directory"), (f"{temp_workdir}/*.csv", "not in the import directory"),
                          (f"{base}/*/b1.csv", "only the name of the file"), ("file:///etc/*", "scheme must be")]:
        with pytest.raises(InvalidRequest, match=message):
            cql.execute(f"IMPORT INTO {simple_table} FROM '{base}/a.csv', '{path}'")
    with pytest.raises(SyntaxException):
        cql.execute(f"IMPORT INTO {simple_table} FROM '{base}/a.csv',")


# ---- TRUNCATE
#
# TRUNCATE cancels the loads into the table that were requested before, running or
# waiting. Nothing of them is left in the table.

def truncate_in_background(cql, table):
    done = []
    def run():
        try:
            cql.execute(SimpleStatement(f"TRUNCATE {table}"), timeout=300)
            done.append(None)
        except Exception as e:
            done.append(e)
    thread = threading.Thread(target=run)
    thread.start()
    return thread, done


def check_truncated(cql, task):
    with pytest.raises(IngestError, match="abort|truncated"):
        finish_ingest(cql, task)
    status = import_status(cql, task)
    assert (status.state, status.error) == ("cancelled", "the table was truncated")
    return status


# TRUNCATE doesn't wait for the load: before its tablets are in the transition, or
# while some of them are loaded already.
@pytest.mark.parametrize("injection", ["ingest_after_timestamp", "ingest_before_odd_tablet"])
def test_truncate_during_load(cql, test_keyspace_tablets, temp_workdir, injection):
    path = write_file(temp_workdir, "rows.csv", "id,a\n" + "".join(f"{i},1\n" for i in range(1000)))
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, a int", "WITH tablets = {'min_tablet_count': 8}") as table:
        cql.execute(f"INSERT INTO {table} (id, a) VALUES (5000, 2)")
        with scylla_inject_error(cql, injection):
            task = start_ingest(cql, table, path)
            wait_for_injection_enter(cql, injection)
            thread, done = truncate_in_background(cql, table)
            thread.join(120)
            assert done == [None]
        check_truncated(cql, task)
        assert list(cql.execute(f"SELECT id FROM {table}")) == []
        # A load after the TRUNCATE is not affected.
        assert ingest(cql, table, path)["rows"] == 1000
        assert len(list(cql.execute(f"SELECT id FROM {table}"))) == 1000


# Also the files that were loaded already are truncated.
def test_truncate_between_files(cql, test_keyspace_tablets, temp_workdir):
    paths = [write_file(temp_workdir, f"{n}.csv", "id,a\n" + "".join(f"{i},{n}\n" for i in range(n * 100, n * 100 + 100))) for n in range(3)]
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, a int") as table:
        with scylla_inject_error(cql, "ingest_after_timestamp_of_file_1"):
            task = start_ingest_files(cql, table, paths)
            wait_for_injection_enter(cql, "ingest_after_timestamp_of_file_1")
            assert len(list(cql.execute(f"SELECT id FROM {table}"))) == 100
            thread, done = truncate_in_background(cql, table)
            thread.join(120)
            assert done == [None]
        assert check_truncated(cql, task).files_done == 1
        assert list(cql.execute(f"SELECT id FROM {table}")) == []


# If the node that leads the load doesn't hear of the TRUNCATE, the load ends when it
# would put the tablets of the next file in the transition. The TRUNCATE waits for the
# file whose tablets are in it already, and removes it too.
def test_truncate_not_heard(cql, test_keyspace_tablets, temp_workdir):
    paths = [write_file(temp_workdir, f"{n}.csv", "id,a\n" + "".join(f"{i},{n}\n" for i in range(n * 100, n * 100 + 100))) for n in range(3)]
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, a int") as table:
        with scylla_inject_error(cql, "ingest_ignore_cancel"), scylla_inject_error(cql, "ingest_after_timestamp_of_file_1"):
            task = start_ingest_files(cql, table, paths)
            wait_for_injection_enter(cql, "ingest_after_timestamp_of_file_1")
            thread, done = truncate_in_background(cql, table)
            time.sleep(2)
            assert not done and import_status(cql, task).state == "running"
            message_injection(cql, "ingest_after_timestamp_of_file_1")
            thread.join(120)
            assert done == [None]
            assert check_truncated(cql, task).files_done == 2
        assert list(cql.execute(f"SELECT id FROM {table}")) == []


# Loads that wait for another are cancelled too.
def test_truncate_waiting_loads(cql, simple_table, temp_workdir):
    first = write_file(temp_workdir, "1.csv", "id,a\n1,1\n")
    second = write_file(temp_workdir, "2.csv", "id,a\n2,2\n")
    with new_test_table(cql, simple_table.split(".")[0], "id int PRIMARY KEY, a int") as other:
        with scylla_inject_error(cql, "ingest_after_timestamp", one_shot=True):
            running = start_ingest(cql, simple_table, first)
            wait_for_injection_enter(cql, "ingest_after_timestamp")
            waiting = start_ingest(cql, simple_table, second)
            # Into another table
            unaffected = start_ingest(cql, other, second)
            thread, done = truncate_in_background(cql, simple_table)
            thread.join(120)
            assert done == [None]
        for task in (running, waiting):
            check_truncated(cql, task)
        finish_ingest(cql, unaffected)
        assert list(cql.execute(f"SELECT id FROM {simple_table}")) == []
        assert dict(cql.execute(f"SELECT id, a FROM {other}")) == {2: 2}


# A TRUNCATE of a table that no load is into costs nothing, and ended loads stay as they were.
def test_truncate_without_loads(cql, simple_table, temp_workdir):
    task = start_ingest(cql, simple_table, write_file(temp_workdir, "1.csv", "id,a\n1,1\n"))
    finish_ingest(cql, task)
    cql.execute(f"TRUNCATE {simple_table}")
    assert (import_status(cql, task).state, import_status(cql, task).error) == ("done", None)


# ---- Metrics

def ingest_metrics(cql):
    m = ScyllaMetrics.query(cql)
    names = ["rows", "rejected_rows", "sstables", "sstable_bytes", "files", "input_bytes", "retries"]
    values = {n: m.get(f"scylla_ingest_{n}") or 0 for n in names}
    for state in ("done", "failed", "cancelled"):
        values[state] = m.get("scylla_ingest_loads_ended", {"state": state}) or 0
    for state in ("queued", "running"):
        values[state] = m.get("scylla_ingest_loads", {"state": state})
    values["progress"] = m.get("scylla_ingest_progress")
    return values


def test_metrics(cql, simple_table, temp_workdir):
    a = write_file(temp_workdir, "a.csv", "id,a\n1,1\n2,x\n3,3\n")
    b = write_file(temp_workdir, "b.csv", "id,a\n4,4\n")
    before = ingest_metrics(cql)
    assert before["queued"] == before["running"] == 0 and before["progress"] == 0
    statistics = finish_ingest(cql, start_ingest_files(cql, simple_table, [a, b], max_rejected_rows=1))
    after = ingest_metrics(cql)
    diff = {k: after[k] - before[k] for k in after}
    assert (diff["rows"], diff["rejected_rows"], diff["files"], diff["done"], diff["failed"], diff["cancelled"]) == (3, 1, 2, 1, 0, 0)
    assert diff["input_bytes"] == os.path.getsize(a) + os.path.getsize(b)
    assert diff["sstables"] == sum(f["sstables"] for f in statistics["per_file"])
    assert diff["sstable_bytes"] == sum(f["sstable_bytes"] for f in statistics["per_file"])
    assert diff["retries"] == 0
    with pytest.raises(IngestError):
        ingest(cql, simple_table, a)
    last = ingest_metrics(cql)
    assert (last["failed"] - after["failed"], last["files"] - after["files"]) == (1, 0)


def test_metrics_of_running_loads(cql, simple_table, temp_workdir):
    path = write_file(temp_workdir, "a.csv", "id,a\n1,1\n")
    with scylla_inject_error(cql, "ingest_after_timestamp", one_shot=True):
        running = start_ingest(cql, simple_table, path)
        wait_for_injection_enter(cql, "ingest_after_timestamp")
        waiting = start_ingest(cql, simple_table, path)
        m = ingest_metrics(cql)
        assert (m["running"], m["queued"]) == (1, 1) and 0 <= m["progress"] < 100
        message_injection(cql, "ingest_after_timestamp")
        finish_ingest(cql, running)
        finish_ingest(cql, waiting)
    m = ingest_metrics(cql)
    assert (m["running"], m["queued"], m["progress"]) == (0, 0, 0)
