# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

#############################################################################
# Tests for loading CSV files with the IMPORT statement.
#
# The expected values come from writing the same rows with regular CQL, or are
# worked out here, and never from the loader itself. What needs several nodes
# is tested in test/cluster/test_import.py.
#############################################################################

import csv
import io
import json
import os
import random
import re
import tempfile
import threading
import time

import pytest
import requests
from cassandra import ConsistencyLevel, Unauthorized
from cassandra.protocol import ConfigurationException, InvalidRequest, SyntaxException
from cassandra.query import SimpleStatement

from test.pylib.skip_types import skip_env
from . import nodetool
from .rest_api import scylla_inject_error, wait_for_injection_enter, message_injection
from .util import new_session, new_test_keyspace, new_test_table, new_type, new_user

pytestmark = pytest.mark.usefixtures("skip_without_import")

VALUES = os.path.join(os.path.dirname(__file__), "..", "resource", "ingest", "values.jsonl")
NESTED = os.path.join(os.path.dirname(__file__), "..", "resource", "ingest", "nested.jsonl")

# The columns of VALUES
SCHEMA = """pk bigint, ck text, i8 tinyint, i16 smallint, i32 int, i64 bigint, vi varint, f float, d double, de decimal, b boolean,
    t text, a ascii, bl blob, u uuid, ts timestamp, dd date, tm time, ip inet, PRIMARY KEY (pk, ck)"""


@pytest.fixture(scope="module")
def skip_without_import(cql, scylla_only, test_keyspace_tablets):
    if not nodetool.has_rest_api(cql):
        skip_env("REST API not available")
    if not test_keyspace_tablets:
        skip_env("IMPORT needs tablets")


# A new directory in the one that IMPORT may read
@pytest.fixture
def directory(cql):
    path = json.loads(cql.execute("SELECT value FROM system.config WHERE name = 'import_directory'").one().value)
    if not path:
        skip_env("import_directory is not set")
    os.makedirs(path, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path) as d:
        yield d


@pytest.fixture
def simple_table(cql, test_keyspace_tablets):
    with new_test_table(cql, test_keyspace_tablets, 'id int PRIMARY KEY, a int, b text, "Up" text') as table:
        yield table


class ImportFailed(Exception):
    pass


def write_file(directory, name, text):
    path = os.path.join(directory, name)
    with open(path, "wb") as f:
        f.write(text if isinstance(text, bytes) else text.encode())
    return path


# Starts a load of one or several files and returns the id of its task.
def start(cql, table, paths, options=""):
    paths = [paths] if isinstance(paths, str) else paths
    result = cql.execute(f"IMPORT INTO {table} FROM {', '.join(f"'{p}'" for p in paths)} {options}")
    assert result.column_names == ["task_id"]
    return result.one().task_id


def task_status(cql, task):
    response = requests.get(f"{nodetool.rest_api_url(cql)}/task_manager/task_status/{task}", timeout=60)
    response.raise_for_status()
    return response.json()


# The row of a load in system.imports
def import_status(cql, task):
    return cql.execute(f"SELECT * FROM system.imports WHERE task_id = {task}").one()


# Waits for a load and returns its statistics. Raises ImportFailed if it didn't complete. A
# load that hangs fails the test.
def finish(cql, task):
    response = requests.get(f"{nodetool.rest_api_url(cql)}/task_manager/wait_task/{task}", params={"timeout": 300}, timeout=310)
    assert response.status_code == 200, response.text
    status = import_status(cql, task)
    assert (status.state == "done") == (response.json()["state"] == "done")
    if status.state != "done":
        assert status.state in ("failed", "cancelled") and status.error
        raise ImportFailed(status.error)
    assert status.progress == 100
    statistics = json.loads(status.statistics)
    assert (status.rows, status.rejected_rows) == (statistics["rows"], statistics["rejected"])
    return statistics


def abort(cql, task):
    requests.post(f"{nodetool.rest_api_url(cql)}/task_manager/abort_task/{task}", timeout=60).raise_for_status()


def load(cql, table, directory, text, options=""):
    return finish(cql, start(cql, table, write_file(directory, "rows.csv", text), options))


def content(cql, table, columns="*"):
    return sorted(map(repr, cql.execute(f"SELECT {columns} FROM {table}")))


def to_csv(rows, delimiter=",", lineterminator="\n"):
    def text(v):
        return "" if v is None else json.dumps(v) if isinstance(v, (list, dict)) else v[2:] if isinstance(v, str) and v.startswith("0x") else str(v)
    out = io.StringIO()
    writer = csv.writer(out, delimiter=delimiter, lineterminator=lineterminator)
    writer.writerow(rows[0])
    for r in rows:
        writer.writerow([text(v) for v in r.values()])
    return out.getvalue()


# Writes rows with INSERT JSON. Doubles go in as strings, because INSERT JSON rounds
# JSON numbers like 202.78939168663902 wrongly: rjson doesn't use RapidJSON's
# kParseFullPrecisionFlag.
def insert_rows(cql, table, rows):
    insert = cql.prepare(f"INSERT INTO {table} JSON ?")
    for r in rows:
        cql.execute(insert, [json.dumps({**r, "d": None if r["d"] is None else repr(r["d"])})])


# Rows with all types. An empty field is null in CSV, and csv.writer doesn't quote empty strings.
@pytest.fixture(scope="module")
def all_types():
    with open(VALUES) as f:
        return [{k: v if v != "" else None for k, v in json.loads(line).items()} for line in f]


@pytest.mark.parametrize("delimiter,lineterminator", [(",", "\n"), ("\t", "\r\n"), ("|", "\n")])
def test_all_types(cql, test_keyspace_tablets, all_types, directory, delimiter, lineterminator):
    with new_test_table(cql, test_keyspace_tablets, SCHEMA) as inserted, new_test_table(cql, test_keyspace_tablets, SCHEMA) as loaded:
        insert_rows(cql, inserted, all_types)
        load(cql, loaded, directory, to_csv(all_types, delimiter, lineterminator), f"WITH delimiter = '{delimiter}'")
        assert content(cql, loaded) == content(cql, inserted)


# With nulls = 'delete' a file does the same to rows with other values as INSERT.
def test_delete_nulls(cql, test_keyspace_tablets, all_types, directory):
    full = {k: next(r[k] for r in all_types if r[k] is not None) for k in all_types[0]}
    old = [{**full, "pk": r["pk"], "ck": r["ck"]} for r in all_types]
    with new_test_table(cql, test_keyspace_tablets, SCHEMA) as inserted, new_test_table(cql, test_keyspace_tablets, SCHEMA) as loaded:
        for table in (inserted, loaded):
            insert_rows(cql, table, old)
        insert_rows(cql, inserted, all_types)
        load(cql, loaded, directory, to_csv(all_types), "WITH nulls = 'delete'")
        assert content(cql, loaded) == content(cql, inserted)


# A clustering order that is reversed changes how the sstable is sorted.
def test_clustering_order(cql, test_keyspace_tablets, directory):
    rnd = random.Random(3)
    rows = [(rnd.randrange(5), rnd.randrange(-50, 50), rnd.choice("abc") * rnd.randrange(1, 12)) for _ in range(2000)]
    with new_test_table(cql, test_keyspace_tablets, "p int, c int, d text, PRIMARY KEY (p, c, d)", "WITH CLUSTERING ORDER BY (c DESC, d ASC)") as table:
        load(cql, table, directory, "p,c,d\n" + "".join(f"{p},{c},{d}\n" for p, c, d in rows))
        for p in range(5):
            expected = sorted((r[1:] for r in set(rows) if r[0] == p), key=lambda r: (-r[0], r[1]))
            assert [(r.c, r.d) for r in cql.execute(f"SELECT c, d FROM {table} WHERE p = {p}")] == expected
            assert [(r.c, r.d) for r in cql.execute(f"SELECT c, d FROM {table} WHERE p = {p} AND c < 10 AND c > -10")] == [r for r in expected if -10 < r[0] < 10]


# A partition key with several components is hashed differently.
def test_composite_partition_key(cql, test_keyspace_tablets, directory):
    with new_test_table(cql, test_keyspace_tablets, "p int, q text, v int, PRIMARY KEY ((p, q))") as table:
        load(cql, table, directory, "v,q,p\n" + "".join(f"{i},k{i % 7},{i}\n" for i in range(100)))
        for i in range(100):
            assert list(cql.execute(f"SELECT v FROM {table} WHERE p = {i} AND q = 'k{i % 7}'")) == [(i,)]


# Files that shards read in several pieces of 8 MiB. Strings have newlines, quotes and
# delimiters, so most positions in the file look like the start of a row. Some keys
# repeat: for each column the largest value wins, and null loses.
def test_large_file(cql, test_keyspace_tablets, directory):
    rnd = random.Random(2)
    pieces = ['"', '""', "\n", "\\", '\\"', "{", ",", "\n1,2,3\n", " text ", "é"]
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
    text = to_csv(rows).encode()
    assert len(text) > 2 * 8 * 2**20
    with new_test_table(cql, test_keyspace_tablets, "pk int, ck int, a text, b int, PRIMARY KEY (pk, ck)") as table:
        load(cql, table, directory, text)
        assert {(r.pk, r.ck): [r.a, r.b] for r in cql.execute(f"SELECT * FROM {table}")} == expected


# Here the second piece of 8 MiB starts inside of 1000 escaped quotes, between the two
# characters of one or right before one.
@pytest.mark.parametrize("shift", [0, 1])
def test_piece_starts_at_escape(cql, simple_table, directory, shift):
    piece = 8 * 2**20
    lines, values, size = ["id,b\n"], [], 5

    def add(value):
        nonlocal size
        lines.append('%d,"%s"\n' % (len(values), value.replace('"', '""')))
        values.append(value)
        size += len(lines[-1])
    while size < piece - 4000:
        add("x" * 1000)
    # The first piece starts after the header.
    start_of_second = piece + 5
    padding = start_of_second - 1000 + shift - size - len(f'{len(values)},"')
    add("x" * padding + '"' * 1000)
    text = "".join(lines)
    assert text[start_of_second - 1000 + shift - 1] == "x" and text[start_of_second - 1000 + shift:].startswith('"' * 2001)
    for _ in range(1000):
        add("y" * 1000)
    load(cql, simple_table, directory, "".join(lines))
    assert dict(cql.execute(f"SELECT id, b FROM {simple_table}")) == dict(enumerate(values))


# Rows that are almost as long as they can be, of which some continue in the next piece.
def test_long_rows(cql, simple_table, directory):
    load(cql, simple_table, directory, "id,b\n" + "".join(f"{i},{chr(97 + i % 26) * 130_000}\n" for i in range(200)))
    assert {r.id: (len(r.b), set(r.b)) for r in cql.execute(f"SELECT id, b FROM {simple_table}")} == {i: (130_000, {chr(97 + i % 26)}) for i in range(200)}


def test_timestamps(cql, test_keyspace_tablets, directory):
    forms = ["2025-04-05", "2025-04-05 21:39", "2025-04-05T21:39:21", "2025-04-05 21:39:21.3", "2025-04-05 21:39:21.366+0000", "2025-04-05T21:39:21.366Z",
             "2025-04-05 21:39:21+02:00", "2025-04-05 00:10:21-0330", "1960-02-29 23:59:59.999+05", "2025-04-05T21:39Z", "1743889161366", "-1"]
    schema = "id int PRIMARY KEY, ts timestamp"
    with new_test_table(cql, test_keyspace_tablets, schema) as inserted, new_test_table(cql, test_keyspace_tablets, schema) as loaded:
        for i, form in enumerate(forms):
            cql.execute(f"INSERT INTO {inserted} (id, ts) VALUES ({i}, {form if form.lstrip('-').isdigit() else repr(form)})")
        load(cql, loaded, directory, "id,ts\n" + "".join(f"{i},{form}\n" for i, form in enumerate(forms)))
        assert content(cql, loaded) == content(cql, inserted)
        # CQL has only milliseconds.
        load(cql, loaded, directory, "id,ts\n100,2025-04-05T21:39:21.366999Z\n")
        assert cql.execute(f"SELECT ts FROM {loaded} WHERE id = 100").one().ts.microsecond == 366000


def test_format_details(cql, simple_table, directory):
    # A byte order mark, line ends with carriage returns, empty lines, quoted names, a last line without its end
    load(cql, simple_table, directory, '\ufeff"id",a,b,Up\r\n\r\n1,5,"",x\r\n\n2,,"say ""hi""\r\n, it\'s",\r\n3,7,,')
    assert sorted(cql.execute(f'SELECT id, a, b, "Up" FROM {simple_table}')) == [(1, 5, "", "x"), (2, None, 'say "hi"\r\n, it\'s', None), (3, 7, None, None)]
    # No rows
    load(cql, simple_table, directory, "id,a\n")
    assert len(content(cql, simple_table)) == 3


# The error has the position of the row, but none of its values, and the load adds nothing.
@pytest.mark.parametrize("row,message", [
    ("2,x,", "not a valid int for column a"),
    ("2,1.5,", "not a valid int for column a"),
    ("2,99999999999,", "not a valid int for column a"),
    ("abc,1,", "not a valid int for key column id"),
    (",1,secret", "no value for key column id"),
    ("3,1", "2 fields instead of 3"),
    ("4,5,6,7", "4 fields instead of 3"),
    ("5,1,\xff\xfe", "not a valid text for column b"),
    ("6,1," + "x" * 140_000, "it takes .* more than"),
], ids=str.split("text fraction range key no_key short long utf8 large"))
def test_bad_rows(cql, simple_table, directory, row, message):
    before = "id,a,b\n1,5,x\n"
    text = (before + row + "\n11,7,y\n").encode("latin-1")
    with pytest.raises(ImportFailed, match=message) as e:
        load(cql, simple_table, directory, text)
    start, node, reason = re.fullmatch("(.*) on node ([-0-9a-f]{36}): (.*)", str(e.value), re.DOTALL).groups()
    assert f"the row at byte {len(before)} was rejected" in start
    # The ID of the node is random, and may contain a short value by chance.
    for value in row.split(","):
        assert len(value) < 3 or value not in start + reason
    assert content(cql, simple_table) == []


def test_error_in_large_file(cql, simple_table, directory):
    before = "id,b\n" + "".join(f"{i},{'x' * 200}\n" for i in range(100_000))
    with pytest.raises(ImportFailed, match=f"the row at byte {len(before)} was rejected on node .*: not a valid int for key column id"):
        load(cql, simple_table, directory, before + "x,1\n" + before[5:])
    assert content(cql, simple_table) == []
    load(cql, simple_table, directory, before)
    assert cql.execute(f"SELECT COUNT(*) FROM {simple_table}").one()[0] == 100_000


@pytest.mark.parametrize("text,message", [
    ("", "no header"),
    ("id,a", "no header"),
    ("id,zzz\n1,2\n", "no column zzz"),
    ("a,b\n1,2\n", "no primary key column id"),
    ("id,a,a\n1,2,3\n", "two columns a"),
    ("id,up\n1,2\n", "no column up"),
])
def test_unusable_files(cql, simple_table, directory, text, message):
    path = write_file(directory, "rows.csv", text)
    with pytest.raises(InvalidRequest, match=message):
        start(cql, simple_table, path)


# The keyspace has 3 replicas, even on a single node.
def read_rejects(cql, task, columns="position, reason"):
    statement = f"SELECT {columns} FROM system_distributed.import_rejects WHERE task_id = {task}"
    return list(cql.execute(SimpleStatement(statement, consistency_level=ConsistencyLevel.ONE)))


# Each rejected row is recorded with where it starts, the node that read it and the
# reason, which names the column but none of the values.
def test_rejects_are_recorded(cql, simple_table, directory):
    text = "id,a,b\n1,5,x\n2,x,secret\n3,1\n,1,x\n4,5,6,7\n\n11,7,y"
    path = write_file(directory, "bad.csv", text)
    task = start(cql, simple_table, path, "WITH max_rejected_rows = 100")
    statistics = finish(cql, task)
    assert (statistics["rows"], statistics["rejected"]) == (2, 4)
    assert sorted(cql.execute(f"SELECT id, a FROM {simple_table}")) == [(1, 5), (11, 7)]
    assert read_rejects(cql, task) == [
        (text.index("2,x,"), "not a valid int for column a"),
        (text.index("3,1\n"), "2 fields instead of 3"),
        (text.index(",1,x"), "no value for key column id"),
        (text.index("4,5,6,7"), "4 fields instead of 3")]
    [local] = cql.execute("SELECT host_id FROM system.local")
    rows = read_rejects(cql, task, "host_id, ttl(reason) AS ttl")
    assert all(r.host_id == local.host_id and 6 * 86400 < r.ttl <= 7 * 86400 for r in rows)
    # The error of a load that fails says where, but not what.
    task = start(cql, simple_table, path, "WITH max_rejected_rows = 1")
    with pytest.raises(ImportFailed, match=f"the row at byte {text.index('3,1')} was rejected on node .*: 2 fields instead of 3") as error:
        finish(cql, task)
    assert "secret" not in str(error.value) and "3,1" not in str(error.value)
    assert [r.position for r in read_rejects(cql, task)] == [text.index("2,x,")]


def test_max_rejected_rows(cql, simple_table, directory):
    path = write_file(directory, "bad.csv", "id,a\n" + "".join(f"{i},{'x' if i % 10 == 0 else 1}\n" for i in range(100)))
    for allowed in (0, 9):
        with pytest.raises(ImportFailed, match="rejected"):
            finish(cql, start(cql, simple_table, path, f"WITH max_rejected_rows = {allowed}"))
        assert content(cql, simple_table) == []
    assert finish(cql, start(cql, simple_table, path, "WITH max_rejected_rows = 10"))["rows"] == 90


# The limit holds for all shards together, and several may be past the last row they can reject.
def test_rejected_rows_in_large_file(cql, simple_table, directory):
    lines = [f"{'x' if i % 1000 == 0 else i},{'y' * 200}\n" for i in range(150_000)]
    path = write_file(directory, "bad.csv", "id,b\n" + "".join(lines))
    with pytest.raises(ImportFailed, match="rejected"):
        finish(cql, start(cql, simple_table, path, "WITH max_rejected_rows = 149"))
    assert content(cql, simple_table) == []
    task = start(cql, simple_table, path, "WITH max_rejected_rows = 150")
    statistics = finish(cql, task)
    assert (statistics["rows"], statistics["rejected"]) == (149_850, 150)
    positions, at = [], 5
    for i, line in enumerate(lines):
        if i % 1000 == 0:
            positions.append(at)
        at += len(line)
    assert [r.position for r in read_rejects(cql, task)] == positions


# ---- Collections, tuples, user-defined types and vectors, which are JSON in a CSV file

# The columns of nested.jsonl. With `frozen` empty, those that can be are not frozen.
@pytest.fixture(scope="module", params=["frozen", "non-frozen"])
def nested(request, cql, test_keyspace_tablets):
    with new_type(cql, test_keyspace_tablets, "(street text, zip int, tags frozen<list<text>>)") as address:
        def f(type):
            return f"frozen<{type}>" if request.param == "frozen" else type
        schema = f"""id int PRIMARY KEY, l {f("list<int>")}, s {f("set<text>")}, si {f("set<int>")}, m {f("map<text, double>")},
            ml {f("map<int, frozen<list<text>>>")}, u {f(address)}, lu {f(f"list<frozen<{address}>>")}, t tuple<int, text>, v vector<float, 3>,
            vt vector<text, 2>, ll {f("list<frozen<list<int>>>")}, deep {f(f"map<int, frozen<list<frozen<{address}>>>>")}, st {f("list<timestamp>")}"""
        with open(NESTED) as file:
            yield schema, [json.loads(line) for line in file]


def insert_json(cql, table, rows):
    insert = cql.prepare(f"INSERT INTO {table} JSON ?")
    for r in rows:
        cql.execute(insert, [json.dumps(r)])


# The table must have what INSERT JSON makes of the same values, also after it is compacted
# with values that are older and newer.
@pytest.mark.parametrize("nulls", ["keep", "delete"])
def test_nested_types(cql, test_keyspace_tablets, nested, directory, nulls):
    schema, rows = nested
    rows = [{c: r.get(c) for c in rows[0]} for r in rows]
    # Every other row has a value in all columns.
    old = {c: next(r[c] for r in rows if r[c]) for c in rows[0]}
    with new_test_table(cql, test_keyspace_tablets, schema) as inserted, new_test_table(cql, test_keyspace_tablets, schema) as loaded:
        before = [{**old, "id": r["id"]} for r in rows[::2]]
        for table in (inserted, loaded):
            insert_json(cql, table, before)
        for r in rows:
            if nulls == "keep":
                r = {c: v for c, v in r.items() if v is not None}
            cql.execute(f"INSERT INTO {inserted} JSON %s DEFAULT {'NULL' if nulls == 'delete' else 'UNSET'}", [json.dumps(r)])
        assert load(cql, loaded, directory, to_csv(rows), f"WITH nulls = '{nulls}'")["rows"] == len(rows)
        assert content(cql, loaded) == content(cql, inserted)
        if "frozen<list<int>>, s" not in schema:
            # Single elements can be changed as always.
            for table in (inserted, loaded):
                cql.execute(f"UPDATE {table} SET l = l + [1], s = s + {{'new'}}, m['new'] = 1.5, u.zip = 7 WHERE id = 2")
                cql.execute(f"UPDATE {table} SET l = [0] + l, s = s - {{'plain'}} WHERE id = 3")
                cql.execute(f"DELETE m['plain'], u.street FROM {table} WHERE id = 1")
            assert content(cql, loaded) == content(cql, inserted)
        for table in (inserted, loaded):
            nodetool.flush(cql, table)
            nodetool.compact(cql, table)
        assert content(cql, loaded) == content(cql, inserted)
        assert len(content(cql, loaded)) == len(rows)


# The text must be JSON for the type. A bad value rejects the row, and never does more harm.
def test_bad_nested_values(cql, test_keyspace_tablets, directory):
    with new_test_table(cql, test_keyspace_tablets, """id int PRIMARY KEY, l list<int>, f frozen<list<int>>, m map<int, text>, t tuple<int, text>,
            v vector<float, 3>, vt vector<text, 2>""") as table:
        bad = [("l", v) for v in ("x", "1", "{}", "[1", "[1,x]", '["a"]', "[null]", "[1] 2", "", "[99999999999]")] + \
              [("f", v) for v in ("x", "[1.5]", "[", "{\"a\":1}")] + [("m", v) for v in ("[]", '{"a":"b"}', '{"1":null}')] + \
              [("t", v) for v in ("7", '["a","b"]', '[1,"b",3]')] + \
              [("v", v) for v in ("1", "[1,2]", "[1,2,3,4]", "[1,2,null]", '["a",1,2]', "[" * 1000)] + [("vt", '["a",""]')]
        columns = ("id", "l", "f", "m", "t", "v", "vt")
        rows = [{c: i if c == "id" else {"v": v} if c == column else None for c in columns} for i, (column, v) in enumerate(bad)]
        out = io.StringIO()
        writer = csv.writer(out, lineterminator="\n", quoting=csv.QUOTE_NOTNULL)
        writer.writerow(columns)
        for r in rows:
            writer.writerow([v["v"] if isinstance(v, dict) else v for v in r.values()])
        writer.writerow([100, "[1, 2]", "[3]", '{"1":"a"}', '[1,"b"]', "[1,2,3]", '["a","b"]'])
        task = start(cql, table, write_file(directory, "rows.csv", out.getvalue()), f"WITH max_rejected_rows = {len(bad)}")
        assert finish(cql, task)["rejected"] == len(bad)
        assert [r.reason.split()[-1] for r in read_rejects(cql, task)] == [c for c, _ in bad]
        [row] = cql.execute(f"SELECT * FROM {table}")
        assert (row.id, row.l, row.f, dict(row.m), tuple(row.t), list(row.v), list(row.vt)) == (100, [1, 2], [3], {1: "a"}, (1, "b"), [1, 2, 3], ["a", "b"])


# Rows with the same key are merged by element. A list has each index once.
def test_repeated_keys_with_collections(cql, test_keyspace_tablets, directory):
    with new_test_table(cql, test_keyspace_tablets, "id int, c int, l list<int>, s set<int>, m map<int, int>, a int, PRIMARY KEY (id, c)") as table:
        text = to_csv([dict(id=1, c=c, l=l, s=s, m=m, a=a) for c, l, s, m, a in [
            (1, [1, 2, 3], [1], {"1": 1}, 5), (1, [1, 2, 3], [2], {"1": 2, "2": 0}, 7), (1, [1, 2, 3], None, None, 6), (2, [], [], {}, None)]])
        for _ in range(2):
            load(cql, table, directory, text)
            assert sorted(cql.execute(f"SELECT id, c, a, l, s, m FROM {table}")) == [(1, 1, 7, [1, 2, 3], {1, 2}, {1: 2, 2: 0}), (1, 2, None, None, None, None)]


def test_nested_keys(cql, test_keyspace_tablets, directory):
    schema = "p frozen<list<int>>, c frozen<map<int, text>>, d tuple<int, int>, v int, PRIMARY KEY (p, c, d)"
    rows = [dict(p=[i % 3, i % 2], c={str(i % 5): "x" * (i % 4)}, d=[-i, i], v=i) for i in range(200)]
    with new_test_table(cql, test_keyspace_tablets, schema) as inserted, new_test_table(cql, test_keyspace_tablets, schema) as loaded:
        insert_json(cql, inserted, rows)
        load(cql, loaded, directory, to_csv(rows))
        assert content(cql, loaded) == content(cql, inserted)
        for p in range(3):
            query = "SELECT v FROM {} WHERE p = [%d, 1]" % p
            assert list(cql.execute(query.format(loaded))) == list(cql.execute(query.format(inserted)))


@pytest.mark.parametrize("schema,extra", [
    ("id int PRIMARY KEY, a counter", ""),
    ("id int, c int, a int static, PRIMARY KEY (id, c)", ""),
    ("id int PRIMARY KEY, a int", "WITH default_time_to_live = 100"),
])
def test_unsupported_tables(cql, test_keyspace_tablets, directory, schema, extra):
    with new_test_table(cql, test_keyspace_tablets, schema, extra) as table:
        with pytest.raises(InvalidRequest, match="can't be loaded into tables"):
            start(cql, table, write_file(directory, "rows.csv", "id\n1\n"))


def test_vnodes_unsupported(cql, this_dc, directory):
    options = f"WITH REPLICATION = {{'class': 'NetworkTopologyStrategy', '{this_dc}': 1}} AND TABLETS = {{'enabled': false}}"
    with new_test_keyspace(cql, options) as keyspace, new_test_table(cql, keyspace, "id int PRIMARY KEY") as table:
        with pytest.raises(InvalidRequest, match="tablets"):
            start(cql, table, write_file(directory, "rows.csv", "id\n1\n"))


# Loaded rows have the time of the load as their timestamp.
def test_order_with_other_writes(cql, simple_table, directory):
    cql.execute(f"INSERT INTO {simple_table} (id, a, b) VALUES (1, 1, 'before')")
    load(cql, simple_table, directory, "id,a\n1,2\n2,2\n")
    cql.execute(f"UPDATE {simple_table} SET a = 3 WHERE id = 2")
    assert sorted(cql.execute(f"SELECT id, a, b FROM {simple_table}")) == [(1, 2, "before"), (2, 3, None)]


# By default a null in a file means that there is no value. Unlike a null in INSERT, it
# doesn't delete what the row already has. Neither does a column that the file lacks.
def test_null_keeps_old_value(cql, simple_table, directory):
    cql.execute(f"INSERT INTO {simple_table} (id, a, b) VALUES (1, 5, 'old')")
    load(cql, simple_table, directory, "id,a,b\n1,,new\n")
    assert list(cql.execute(f"SELECT id, a, b FROM {simple_table}")) == [(1, 5, "new")]
    load(cql, simple_table, directory, "id,a\n1,\n", "WITH nulls = 'delete'")
    assert list(cql.execute(f"SELECT id, a, b FROM {simple_table}")) == [(1, None, "new")]


# Rows of one file have the same timestamp, so a null wins over a value.
def test_delete_nulls_of_repeated_keys(cql, simple_table, test_keyspace_tablets, directory):
    rows = [(1, 5, "x"), (1, None, "y"), (1, 7, "z"), (2, None, None), (2, 1, None), (3, 1, "a"), (3, 2, "b")]
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, a int, b text") as inserted:
        insert = cql.prepare(f"INSERT INTO {inserted} (id, a, b) VALUES (?, ?, ?) USING TIMESTAMP 1")
        for r in rows:
            cql.execute(insert, r)
        load(cql, simple_table, directory, to_csv([dict(zip(("id", "a", "b"), r)) for r in rows]), "WITH nulls = 'delete'")
        assert content(cql, simple_table, "id, a, b") == content(cql, inserted, "id, a, b")
        assert sorted(cql.execute(f"SELECT id, a, b FROM {simple_table}")) == [(1, None, "z"), (2, None, None), (3, 2, "b")]


# Rows that are in the cache, in a memtable and in an sstable before the load
# must all give way to the loaded ones, with no read returning them afterwards.
def test_reads_see_loaded_rows(cql, test_keyspace_tablets, directory):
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
        load(cql, table, directory, "p,c,v\n" + "".join(f"{p},{c},1\n" for p, c in rows))
        expected = {(p, c): 0 for p in range(30) for c in range(10)} | {r: 1 for r in rows}
        for p in range(40):
            assert {(r.p, r.c): r.v for r in cql.execute(f"SELECT * FROM {table} WHERE p = {p}")} == {k: v for k, v in expected.items() if k[0] == p}
        assert {(r.p, r.c): r.v for r in cql.execute(f"SELECT * FROM {table} BYPASS CACHE")} == expected


# A delete that happens during a load is newer than the loaded rows. They must
# stay deleted even if its tombstone is flushed and compacted before they
# arrive. With a single replica, tombstones can be dropped at once.
def test_delete_during_load(cql, test_keyspace_tablets, directory):
    with new_test_table(cql, test_keyspace_tablets, "p int, c int, v int, PRIMARY KEY (p, c)") as table:
        path = write_file(directory, "rows.csv", "p,c,v\n" + "".join(f"{p},{c},1\n" for p in range(4) for c in range(4)))
        with scylla_inject_error(cql, "ingest_after_timestamp", one_shot=True):
            task = start(cql, table, path)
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
            finish(cql, task)
        expected = [(1, 0, 1), (1, 1, 1), (2, 0, 1), (2, 1, 1), (2, 2, 1), (3, 0, 1), (3, 1, 1), (3, 2, 1), (3, 3, None)]
        assert sorted(cql.execute(f"SELECT * FROM {table}")) == expected
        # The tombstones are free to go afterwards, with the rows they cover.
        nodetool.flush(cql, table)
        nodetool.compact(cql, table)
        assert sorted(cql.execute(f"SELECT * FROM {table}")) == expected


# The loads of a node run one after another. One that waits can be aborted, as
# can one that runs, and neither leaves rows or gets in the way of later loads.
def test_queue_and_abort(cql, simple_table, directory):
    paths = [write_file(directory, f"{i}.csv", f"id,a\n{i},{i}\n") for i in range(3)]
    with scylla_inject_error(cql, "ingest_after_timestamp", one_shot=True):
        running = start(cql, simple_table, paths[0])
        wait_for_injection_enter(cql, "ingest_after_timestamp")
        waiting, last = (start(cql, simple_table, p) for p in paths[1:])
        status = task_status(cql, running)
        assert (status["state"], f"{status['keyspace']}.{status['table']}", status["entity"], status["type"]) == ("running", simple_table, paths[0], "import")
        assert [import_status(cql, t).state for t in (running, waiting, last)] == ["running", "queued", "queued"]
        for task in (waiting, running):
            abort(cql, task)
            with pytest.raises(ImportFailed, match="abort"):
                finish(cql, task)
            assert import_status(cql, task).state == "cancelled"
    finish(cql, last)
    assert list(cql.execute(f"SELECT id, a FROM {simple_table}")) == [(2, 2)]


# Aborts loads at different points. The load stops soon, what is in the table
# are rows of the file, and the same file loads completely afterwards.
def test_abort_anywhere(cql, test_keyspace_tablets, directory):
    rows = 300_000
    path = write_file(directory, "rows.csv", "id,b\n" + "".join(f"{i},{'x' * 200}{i}\n" for i in range(rows)))
    aborted = 0
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, b text") as table:
        for delay in (0, 0.02, 0.05, 0.1, 0.2, 0.4, 0.8):
            task = start(cql, table, path)
            time.sleep(delay)
            abort(cql, task)
            try:
                finish(cql, task)
            except ImportFailed as e:
                assert "abort" in str(e)
                aborted += 1
            assert all(r.b == "x" * 200 + str(r.id) for r in cql.execute(f"SELECT id, b FROM {table} LIMIT 1000"))
        assert aborted
        finish(cql, start(cql, table, path))
        assert cql.execute(f"SELECT COUNT(*) FROM {table}").one()[0] == rows


# A table can be dropped during a load, which then fails.
def test_drop_during_load(cql, test_keyspace_tablets, directory):
    path = write_file(directory, "rows.csv", "id,b\n" + "".join(f"{i},{'x' * 200}\n" for i in range(200_000)))
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, b text") as table:
        with scylla_inject_error(cql, "ingest_after_timestamp", one_shot=True):
            task = start(cql, table, path)
            wait_for_injection_enter(cql, "ingest_after_timestamp")
            cql.execute(f"DROP TABLE {table}")
            message_injection(cql, "ingest_after_timestamp")
            with pytest.raises(ImportFailed, match="dropped"):
                finish(cql, task)
        cql.execute(f"CREATE TABLE {table} (id int PRIMARY KEY, b text)")
    for delay in (0, 0.05, 0.1, 0.2, 0.4):
        with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, b text") as table:
            task = start(cql, table, path)
            time.sleep(delay)
            cql.execute(f"DROP TABLE {table}")
            try:
                finish(cql, task)
            except ImportFailed as e:
                assert "dropped" in str(e), e
            cql.execute(f"CREATE TABLE {table} (id int PRIMARY KEY)")


def test_statement(cql, simple_table, directory):
    path = write_file(directory, "a.csv", "id,a,b\n1,2,x\n")
    # Relative to import_directory
    finish(cql, start(cql, simple_table, os.path.join(os.path.basename(directory), "a.csv")))
    write_file(directory, "b.txt", "id;a;b\n1;;y\nbad;1;\n2;3;it's\n")
    statistics = finish(cql, cql.execute(f"import into {simple_table} from '{directory}/b.txt' with delimiter = ';' and nulls = 'delete' and max_rejected_rows = 1").one().task_id)
    assert (statistics["rows"], statistics["rejected"]) == (2, 1)
    assert sorted(cql.execute(f"SELECT id, a, b FROM {simple_table}")) == [(1, None, "y"), (2, 3, "it's")]
    finish(cql, cql.execute(cql.prepare(f"IMPORT INTO {simple_table} FROM '{path}'")).one().task_id)
    assert sorted(cql.execute(f"SELECT id, a, b FROM {simple_table}")) == [(1, 2, "x"), (2, 3, "it's")]


# IMPORT must not be a way to read other files of the server.
def test_stays_in_directory(cql, simple_table, directory, temp_workdir):
    outside = write_file(temp_workdir, "a.csv", "id\n1\n")
    write_file(directory, "a.csv", "id\n1\n")
    os.symlink(outside, f"{directory}/link.csv")
    os.symlink(temp_workdir, f"{directory}/linked")
    os.mkdir(f"{directory}/d.csv")
    root = os.path.dirname(directory)
    for path, message in [
        (outside, "not in the import directory"),
        (f"{directory}/../../../etc/passwd", "not in the import directory"),
        ("../a.csv", "not in the import directory"),
        ("../../../../../../../../etc/passwd", "not in the import directory"),
        ("/etc/passwd", "not in the import directory"),
        # URLs are names of files like any other. A backslash escapes the character after it.
        (f"file://{directory}/a.csv", "No such file"),
        ("file:///etc/passwd", "No such file"),
        ("https://localhost/a.csv", "No such file"),
        (r"..\..\etc\passwd", "no file matches"),
        ("%2e%2e/%2e%2e/etc/passwd", "No such file"),
        (root + "2/a.csv", "not in the import directory"),
        ("", "not in the import directory"),
        (".", "not in the import directory"),
        (root, "not in the import directory"),
        (f"{directory}/link.csv", "symbolic link"),
        (f"{directory}/linked/a.csv", "symbolic link"),
        (f"{directory}/d.csv", "not a regular file"),
        (f"{directory}/a.csv/b.csv", "cannot read"),
        (f"{directory}/missing.csv", "No such file"),
    ]:
        with pytest.raises(InvalidRequest, match=message):
            start(cql, simple_table, path)
    assert list(cql.execute(f"SELECT id FROM {simple_table}")) == []


def test_bad_statements(cql, simple_table, directory):
    path = write_file(directory, "a.csv", "id\n1\n")
    for options, message in [("nulls = 'no'", "keep or delete"), ("delimiter = 'ab'", "single character"), ("delimiter = ''", "single character"),
            ("delimiter = '\"'", "single character"), ("format = 'csv'", "Unknown property"), ("nulls = {'a': 'b'}", "nulls"),
            ("nulls = 'keep' AND nulls = 'keep'", "nulls"), ("max_rejected_rows = -1", "negative"), ("max_rejected_rows = 'x'", "max_rejected_rows")]:
        with pytest.raises((InvalidRequest, SyntaxException, ConfigurationException), match=message):
            start(cql, simple_table, path, f"WITH {options}")
    for statement in (f"IMPORT INTO {simple_table}", f"IMPORT {simple_table} FROM '{path}'", f"IMPORT INTO {simple_table} FROM a", f"IMPORT INTO {simple_table} FROM '{path}' WITH"):
        with pytest.raises(SyntaxException):
            cql.execute(statement)
    with pytest.raises(InvalidRequest, match="does not exist|unconfigured table"):
        start(cql, f"{simple_table}2", path)


def test_permissions(cql, simple_table, directory):
    path = write_file(directory, "a.csv", "id\n1\n")
    with new_user(cql) as user, new_session(cql, user) as session:
        cql.execute(f"GRANT SELECT ON {simple_table} TO {user}")
        with pytest.raises(Unauthorized, match="MODIFY"):
            start(session, simple_table, path)
        cql.execute(f"GRANT MODIFY ON {simple_table} TO {user}")
        deadline = time.time() + 60
        while True:
            try:
                finish(cql, start(session, simple_table, path))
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


# ---- Several files

# Several files are loaded in the order of the request. A file that comes again, also by
# another name, is loaded at its first place. All rows of a file have one timestamp, and
# those of later files win.
def test_several_files(cql, simple_table, directory):
    c = write_file(directory, "c.csv", "id,a,b\n1,3,c\n3,3,c\n")
    a = write_file(directory, "a.csv", "id,a,b\n1,1,a\n2,1,a\n4,1,a\n")
    b = write_file(directory, "b.csv", "id,a,b\n1,2,\n2,2,b\nbad\n")
    link = f"{directory}/link.csv"
    os.link(a, link)
    again = f"{directory}/./a.csv"
    task = start(cql, simple_table, [c, a, b, a, again, link], "WITH max_rejected_rows = 1")
    statistics = finish(cql, task)
    assert (statistics["files"], statistics["rows"], statistics["rejected"]) == (3, 7, 1)
    assert [f["file"] for f in statistics["per_file"]] == [c, a, b]
    assert [f["rows"] for f in statistics["per_file"]] == [2, 3, 2]
    status = import_status(cql, task)
    assert (status.files, status.files_done, status.rows, status.rejected_rows) == ([c, a, b], 3, 7, 1)
    assert read_rejects(cql, task, "file, reason") == [(2, "1 fields instead of 3")]
    assert status.source == f"{c}, {a}, {b}, {a}, {again}, {link}"
    assert sorted(cql.execute(f"SELECT id, a, b FROM {simple_table}")) == [(1, 2, "a"), (2, 2, "b"), (3, 3, "c"), (4, 1, "a")]
    times = {r.id: r.t for r in cql.execute(f"SELECT id, WRITETIME(a) AS t FROM {simple_table}")}
    assert times[4] - times[3] == 1 and times[2] - times[4] == 1 and times[1] == times[2]


# A collection in a later file replaces that of an earlier one, though they are a microsecond apart.
def test_several_files_with_collections(cql, test_keyspace_tablets, directory):
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, l list<int>, s set<int>") as table:
        paths = [write_file(directory, f"{i}.csv", to_csv([dict(id=1, l=[i, i + 1], s=[i])])) for i in range(3)]
        finish(cql, start(cql, table, paths))
        assert list(cql.execute(f"SELECT * FROM {table}")) == [(1, [2, 3], {2})]


# Writes made while a load runs are newer than the rows of all its files.
def test_several_files_and_other_writes(cql, simple_table, directory):
    paths = [write_file(directory, f"{i}.csv", f"id,a\n{i},{i}\n9,{i}\n") for i in range(3)]
    with scylla_inject_error(cql, "ingest_after_timestamp", one_shot=True):
        task = start(cql, simple_table, paths)
        wait_for_injection_enter(cql, "ingest_after_timestamp")
        cql.execute(f"INSERT INTO {simple_table} (id, a) VALUES (9, 100)")
        message_injection(cql, "ingest_after_timestamp")
        assert finish(cql, task)["rows"] == 6
    assert dict(cql.execute(f"SELECT id, a FROM {simple_table}")) == {0: 0, 1: 1, 2: 2, 9: 100}


# The matches of a wildcard are in the order of the bytes of their names: 10 comes
# before 9. Names in the request keep their order.
def test_wildcards(cql, simple_table, directory, temp_workdir):
    for name, a in [("9.csv", 9), ("10.csv", 10), ("x9.csv", 0), (".1.csv", 0), ("9.txt", 0)]:
        write_file(directory, name, f"id,a\n1,{a}\n2,{a}\n")
    write_file(directory, "only.csv", "id,a\n3,3\n")
    os.mkdir(f"{directory}/d.csv")
    # Relative to import_directory
    statistics = finish(cql, start(cql, simple_table, f"{os.path.basename(directory)}/[0-9]*.csv"))
    assert [f["file"] for f in statistics["per_file"]] == [f"{directory}/10.csv", f"{directory}/9.csv"]
    assert dict(cql.execute(f"SELECT id, a FROM {simple_table}")) == {1: 9, 2: 9}
    statistics = finish(cql, start(cql, simple_table, [f"{directory}/9.csv", f"{directory}/[0-9]*.csv"]))
    assert [f["file"] for f in statistics["per_file"]] == [f"{directory}/9.csv", f"{directory}/10.csv"]
    assert dict(cql.execute(f"SELECT id, a FROM {simple_table}")) == {1: 10, 2: 10}
    # One file is one file.
    assert "per_file" not in finish(cql, start(cql, simple_table, f"{directory}/o?ly.csv"))
    os.symlink(write_file(temp_workdir, "l1.csv", "id,a\n3,3\n"), f"{directory}/l1.csv")
    for pattern, message in [(f"{directory}/*.parquet", "no file matches"), (f"{directory}/*/a.csv", "only the name of the file"),
                             (f"{directory}/missing/*.csv", "No such file"), (f"{directory}/l*.csv", "symbolic link"),
                             (f"{directory}/../../*.csv", "not in the import directory"), (f"{temp_workdir}/*.csv", "not in the import directory")]:
        with pytest.raises(InvalidRequest, match=message):
            start(cql, simple_table, [f"{directory}/only.csv", pattern])


# Only the first file has to fit the table before the load starts. A later one that
# doesn't ends it, and the rows of the files before stay.
def test_bad_later_file(cql, simple_table, directory):
    a = write_file(directory, "a.csv", "id,a\n1,1\n")
    b = write_file(directory, "b.csv", "nope,a\n2,2\n")
    with pytest.raises(ImportFailed, match="nope"):
        finish(cql, start(cql, simple_table, [a, b]))
    assert dict(cql.execute(f"SELECT id, a FROM {simple_table}")) == {1: 1}
    with pytest.raises(InvalidRequest, match="No such file"):
        start(cql, simple_table, [a, f"{directory}/missing.csv"])


# max_rejected_rows counts the rejected rows of all files.
def test_rejected_rows_of_several_files(cql, simple_table, directory):
    paths = [write_file(directory, f"{i}.csv", f"id,a\n{i},1\nx,1\n") for i in range(3)]
    task = start(cql, simple_table, paths, "WITH max_rejected_rows = 2")
    with pytest.raises(ImportFailed, match="rejected"):
        finish(cql, task)
    assert [r.file for r in read_rejects(cql, task, "file")] == [0, 1]
    assert finish(cql, start(cql, simple_table, paths, "WITH max_rejected_rows = 3"))["rejected"] == 3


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
    with pytest.raises(ImportFailed, match="abort|truncated"):
        finish(cql, task)
    status = import_status(cql, task)
    assert (status.state, status.error) == ("cancelled", "the table was truncated")
    return status


# TRUNCATE doesn't wait for the load: before its tablets are in the transition, or
# while some of them are loaded already.
@pytest.mark.parametrize("injection", ["ingest_after_timestamp", "ingest_before_odd_tablet"])
def test_truncate_during_load(cql, test_keyspace_tablets, directory, injection):
    path = write_file(directory, "rows.csv", "id,a\n" + "".join(f"{i},1\n" for i in range(1000)))
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, a int", "WITH tablets = {'min_tablet_count': 8}") as table:
        cql.execute(f"INSERT INTO {table} (id, a) VALUES (5000, 2)")
        with scylla_inject_error(cql, injection):
            task = start(cql, table, path)
            wait_for_injection_enter(cql, injection)
            thread, done = truncate_in_background(cql, table)
            thread.join(120)
            assert done == [None]
        check_truncated(cql, task)
        assert list(cql.execute(f"SELECT id FROM {table}")) == []
        # A load after the TRUNCATE is not affected.
        assert finish(cql, start(cql, table, path))["rows"] == 1000
        assert len(list(cql.execute(f"SELECT id FROM {table}"))) == 1000


# Also the files that were loaded already are truncated.
def test_truncate_between_files(cql, test_keyspace_tablets, directory):
    paths = [write_file(directory, f"{n}.csv", "id,a\n" + "".join(f"{i},{n}\n" for i in range(n * 100, n * 100 + 100))) for n in range(3)]
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, a int") as table:
        with scylla_inject_error(cql, "ingest_after_timestamp_of_file_1"):
            task = start(cql, table, paths)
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
def test_truncate_not_heard(cql, test_keyspace_tablets, directory):
    paths = [write_file(directory, f"{n}.csv", "id,a\n" + "".join(f"{i},{n}\n" for i in range(n * 100, n * 100 + 100))) for n in range(3)]
    with new_test_table(cql, test_keyspace_tablets, "id int PRIMARY KEY, a int") as table:
        with scylla_inject_error(cql, "ingest_ignore_cancel"), scylla_inject_error(cql, "ingest_after_timestamp_of_file_1"):
            task = start(cql, table, paths)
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
def test_truncate_waiting_loads(cql, simple_table, directory):
    first = write_file(directory, "1.csv", "id,a\n1,1\n")
    second = write_file(directory, "2.csv", "id,a\n2,2\n")
    with new_test_table(cql, simple_table.split(".")[0], "id int PRIMARY KEY, a int") as other:
        with scylla_inject_error(cql, "ingest_after_timestamp", one_shot=True):
            running = start(cql, simple_table, first)
            wait_for_injection_enter(cql, "ingest_after_timestamp")
            waiting = start(cql, simple_table, second)
            # Into another table
            unaffected = start(cql, other, second)
            thread, done = truncate_in_background(cql, simple_table)
            thread.join(120)
            assert done == [None]
        for task in (running, waiting):
            check_truncated(cql, task)
        finish(cql, unaffected)
        assert list(cql.execute(f"SELECT id FROM {simple_table}")) == []
        assert dict(cql.execute(f"SELECT id, a FROM {other}")) == {2: 2}


# A TRUNCATE of a table that no load is into costs nothing, and ended loads stay as they were.
def test_truncate_without_loads(cql, simple_table, directory):
    task = start(cql, simple_table, write_file(directory, "1.csv", "id,a\n1,1\n"))
    finish(cql, task)
    cql.execute(f"TRUNCATE {simple_table}")
    assert (import_status(cql, task).state, import_status(cql, task).error) == ("done", None)
