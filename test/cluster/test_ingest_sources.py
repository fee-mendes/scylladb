# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Loads of files that are in an object storage or on an HTTP server. What a load
# does with the contents is tested in test/cqlpy/test_ingest.py.

import asyncio
import contextlib
import io
import itertools
import json
import os
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import pytest
from cassandra import ConsistencyLevel
from cassandra.protocol import InvalidRequest
from cassandra.query import SimpleStatement

from test.cluster.ingest_files import INT32, UNCOMPRESSED, int_page, write_parquet
from test.cluster.test_ingest_recovery import KEYSPACE, Node, new_table
from test.cluster.util import new_test_keyspace
from test.pylib.rest_client import HTTPError
from test.pylib.util import wait_for

RESOURCES = os.path.join(os.path.dirname(__file__), "..", "resource", "ingest")


def csv(rows):
    return ("id,v\n" + "".join(f"{i},{v}\n" for i, v in rows)).encode()


SMALL = csv((i, 1) for i in range(100))
# Takes several pieces of 8 MiB, and more requests than that.
BIG_ROWS = 60_000
BIG = csv((i, str(i) * (400 // len(str(i)))) for i in range(BIG_ROWS))


class WebServer:
    """An HTTP server that misbehaves on request."""
    def __init__(self):
        self.files = {}
        self.etag = '"1"'
        self.modified = None
        self.ranges = True
        self.headers = {}
        self.chunked = False
        self.requests = []
        # Called with the number of a request and its handler. Returns True if it
        # took care of the request.
        self.hook = lambda n, handler: False
        self.lock = threading.Lock()
        web = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def reply(self, status, headers=(), body=b""):
                self.send_response(status)
                for k, v in dict(headers).items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                with web.lock:
                    n = len(web.requests)
                    web.requests.append((self.path, self.headers.get("Range")))
                try:
                    if not web.hook(n, self):
                        self.serve()
                except (BrokenPipeError, ConnectionResetError):
                    self.close_connection = True

            # Sends only the first `cut` bytes of the body.
            def serve(self, cut=None):
                data = web.files.get(urlsplit(self.path).path)
                if data is None:
                    return self.reply(404)
                headers = dict(web.headers)
                if web.etag:
                    headers["ETag"] = web.etag
                if web.modified:
                    headers["Last-Modified"] = web.modified
                wanted = re.fullmatch(r"bytes=(\d+)-(\d+)", self.headers.get("Range", ""))
                status = 200
                if wanted and web.ranges:
                    first, last = int(wanted[1]), min(int(wanted[2]), len(data) - 1)
                    if first > last:
                        return self.reply(416)
                    headers["Content-Range"] = f"bytes {first}-{last}/{len(data)}"
                    status, data = 206, data[first:last + 1]
                if cut is None and not web.chunked:
                    return self.reply(status, headers, data)
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                if web.chunked:
                    self.send_header("Transfer-Encoding", "chunked")
                    self.end_headers()
                    self.wfile.write(b"%x\r\n%s\r\n0\r\n\r\n" % (len(data), data))
                    return
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data[:cut])
                self.wfile.flush()
                self.close_connection = True

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def web():
    w = WebServer()
    yield w
    w.close()


@pytest.fixture
def other_web():
    w = WebServer()
    yield w
    w.close()


@pytest.fixture
async def node(manager, web, tmp_path):
    config = {"import_directory": str(tmp_path), "import_url_prefixes": [f"{web.url}/data"]}
    server = await manager.server_add(config=config, cmdline=["--smp=2"])
    await manager.get_ready_cql([server])
    yield Node(manager, server, str(tmp_path))


@contextlib.asynccontextmanager
async def table_of(node, columns=None):
    async with new_test_keyspace(node.manager, KEYSPACE) as ks:
        await node.cql.run_async(f"CREATE TABLE {ks}.t {columns or new_table(4)}")
        yield f"{ks}.t"


TEXT = "(id int PRIMARY KEY, v text) WITH tablets = {'min_tablet_count': 4}"


async def load(node, table, source, options=""):
    status = await node.ended(await node.start_import(table, source, options))
    assert (status.state, status.error) == ("done", None)
    return status


async def load_fails(node, table, source, error, options=""):
    status = await node.ended(await node.start_import(table, source, options))
    assert status.state == "failed" and re.search(error, status.error), status.error
    return status


async def refused(node, table, source, error, options=""):
    with pytest.raises(InvalidRequest, match=error):
        await node.start_import(table, source, options)


async def rest_load(node, table, source, **params):
    ks, name = table.split(".")
    return await node.manager.api.client.post_json("/storage_service/ingest", host=node.ip, params={"keyspace": ks, "table": name, "source": source, **params})


async def check_big(node, table):
    rows = await node.rows(table)
    assert len(rows) == BIG_ROWS
    assert all(v == str(i) * (400 // len(str(i))) for i, v in rows.items())


# ---- HTTP

async def test_http_formats(node, web):
    for name in ("a.csv", "a.tsv", "a.jsonl", "a.parquet"):
        web.files[f"/data/{name}"] = {
            "a.csv": SMALL,
            "a.tsv": SMALL.replace(b",", b"\t"),
            "a.jsonl": b"".join(b'{"id": %d, "v": 1}\n' % i for i in range(100)),
        }.get(name)
    async with table_of(node) as table:
        for name in ("a.csv", "a.tsv", "a.jsonl"):
            status = await load(node, table, f"{web.url}/data/{name}")
            assert status.rows == 100 and status.source == f"{web.url}/data/{name}"
            assert await node.rows(table) == {i: 1 for i in range(100)}
            await node.cql.run_async(f"TRUNCATE {table}")
        # The query is not shown, as it may hold a signature. The server gets it.
        status = await load(node, table, f"{web.url}/data/a.csv?sig=secret&x=%2F")
        assert status.source == f"{web.url}/data/a.csv"
        assert ("/data/a.csv?sig=secret&x=%2F", "bytes=0-0") in web.requests
        [row] = await node.cql.run_async(f"SELECT source FROM system.ingest_jobs WHERE id = {status.task_id} LIMIT 1")
        assert "secret" not in row.source
        # Works through the REST API too.
        task = await rest_load(node, table, f"{web.url}/data/a.csv")
        assert (await node.ended(task)).state == "done"


@pytest.mark.parametrize("ranges", [True, False])
async def test_http_parquet(node, web, ranges):
    name = "large_row_group.parquet"
    with open(f"{RESOURCES}/{name}", "rb") as f:
        web.files[f"/data/{name}"] = f.read()
    web.ranges = ranges
    async with table_of(node, "(id int PRIMARY KEY, a int) WITH tablets = {'min_tablet_count': 4}") as table:
        status = await load(node, table, f"{web.url}/data/{name}")
        assert status.rows == 135_000
        rows = await node.cql.run_async(f"SELECT id, a FROM {table}")
        assert {r.id: r.a for r in rows} == {i: i % 7 for i in range(135_000)}
    async with table_of(node) as table:
        if ranges:
            await refused(node, table, f"{web.url}/data/{name}", "column")
        else:
            # Takes the whole file to find out.
            await load_fails(node, table, f"{web.url}/data/{name}", "column")


# A Parquet file with int columns, as a single row group with uncompressed pages.
def parquet(columns, rows_per_page=100_000):
    f = io.BytesIO()
    count = len(columns["id"])
    pages = {name: [int_page(values[i:i + rows_per_page]) for i in range(0, count, rows_per_page)] for name, values in columns.items()}
    write_parquet(f, {name: (INT32, UNCOMPRESSED) for name in columns}, [(count, pages)])
    return f.getvalue()


# The columns are larger than what is read of them at once.
@pytest.mark.parametrize("ranges", [True, False])
async def test_http_large_parquet(node, web, ranges):
    web.ranges = ranges
    count = 600_000
    web.files["/data/a.parquet"] = parquet({"id": range(count), "v": [i * 7919 % 1_000_003 for i in range(count)]})
    async with table_of(node) as table:
        assert (await load(node, table, f"{web.url}/data/a.parquet")).rows == count
        rows = await node.cql.run_async(f"SELECT id, v FROM {table} WHERE id IN ({','.join(str(i) for i in range(0, count, 6007))})")
        assert {r.id: r.v for r in rows} == {i: i * 7919 % 1_000_003 for i in range(0, count, 6007)}


# The server fails, hangs up, or ends the connection in the middle of a reply.
async def test_http_unreliable_server(node, web):
    web.files["/data/a.csv"] = BIG
    failures = itertools.count()
    def hook(n, handler):
        match n % 4:
            case 1:
                handler.reply((500, 503, 429, 408)[next(failures) % 4])
            case 2:
                handler.serve(cut=1000 * n)
            case 3 if n % 8 == 3:
                handler.close_connection = True
            case _:
                return False
        return True
    web.hook = hook
    async with table_of(node, TEXT) as table:
        await load(node, table, f"{web.url}/data/a.csv")
        await check_big(node, table)


async def test_http_server_down(node, web):
    web.files["/data/a.csv"] = BIG
    async with table_of(node, TEXT) as table:
        web.hook = lambda n, handler: handler.reply(503) or True
        await refused(node, table, f"{web.url}/data/a.csv", "cannot read .*503")
        # Goes down after the load began.
        web.hook = lambda n, handler: n > count + 5 and (handler.reply(503) or True)
        count = len(web.requests)
        await load_fails(node, table, f"{web.url}/data/a.csv", "cannot read .*503")
        assert await node.rows(table) == {}


# A server that stops in the middle of a reply is given up on after 30 seconds.
async def test_http_stall(node, web):
    web.files["/data/a.csv"] = BIG
    release = threading.Event()
    stalled = threading.Event()
    def hook(n, handler):
        if len(web.requests) > 6 and not stalled.is_set() and handler.headers["Range"] != "bytes=0-0":
            stalled.set()
            handler.send_response(206)
            handler.send_header("Content-Range", handler.headers["Range"].replace("=", " ") + f"/{len(BIG)}")
            handler.send_header("ETag", web.etag)
            handler.send_header("Content-Length", "1000000")
            handler.end_headers()
            handler.wfile.flush()
            release.wait(100)
            handler.close_connection = True
            return True
    web.hook = hook
    async with table_of(node, TEXT) as table:
        try:
            task = await node.start_import(table, f"{web.url}/data/a.csv")
            await asyncio.to_thread(stalled.wait, 60)
            start = time.time()
            await node.manager.api.abort_task(node.ip, str(task))
            assert (await node.ended(task)).state == "cancelled"
            assert time.time() - start < 10
            assert await node.rows(table) == {}
            stalled.clear()
            await load(node, table, f"{web.url}/data/a.csv")
            assert stalled.is_set()
            await check_big(node, table)
        finally:
            release.set()


# The file is copied to the node first.
@pytest.mark.parametrize("chunked", [False, True])
async def test_http_without_ranges(node, web, chunked):
    web.ranges = False
    web.chunked = chunked
    web.files["/data/a.csv"] = BIG
    # The second request starts the copy.
    web.hook = lambda n, handler: n == 2 and (handler.reply(503) or True)
    async with table_of(node, TEXT) as table:
        status = await load(node, table, f"{web.url}/data/a.csv")
        await check_big(node, table)
        assert json.loads(status.statistics)["input_bytes"] == len(BIG)
        workdir = await node.manager.server_get_workdir(node.server.server_id)
        assert not [f for _, _, files in os.walk(workdir) for f in files if f.startswith("ingest-")]


# A reply that ends early must not pass for the whole file.
async def test_http_without_ranges_cut(node, web):
    web.ranges = False
    web.files["/data/a.csv"] = BIG
    web.hook = lambda n, handler: n > 0 and n % 2 and (handler.serve(cut=BIG.index(b"\n", 2_000_000) + 1) or True)
    async with table_of(node, TEXT) as table:
        await load(node, table, f"{web.url}/data/a.csv")
        await check_big(node, table)
        web.hook = lambda n, handler: n > count and (handler.serve(cut=BIG.index(b"\n", 2_000_000) + 1) or True)
        count = len(web.requests)
        await node.cql.run_async(f"TRUNCATE {table}")
        await load_fails(node, table, f"{web.url}/data/a.csv", "cannot read")
        assert await node.rows(table) == {}


async def test_http_redirects(node, web, other_web):
    web.files["/data/real.csv"] = other_web.files["/data/a.csv"] = SMALL
    async with table_of(node) as table:
        for target in ("/data/real.csv", "real.csv", f"{web.url}/data/real.csv?x=1#y"):
            def hook(n, handler):
                return handler.path.startswith("/data/a.csv") and (handler.reply(302, {"Location": target}) or True)
            web.hook = hook
            await load(node, table, f"{web.url}/data/a.csv")
            assert len(await node.rows(table)) == 100
        for target, error in [(f"{other_web.url}/data/a.csv", "redirects to .*import_url_prefixes"), ("/secret/a.csv", "redirects to .*import_url_prefixes"),
                              ("/data/../secret/a.csv", "path segment"), ("s3://bucket/a.csv", "other than HTTP"), ("/data/a.csv", "too many redirects")]:
            await refused(node, table, f"{web.url}/data/a.csv", error)
        assert other_web.requests == []


# Redirects often lead to a signed URL that expires.
async def test_http_expiring_redirect(node, web):
    web.files["/data/real.csv"] = BIG
    uses = {}
    def hook(n, handler):
        if handler.path == "/data/a.csv":
            handler.reply(307, {"Location": f"/data/real.csv?{n}"})
            return True
        with web.lock:
            uses[handler.path] = uses.get(handler.path, 0) + 1
            expired = uses[handler.path] > 3
        return expired and (handler.reply(403) or True)
    web.hook = hook
    async with table_of(node, TEXT) as table:
        await load(node, table, f"{web.url}/data/a.csv")
        await check_big(node, table)
        assert len(uses) > 4


# Parts of different versions must not be mixed.
@pytest.mark.parametrize("by", ["etag", "modified"])
async def test_http_file_changes(node, web, by):
    web.files["/data/a.csv"] = BIG
    web.etag = None
    versions = {"etag": ['"1"', '"2"'], "modified": ["Wed, 16 Dec 2026 10:00:00 GMT", "Wed, 16 Dec 2026 10:00:01 GMT"]}[by]
    async with table_of(node, TEXT) as table:
        for after in (3, 6, 9):
            setattr(web, by, versions[0])
            count = len(web.requests)
            def hook(n, handler):
                if n >= count + after:
                    setattr(web, by, versions[1])
            web.hook = hook
            status = await node.ended(await node.start_import(table, f"{web.url}/data/a.csv"))
            assert status.state == "failed" and "changed" in status.error, status.error
            assert await node.rows(table) == {}


async def test_http_refused(node, web, other_web):
    web.files["/data/a.csv"] = web.files["/data2/a.csv"] = web.files["/secret/a.csv"] = other_web.files["/data/a.csv"] = SMALL
    web.files["/data/empty.csv"] = b""
    port = web.server.server_port
    cases = [
        (f"{web.url}/secret/a.csv", "import_url_prefixes"),
        (f"{web.url}/data2/a.csv", "import_url_prefixes"),
        (f"{other_web.url}/data/a.csv", "import_url_prefixes"),
        (f"http://localhost:{port}/data/a.csv", "import_url_prefixes"),
        (f"https://127.0.0.1:{port}/data/a.csv", "import_url_prefixes"),
        (f"{web.url}/data/../secret/a.csv", "path segment"),
        (f"{web.url}/data/%2e%2E/secret/a.csv", "path segment"),
        (f"{web.url}/data/..%2fsecret/a.csv", "path segment"),
        (f"{web.url}/data/..%5csecret/a.csv", "path segment"),
        (f"http://x@127.0.0.1:{port}/data/a.csv", "user name"),
        (f"http://127.0.0.1:{port + 65536}/data/a.csv", "bad port"),
        (f"{web.url}/data/a.csv HTTP/1.1", "space"),
        (f"{web.url}/data/a.csv\r\nX: y", "control characters"),
        ("ftp://127.0.0.1/data/a.csv", "scheme"),
    ]
    async with table_of(node) as table:
        for url, error in cases:
            await refused(node, table, url, error, "WITH format = 'csv'")
            with pytest.raises(HTTPError, match=error):
                await rest_load(node, table, url, format="csv")
        assert web.requests == other_web.requests == []

        await refused(node, table, f"{web.url}/data/none.csv", "cannot read .*404")
        await refused(node, table, f"{web.url}/data/empty.csv", "empty")
        web.headers = {"Content-Encoding": "gzip"}
        await refused(node, table, f"{web.url}/data/a.csv", "compresses it with gzip")
        # The setting can change at any time.
        web.headers = {}
        # The query has no part in the choice of the format.
        await load(node, table, f"{web.url}/data/a.csv?b.json")
        await node.manager.server_update_config(node.server.server_id, "import_url_prefixes", [])
        async def is_refused():
            try:
                await node.start_import(table, f"{web.url}/data/a.csv")
            except InvalidRequest as e:
                return "import_url_prefixes" in str(e) or None
        await wait_for(is_refused, time.time() + 60)


@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
@pytest.mark.parametrize("ranges", [True, False])
@pytest.mark.parametrize("change,error", [(None, None), ("etag", "changed"), ("no_etag", "neither an ETag")])
async def test_http_resume(node, web, ranges, change, error):
    web.files["/data/a.csv"] = SMALL
    web.ranges = ranges
    if change == "no_etag":
        web.etag = None
    async with table_of(node) as table:
        await node.inject("ingest_after_timestamp")
        task = await node.start_import(table, f"{web.url}/data/a.csv?sig=secret")
        await node.wait_for_injection("ingest_after_timestamp")
        await node.crash()
        if change == "etag":
            web.etag = '"2"'
        await node.start()
        status = await node.ended(task)
        assert status.state == ("failed" if error else "done"), status.error
        if error:
            assert error in status.error
        assert len(await node.rows(table)) == (0 if error else 100)


# Without a setting, loads can read from everywhere but the machine itself.
async def test_http_default(manager, web, other_web, tmp_path):
    web.files["/data/a.csv"] = other_web.files["/data/a.csv"] = SMALL
    server = await manager.server_add(cmdline=["--smp=2"])
    await manager.get_ready_cql([server])
    node = Node(manager, server, str(tmp_path))
    port = web.server.server_port
    own = "is an address of this machine"
    async with table_of(node) as table:
        for host in ("127.0.0.1", "127.1.2.3", "0.0.0.0", "localhost", "2130706433", "0x7f000001", "127.1", node.ip, "169.254.169.254"):
            url = f"http://{host}:{port}/data/a.csv"
            # Some of these are no address for every resolver.
            error = own if re.fullmatch(r"[a-z]+|\d+\.\d+\.\d+\.\d+", host) else f"{own}|cannot read"
            await refused(node, table, url, error)
            with pytest.raises(HTTPError, match=error):
                await rest_load(node, table, url)
        assert web.requests == []

        # An entry that names the server allows it, but not what it redirects to.
        await manager.server_update_config(server.server_id, "import_url_prefixes", ["remote", f"{web.url}/data"])
        async def is_allowed():
            try:
                await load(node, table, f"{web.url}/data/a.csv")
                return True
            except InvalidRequest:
                return None
        await wait_for(is_allowed, time.time() + 60)
        assert len(await node.rows(table)) == 100
        for target in (f"{other_web.url}/data/a.csv", "/secret", f"http://169.254.169.254/latest/meta-data"):
            web.hook = lambda n, handler: handler.reply(302, {"Location": target}) or True
            await refused(node, table, f"{web.url}/data/a.csv", own)
        assert other_web.requests == [] and all(path.startswith("/data/") for path, _ in web.requests)

        # * has no exceptions.
        await manager.server_update_config(server.server_id, "import_url_prefixes", ["*"])
        web.hook = lambda n, handler: False
        async def is_everything_allowed():
            try:
                await load(node, table, f"{other_web.url}/data/a.csv")
                return True
            except InvalidRequest:
                return None
        await wait_for(is_everything_allowed, time.time() + 60)
        await load(node, table, f"http://localhost:{port}/data/a.csv")
        await refused(node, table, "file:///etc/passwd", "scheme must be")


# By default, requests are in the audit log, whether they come from CQL or the REST
# API and whether they are accepted, and so is how the loads ended.
async def test_audit(manager, web, tmp_path):
    web.files["/data/a.csv"] = SMALL
    web.files["/data/bad.csv"] = b"id,v\n1,x\n"
    server = await manager.server_add(config={"audit": "table", "import_url_prefixes": [f"{web.url}/data"]}, cmdline=["--smp=2"])
    await manager.get_ready_cql([server])
    node = Node(manager, server, str(tmp_path))
    good, bad, forbidden = (f"{web.url}/{path}" for path in ("data/a.csv", "data/bad.csv", "other/a.csv"))
    async with table_of(node) as table:
        ks, name = table.split(".")
        # Writes of rows are not audited by default.
        await node.cql.run_async(f"INSERT INTO {table} (id, v) VALUES (1000, 1)")
        # The secret is masked in every way to write a string.
        for text in (f"IMPORT INTO {table} FROM '{good}?sig=SECRET''s'", f"IMPORT INTO {table} FROM $${good}?sig=SECRET$$ WITH format = 'csv'"):
            [row] = await node.cql.run_async(text)
            assert (await node.ended(row.task_id)).state == "done"
        await load_fails(node, table, bad, "not a valid int for column v")
        await refused(node, table, forbidden + "?sig=SECRET", "import_url_prefixes")
        task = await rest_load(node, table, good + "?sig=SECRET")
        assert (await node.ended(task)).state == "done"
        with pytest.raises(HTTPError):
            await rest_load(node, table, forbidden + "?sig=SECRET")

        # The audit keyspace has more replicas than there are nodes.
        log = await node.cql.run_async(SimpleStatement("SELECT * FROM audit.audit_log", consistency_level=ConsistencyLevel.ONE))
        assert "SECRET" not in str(log) and not [r for r in log if r.category == "DML"]
        rows = [r for r in log if r.category == "ADMIN" and (r.keyspace_name, r.table_name) == (ks, name)]
        assert all(r.source and r.node for r in rows)
        assert {(r.operation.strip(), r.error, r.username) for r in rows if "|" not in r.operation} == {
            (f"IMPORT INTO {table} FROM '{good}?***'", False, "anonymous"),
            (f"IMPORT INTO {table} FROM $${good}?***$$ WITH format = 'csv'", False, "anonymous"),
            (f"IMPORT INTO {table} FROM '{bad}'", False, "anonymous"),
            (f"IMPORT INTO {table} FROM '{forbidden}?***'", True, "anonymous"),
        }
        events = [(*r.operation.split("|", 1), r.error, r.username) for r in rows if "|" in r.operation]
        events = [(event, json.loads(details), error, user) for event, details, error, user in events]
        requests = [e for e in events if e[0] == "ImportRequest"]
        assert len(requests) == 2 and all(e[3] == "undefined" for e in requests)
        assert [(e[1]["source"], e[1]["task_id"]) for e in requests if not e[2]] == [(good, str(task))]
        assert [e[1]["source"] for e in requests if e[2] and "import_url_prefixes" in e[1]["error"]] == [forbidden]
        ended = {e[1]["task_id"]: e for e in events if e[0] == "ImportEnded"}
        imports = await node.cql.run_async("SELECT * FROM system.imports")
        assert len(ended) == len(imports) == 4
        for i in imports:
            _, details, error, user = ended[str(i.task_id)]
            assert (details["state"], details["rows"], details["source"]) == (i.state, i.rows, i.source)
            assert error == (i.state == "failed") and details.get("error") == i.error
            assert user == (i.username or "undefined") and i.client_address


# ---- Object storage

STORAGES = pytest.mark.parametrize("object_storage", ["s3", "gs"], indirect=True)


async def add_storage_node(manager, storage, directory, prefixes=None, endpoints=None):
    config = {"import_directory": directory, "object_storage_endpoints": endpoints or storage.create_endpoint_conf()}
    if prefixes is not None:
        config["import_url_prefixes"] = prefixes
    server = await manager.server_add(config=config, cmdline=["--smp=2"])
    await manager.get_ready_cql([server])
    return Node(manager, server, directory)


@STORAGES
async def test_object(manager, object_storage, tmp_path):
    bucket = f"{object_storage.type.lower()}://{object_storage.bucket_name}"
    node = await add_storage_node(manager, object_storage, str(tmp_path), [f"{bucket}/in"])
    object_storage.put_object("in/big.csv", BIG)
    object_storage.put_object("in/day=1/a b+c%2F?x.csv", SMALL)
    object_storage.put_object("in/empty.csv", b"")
    object_storage.put_object("out/a.csv", SMALL)
    with open(f"{RESOURCES}/nested/" + sorted(os.listdir(f"{RESOURCES}/nested"))[0], "rb") as f:
        object_storage.put_object("in/wrong.parquet", f.read())
    async with table_of(node, TEXT) as table:
        status = await load(node, table, f"{bucket}/in/big.csv")
        assert status.source == f"{bucket}/in/big.csv"
        await check_big(node, table)
        await load(node, table, f"{bucket}/in/big.csv", f"WITH endpoint = '{object_storage.address}'")
        await refused(node, table, f"{bucket}/in/big.csv", "no endpoint other", "WITH endpoint = 'other'")
    async with table_of(node) as table:
        # Wildcards stand for themselves after a backslash.
        await load(node, table, f"{bucket}/in/day=1/a b+c%2F\\?x.csv")
        assert await node.rows(table) == {i: 1 for i in range(100)}
        await refused(node, table, f"{bucket}/in/none.csv", "cannot read")
        await refused(node, table, f"{bucket}/in/wrong.parquet", "column")
        await refused(node, table, f"{bucket}/in/empty.csv", "")
        await refused(node, table, f"{bucket}/in", "name|read")
        await refused(node, table, bucket, "object name|import_url_prefixes")
        await refused(node, table, f"{bucket}/in/../out/a.csv", "path segment")
        # The REST API is for operators, who chose the endpoints.
        await refused(node, table, f"{bucket}/out/a.csv", "import_url_prefixes")
        assert (await node.ended(await rest_load(node, table, f"{bucket}/out/a.csv"))).state == "done"
        other = "gs" if object_storage.type == "S3" else "s3"
        with pytest.raises(HTTPError, match=f"no endpoint of type {other}"):
            await rest_load(node, table, f"{other}://b/a.csv")


# The key of an object may have wildcards. The objects are loaded in the order of their
# keys, and the rows of later ones win.
@STORAGES
async def test_object_wildcards(manager, object_storage, tmp_path):
    bucket = f"{object_storage.type.lower()}://{object_storage.bucket_name}"
    node = await add_storage_node(manager, object_storage, str(tmp_path), [f"{bucket}/in"])
    object_storage.put_object("in/w/10.csv", csv((i, 10) for i in range(10)))
    object_storage.put_object("in/w/2.csv", csv((i, 2) for i in range(5)))
    object_storage.put_object("in/w/sub/3.csv", csv((i, 3) for i in range(10)))
    object_storage.put_object("in/w/2.json", b"{}")
    object_storage.put_object("in/w2.csv", csv((i, 4) for i in range(10)))
    object_storage.put_object("out/w/1.csv", SMALL)
    async with table_of(node) as table:
        status = await load(node, table, f"{bucket}/in/w/*.csv")
        assert status.files == [f"{bucket}/in/w/10.csv", f"{bucket}/in/w/2.csv"] and status.files_done == 2
        assert await node.rows(table) == {i: 2 if i < 5 else 10 for i in range(10)}
        status = await load(node, table, f"{bucket}/in/w/sub/3.csv', '{bucket}/in/w/1?.csv")
        # In the order of the request
        assert status.files == [f"{bucket}/in/w/sub/3.csv", f"{bucket}/in/w/10.csv"]
        assert await node.rows(table) == {i: 10 for i in range(10)}
        await refused(node, table, f"{bucket}/in/w/*.parquet", "no file matches")
        await refused(node, table, f"{bucket}/out/w/*.csv", "import_url_prefixes")
        await refused(node, table, f"{bucket}/i*/w/1.csv", "import_url_prefixes")
        await refused(node, table, f"{object_storage.type.lower()}://{object_storage.bucket_name[:-1]}*/in/w/1.csv", "bucket|import_url_prefixes")


async def test_several_endpoints(manager, s3_storage, tmp_path):
    [first] = s3_storage.create_endpoint_conf()
    second = dict(first)
    second["name"] = second["name"].replace("127.0.0.1", "localhost")
    if second["name"] == first["name"]:
        pytest.skip("needs a second name for the server")
    node = await add_storage_node(manager, s3_storage, str(tmp_path), [f"s3://{s3_storage.bucket_name}"], [first, second])
    s3_storage.put_object("a.csv", SMALL)
    async with table_of(node) as table:
        await refused(node, table, f"s3://{s3_storage.bucket_name}/a.csv", "several endpoints")
        await load(node, table, f"s3://{s3_storage.bucket_name}/a.csv", f"WITH endpoint = '{second['name']}'")
        assert len(await node.rows(table)) == 100


# The endpoint and the version of the object are in the journal.
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
@STORAGES
@pytest.mark.parametrize("change", [False, True])
async def test_object_resume(manager, object_storage, tmp_path, change):
    url = f"{object_storage.type.lower()}://{object_storage.bucket_name}/a.csv"
    # All objects are allowed by default.
    node = await add_storage_node(manager, object_storage, str(tmp_path))
    object_storage.put_object("a.csv", SMALL)
    async with table_of(node) as table:
        await node.inject("ingest_after_timestamp")
        task = await node.start_import(table, url, f"WITH endpoint = '{object_storage.address}'")
        await node.wait_for_injection("ingest_after_timestamp")
        if change:
            object_storage.put_object("a.csv", SMALL.replace(b",1\n", b",2\n"))
        await node.crash()
        await node.start()
        status = await node.ended(task)
        if change:
            assert status.state == "failed" and "changed" in status.error
            assert await node.rows(table) == {}
        else:
            assert (status.state, status.error) == ("done", None)
            assert len(await node.rows(table)) == 100


# The same size, and changed while it is read.
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
@STORAGES
async def test_object_changes(manager, object_storage, tmp_path):
    url = f"{object_storage.type.lower()}://{object_storage.bucket_name}/a.csv"
    node = await add_storage_node(manager, object_storage, str(tmp_path), [url])
    object_storage.put_object("a.csv", SMALL)
    async with table_of(node) as table:
        await node.inject("ingest_after_timestamp")
        task = await node.start_import(table, url)
        await node.wait_for_injection("ingest_after_timestamp")
        object_storage.put_object("a.csv", SMALL.replace(b",1\n", b",2\n"))
        await node.release("ingest_after_timestamp")
        status = await node.ended(task)
        assert status.state == "failed" and "changed" in status.error
        assert await node.rows(table) == {}
