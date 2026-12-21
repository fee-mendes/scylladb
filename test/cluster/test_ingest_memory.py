# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Loads of files (IMPORT INTO ... FROM ...) next to a live workload, on a node with
# little memory: the load must stay within its memory budget, so that the cache and
# memtables keep theirs and nothing runs out of memory.

import asyncio
import logging
import os
import random
import time

import pytest
from cassandra import OperationTimedOut, WriteTimeout, ReadTimeout
from cassandra.query import SimpleStatement

from test.cluster.ingest_files import BYTE_ARRAY, GZIP, INT32, UNCOMPRESSED, int_page, text_page, write_parquet
from test.cluster.util import new_test_keyspace
from test.pylib.util import wait_for

logger = logging.getLogger(__name__)

# With the 512 MiB per shard of the tests, the rows are several times what a shard
# may keep in memory.
ROWS = int(os.environ.get("INGEST_MEMORY_ROWS", 4_000_000))
PAD = "x" * 220


def write_csv(path, rows):
    with open(path, "w") as f:
        f.write("id,v\n")
        step = 100_000
        for start in range(0, rows, step):
            f.write("".join(f"{i},{PAD}{i}\n" for i in range(start, min(rows, start + step))))
    return path


class Workload:
    """Writes and reads of another table, as clients do while the file loads."""
    def __init__(self, cql, table):
        self.cql, self.table = cql, table
        self.writes = self.reads = self.timeouts = 0
        self.errors = []
        self.running = True

    async def writer(self):
        insert = self.cql.prepare(f"INSERT INTO {self.table} (pk, ck, v) VALUES (?, ?, ?)")
        blob = random.randbytes(2048)
        n = 0
        while self.running:
            n += 1
            try:
                await self.cql.run_async(insert, [n % 5000, n, blob])
                self.writes += 1
            except (WriteTimeout, OperationTimedOut):
                self.timeouts += 1
            except Exception as e:
                self.errors.append(repr(e))
                await asyncio.sleep(0.1)

    async def reader(self):
        select = self.cql.prepare(f"SELECT ck FROM {self.table} WHERE pk = ? LIMIT 20")
        while self.running:
            try:
                await self.cql.run_async(select, [random.randrange(5000)])
                self.reads += 1
            except (ReadTimeout, OperationTimedOut):
                self.timeouts += 1
            except Exception as e:
                self.errors.append(repr(e))
                await asyncio.sleep(0.1)

    async def run(self, writers=16, readers=8):
        await asyncio.gather(*[self.writer() for _ in range(writers)], *[self.reader() for _ in range(readers)])


# Loads the file into the table ks.t (id, and what `columns` says) next to a live workload.
# Returns how the load ended, after checking that its memory stayed within the budget.
async def load_beside_live_workload(manager, tmp_path, path, columns):
    server = await manager.server_add(config={"import_directory": str(tmp_path)}, cmdline=["--logger-log-level", "bulk_ingest=" + os.environ.get("INGEST_LOG_LEVEL", "info")])
    cql = manager.get_cql()
    logger.info("The file has %d MiB", os.path.getsize(path) >> 20)

    async def metric(name):
        m = await manager.metrics.query(server.ip_addr)
        return [m.get(name, {"shard": str(s)}) or 0 for s in range(2)]

    # What the allocator gives to all but the cache and the memtables.
    async def memory():
        return await metric("scylla_lsa_non_lsa_used_space_bytes")

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': true}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.live (pk int, ck int, v blob, PRIMARY KEY (pk, ck))")
        await cql.run_async(f"CREATE TABLE {ks}.t (id {columns}) WITH tablets = {{'min_tablet_count': 16}}")

        work = Workload(cql, f"{ks}.live")
        running = asyncio.create_task(work.run())
        # Memtables and the cache fill up before the load starts.
        await asyncio.sleep(10)
        before = await memory()
        writes_before = work.writes

        peak = list(before)
        task = (await cql.run_async(f"IMPORT INTO {ks}.t FROM '{path}'"))[0].task_id
        async def ended():
            nonlocal peak
            peak = [max(p, m) for p, m in zip(peak, await memory())]
            r = await cql.run_async(f"SELECT state, error, rows FROM system.imports WHERE task_id = {task}")
            return r[0] if r[0].state not in ("queued", "running") else None
        status = await wait_for(ended, time.time() + int(os.environ.get("INGEST_MEMORY_TIMEOUT", 600)), period=0.2)

        work.running = False
        await running
        logger.info("Non-LSA memory before the load %s, at most %s during it; %d writes, %d reads, %d timeouts",
                    before, peak, work.writes, work.reads, work.timeouts)
        budget = await metric("scylla_ingest_memory_budget_bytes")
        load_peak = await metric("scylla_ingest_memory_peak_bytes")
        logger.info("Budget of the loads %s, their peak %s", budget, load_peak)
        assert work.errors == []
        assert work.writes > writes_before
        # The rows are several times the budget, which they must have filled, and not more.
        for b, p in zip(budget, load_peak):
            assert b > 0 and b * 0.5 < p <= b, f"the loads used {p} of {b} bytes"
        # Nothing else that the load does may grow with the file: what besides the cache
        # and memtables uses memory grows by little more than the budget.
        for b, p, m in zip(budget, before, peak):
            assert m - p < b + (32 << 20), f"{m - p} more bytes in use, with a budget of {b}"
        return status


# The file takes too long to load in debug mode.
@pytest.mark.skip_mode(mode="debug", reason="the file is too large for debug mode")
async def test_load_beside_live_workload(manager, tmp_path):
    path = write_csv(os.path.join(tmp_path, "big.csv"), ROWS)
    status = await load_beside_live_workload(manager, tmp_path, path, "bigint PRIMARY KEY, v text")
    assert (status.state, status.error, status.rows) == ("done", None, ROWS)


# A page is decompressed as a whole, one for each column at a time. These are much larger
# than what a load sets aside for a column.
@pytest.mark.skip_mode(mode="debug", reason="the file is too large for debug mode")
async def test_large_parquet_pages_beside_live_workload(manager, tmp_path):
    names = ["a", "b", "c", "d"]
    per_page, pages, groups = 4096, 10, 4
    path = os.path.join(tmp_path, "pages.parquet")
    # The pages of a column are all alike, as compressing them takes long
    texts = {n: text_page([random.randbytes(500).hex().encode() for _ in range(per_page)]) for n in names}
    def group(g):
        first = g * pages * per_page
        ids = [int_page(range(first + p * per_page, first + (p + 1) * per_page)) for p in range(pages)]
        return pages * per_page, {"id": ids, **{n: [texts[n]] * pages for n in names}}
    with open(path, "wb") as f:
        write_parquet(f, {"id": (INT32, UNCOMPRESSED), **{n: (BYTE_ARRAY, GZIP) for n in names}}, (group(g) for g in range(groups)))
    status = await load_beside_live_workload(manager, tmp_path, path, "int PRIMARY KEY, " + ", ".join(f"{n} text" for n in names))
    assert (status.state, status.error, status.rows) == ("done", None, groups * pages * per_page)


# Pages that don't fit in the memory for loads fail the load, rather than the node.
async def test_parquet_page_larger_than_budget(manager, tmp_path):
    server = await manager.server_add(config={"import_directory": str(tmp_path)})
    cql = manager.get_cql()
    path = os.path.join(tmp_path, "page.parquet")
    with open(path, "wb") as f:
        write_parquet(f, {"id": (INT32, UNCOMPRESSED), "v": (BYTE_ARRAY, GZIP)}, [(120, {"id": [int_page(range(120))], "v": [text_page([b"x" * 1_000_000] * 120)]})])
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': true}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (id int PRIMARY KEY, v text)")
        task = (await cql.run_async(f"IMPORT INTO {ks}.t FROM '{path}'"))[0].task_id
        async def ended():
            r = await cql.run_async(f"SELECT state, error FROM system.imports WHERE task_id = {task}")
            return r[0] if r[0].state not in ("queued", "running") else None
        status = await wait_for(ended, time.time() + 60)
        assert status.state == "failed" and "smaller pages" in status.error and "import_memory_fraction" in status.error
        assert await cql.run_async(f"SELECT id FROM {ks}.t") == []
        # All of it is given back
        m = await manager.metrics.query(server.ip_addr)
        assert [m.get("scylla_ingest_memory_used_bytes", {"shard": str(s)}) for s in range(2)] == [0, 0]


# A split that can't have the memory for its next pages gives up those that it has, and goes on
# later from the row that it got to.
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_split_gives_up_its_pages(manager, tmp_path):
    server = await manager.server_add(config={"import_directory": str(tmp_path)}, cmdline=["--logger-log-level", "bulk_ingest=debug"])
    cql = manager.get_cql()
    # Small pages first, so that some rows are loaded before a large one comes. The pages of
    # the columns end at different rows.
    sizes = [(300, 10)] * 10 + [(1000, 4000), (300, 10), (1500, 6000)]
    values = [f"{i}-".encode() + random.randbytes(size // 2).hex().encode() for i, size in enumerate(size for n, size in sizes for _ in range(n))]
    count = len(values)
    pages, at = [], 0
    for n, _ in sizes:
        pages.append(text_page(values[at:at + n]))
        at += n
    path = os.path.join(tmp_path, "growing.parquet")
    with open(path, "wb") as f:
        write_parquet(f, {"id": (INT32, UNCOMPRESSED), "v": (BYTE_ARRAY, GZIP)},
                      [(count, {"id": [int_page(range(i, min(count, i + 700))) for i in range(0, count, 700)], "v": pages})])
    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': true}") as ks:
        await cql.run_async(f"CREATE TABLE {ks}.t (id int PRIMARY KEY, v text)")
        await manager.api.enable_injection(server.ip_addr, "ingest_no_room_for_pages", one_shot=True)
        task = (await cql.run_async(f"IMPORT INTO {ks}.t FROM '{path}'"))[0].task_id
        async def ended():
            r = await cql.run_async(f"SELECT state, error, rows FROM system.imports WHERE task_id = {task}")
            return r[0] if r[0].state not in ("queued", "running") else None
        status = await wait_for(ended, time.time() + 120)
        assert (status.state, status.error, status.rows) == ("done", None, count)
        log = await manager.server_open_log(server.server_id)
        rows = [int(m.group(1)) for _, m in await log.grep(r"gives up its Parquet pages at row (\d+) of the split")]
        assert rows and all(r > 0 for r in rows), rows
        assert {r.id: r.v.encode() for r in await cql.run_async(f"SELECT id, v FROM {ks}.t")} == dict(enumerate(values))
