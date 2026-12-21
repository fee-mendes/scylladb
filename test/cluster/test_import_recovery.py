# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Loads of files (IMPORT INTO ... FROM ...) that a crash or restart interrupts.
# They must continue by themselves and give the same result as without it.
# What a load does otherwise is tested in test/cqlpy/test_import.py.

import asyncio
import json
import os
import time
import uuid

import pytest
from cassandra import ConsistencyLevel
from cassandra.protocol import InvalidRequest
from cassandra.query import SimpleStatement

from test.cluster.util import new_test_keyspace
from test.pylib.util import wait_for

needs_injections = pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")

KEYSPACE = "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1} AND tablets = {'enabled': true}"
ROWS = 4000


class Node:
    """A single node with a directory for files to import."""
    def __init__(self, manager, server, directory):
        self.manager, self.server, self.directory, self.ip = manager, server, directory, server.ip_addr

    @property
    def cql(self):
        return self.manager.get_cql()

    def write(self, name, rows):
        path = os.path.join(self.directory, name)
        with open(path, "w") as f:
            f.write("id,v\n" + "".join(f"{i},{v}\n" for i, v in rows))
        return path

    async def start_import(self, table, name, options=""):
        return (await self.cql.run_async(f"IMPORT INTO {table} FROM '{name}' {options}"))[0].task_id

    async def status(self, task):
        rows = await self.cql.run_async(f"SELECT * FROM system.imports WHERE task_id = {task}")
        return rows[0] if rows else None

    async def ended(self, task):
        async def check():
            s = await self.status(task)
            return s if s.state not in ("queued", "running") else None
        return await wait_for(check, time.time() + 120)

    async def loaded_tablets(self, task):
        return [r for r in await self.cql.run_async(f"SELECT loaded_last_token FROM system.ingest_jobs WHERE id = {task}") if r.loaded_last_token is not None]

    async def inject(self, name, one_shot=False):
        await self.manager.api.enable_injection(self.ip, name, one_shot=one_shot)

    async def wait_for_injection(self, name):
        async def entered():
            return await self.manager.api.get_injection_enter_count(self.ip, name) or None
        await wait_for(entered, time.time() + 60)

    async def release(self, name):
        await self.manager.api.message_injection(self.ip, name)
        await self.manager.api.disable_injection(self.ip, name)

    async def crash(self):
        await self.manager.server_stop(self.server.server_id, convict=False)

    async def stop(self):
        await self.manager.server_stop_gracefully(self.server.server_id)

    async def start(self, injections=()):
        await self.manager.server_update_config(self.server.server_id, "error_injections_at_startup", list(injections))
        await self.manager.server_start(self.server.server_id)
        await self.manager.get_ready_cql([self.server])

    async def rows(self, table):
        return {r.id: r.v for r in await self.cql.run_async(f"SELECT id, v FROM {table}")}


@pytest.fixture
async def node(manager, tmp_path):
    server = await manager.server_add(config={"import_directory": str(tmp_path)}, cmdline=["--smp=2"])
    await manager.get_ready_cql([server])
    yield Node(manager, server, str(tmp_path))


def new_table(tablets=16):
    return f"(id int PRIMARY KEY, v int) WITH tablets = {{'min_tablet_count': {tablets}}}"


# Crashes while the file is read. Writes and deletes made during the load are
# newer than its rows, so they must win, even if the tombstones are compacted
# after the restart and before the load continues.
@needs_injections
@pytest.mark.parametrize("graceful", [False, True])
async def test_restart_while_reading(node, graceful):
    async with new_test_keyspace(node.manager, KEYSPACE) as ks:
        table = f"{ks}.t"
        await node.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        node.write("a.csv", ((i, 1) for i in range(ROWS)))
        await node.inject("ingest_after_timestamp")
        task = await node.start_import(table, "a.csv")
        await node.wait_for_injection("ingest_after_timestamp")
        await node.cql.run_async(f"INSERT INTO {table} (id, v) VALUES (0, 2)")
        for i in range(1, 21):
            await node.cql.run_async(f"DELETE FROM {table} WHERE id = {i}")
        await node.manager.api.flush_keyspace(node.ip, ks)
        before = await node.status(task)
        await (node.stop() if graceful else node.crash())

        await node.start(["ingest_resume"])
        await node.wait_for_injection("ingest_resume")
        status = await node.status(task)
        assert (status.state, status.created_at, status.started_at) == ("running", before.created_at, before.started_at)
        await asyncio.sleep(2)  # With one replica, a tombstone can be dropped once it is a second old.
        await node.manager.api.keyspace_compaction(node.ip, ks)
        await node.release("ingest_resume")

        status = await node.ended(task)
        assert (status.state, status.error, status.rows, status.progress) == ("done", None, ROWS, 100)
        expected = {i: 1 for i in range(21, ROWS)} | {0: 2}
        assert await node.rows(table) == expected
        # The tombstones are not kept forever.
        await node.manager.api.keyspace_compaction(node.ip, ks)
        assert await node.rows(table) == expected


# Crashes when some tablets are complete and others are not.
@needs_injections
@pytest.mark.parametrize("split", [False, True])
async def test_crash_while_writing_tablets(node, split):
    async with new_test_keyspace(node.manager, KEYSPACE) as ks:
        table = f"{ks}.t"
        await node.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        node.write("a.csv", ((i, 1) for i in range(ROWS)))
        await node.inject("ingest_before_odd_tablet")
        task = await node.start_import(table, "a.csv")
        async def some_loaded():
            return len(await node.loaded_tablets(task)) == 8 or None
        await wait_for(some_loaded, time.time() + 60)
        assert 50 < (await node.status(task)).progress < 100
        present = await node.rows(table)
        assert 0 < len(present) < ROWS
        for i in list(present)[:10]:
            await node.cql.run_async(f"DELETE FROM {table} WHERE id = {i}")
        deleted = set(list(present)[:10])
        await node.manager.api.flush_keyspace(node.ip, ks)
        await node.crash()

        await node.start(["ingest_resume"])
        await node.wait_for_injection("ingest_resume")
        assert set(await node.rows(table)) == set(present) - deleted
        if split:
            await node.cql.run_async(f"ALTER TABLE {table} WITH tablets = {{'min_tablet_count': 32}}")
            async def is_split():
                r = await node.cql.run_async("SELECT table_name, tablet_count FROM system.tablets")
                return any(x.table_name == "t" and x.tablet_count == 32 for x in r) or None
            await wait_for(is_split, time.time() + 60)
        await node.release("ingest_resume")
        status = await node.ended(task)
        assert (status.state, status.error) == ("done", None)
        statistics = json.loads(status.statistics)
        assert (statistics["loaded_before"], statistics["sstables"], statistics["rows"]) == (8, 16 if split else 8, ROWS)
        assert await node.rows(table) == {i: 1 for i in range(ROWS) if i not in deleted}
        assert await node.loaded_tablets(task) == []


# The loads that wait continue too, in the order they were requested, and those
# that ended are still listed, but don't run again.
@needs_injections
async def test_queue_survives(node):
    async with new_test_keyspace(node.manager, KEYSPACE) as ks:
        table = f"{ks}.t"
        await node.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        for i in range(5):
            node.write(f"{i}.csv", ((k, i) for k in range(100)))
        first = await node.start_import(table, "0.csv")
        assert (await node.ended(first)).state == "done"
        await node.cql.run_async(f"DELETE FROM {table} WHERE id = 50")
        await node.inject("ingest_after_timestamp")
        tasks = [await node.start_import(table, f"{i}.csv", "WITH nulls = 'delete' AND max_rejected_rows = 3") for i in range(1, 5)]
        await node.wait_for_injection("ingest_after_timestamp")
        await node.manager.api.abort_task(node.ip, str(tasks[3]))
        assert (await node.ended(tasks[3])).state == "cancelled"
        await node.crash()
        await node.start()
        ended = [await node.ended(t) for t in tasks]
        assert [s.state for s in ended] == ["done", "done", "done", "cancelled"]
        assert ended[0].ended_at <= ended[1].started_at and ended[1].ended_at <= ended[2].started_at
        assert await node.rows(table) == {k: 3 for k in range(100)}
        assert (await node.status(first)).state == "done"
        # They also survive being idle.
        await node.cql.run_async(f"TRUNCATE {table}")
        await node.crash()
        await node.start()
        assert [(await node.status(t)).state for t in tasks] == ["done", "done", "done", "cancelled"]
        assert await node.rows(table) == {}


# What can't give the same result must not continue.
@needs_injections
@pytest.mark.parametrize("change,error", [("edit", "changed"), ("remove", "No such file"), ("link", "symbolic link"), ("drop", "dropped|column family"), ("cancel", "abort")])
async def test_load_that_cannot_continue(node, change, error):
    async with new_test_keyspace(node.manager, KEYSPACE) as ks:
        table = f"{ks}.t"
        await node.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        path = node.write("a.csv", ((i, 1) for i in range(100)))
        await node.inject("ingest_after_timestamp")
        task = await node.start_import(table, "a.csv")
        await node.wait_for_injection("ingest_after_timestamp")
        await node.crash()
        if change == "edit":
            node.write("a.csv", ((i, 7) for i in range(100)))
        elif change == "remove":
            os.remove(path)
        elif change == "link":
            os.rename(path, path + ".real")
            os.symlink(path + ".real", path)
        await node.start(["ingest_resume"])
        await node.wait_for_injection("ingest_resume")
        if change == "drop":
            await node.cql.run_async(f"DROP TABLE {table}")
        elif change == "cancel":
            await node.manager.api.abort_task(node.ip, str(task))
        else:
            assert await node.rows(table) == {}
        await node.release("ingest_resume")
        status = await node.ended(task)
        assert status.state == ("cancelled" if change in ("cancel", "drop") else "failed")
        assert any(e in status.error for e in error.split("|")), status.error
        if change != "drop":
            assert await node.rows(table) == {}
        # It doesn't come back.
        await node.crash()
        await node.start()
        assert (await node.status(task)).state == status.state
        # The next load works.
        if change != "drop":
            node.write("b.csv", [(1, 1)])
            assert (await node.ended(await node.start_import(table, "b.csv"))).state == "done"


# A load that crashes the node each time must not keep it from working.
@needs_injections
async def test_gives_up_after_repeated_crashes(node):
    async with new_test_keyspace(node.manager, KEYSPACE) as ks:
        table = f"{ks}.t"
        await node.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        node.write("a.csv", [(1, 1)])
        await node.inject("ingest_after_timestamp")
        task = await node.start_import(table, "a.csv")
        await node.wait_for_injection("ingest_after_timestamp")
        for _ in range(4):
            await node.crash()
            await node.start(["ingest_resume"])
            await node.wait_for_injection("ingest_resume")
            assert (await node.status(task)).state == "running"
        # Restarts don't count.
        for _ in range(2):
            await node.stop()
            await node.start(["ingest_resume"])
            await node.wait_for_injection("ingest_resume")
            assert (await node.status(task)).state == "running"
        await node.crash()
        await node.start()
        status = await node.ended(task)
        assert status.state == "failed" and "crashed 5 times" in status.error
        assert await node.rows(table) == {}


# A tablet that was complete, but not recorded as such, is written again after a crash. Collections
# must not get their elements twice.
@needs_injections
async def test_collections_are_written_twice(node):
    async with new_test_keyspace(node.manager, KEYSPACE) as ks:
        table = f"{ks}.t"
        await node.cql.run_async(f"CREATE TABLE {table} (id int PRIMARY KEY, v list<int>, s set<int>) WITH tablets = {{'min_tablet_count': 16}}")
        with open(os.path.join(node.directory, "a.csv"), "w") as f:
            f.write("id;v;s\n" + "".join(f"{i};[{i}, 1, {i}];[1, {i}]\n" for i in range(ROWS)))
        # As if the node had crashed before it could record them
        await node.inject("ingest_forget_tablets")
        await node.inject("ingest_before_odd_tablet")
        task = await node.start_import(table, "a.csv", "WITH delimiter = ';'")
        async def half_written():
            return (await node.status(task)).progress == 75 or None
        await wait_for(half_written, time.time() + 60)
        present = await node.rows(table)
        assert 0 < len(present) < ROWS
        await node.crash()
        await node.start()
        assert json.loads((await node.ended(task)).statistics)["loaded_before"] == 0
        assert await node.rows(table) == {i: [i, 1, i] for i in range(ROWS)}


# With little memory, rows go through the spill file, in several parts of each tablet. Rows with
# the same key end up in different writes to the file, and are still merged.
async def test_spill(manager, tmp_path):
    server = await manager.server_add(config={"import_directory": str(tmp_path), "import_memory_fraction": 0.02})
    await manager.get_ready_cql([server])
    node = Node(manager, server, str(tmp_path))
    rows = 100_000
    with open(tmp_path / "a.csv", "w") as f:
        f.write("id;v;pad;s\n")
        f.writelines(f"{i};1;{'x' * 220};[1, {i}]\n" for i in range(rows))
        f.writelines(f"{i};2;{'x' * 220};[1, {i}]\n" for i in range(0, rows, 7))
    async with new_test_keyspace(manager, KEYSPACE) as ks:
        table = f"{ks}.t"
        await node.cql.run_async(f"CREATE TABLE {table} (id int PRIMARY KEY, v int, pad text, s set<int>) WITH tablets = {{'min_tablet_count': 4}}")
        status = await node.ended(await node.start_import(table, "a.csv", "WITH delimiter = ';'"))
        assert (status.state, status.error, status.rows) == ("done", None, rows + len(range(0, rows, 7)))
        statistics = json.loads(status.statistics)
        assert statistics["spilled_bytes"] > 0 and statistics["buckets_per_tablet"] > 1
        assert statistics["sstables"] == statistics["tablets"]
        found = {r.id: (r.v, r.pad, set(r.s)) for r in await node.cql.run_async(f"SELECT id, v, pad, s FROM {table}")}
        assert found == {i: (2 if i % 7 == 0 else 1, "x" * 220, {1, i}) for i in range(rows)}


# The journal is replicated, so that every node lists the loads, and a node that
# joins later does too.
async def test_other_nodes_list_loads(node):
    async with new_test_keyspace(node.manager, KEYSPACE) as ks:
        table = f"{ks}.t"
        await node.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        node.write("a.csv", [(1, 1)])
        task = await node.start_import(table, "a.csv")
        done = await node.ended(task)
        other = await node.manager.server_add(config={"import_directory": node.directory})
        cql, hosts = await node.manager.get_ready_cql([node.server, other])
        host_id = uuid.UUID(str(await node.manager.get_host_id(node.server.server_id)))
        for host in hosts:
            [row] = await cql.run_async(f"SELECT * FROM system.imports WHERE task_id = {task}", host=host)
            assert (row.host_id, row.state, row.rows, row.statistics, row.ended_at) == (host_id, "done", 1, done.statistics, done.ended_at)


# By default, requests are in the audit log, whether they are accepted or not, and so is how
# the loads ended.
async def test_audit(manager, tmp_path):
    server = await manager.server_add(config={"audit": "table", "import_directory": str(tmp_path)}, cmdline=["--smp=2"])
    await manager.get_ready_cql([server])
    node = Node(manager, server, str(tmp_path))
    node.write("a.csv", [(1, 1), (2, 2)])
    node.write("bad.csv", [(1, "secret")])
    async with new_test_keyspace(manager, KEYSPACE) as ks:
        await node.cql.run_async(f"CREATE TABLE {ks}.t {new_table()}")
        # Writes of rows are not audited by default.
        await node.cql.run_async(f"INSERT INTO {ks}.t (id, v) VALUES (1000, 1)")
        assert (await node.ended(await node.start_import(f"{ks}.t", "a.csv"))).state == "done"
        assert (await node.ended(await node.start_import(f"{ks}.t", "bad.csv"))).state == "failed"
        with pytest.raises(InvalidRequest, match="not in the import directory"):
            await node.start_import(f"{ks}.t", "../a.csv")
        # The audit keyspace has more replicas than there are nodes.
        log = await node.cql.run_async(SimpleStatement("SELECT * FROM audit.audit_log", consistency_level=ConsistencyLevel.ONE))
        assert "secret" not in str(log) and not [r for r in log if r.category == "DML"]
        rows = [r for r in log if r.category == "ADMIN" and (r.keyspace_name, r.table_name) == (ks, "t")]
        assert all(r.source and r.node for r in rows)
        assert {(r.operation.strip(), r.error, r.username) for r in rows if "|" not in r.operation} == {
            (f"IMPORT INTO {ks}.t FROM 'a.csv'", False, "anonymous"),
            (f"IMPORT INTO {ks}.t FROM 'bad.csv'", False, "anonymous"),
            (f"IMPORT INTO {ks}.t FROM '../a.csv'", True, "anonymous"),
        }
        events = [(*r.operation.split("|", 1), r.error, r.username) for r in rows if "|" in r.operation]
        assert {e[0] for e in events} == {"ImportEnded"}
        ended = {(d := json.loads(details))["task_id"]: (d, error, user) for _, details, error, user in events}
        imports = await node.cql.run_async("SELECT * FROM system.imports")
        assert len(ended) == len(imports) == 2
        for i in imports:
            details, error, user = ended[str(i.task_id)]
            assert (details["state"], details["rows"], details["source"]) == (i.state, i.rows, i.source)
            assert error == (i.state == "failed") and details.get("error") == i.error
            assert user == i.username and i.client_address
