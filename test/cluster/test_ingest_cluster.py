# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Loads of files (IMPORT INTO ... FROM ...) by several nodes: every replica must
# get all rows, whatever happens to the nodes and the tablets in the meantime.

import asyncio
import logging
import json
import time

import pytest
from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement
from cassandra.protocol import InvalidRequest

from test.cluster.test_ingest_recovery import Node, new_table
from test.cluster.test_ingest_sources import WebServer
from test.cluster.util import get_topology_coordinator, new_test_keyspace, trigger_stepdown
from test.pylib.tablets import get_tablet_replicas
from test.pylib.util import wait_for

logger = logging.getLogger(__name__)

needs_injections = pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")

ROWS = 4000


def keyspace(rf):
    return f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}} AND tablets = {{'enabled': true}}"


def csv(rows):
    return ("id,v\n" + "".join(f"{i},{v}\n" for i, v in rows)).encode()


@pytest.fixture
def web():
    w = WebServer()
    yield w
    w.close()


class Cluster:
    """Three nodes, each in a rack of its own."""
    def __init__(self, manager, servers, directory, web):
        self.manager, self.servers, self.web, self.directory = manager, servers, web, directory
        self.nodes = [Node(manager, s, directory) for s in servers]

    @property
    def cql(self):
        return self.manager.get_cql()

    def host(self, node):
        return next(h for h in self.cql.cluster.metadata.all_hosts() if h.address == node.ip and h.is_up)

    async def start_import(self, leader, table, source, options=""):
        return (await self.cql.run_async(f"IMPORT INTO {table} FROM '{source}' {options}", host=self.host(leader)))[0].task_id

    async def inject(self, name):
        for n in self.nodes:
            await n.inject(name)

    async def release(self, name, nodes=None):
        for n in nodes or self.nodes:
            await n.release(name)

    # What the sstables and memtables of a node hold, without asking the other replicas.
    async def local_rows(self, node, table, column="v"):
        rows = await self.cql.run_async(f"SELECT id, value FROM MUTATION_FRAGMENTS({table}) WHERE mutation_fragment_kind = 'clustering row' ALLOW FILTERING", host=self.host(node))
        return {r.id: json.loads(r.value)[column] for r in rows if r.value and column in json.loads(r.value)}

    async def check_replicas(self, table, expected, rf):
        local = [await self.local_rows(n, table) for n in self.nodes]
        copies = {}
        for rows in local:
            for k, v in rows.items():
                copies.setdefault(k, []).append(v)
        assert copies == {k: [str(v)] * rf for k, v in expected.items()}
        assert {r.id: r.v for r in await self.cql.run_async(f"SELECT id, v FROM {table}")} == expected

    # If nothing happens to the cluster, the first attempt must work.
    async def no_interruptions(self, pattern="Trying again|ingest for tablet .* failed"):
        for s in self.servers:
            log = await self.manager.server_open_log(s.server_id)
            assert not await log.grep(pattern)

    async def no_transitions(self, node=None):
        node = node or self.nodes[0]
        async def free():
            rows = await self.cql.run_async("SELECT transition FROM system.tablets", host=self.host(node))
            return all(r.transition is None for r in rows) or None
        await wait_for(free, time.time() + 60)


@pytest.fixture
async def cluster(manager, web, tmp_path):
    config = {"import_directory": str(tmp_path), "import_url_prefixes": [f"{web.url}/data"]}
    servers = await manager.servers_add(3, config=config, cmdline=["--smp=2"], auto_rack_dc="dc1")
    await manager.get_ready_cql(servers)
    yield Cluster(manager, servers, str(tmp_path), web)


# All nodes read a file that all can reach. One on the disk of the leader is read by it alone.
@pytest.mark.parametrize("rf", [1, 2, 3])
async def test_every_replica_gets_all_rows(cluster, rf):
    async with new_test_keyspace(cluster.manager, keyspace(rf)) as ks:
        table = f"{ks}.t"
        await cluster.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        big = {i: i % 1000 for i in range(60_000)}
        # Several splits of 8 MiB, with quoted line breaks.
        text = "id,v,note\n" + "".join(f'{i},{v},"{"x" * 400}\n,{i}"\n' for i, v in big.items())
        await cluster.cql.run_async(f"ALTER TABLE {table} ADD note text")
        cluster.web.files["/data/a.csv"] = text.encode()
        async def sent():
            total = 0
            for n in cluster.nodes:
                m = await cluster.manager.metrics.query(n.ip)
                total += (m.get("scylla_ingest_sent_row_bytes") or 0) + (m.get("scylla_ingest_sent_sstable_bytes") or 0)
            return total
        sent_before = await sent()
        task = await cluster.start_import(cluster.nodes[1], table, f"{cluster.web.url}/data/a.csv")
        status = await cluster.nodes[1].ended(task)
        assert (status.state, status.error, status.rows, status.progress) == ("done", None, len(big), 100)
        statistics = json.loads(status.statistics)
        replicas = await cluster.cql.run_async("SELECT table_name, replicas FROM system.tablets")
        hosts = {str(host) for r in replicas if r.table_name == "t" for host, _ in r.replicas}
        hosts.add(str(await cluster.manager.get_host_id(cluster.servers[1].server_id)))
        assert statistics["nodes"] == len(hosts) and statistics["rows"] == len(big)
        assert statistics["sstables"] == statistics["tablets"]
        # The tablets may all be on the leader.
        assert (statistics["sent_file_bytes"] > 0) == (rf > 1) and (statistics["sent_row_bytes"] > 0) == (len(hosts) > 1)
        assert await sent() - sent_before == statistics["sent_file_bytes"] + statistics["sent_row_bytes"]
        await cluster.check_replicas(table, big, rf)
        [row] = await cluster.cql.run_async(f"SELECT note FROM {table} WHERE id = 59999")
        assert row.note == "x" * 400 + "\n,59999"

        # The file has newer rows. A JSON array is split as well.
        small = {i: -1 for i in range(ROWS)}
        cluster.nodes[2].write("b.json", [])
        with open(f"{cluster.directory}/b.json", "w") as f:
            json.dump([{"id": i, "v": v} for i, v in small.items()], f)
        status = await cluster.nodes[2].ended(await cluster.start_import(cluster.nodes[2], table, "b.json"))
        assert (status.state, status.error, status.rows) == ("done", None, ROWS)
        assert {r.id: r.v for r in await cluster.cql.run_async(f"SELECT id, v FROM {table}")} == big | small
        await cluster.no_transitions()
        await cluster.no_interruptions()


# These keep their data in other ways.
@pytest.mark.parametrize("feature,ks_options,table_options,error", [
    ("strongly-consistent-tables", " AND consistency = 'global'", "", "strongly consistent"),
    ("logstor", "", " WITH storage_engine = 'logstor'", "logstor")])
async def test_unsupported_tables(manager, tmp_path, feature, ks_options, table_options, error):
    server = await manager.server_add(config={"import_directory": str(tmp_path), "experimental_features": [feature]})
    await manager.get_ready_cql([server])
    node = Node(manager, server, str(tmp_path))
    node.write("a.csv", [(1, 1)])
    async with new_test_keyspace(manager, keyspace(1) + ks_options) as ks:
        await node.cql.run_async(f"CREATE TABLE {ks}.t (id int PRIMARY KEY, v int){table_options}")
        with pytest.raises(InvalidRequest, match=error):
            await node.start_import(f"{ks}.t", "a.csv")


# The leader needs no replica of the table, and the others stop reading when one finds an error.
async def test_errors_end_the_load_everywhere(cluster):
    async with new_test_keyspace(cluster.manager, keyspace(3)) as ks:
        table = f"{ks}.t"
        await cluster.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        rows = [(i, "1" * 8) for i in range(1_500_000)]
        rows[1_200_000] = (5, "bad")
        cluster.web.files["/data/a.csv"] = csv(rows)
        url = f"{cluster.web.url}/data/a.csv"
        status = await cluster.nodes[0].ended(await cluster.start_import(cluster.nodes[0], table, url))
        offset = len(csv(rows[:1_200_000]))
        assert status.state == "failed" and f"the row at byte {offset} was rejected on node" in status.error
        assert "not a valid int for column v" in status.error and "5,bad" not in status.error
        await cluster.check_replicas(table, {}, 3)
        await cluster.no_transitions()
        task = await cluster.start_import(cluster.nodes[0], table, url, "WITH max_rejected_rows = 1")
        status = await cluster.nodes[0].ended(task)
        assert (status.state, status.rejected_rows, status.rows) == ("done", 1, len(rows) - 1)
        # Recorded by the node that read it, which may not be the leader.
        [reject] = await cluster.cql.run_async(SimpleStatement(f"SELECT position, host_id, reason FROM system_distributed.import_rejects WHERE task_id = {task}", consistency_level=ConsistencyLevel.ALL))
        hosts = [await cluster.manager.get_host_id(s.server_id) for s in cluster.servers]
        assert (reject.position, reject.reason) == (offset, "not a valid int for column v") and str(reject.host_id) in map(str, hosts)
        await cluster.no_interruptions()


# Two loads into one table wait for each other, also if different nodes lead them.
async def test_two_leaders(cluster):
    async with new_test_keyspace(cluster.manager, keyspace(3)) as ks:
        tables = [f"{ks}.t", f"{ks}.u"]
        for t in tables:
            await cluster.cql.run_async(f"CREATE TABLE {t} {new_table()}")
        for k in range(3):
            cluster.web.files[f"/data/{k}.csv"] = csv((i, k) for i in range(k * ROWS, (k + 1) * ROWS))
        tasks = [(n, await cluster.start_import(n, t, f"{cluster.web.url}/data/{k}.csv")) for t in tables for k, n in enumerate(cluster.nodes)]
        for n, t in tasks:
            status = await n.ended(t)
            assert (status.state, status.error) == ("done", None)
        for t in tables:
            await cluster.check_replicas(t, {i: i // ROWS for i in range(3 * ROWS)}, 3)
        await cluster.no_interruptions()


# A node that takes part crashes when some tablets are complete. The load waits for it
# and writes the others again.
@needs_injections
@pytest.mark.parametrize("graceful", [False, True])
async def test_replica_restarts(cluster, graceful):
    async with new_test_keyspace(cluster.manager, keyspace(3)) as ks:
        table = f"{ks}.t"
        await cluster.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        cluster.web.files["/data/a.csv"] = csv((i, 1) for i in range(ROWS))
        leader, victim, _ = cluster.nodes
        retries = (await cluster.manager.metrics.query(leader.ip)).get("scylla_ingest_retries") or 0
        await cluster.inject("ingest_before_odd_tablet")
        task = await cluster.start_import(leader, table, f"{cluster.web.url}/data/a.csv")
        async def some_loaded():
            return len(await leader.loaded_tablets(task)) == 8 or None
        await wait_for(some_loaded, time.time() + 60)
        await (victim.stop() if graceful else victim.crash())
        await cluster.release("ingest_before_odd_tablet", [n for n in cluster.nodes if n is not victim])
        await asyncio.sleep(3)
        assert (await leader.status(task)).state == "running"
        await cluster.manager.server_start(victim.server.server_id)
        await cluster.manager.get_ready_cql(cluster.servers)
        status = await leader.ended(task)
        assert (status.state, status.error, status.rows) == ("done", None, ROWS)
        statistics = json.loads(status.statistics)
        assert (statistics["loaded_before"], statistics["sstables"]) == (8, 8)
        assert (await cluster.manager.metrics.query(leader.ip)).get("scylla_ingest_retries") > retries
        await cluster.check_replicas(table, {i: 1 for i in range(ROWS)}, 3)
        await cluster.no_transitions()


# The leader crashes. The others must let go of the tablets, and not add anything by
# themselves. After the restart the load continues, with rows older than what was deleted
# in between, also on the other nodes.
@needs_injections
async def test_leader_restarts(cluster):
    async with new_test_keyspace(cluster.manager, keyspace(3)) as ks:
        table = f"{ks}.t"
        await cluster.cql.run_async(f"CREATE TABLE {table} (id int PRIMARY KEY, v int) WITH tablets = {{'min_tablet_count': 16}} "
                                    "AND gc_grace_seconds = 0 AND tombstone_gc = {'mode': 'immediate'}")
        cluster.web.files["/data/a.csv"] = csv((i, 1) for i in range(ROWS))
        _, leader, other = cluster.nodes
        await leader.inject("ingest_after_timestamp")
        task = await cluster.start_import(leader, table, f"{cluster.web.url}/data/a.csv")
        await leader.wait_for_injection("ingest_after_timestamp")
        for i in range(20):
            await cluster.cql.run_async(f"DELETE FROM {table} WHERE id = {i}")
        # The commitlog of a crashed node may lose the last writes.
        await cluster.manager.api.flush_keyspace(leader.ip, ks)
        await leader.crash()
        await cluster.no_transitions(other)
        alive = [n for n in cluster.nodes if n is not leader]
        await asyncio.sleep(7)  # Longer than the nodes take to notice that a load has ended.
        for n in alive:
            await cluster.manager.api.flush_keyspace(n.ip, ks)
            await cluster.manager.api.keyspace_compaction(n.ip, ks)
        await leader.manager.server_start(leader.server.server_id)
        await cluster.manager.get_ready_cql(cluster.servers)
        status = await leader.ended(task)
        assert (status.state, status.error, status.rows) == ("done", None, ROWS)
        rows = {r.id: r.v for r in await cluster.cql.run_async(f"SELECT id, v FROM {table}")}
        assert rows == {i: 1 for i in range(20, ROWS)}
        # The tombstones are dropped in the end, without bringing anything back.
        await asyncio.sleep(7)
        for n in cluster.nodes:
            await cluster.manager.api.flush_keyspace(n.ip, ks)
            await cluster.manager.api.keyspace_compaction(n.ip, ks)
        await cluster.check_replicas(table, {i: 1 for i in range(20, ROWS)}, 3)


# A load of several files that is interrupted goes on with the file it was loading, with
# the same timestamp, and the rows of the files before stay.
@needs_injections
async def test_leader_restarts_between_files(cluster):
    async with new_test_keyspace(cluster.manager, keyspace(3)) as ks:
        table = f"{ks}.t"
        await cluster.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        cluster.web.files["/data/a.csv"] = csv((i, 1) for i in range(ROWS))
        cluster.web.files["/data/b.csv"] = csv((i, 2) for i in range(0, ROWS, 2))
        cluster.web.files["/data/c.csv"] = csv((i, 3) for i in range(0, ROWS, 4))
        _, leader, other = cluster.nodes
        await leader.inject("ingest_after_timestamp_of_file_1")
        url = f"{cluster.web.url}/data"
        task = await cluster.start_import(leader, table, f"{url}/a.csv', '{url}/b.csv', '{url}/c.csv")
        await leader.wait_for_injection("ingest_after_timestamp_of_file_1")
        # Only the leader knows the progress, but all nodes the files that are done.
        assert (await leader.status(task)).files_done == 1
        await cluster.manager.api.flush_keyspace(leader.ip, ks)
        await leader.crash()
        await cluster.no_transitions(other)
        await leader.manager.server_start(leader.server.server_id)
        await cluster.manager.get_ready_cql(cluster.servers)
        status = await leader.ended(task)
        assert (status.state, status.error, status.files_done) == ("done", None, 3)
        assert status.rows == ROWS + ROWS // 2 + ROWS // 4
        assert status.files == [f"{url}/a.csv", f"{url}/b.csv", f"{url}/c.csv"]
        expected = {i: 3 if i % 4 == 0 else 2 if i % 2 == 0 else 1 for i in range(ROWS)}
        await cluster.check_replicas(table, expected, 3)
        times = {r.v: r.t for r in await cluster.cql.run_async(f"SELECT v, WRITETIME(v) AS t FROM {table} WHERE id IN (0, 1, 2)")}
        assert times[2] - times[1] == 1 and times[3] - times[1] == 2


# TRUNCATE on any node cancels a load, and removes all of it from every replica.
@needs_injections
async def test_truncate_during_load(cluster):
    async with new_test_keyspace(cluster.manager, keyspace(3)) as ks:
        table = f"{ks}.t"
        await cluster.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        cluster.web.files["/data/a.csv"] = csv((i, 1) for i in range(ROWS))
        leader = cluster.nodes[1]
        await cluster.inject("ingest_before_odd_tablet")
        task = await cluster.start_import(leader, table, f"{cluster.web.url}/data/a.csv")
        async def some_loaded():
            return len(await leader.loaded_tablets(task)) == 8 or None
        await wait_for(some_loaded, time.time() + 60)
        # From a node that doesn't lead the load
        await cluster.cql.run_async(SimpleStatement(f"TRUNCATE {table}"), host=cluster.host(cluster.nodes[0]), timeout=120)
        status = await leader.ended(task)
        assert (status.state, status.error) == ("cancelled", "the table was truncated")
        await cluster.release("ingest_before_odd_tablet")
        await cluster.check_replicas(table, {}, 3)
        status = await cluster.nodes[0].ended(await cluster.start_import(cluster.nodes[0], table, f"{cluster.web.url}/data/a.csv"))
        assert (status.state, status.error) == ("done", None)
        await cluster.check_replicas(table, {i: 1 for i in range(ROWS)}, 3)
        await cluster.no_transitions()


# The node that runs the load is down when the table is truncated. The load is
# cancelled in the journal first, so it ends as cancelled when the node is back,
# whether the TRUNCATE could run without the node or not.
@needs_injections
async def test_truncate_while_leader_is_down(cluster):
    async with new_test_keyspace(cluster.manager, keyspace(3)) as ks:
        table = f"{ks}.t"
        await cluster.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        cluster.web.files["/data/a.csv"] = csv((i, 1) for i in range(ROWS))
        first, leader, _ = cluster.nodes
        await cluster.inject("ingest_before_odd_tablet")
        task = await cluster.start_import(leader, table, f"{cluster.web.url}/data/a.csv")
        async def some_loaded():
            return len(await leader.loaded_tablets(task)) == 8 or None
        await wait_for(some_loaded, time.time() + 60)
        await leader.crash()
        try:
            await cluster.cql.run_async(SimpleStatement(f"TRUNCATE {table}"), host=cluster.host(first), timeout=120)
            truncated = None
        except Exception as e:
            truncated = e
        logger.info("TRUNCATE with the leader down: %s", truncated or "done")
        rows = await cluster.cql.run_async(f"SELECT cancel_reason FROM system.ingest_jobs WHERE id = {task}", host=cluster.host(first))
        assert [r.cancel_reason for r in rows][:1] == ["the table was truncated"]

        await leader.start()
        status = await leader.ended(task)
        assert (status.state, status.error) == ("cancelled", "the table was truncated")
        # The restarted node forgot the injection.
        await cluster.release("ingest_before_odd_tablet", [n for n in cluster.nodes if n is not leader])
        if truncated:
            await cluster.cql.run_async(SimpleStatement(f"TRUNCATE {table}"), host=cluster.host(first), timeout=120)
        await cluster.check_replicas(table, {}, 3)
        await cluster.no_transitions()
        status = await first.ended(await cluster.start_import(first, table, f"{cluster.web.url}/data/a.csv"))
        assert (status.state, status.error) == ("done", None)
        await cluster.check_replicas(table, {i: 1 for i in range(ROWS)}, 3)


@needs_injections
async def test_replica_stays_down(cluster):
    async with new_test_keyspace(cluster.manager, keyspace(3)) as ks:
        table = f"{ks}.t"
        await cluster.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        cluster.web.files["/data/a.csv"] = csv((i, 1) for i in range(ROWS))
        leader, victim, _ = cluster.nodes
        await cluster.manager.api.enable_injection(leader.ip, "ingest_replica_timeout_ms", one_shot=False, parameters={"value": "3000"})
        await cluster.manager.server_stop_gracefully(victim.server.server_id)
        status = await leader.ended(await cluster.start_import(leader, table, f"{cluster.web.url}/data/a.csv"))
        assert status.state == "failed" and "is down" in status.error
        await cluster.no_transitions()


# The topology coordinator only waits for the load, so it can change.
@needs_injections
async def test_new_topology_coordinator(cluster):
    async with new_test_keyspace(cluster.manager, keyspace(3)) as ks:
        table = f"{ks}.t"
        await cluster.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        cluster.web.files["/data/a.csv"] = csv((i, 1) for i in range(ROWS))
        leader = cluster.nodes[0]
        await leader.inject("ingest_after_timestamp")
        task = await cluster.start_import(leader, table, f"{cluster.web.url}/data/a.csv")
        await leader.wait_for_injection("ingest_after_timestamp")
        before = await get_topology_coordinator(cluster.manager)
        [old] = [s for s in cluster.servers if await cluster.manager.get_host_id(s.server_id) == before]
        await trigger_stepdown(cluster.manager, old)
        async def changed():
            return await get_topology_coordinator(cluster.manager) != before or None
        await wait_for(changed, time.time() + 60)
        await leader.release("ingest_after_timestamp")
        status = await leader.ended(task)
        assert (status.state, status.error, status.rows) == ("done", None, ROWS)
        assert json.loads(status.statistics)["loaded_before"] == 0
        # The old coordinator stops waiting, which is no reason to try again.
        await cluster.no_interruptions("Trying again")
        await cluster.check_replicas(table, {i: 1 for i in range(ROWS)}, 3)
        await cluster.no_transitions()


# While a load runs its tablets stay. Moves and new nodes wait, and work afterwards.
@needs_injections
async def test_topology_changes_wait(cluster):
    async with new_test_keyspace(cluster.manager, keyspace(1)) as ks:
        table = f"{ks}.t"
        await cluster.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        cluster.web.files["/data/a.csv"] = csv((i, 1) for i in range(ROWS))
        leader = cluster.nodes[0]
        await leader.inject("ingest_after_timestamp")
        task = await cluster.start_import(leader, table, f"{cluster.web.url}/data/a.csv")
        await leader.wait_for_injection("ingest_after_timestamp")
        rows = await cluster.cql.run_async("SELECT transition, stage, table_name FROM system.tablets")
        assert {(r.transition, r.stage) for r in rows if r.table_name == "t"} == {("ingest", "ingest")}
        before = await get_tablet_replicas(cluster.manager, leader.server, ks, "t", 0)
        joining = asyncio.create_task(cluster.manager.server_add(property_file={"dc": "dc1", "rack": "rack1"}))
        await asyncio.sleep(5)
        assert await get_tablet_replicas(cluster.manager, leader.server, ks, "t", 0) == before
        assert (await leader.status(task)).state == "running"
        await leader.release("ingest_after_timestamp")
        status = await leader.ended(task)
        assert (status.state, status.error) == ("done", None)
        await joining
        await cluster.manager.api.quiesce_topology(leader.ip)
        assert {r.id: r.v for r in await cluster.cql.run_async(f"SELECT id, v FROM {table}")} == {i: 1 for i in range(ROWS)}


@needs_injections
@pytest.mark.parametrize("how", ["cancel", "drop"])
async def test_load_ends_early(cluster, how):
    async with new_test_keyspace(cluster.manager, keyspace(3)) as ks:
        table = f"{ks}.t"
        await cluster.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        cluster.web.files["/data/a.csv"] = csv((i, 1) for i in range(ROWS))
        leader = cluster.nodes[2]
        await cluster.inject("ingest_before_odd_tablet")
        task = await cluster.start_import(leader, table, f"{cluster.web.url}/data/a.csv")
        async def some_loaded():
            return len(await leader.loaded_tablets(task)) == 8 or None
        await wait_for(some_loaded, time.time() + 60)
        if how == "cancel":
            await cluster.manager.api.abort_task(leader.ip, str(task))
        else:
            dropping = cluster.cql.run_async(f"DROP TABLE {table}")
            await asyncio.sleep(1)
        await cluster.release("ingest_before_odd_tablet")
        status = await leader.ended(task)
        assert status.state == "cancelled", status.error
        if how == "drop":
            assert status.error == "the table was dropped"
        await cluster.no_transitions()
        if how == "drop":
            await dropping
            await cluster.cql.run_async(f"CREATE TABLE {table} {new_table()}")
        status = await leader.ended(await cluster.start_import(leader, table, f"{cluster.web.url}/data/a.csv"))
        assert (status.state, status.error) == ("done", None)
        assert {r.id: r.v for r in await cluster.cql.run_async(f"SELECT id, v FROM {table}")} == {i: 1 for i in range(ROWS)}
