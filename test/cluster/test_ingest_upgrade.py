# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# A rolling upgrade to a version that loads files (IMPORT INTO ... FROM ...): until
# all nodes are upgraded nobody may load, nothing else may break, and an upgraded
# node may still go back to the old version.

import logging
import os
import time

import pytest
from cassandra.protocol import InvalidRequest

from test.cluster.util import new_test_keyspace
from test.pylib.rest_client import read_barrier
from test.pylib.util import wait_for, wait_for_cql_and_get_hosts, wait_for_feature

logger = logging.getLogger(__name__)

ROWS = 3000


def write_csv(directory, name, rows):
    path = os.path.join(directory, name)
    with open(path, "w") as f:
        f.write("id,v\n" + "".join(f"{i},{v}\n" for i, v in rows))
    return path


async def test_rolling_upgrade(manager, scylla_2026_1, scylla_binary, tmp_path):
    directory = str(tmp_path)
    servers = await manager.servers_add(3, cmdline=["--smp=2"], auto_rack_dc="dc1", version=scylla_2026_1)
    cql = manager.get_cql()
    await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)

    async def host_of(server):
        return (await wait_for_cql_and_get_hosts(manager.get_cql(), [server], time.time() + 60))[0]

    async def upgrade(server):
        # Options that the old version doesn't know are set with the new one.
        await manager.server_update_config(server.server_id, "import_directory", directory)
        await manager.server_change_version(server.server_id, scylla_binary)
        await manager.get_ready_cql([server])

    async def version(server):
        return (await manager.get_cql().run_async("SELECT version FROM system.versions", host=await host_of(server)))[0].version

    async def rows(table):
        return {r.id: r.v for r in await manager.get_cql().run_async(f"SELECT id, v FROM {table}")}

    async with new_test_keyspace(manager, "WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3} AND tablets = {'enabled': true}") as ks:
        table = f"{ks}.t"
        await cql.run_async(f"CREATE TABLE {table} (id int PRIMARY KEY, v int) WITH tablets = {{'min_tablet_count': 8}}")
        await cql.run_async(f"INSERT INTO {table} (id, v) VALUES (-1, -1)")
        path = write_csv(directory, "a.csv", [(i, i % 7) for i in range(ROWS)])
        expected = {i: i % 7 for i in range(ROWS)}

        old = await version(servers[0])
        assert old.startswith("2026.1.")
        logger.info("Upgrading the first node from %s", old)
        await upgrade(servers[0])
        assert await version(servers[0]) != old
        assert await version(servers[1]) == old
        cql = manager.get_cql()
        first = await host_of(servers[0])
        # The new node creates the table of rejected rows, which the old ones must take.
        await read_barrier(manager.api, servers[1].ip_addr)

        # Nobody loads before all nodes can.
        with pytest.raises(InvalidRequest, match="until all nodes of the cluster are upgraded"):
            await cql.run_async(f"IMPORT INTO {table} FROM '{path}'", host=first)
        assert not await cql.run_async("SELECT * FROM system.imports", host=first)
        # TRUNCATE asks the loads to stop, which needs nothing from the others yet.
        await cql.run_async(f"TRUNCATE {table}", host=first)
        assert await rows(table) == {}
        await cql.run_async(f"INSERT INTO {table} (id, v) VALUES (-2, -2)", host=first)
        # Schema changes go through all versions.
        await cql.run_async(f"ALTER TABLE {table} ADD w int", host=first)
        await cql.run_async(f"ALTER TABLE {table} DROP w")

        logger.info("Rolling the first node back")
        await manager.server_change_version(servers[0].server_id, scylla_2026_1.path)
        await manager.get_ready_cql([servers[0]])
        assert await version(servers[0]) == old
        assert await rows(table) == {-2: -2}

        logger.info("Upgrading all nodes")
        for s in servers:
            await upgrade(s)
        cql = manager.get_cql()
        hosts = await wait_for_cql_and_get_hosts(cql, servers, time.time() + 60)
        for h in hosts:
            await wait_for_feature("BULK_INGEST", cql, h, time.time() + 60)

        first = await host_of(servers[0])
        task = (await cql.run_async(f"IMPORT INTO {table} FROM '{path}'", host=first))[0].task_id
        async def ended():
            r = await cql.run_async(f"SELECT state, error FROM system.imports WHERE task_id = {task}", host=first)
            return r[0] if r and r[0].state not in ("queued", "running") else None
        status = await wait_for(ended, time.time() + 120)
        assert (status.state, status.error) == ("done", None)
        assert await rows(table) == expected | {-2: -2}
        # The journal is in group 0, so every node has it.
        for h in hosts:
            await read_barrier(manager.api, h.address)
            assert [r.state for r in await cql.run_async(f"SELECT state FROM system.ingest_jobs WHERE id = {task}", host=h)] == ["done"]
