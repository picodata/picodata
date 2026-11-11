"""Bringing the cluster up: the user, the tables, and the check that the tier
really did come up synchronous."""

import psycopg

from conftest import Cluster

from . import config
from .workload import KeyPool


def insert_rows(cur: psycopg.Cursor, table: str, rows: list[tuple], chunk: int = 500, suffix: str = "''"):
    for start in range(0, len(rows), chunk):
        part = rows[start : start + chunk]
        placeholders = ", ".join(
            "(" + ", ".join(["%s"] * len(row) + ([suffix] if suffix else [])) + ")" for row in part
        )
        cur.execute(f"INSERT INTO {table} VALUES {placeholders};", [value for row in part for value in row])


def setup(cluster: Cluster, pools: dict[str, KeyPool]) -> list[tuple[str, str]]:
    """Create the user and the tables, return one pgproto endpoint per instance."""
    leader = cluster.instances[0]
    leader.sql(f"CREATE USER {config.USER} WITH PASSWORD '{config.PASSWORD}'", sudo=True)
    leader.sql(f"GRANT CREATE TABLE TO {config.USER}", sudo=True)

    endpoints = [
        (i.name or str(i.port), f"host={i.pg_host} port={i.pg_port} user={config.USER} password={config.PASSWORD}")
        for i in cluster.instances
    ]

    with psycopg.connect(endpoints[0][1], autocommit=True) as conn:
        with conn.cursor() as cur:
            if "bank" in config.WORKLOADS:
                cur.execute(
                    "CREATE TABLE sacc (grp INT, id INT, balance INT, PRIMARY KEY (grp, id)) DISTRIBUTED BY (grp);"
                )
                for account in range(config.ACCOUNTS):
                    for grp in range(config.GROUPS):
                        cur.execute("INSERT INTO sacc VALUES (%s, %s, %s);", (grp, account, config.INITIAL))

            if "gbank" in config.WORKLOADS:
                cur.execute("CREATE TABLE gacc (id INT PRIMARY KEY, balance INT) DISTRIBUTED GLOBALLY;")
                insert_rows(cur, "gacc", [(account, config.INITIAL) for account in range(config.ACCOUNTS)], suffix="")

            for op, pool in pools.items():
                distribution = "DISTRIBUTED GLOBALLY" if op == "append_global" else "DISTRIBUTED BY (grp)"
                cur.execute(
                    f"CREATE TABLE {pool.table} (grp INT, k INT, v TEXT NOT NULL, PRIMARY KEY (grp, k)) {distribution};"
                )
                for group in pool.groups:
                    insert_rows(cur, pool.table, [(group.grp, key) for key in group.keys])
                # An UPDATE of a missing row succeeds and changes nothing, which
                # would look like an append that was acknowledged and lost.
                expected = config.KEYS * config.GROUPS
                cur.execute(f"SELECT count(*) FROM {pool.table};")
                row = cur.fetchone()
                assert row is not None and row[0] == expected, f"{pool.table} has {row} rows, expected {expected}"

    return endpoints


def assert_synchronous_replication(cluster: Cluster):
    """Confirm the tier came up synchronous: the harness has meaning only there
    (see the test module's docstring), and a cluster that silently came up
    asynchronous would look exactly like a clean pass."""
    sharded = "sacc" if "bank" in config.WORKLOADS else "ls" if "append" in config.WORKLOADS else None
    replicasets: dict[str, dict[str, str]] = {}
    for instance in cluster.instances:
        sharded_is_sync = instance.eval(f"return box.space.{sharded}.is_sync") if sharded else True
        quorum = instance.eval("return box.cfg.replication_synchro_quorum")
        replicaset = instance.eval("return pico.instance_info().replicaset_name")
        state = instance.eval("return box.info.election.state")
        replicasets.setdefault(replicaset, {})[instance.name or "?"] = state
        print(
            f"\n{instance.name}: {sharded}.is_sync={sharded_is_sync} synchro_quorum={quorum} election={state}",
            flush=True,
        )
        assert sharded_is_sync, f"{sharded} is not synchronous on {instance.name} -- the tier is not in sync mode"
        assert quorum == config.RF // 2 + 1, f"unexpected synchro quorum {quorum} on {instance.name} for rf {config.RF}"

    for replicaset, states in replicasets.items():
        assert "leader" in states.values(), f"no election leader in replicaset {replicaset}: {states}"
