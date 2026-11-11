import threading

import pytest
from conftest import Cluster, Retriable, TarantoolError, log_crawler


def test_wait_vshard_storage(cluster: Cluster):
    i1 = cluster.add_instance(replicaset_name="default_1", init_replication_factor=2)
    _i1 = cluster.add_instance(replicaset_name="default_1")
    i2 = cluster.add_instance(replicaset_name="default_2")
    _i2 = cluster.add_instance(replicaset_name="default_2")

    cluster.wait_until_buckets_balanced()

    i2.sql("""CREATE TABLE IF NOT EXISTS test_table (
        ID BIGINT NOT NULL,
        TP_FID BIGINT NOT NULL,
        PRIMARY KEY (ID))
        USING vinyl DISTRIBUTED BY (TP_FID)
        IN TIER "default"
        """)

    dml = i2.sql("INSERT INTO test_table VALUES(1, 3) ON CONFLICT DO REPLACE")
    assert dml["row_count"] == 1

    # i2 is the router, i1 is the storage
    assert i2.eval("return #box.space.test_table:select()") == 0

    # _i1 is the master after restart
    vshard_block = "BLOCK_BEFORE_NOTIFY_VSHARD_CONFIGURED"
    i1.restart()
    i1.wait_online()

    assert i1.replicaset_master_name() == _i1.name

    # force i1 to became master
    i1.call("pico._inject_error", vshard_block, True)
    lc_vshard = log_crawler(i1, f"ERROR INJECTION '{vshard_block}': BLOCKING")
    index, _ = cluster.cas(
        "update",
        "_pico_replicaset",
        key=["default_1"],
        ops=[("=", "target_master_name", i1.name)],
    )
    cluster.raft_wait_index(index)

    # i1 is a master now, locked before notify happens
    lc_vshard.wait_matched()

    dml = None

    def run_dml():
        nonlocal dml
        try:
            dml = i2.sql("INSERT INTO test_table VALUES(1, 3) ON CONFLICT DO REPLACE", timeout=90)
        except Exception as err:
            dml = err

    t = threading.Thread(target=run_dml)
    t.start()

    # unblock notify, dml must succeed
    lc_vshard_unblock = log_crawler(i1, f"ERROR INJECTION '{vshard_block}': UNBLOCKING")
    i1.call("pico._inject_error", vshard_block, False)
    lc_vshard_unblock.wait_matched()

    t.join()
    if isinstance(dml, Exception):
        raise dml
    assert dml and dml["row_count"] == 1


def test_sql_dispatch_uses_catalog_master_during_vshard_switchover(cluster: Cluster):
    """
    SQL dispatch takes the master from the catalog, so it does not wait for
    the local vshard router to learn about a new master:

    1. Block vshard reconfiguration on the old master.
    2. Switch the master of its replicaset in the catalog.
    3. Send DML through the old master while its vshard config is stale.
    4. Check that the DML is executed on the new master.
    """

    old_master = cluster.add_instance(replicaset_name="default_1", init_replication_factor=2)
    new_master = cluster.add_instance(replicaset_name="default_1")
    router = cluster.add_instance(replicaset_name="default_2")

    router.sql("CREATE TABLE t0 (a INT PRIMARY KEY, b INT)")
    router.sql("INSERT INTO t0 VALUES(1, 1)")

    assert old_master.replicaset_master_name() == old_master.name
    v_master = cluster.master_change_counter("default_1")

    vshard_block = "BLOCK_BEFORE_VSHARD_RECONFIGURATION"
    old_master.call("pico._inject_error", vshard_block, True)
    blocked = log_crawler(old_master, f"ERROR INJECTION '{vshard_block}': BLOCKING")

    index, _ = cluster.cas(
        "update",
        "_pico_replicaset",
        key=["default_1"],
        ops=[("=", "target_master_name", new_master.name)],
    )
    cluster.raft_wait_index(index)
    assert new_master.replicaset_master_name() == new_master.name
    assert cluster.master_change_counter("default_1") == v_master + 1
    blocked.wait_matched()

    local_rows_before = new_master.eval("return box.space.t0:count()")
    try:
        # Several rows, so that some of them belong to default_1.
        values = ", ".join(f"({a}, {a})" for a in range(2, 12))
        result = old_master.sql(f"INSERT INTO t0 VALUES {values}", timeout=60)
        assert result["row_count"] == 10
    finally:
        old_master.call("pico._inject_error", vshard_block, False)

    assert new_master.eval("return box.space.t0:count()") > local_rows_before
    assert sorted(router.sql("SELECT a FROM t0")) == [[a] for a in range(1, 12)]


def test_dml_fails_on_demoted_master_during_switchover(cluster: Cluster):
    """
    A DML that reaches the old master after the governor has demoted it, and
    before the catalog names the new master, fails at once with an error that
    asks to retry, instead of waiting for the old master to become writable:

    1. Make the new master fail to synchronize, so that the switchover stops
       right after the old master is demoted.
    2. Switch the master in the catalog and wait for the old master to become
       read-only.
    3. Check that a DML that the router sends to the old master fails.
    """

    old_master = cluster.add_instance(replicaset_name="default_1", init_replication_factor=2)
    new_master = cluster.add_instance(replicaset_name="default_1")
    # default_2 lacks a second instance, so it gets no buckets: every row
    # belongs to default_1.
    router = cluster.add_instance(replicaset_name="default_2")
    router.sql("CREATE TABLE t0 (a INT PRIMARY KEY, b INT)")

    sync_error = "TIMEOUT_WHEN_SYNCHING_BEFORE_PROMOTION_TO_MASTER"
    new_master.call("pico._inject_error", sync_error, True)
    index, _ = cluster.cas(
        "update",
        "_pico_replicaset",
        key=["default_1"],
        ops=[("=", "target_master_name", new_master.name)],
    )
    cluster.raft_wait_index(index)

    def demoted():
        assert old_master.eval("return box.info.ro") is True

    Retriable().call(demoted)
    current_master = "return box.space._pico_replicaset:get('default_1').current_master_name"
    assert router.eval(current_master) == old_master.name

    with pytest.raises(TarantoolError, match=r"DML was sent to the replica during master switchover"):
        router.sql("INSERT INTO t0 VALUES (1, 1)", timeout=60)

    new_master.call("pico._inject_error", sync_error, False)

    def switched():
        assert router.eval(current_master) == new_master.name

    # The router sends the DML to the master of its own catalog.
    Retriable().call(switched)
    assert router.sql("INSERT INTO t0 VALUES (1, 1)")["row_count"] == 1


def test_wait_vshard_router(cluster: Cluster):
    i1 = cluster.add_instance(replicaset_name="default_1")
    i2 = cluster.add_instance(replicaset_name="default_2")

    cluster.wait_until_buckets_balanced()

    i2.sql("CREATE TABLE t0 (a INT PRIMARY KEY, b INT, c INT) DISTRIBUTED BY (b)")

    dml = i2.sql("INSERT INTO t0 VALUES(2, 1, 2) ON CONFLICT DO REPLACE")
    assert dml["row_count"] == 1

    # i2 is the router, i1 is the storage
    assert i2.eval("return #box.space.t0:select()") == 0

    i1.restart()

    i2.sql(
        """
        DO $$ BEGIN
            UPDATE t0 SET c = 3 WHERE b = 1;
        END $$;
        """
    )
    assert i2.sql("SELECT c FROM t0 WHERE b = 1") == [[3]]
