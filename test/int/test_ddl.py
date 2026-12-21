import os
import re
import signal
from contextlib import suppress

import pytest
import yaml
from conftest import (
    PICO_SERVICE_ID,
    Cluster,
    Retriable,
    Instance,
    TarantoolError,
    log_crawler,
    ReplicationBroken,
)

# The governor logs this when a step's RPC fails and the step is retried behind
# an exponential backoff.
BACKOFF_LOG_LINE = "sleeping due to backoff"


def test_slow_ddl_apply_does_not_backoff(cluster: Cluster):
    # Two single-instance replicasets, so both instances are replicaset masters
    # and the DDL apply RPC is sent to each.
    i1, i2 = cluster.deploy(instance_count=2, init_replication_factor=1)

    def block_apply_on_i2_for(seconds: int):
        # Set the block synchronously first, so there is no race with the RPC,
        # then release it from a background fiber.
        i2.call("pico._inject_error", "BLOCK_APPLY_SCHEMA_CHANGE_TRANSACTION", True)
        i2.eval(
            """
            local fiber = require('fiber')
            local delay = ...
            fiber.create(function()
                fiber.sleep(delay)
                pico._inject_error("BLOCK_APPLY_SCHEMA_CHANGE_TRANSACTION", false)
            end)
            """,
            seconds,
        )

    # Positive case: with the ddl timeout below the block duration the apply RPC
    # times out and the step backs off, so the message must appear. A timed out
    # apply is retried rather than aborted, so the DDL still completes once the
    # block is released. Without this half the negative case below would keep
    # passing if the message was reworded or stopped being reachable at all.
    i1.sql("ALTER SYSTEM SET governor_ddl_rpc_timeout = 1", sudo=True)
    lc = log_crawler(i1, BACKOFF_LOG_LINE)
    block_apply_on_i2_for(5)
    assert i1.sql("CREATE TABLE t1 (id INT PRIMARY KEY)", timeout=60)["row_count"] == 1
    lc.wait_matched()

    # Negative case: same block, ddl timeout back at its 30s default. The apply
    # outlives the 7s common timeout but fits within the ddl timeout, so the
    # step never backs off.
    i1.sql("ALTER SYSTEM RESET governor_ddl_rpc_timeout", sudo=True)
    lc = log_crawler(i1, BACKOFF_LOG_LINE)
    block_apply_on_i2_for(10)
    assert i1.sql("CREATE TABLE t2 (id INT PRIMARY KEY)", timeout=60)["row_count"] == 1
    assert not lc.matched  # FIXME: don't rely on log matching, expose a metric instead


def test_ddl_rpc_timeout_does_not_delay_offline_detection(cluster: Cluster):
    # A large ddl timeout must NOT slow failure detection. Detection is driven by
    # the raft send deadline (governor_common_rpc_timeout), which we leave at its
    # default; only governor_ddl_rpc_timeout is raised.
    #
    # Three instances so freezing one keeps raft quorum and the surviving leader
    # can still mark the frozen instance Offline.
    i1, i2, i3 = cluster.deploy(instance_count=3)

    i1.sql("ALTER SYSTEM SET governor_ddl_rpc_timeout = 300", sudo=True)
    i1.sql("ALTER SYSTEM SET governor_auto_offline_timeout = 1", sudo=True)

    # Freeze i3 so it stops answering, without closing its TCP connection.
    assert i3.process
    os.killpg(i3.process.pid, signal.SIGSTOP)
    try:
        # With the split this happens within a few seconds. With a single knob at
        # 300 the raft send deadline would be 300s and this would exceed the test
        # budget.
        cluster.wait_has_states(i3, "Offline", "Offline")
    finally:
        os.killpg(i3.process.pid, signal.SIGCONT)


def test_ddl_abort(cluster: Cluster):
    i1, i2, i3 = cluster.deploy(instance_count=3, init_replication_factor=1)

    error_injection = "BLOCK_GOVERNOR_BEFORE_DDL_ABORT"
    injection_log = f"ERROR INJECTION '{error_injection}'"
    lc = log_crawler(i3, injection_log)

    # Enable error injection
    i3.env[f"PICODATA_ERROR_INJECTION_{error_injection}"] = "1"
    i3.wait_online()

    # Create a conflict to force ddl abort.
    space_name = "space_name_conflict"
    i3.eval("box.schema.space.create(...)", space_name)

    # Terminate i3 so that other instances actually partially apply the ddl.
    i3.terminate()

    # Initiate ddl create space.
    space_id = 887
    index_abort = i1.propose_create_space(
        dict(
            id=space_id,
            name=space_name,
            format=[
                dict(name="id", type="unsigned", is_nullable=False),
            ],
            primary_key=[dict(field="id")],
            distribution=dict(
                kind="sharded_implicitly",
                sharding_key=["id"],
                sharding_fn="murmur3",
                tier="default",
            ),
            engine="memtx",
            owner=0,
        ),
        wait_index=False,
    )

    index_prepare = index_abort - 1
    i1.raft_wait_index(index_prepare)
    i2.raft_wait_index(index_prepare)

    def get_index_names(i, space_id):
        return i.eval(
            """
            local space_id = ...
            local res = box.space._pico_index:select({space_id})
            for i, t in ipairs(res) do
                res[i] = t.name
            end
            return res
        """,
            space_id,
        )

    assert i1.call("box.space._space:get", space_id) is not None
    assert get_index_names(i1, space_id) == [f"{space_id}_pkey"]
    assert i2.call("box.space._space:get", space_id) is not None
    assert get_index_names(i2, space_id) == [f"{space_id}_pkey"]

    # Wake the instance so that governor finds out there's a conflict
    # and aborts the ddl op.
    i3.start()
    i3.wait_online()
    lc.wait_matched()

    i3.call("pico._inject_error", error_injection, False)

    i1.raft_wait_index(index_abort)
    i2.raft_wait_index(index_abort)
    i3.raft_wait_index(index_abort)

    def check_space_removed(instance):
        assert instance.call("box.space._space:get", space_id) is None
        assert get_index_names(instance, space_id) == []

    Retriable().call(check_space_removed, i1)
    Retriable().call(check_space_removed, i2)
    Retriable().call(check_space_removed, i3)


################################################################################
def test_ddl_create_table_bulky(cluster: Cluster):
    i1, i2, i3, i4 = cluster.deploy(instance_count=4, init_replication_factor=2)

    # At cluster boot schema version is 3
    assert i1.call("box.space._pico_property:get", "global_schema_version")[1] == 3
    assert i2.call("box.space._pico_property:get", "global_schema_version")[1] == 3
    assert i3.call("box.space._pico_property:get", "global_schema_version")[1] == 3
    assert i4.call("box.space._pico_property:get", "global_schema_version")[1] == 3

    # And next schema version will be 4
    assert i1.next_schema_version() == 4
    assert i2.next_schema_version() == 4
    assert i3.next_schema_version() == 4
    assert i4.next_schema_version() == 4

    bucket_id = i1.eval("return box.space._bucket.id")
    assert bucket_id == i2.eval("return box.space._bucket.id")
    assert bucket_id == i3.eval("return box.space._bucket.id")
    assert bucket_id == i4.eval("return box.space._bucket.id")

    ############################################################################
    # Propose a space creation which will fail

    space_id = 713
    abort_index = i1.propose_create_space(
        dict(
            id=space_id,
            name="stuff",
            format=[dict(name="id", type="unsigned", is_nullable=False)],
            primary_key=[dict(field="(this will cause an error)")],
            distribution=dict(kind="global"),
            engine="memtx",
            owner=0,
        ),
    )

    i1.raft_wait_index(abort_index)
    i2.raft_wait_index(abort_index)
    i3.raft_wait_index(abort_index)
    i4.raft_wait_index(abort_index)

    # No space was created
    assert i1.call("box.space._pico_table:get", space_id) is None
    assert i2.call("box.space._pico_table:get", space_id) is None
    assert i3.call("box.space._pico_table:get", space_id) is None
    assert i4.call("box.space._pico_table:get", space_id) is None
    assert i1.call("box.space._space:get", space_id) is None
    assert i2.call("box.space._space:get", space_id) is None
    assert i3.call("box.space._space:get", space_id) is None
    assert i4.call("box.space._space:get", space_id) is None

    # Schema version hasn't changed
    assert i1.call("box.space._pico_property:get", "global_schema_version")[1] == 3
    assert i2.call("box.space._pico_property:get", "global_schema_version")[1] == 3
    assert i3.call("box.space._pico_property:get", "global_schema_version")[1] == 3
    assert i4.call("box.space._pico_property:get", "global_schema_version")[1] == 3

    # But next schema version did change
    assert i1.next_schema_version() == 5
    assert i2.next_schema_version() == 5
    assert i3.next_schema_version() == 5
    assert i4.next_schema_version() == 5

    ############################################################################
    # Propose a space creation which will succeed

    cluster.create_table(
        dict(
            name="stuff",
            format=[dict(name="id", type="unsigned", is_nullable=False)],
            primary_key=["id"],
            distribution="global",
        ),
    )

    space_id = i1.eval("return box.space.stuff.id")

    # This time schema version did change
    assert i1.call("box.space._pico_property:get", "global_schema_version")[1] == 5
    assert i2.call("box.space._pico_property:get", "global_schema_version")[1] == 5
    assert i3.call("box.space._pico_property:get", "global_schema_version")[1] == 5
    assert i4.call("box.space._pico_property:get", "global_schema_version")[1] == 5

    # And so did next schema version obviously
    assert i1.next_schema_version() == 6
    assert i2.next_schema_version() == 6
    assert i3.next_schema_version() == 6
    assert i4.next_schema_version() == 6

    # Space was created and is operable
    initiator_id = PICO_SERVICE_ID
    pico_space_def = [
        space_id,
        "stuff",
        {"Global": None},
        [{"field_type": "unsigned", "is_nullable": False, "name": "id"}],
        5,
        True,
        "memtx",
        initiator_id,
        "",
        [],
    ]
    assert i1.call("box.space._pico_table:get", space_id) == pico_space_def
    assert i2.call("box.space._pico_table:get", space_id) == pico_space_def
    assert i3.call("box.space._pico_table:get", space_id) == pico_space_def
    assert i4.call("box.space._pico_table:get", space_id) == pico_space_def

    tt_space_def = [
        space_id,
        initiator_id,
        "stuff",
        "memtx",
        0,
        dict(group_id=1),
        [dict(name="id", type="unsigned", is_nullable=False)],
    ]
    assert i1.call("box.space._space:get", space_id) == tt_space_def
    assert i2.call("box.space._space:get", space_id) == tt_space_def
    assert i3.call("box.space._space:get", space_id) == tt_space_def
    assert i4.call("box.space._space:get", space_id) == tt_space_def

    # Primary index was also created
    # TODO: maybe we want to replace these `None`s with the default values when
    # inserting the index definition into _pico_index?
    pico_pk_def = [
        space_id,
        0,
        f"{space_id}_pkey",
        "tree",
        [dict(unique=True)],
        [["id", "unsigned", None, False, None]],
        True,
        5,
    ]
    assert i1.call("box.space._pico_index:get", [space_id, 0]) == pico_pk_def
    assert i2.call("box.space._pico_index:get", [space_id, 0]) == pico_pk_def
    assert i3.call("box.space._pico_index:get", [space_id, 0]) == pico_pk_def
    assert i4.call("box.space._pico_index:get", [space_id, 0]) == pico_pk_def

    tt_pk_def = [
        space_id,
        0,
        f"{space_id}_pkey",
        "tree",
        dict(unique=True),
        [{"field": 0, "type": "unsigned", "is_nullable": False}],
    ]
    assert i1.call("box.space._index:get", [space_id, 0]) == tt_pk_def
    assert i2.call("box.space._index:get", [space_id, 0]) == tt_pk_def
    assert i3.call("box.space._index:get", [space_id, 0]) == tt_pk_def
    assert i4.call("box.space._index:get", [space_id, 0]) == tt_pk_def

    ############################################################################
    # A new replicaset boots up after the fact successfully

    i5 = cluster.add_instance(wait_online=True, replicaset_name="r3")

    assert i5.call("box.space._pico_property:get", "global_schema_version")[1] == 5
    assert i5.next_schema_version() == 6
    assert i5.call("box.space._pico_table:get", space_id) == pico_space_def
    assert i5.call("box.space._pico_index:get", [space_id, 0]) == pico_pk_def
    assert i5.call("box.space._space:get", space_id) == tt_space_def
    assert i5.call("box.space._index:get", [space_id, 0]) == tt_pk_def

    i6 = cluster.add_instance(wait_online=True, replicaset_name="r3")

    # It's schema was updated automatically as well
    assert i6.call("box.space._pico_property:get", "global_schema_version")[1] == 5
    assert i6.next_schema_version() == 6
    assert i6.call("box.space._pico_table:get", space_id) == pico_space_def
    assert i6.call("box.space._pico_index:get", [space_id, 0]) == pico_pk_def
    assert i6.call("box.space._space:get", space_id) == tt_space_def
    assert i6.call("box.space._index:get", [space_id, 0]) == tt_pk_def

    assert bucket_id == i5.eval("return box.space._bucket.id")
    assert bucket_id == i6.eval("return box.space._bucket.id")

    # TODO: test replica becoming master in the process of catching up


################################################################################
def test_ddl_create_sharded_space(cluster: Cluster):
    i1, i2 = cluster.deploy(instance_count=2, init_replication_factor=2)

    # Propose a space creation which will succeed
    schema_version = i1.next_schema_version()
    cluster.create_table(
        dict(
            name="stuff",
            format=[
                dict(name="id", type="unsigned", is_nullable=False),
                dict(name="foo", type="integer", is_nullable=False),
                dict(name="bar", type="string", is_nullable=False),
            ],
            primary_key=["id"],
            distribution="sharded",
            sharding_key=["foo", "bar"],
        ),
    )
    space_id = i1.eval("return box.space.stuff.id")

    ############################################################################
    # Space was created and is operable
    initiator_id = PICO_SERVICE_ID
    pico_space_def = [
        space_id,
        "stuff",
        {"ShardedImplicitly": [["foo", "bar"], "murmur3", "default"]},
        [
            {"field_type": "unsigned", "is_nullable": False, "name": "id"},
            # Automatically generated by picodata
            {"field_type": "unsigned", "is_nullable": False, "name": "bucket_id"},
            {"field_type": "integer", "is_nullable": False, "name": "foo"},
            {"field_type": "string", "is_nullable": False, "name": "bar"},
        ],
        schema_version,
        True,
        "memtx",
        initiator_id,
        "",
        [],
    ]
    assert i1.call("box.space._pico_table:get", space_id) == pico_space_def
    assert i2.call("box.space._pico_table:get", space_id) == pico_space_def

    tt_space_def = [
        space_id,
        initiator_id,
        "stuff",
        "memtx",
        0,
        dict(),
        [
            dict(name="id", type="unsigned", is_nullable=False),
            dict(name="bucket_id", type="unsigned", is_nullable=False),
            dict(name="foo", type="integer", is_nullable=False),
            dict(name="bar", type="string", is_nullable=False),
        ],
    ]
    assert i1.call("box.space._space:get", space_id) == tt_space_def
    assert i2.call("box.space._space:get", space_id) == tt_space_def

    ############################################################################
    # Primary index was also created
    pico_pk_def = [
        space_id,
        0,
        f"{space_id}_pkey",
        "tree",
        [dict(unique=True)],
        [["id", "unsigned", None, False, None]],
        True,
        schema_version,
    ]
    assert i1.call("box.space._pico_index:get", [space_id, 0]) == pico_pk_def
    assert i2.call("box.space._pico_index:get", [space_id, 0]) == pico_pk_def

    tt_pk_def = [
        space_id,
        0,
        f"{space_id}_pkey",
        "tree",
        dict(unique=True),
        [{"field": 0, "type": "unsigned", "is_nullable": False}],
    ]
    assert i1.call("box.space._index:get", [space_id, 0]) == tt_pk_def
    assert i2.call("box.space._index:get", [space_id, 0]) == tt_pk_def

    ############################################################################
    # This time bucket id was also created
    tt_bucket_id_def = [
        space_id,
        1,
        "bucket_id",
        "tree",
        dict(unique=False),
        [{"field": 1, "type": "unsigned", "is_nullable": False}],
    ]
    assert i1.call("box.space._index:get", [space_id, 1]) == tt_bucket_id_def
    assert i2.call("box.space._index:get", [space_id, 1]) == tt_bucket_id_def


################################################################################
@pytest.mark.flaky(reruns=3)
def test_ddl_create_table_unfinished_from_snapshot(cluster: Cluster):
    """
    flaky: https://git.picodata.io/core/picodata/-/issues/871
    """
    i1, i2, i3 = cluster.deploy(instance_count=3)

    # Put i3 to sleep, so that schema change get's blocked.
    i3.terminate()

    # Start schema change.
    space_id = 732
    index = i1.propose_create_space(
        dict(
            id=space_id,
            name="some space name",
            format=[dict(name="id", type="unsigned", is_nullable=False)],
            primary_key=[dict(field="id")],
            distribution=dict(
                kind="sharded_implicitly",
                sharding_key=["id"],
                sharding_fn="murmur3",
                tier="default",
            ),
            engine="memtx",
            owner=0,
        ),
        wait_index=False,
    )

    # Schema change is blocked.
    with pytest.raises(TarantoolError, match="timeout"):
        i1.call(".proc_wait_index", index, 10)

    # Space is created but is not operable.
    assert i1.call("box.space._space:get", space_id) is not None
    assert not i1.eval("return box.space._pico_table:get(...).operable", space_id)
    assert i2.call("box.space._space:get", space_id) is not None
    assert not i2.eval("return box.space._pico_table:get(...).operable", space_id)

    # Compact raft log to trigger snapshot with an unfinished schema change.
    i1.raft_compact_log()
    i2.raft_compact_log()

    # Add a new replicaset who will boot from snapshot.
    i4 = cluster.add_instance(wait_online=True)

    # TODO: test readonly replica doing the same

    # It has received an unfinished schema change.
    assert not i4.eval("return box.space._pico_table:get(...).operable", space_id)

    # Wake the instance, who was blocking the schema change.
    i3.start()
    i3.wait_online()

    def check(instance):
        assert instance.call("box.space._space:get", space_id) is not None
        assert instance.eval("return box.space._pico_table:get(...).operable", space_id)

    # The schema change finalized.
    for i in cluster.instances:
        Retriable().call(check, i)


################################################################################
def test_ddl_create_table_abort(cluster: Cluster):
    i1, i2, i3 = cluster.deploy(instance_count=3, init_replication_factor=1)

    # Create a conflict to force ddl abort.
    space_name = "space_name_conflict"
    i3.eval("box.schema.space.create(...)", space_name)

    # Terminate i3 so that other instances actually partially apply the ddl.
    i3.terminate()

    # Initiate ddl create space.
    space_id = 887
    index_fin = i1.propose_create_space(
        dict(
            id=space_id,
            name=space_name,
            format=[
                dict(name="id", type="unsigned", is_nullable=False),
            ],
            primary_key=[dict(field="id")],
            distribution=dict(
                kind="sharded_implicitly",
                sharding_key=["id"],
                sharding_fn="murmur3",
                tier="default",
            ),
            engine="memtx",
            owner=0,
        ),
        wait_index=False,
    )

    index_prepare = index_fin - 1
    i1.raft_wait_index(index_prepare)
    i2.raft_wait_index(index_prepare)

    def get_index_names(i, space_id):
        return i.eval(
            """
            local space_id = ...
            local res = box.space._pico_index:select({space_id})
            for i, t in ipairs(res) do
                res[i] = t.name
            end
            return res
        """,
            space_id,
        )

    assert i1.call("box.space._space:get", space_id) is not None
    assert get_index_names(i1, space_id) == [f"{space_id}_pkey"]
    assert i2.call("box.space._space:get", space_id) is not None
    assert get_index_names(i2, space_id) == [f"{space_id}_pkey"]

    # Wake the instance so that governor finds out there's a conflict
    # and aborts the ddl op.
    i3.start()
    i3.wait_online()

    def check_table_is_gone(peer):
        assert peer.call("box.space._space:get", space_id) is None

    # Everything was cleaned up.
    Retriable().call(check_table_is_gone, i1)
    Retriable().call(check_table_is_gone, i2)
    Retriable().call(check_table_is_gone, i3)

    assert get_index_names(i1, space_id) == []
    assert get_index_names(i2, space_id) == []
    assert get_index_names(i3, space_id) == []


################################################################################
def test_ddl_create_table_partial_failure(cluster: Cluster):
    # i2 & i3 are for quorum
    i1, i2, i3, i4, i5 = cluster.deploy(instance_count=5)

    # Create a conflict to block clusterwide space creation.
    space_name = "space_name_conflict"
    i4.eval("box.schema.space.create(...)", space_name)
    i5.eval("box.schema.space.create(...)", space_name)

    # Propose a space creation which will fail
    space_id = 876
    space_def = dict(
        id=space_id,
        name=space_name,
        format=[dict(name="id", type="unsigned", is_nullable=False)],
        primary_key=[dict(field="id")],
        distribution=dict(kind="global"),
        engine="memtx",
        owner=0,  # guest
    )
    index = i1.propose_create_space(space_def)

    i2.raft_wait_index(index)
    i3.raft_wait_index(index)
    i4.raft_wait_index(index)
    i5.raft_wait_index(index)

    # No space was created
    assert i1.call("box.space._space:get", space_id) is None
    assert i2.call("box.space._space:get", space_id) is None
    assert i3.call("box.space._space:get", space_id) is None
    assert i4.call("box.space._space:get", space_id) is None
    assert i5.call("box.space._space:get", space_id) is None

    # Put one of the conflicting instances to sleep, to showcase it doesn't fix
    # the conflict
    i5.terminate()

    # Fix the conflict on the other instance.
    i4.eval("box.space[...]:drop()", space_name)

    # Propose again. The DDL cannot complete because i5 (a required replicaset
    # master) is down — the governor needs all masters present to finalize
    # schema changes.
    #
    # propose_create_space returns index of the finalizing entry (commit/abort),
    # which is prepare_index + 1.
    finalize_index = i1.propose_create_space(space_def, wait_index=False)
    prepare_index = finalize_index - 1

    # Wait for the DDL prepare to be applied.
    i1.raft_wait_index(prepare_index)

    # Block the governor from finalizing the DDL so we can verify the pending
    # state without racing against governor's abort/commit.
    i1.call("pico._inject_error", "BLOCK_GOVERNOR_BEFORE_DDL_COMMIT", True)
    i1.call("pico._inject_error", "BLOCK_GOVERNOR_BEFORE_DDL_ABORT", True)

    # The DDL is still pending — the last raft log entry is ddl_prepare.
    entry, *_ = i1.call("box.space._raft_log:select", None, dict(iterator="lt", limit=1))
    assert entry[4][0] == "ddl_prepare"

    # Unblock the governor and expel the conflicting instance to fix the conflict.
    i1.call("pico._inject_error", "BLOCK_GOVERNOR_BEFORE_DDL_COMMIT", False)
    i1.call("pico._inject_error", "BLOCK_GOVERNOR_BEFORE_DDL_ABORT", False)
    # TODO(https://git.picodata.io/core/picodata/-/issues/1100) picodata nuke
    i1.call("pico.expel", i5.name, dict(force=True))

    # Wait for the DDL to complete on all live instances.
    def check_space_exists():
        assert i1.call("box.space._space:get", space_id) is not None
        assert i2.call("box.space._space:get", space_id) is not None
        assert i3.call("box.space._space:get", space_id) is not None
        assert i4.call("box.space._space:get", space_id) is not None

    Retriable().call(check_space_exists)


################################################################################
def test_successful_wakeup_after_ddl(cluster: Cluster):
    # Manual replicaset distribution.
    i1 = cluster.add_instance(replicaset_name="r1", wait_online=True)
    i2 = cluster.add_instance(replicaset_name="r2", wait_online=True)
    i3 = cluster.add_instance(replicaset_name="r2", wait_online=True)

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    initial_term = i3.raft_term()

    # This is a replica which will be catching up
    i3.terminate()
    # Replicaset master cannot wakeup after a ddl, because all masters must be
    # present for the ddl to be committed.

    # Propose a space creation which will succeed
    i1.sql(
        """
        CREATE TABLE ids (id UNSIGNED NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED GLOBALLY
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    i2.raft_wait_index(i1.raft_get_index())
    space_id = i1.eval("return box.space.ids.id")

    # Space created
    assert i1.call("box.space._space:get", space_id) is not None
    assert i2.call("box.space._space:get", space_id) is not None

    # Wake up the catching-up instance.
    i3.start()
    i3.wait_online()

    # There were no attempts to block operations by waiting for the raft index
    assert i3.raft_term() == initial_term

    # It caught up!
    assert i3.call("box.space._space:get", space_id) is not None


################################################################################
def test_ddl_create_table_from_snapshot_at_boot(cluster: Cluster):
    # Second instance is only for quorum
    i1, i2 = cluster.deploy(instance_count=2, init_replication_factor=2)

    i1.assert_raft_status("Leader")

    # TODO: check other ddl operations
    # Propose a space creation which will succeed
    cluster.create_table(
        dict(
            name="stuff",
            format=[dict(name="id", type="unsigned", is_nullable=False)],
            primary_key=["id"],
            distribution="sharded",
            sharding_key=["id"],
        ),
    )
    space_id = i1.eval("return box.space.stuff.id")

    initiator_id = PICO_SERVICE_ID
    tt_space_def = [
        space_id,
        initiator_id,
        "stuff",
        "memtx",
        0,
        dict(),
        [
            dict(name="id", type="unsigned", is_nullable=False),
            dict(name="bucket_id", type="unsigned", is_nullable=False),
        ],
    ]
    assert i1.call("box.space._space:get", space_id) == tt_space_def
    assert i2.call("box.space._space:get", space_id) == tt_space_def

    tt_pk_def = [
        space_id,
        0,
        f"{space_id}_pkey",
        "tree",
        dict(unique=True),
        [{"field": 0, "type": "unsigned", "is_nullable": False}],
    ]
    assert i1.call("box.space._index:get", [space_id, 0]) == tt_pk_def
    assert i2.call("box.space._index:get", [space_id, 0]) == tt_pk_def

    tt_bucket_id_def = [
        space_id,
        1,
        "bucket_id",
        "tree",
        dict(unique=False),
        [{"field": 1, "type": "unsigned", "is_nullable": False}],
    ]
    assert i1.call("box.space._index:get", [space_id, 1]) == tt_bucket_id_def
    assert i2.call("box.space._index:get", [space_id, 1]) == tt_bucket_id_def

    i1.sql("CREATE INDEX skey ON stuff (id)")
    i1_index = i1.raft_get_index()
    i2.raft_wait_index(i1_index)

    tt_sk_def = [
        space_id,
        2,
        "skey",
        "tree",
        dict(unique=False),
        [{"field": 0, "is_nullable": False, "type": "unsigned"}],
    ]
    assert i1.call("box.space._index:get", [space_id, 2]) == tt_sk_def
    assert i2.call("box.space._index:get", [space_id, 2]) == tt_sk_def

    # Compact the log to trigger snapshot for the newcommer
    i1.raft_compact_log()
    i2.raft_compact_log()

    # A replicaset master boots up from snapshot
    i3 = cluster.add_instance(wait_online=True, replicaset_name="R2")
    assert i3.call("box.space._space:get", space_id) == tt_space_def
    assert i3.call("box.space._index:get", [space_id, 0]) == tt_pk_def
    assert i3.call("box.space._index:get", [space_id, 1]) == tt_bucket_id_def
    assert i3.call("box.space._index:get", [space_id, 2]) == tt_sk_def
    assert i3.call("box.space._schema:get", "local_schema_version")[1] == 5

    # A replicaset follower boots up from snapshot
    i4 = cluster.add_instance(wait_online=True, replicaset_name="R2")
    assert i4.call("box.space._space:get", space_id) == tt_space_def
    assert i4.call("box.space._index:get", [space_id, 0]) == tt_pk_def
    assert i4.call("box.space._index:get", [space_id, 1]) == tt_bucket_id_def
    assert i4.call("box.space._index:get", [space_id, 2]) == tt_sk_def
    assert i4.call("box.space._schema:get", "local_schema_version")[1] == 5


################################################################################
# Flaky, see https://git.picodata.io/core/picodata/-/work_items/3379
@pytest.mark.flaky(reruns=3)
def test_ddl_create_table_from_snapshot_at_catchup(cluster: Cluster):
    # Second instance is only for quorum
    i1 = cluster.add_instance(wait_online=True, replicaset_name="r1")
    i2 = cluster.add_instance(wait_online=True, replicaset_name="R2")
    i3 = cluster.add_instance(wait_online=True, replicaset_name="R2")

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    i1.assert_raft_status("Leader")

    i3.terminate()

    # TODO: check other ddl operations
    # Propose a space creation which will succeed
    i1.sql(
        """
        CREATE TABLE stuff (id UNSIGNED NOT NULL, PRIMARY KEY (id))
        USING memtx
        DISTRIBUTED GLOBALLY
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    i1.sql("CREATE INDEX skey ON stuff (id) WAIT APPLIED LOCALLY")
    i2.raft_wait_index(i1.raft_get_index())
    space_id = i1.eval("return box.space.stuff.id")

    initiator_id = PICO_SERVICE_ID
    tt_space_def = [
        space_id,
        initiator_id,
        "stuff",
        "memtx",
        0,
        dict(group_id=1),
        [dict(name="id", type="unsigned", is_nullable=False)],
    ]
    assert i1.call("box.space._space:get", space_id) == tt_space_def
    assert i2.call("box.space._space:get", space_id) == tt_space_def

    tt_pk_def = [
        space_id,
        0,
        f"{space_id}_pkey",
        "tree",
        dict(unique=True),
        [{"field": 0, "type": "unsigned", "is_nullable": False}],
    ]
    assert i1.call("box.space._index:get", [space_id, 0]) == tt_pk_def
    assert i2.call("box.space._index:get", [space_id, 0]) == tt_pk_def

    tt_sk_def = [
        space_id,
        1,
        "skey",
        "tree",
        dict(unique=False),
        [{"field": 0, "is_nullable": False, "type": "unsigned"}],
    ]
    assert i1.call("box.space._index:get", [space_id, 1]) == tt_sk_def
    assert i2.call("box.space._index:get", [space_id, 1]) == tt_sk_def

    # Compact the log to trigger snapshot applying on the catching up instance
    i1.raft_compact_log()
    i2.raft_compact_log()

    # Wake up the catching up instance
    i3.start()
    i3.wait_online()

    # A replica catches up by snapshot
    assert i3.call("box.space._space:get", space_id) == tt_space_def
    assert i3.call("box.space._index:get", [space_id, 0]) == tt_pk_def
    assert i3.call("box.space._index:get", [space_id, 1]) == tt_sk_def
    assert i3.call("box.space._schema:get", "local_schema_version")[1] == 5


################################################################################
def test_ddl_create_table_at_catchup_with_master_switchover(cluster: Cluster):
    # For quorum.
    i1, i2 = cluster.deploy(instance_count=2, init_replication_factor=1)
    # This is a master, who will be present at ddl.
    i3 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    # This is a replica, who will become master and will catch up.
    i4 = cluster.add_instance(wait_online=True, replicaset_name="r99")

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    i4.terminate()

    # TODO: check other ddl operations
    # Propose a space creation which will succeed
    space_name = "table"
    i1.sql(
        f"""
        CREATE TABLE \"{space_name}\" (id UNSIGNED NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED GLOBALLY
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    cluster.raft_wait_index(i1.raft_get_index())

    assert i1.call("box.space._space.index.name:get", space_name) is not None
    assert i2.call("box.space._space.index.name:get", space_name) is not None
    assert i3.call("box.space._space.index.name:get", space_name) is not None

    # Compact the log to trigger snapshot applying on the catching up instance
    i1.raft_compact_log()
    i2.raft_compact_log()

    # Terminate master to trigger switchover.
    i3.terminate()

    # Wake up the catching up instance, who will also become master.
    i4.start()
    i4.wait_online()

    # A master catches up by snapshot
    assert i4.call("box.space._space.index.name:get", space_name) is not None


################################################################################
def check_ddl_on_replica_at_catchup_with_raft_leader_switchover(cluster: Cluster, via_snapshot: bool):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        voter:
            can_vote: true
            replication_factor: 1
        storage:
            can_vote: false
            replication_factor: 2
"""
    )
    # voter_1 has wait_online=True, because it needs to be the raft leader by
    # virtue of being the first in the cluster
    voter_1 = cluster.add_instance(tier="voter", wait_online=True)
    # voter_2 has wait_online=False so that the rest of the instances boot up in
    # parallel which should be faster
    voter_2 = cluster.add_instance(tier="voter", wait_online=False)
    # This is a master, who will be present at ddl.
    storage_1 = cluster.add_instance(tier="storage", wait_online=False)
    # This is a replica, who will become master and will catch up.
    storage_2 = cluster.add_instance(tier="storage", wait_online=False)

    cluster.wait_online()

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    storage_2.terminate()

    # Propose a space creation which will succeed
    voter_1.sql("CREATE TABLE top_g (id INT PRIMARY KEY) DISTRIBUTED GLOBALLY WAIT APPLIED LOCALLY")

    if via_snapshot:
        # Compact the log to trigger snapshot applying on the catching up instance
        voter_1.raft_compact_log()
        voter_2.raft_compact_log()
        storage_1.raft_compact_log()

    injection = "BROKEN_REPLICATION"
    # Wake up the catching up instance, who will also become master.
    storage_2.env[f"PICODATA_ERROR_INJECTION_{injection}"] = "1"
    lc = log_crawler(storage_2, f"ERROR INJECTION '{injection}'")

    # Start the replica instance and wait for it to block on the DdlCommit raft entry
    storage_2.start()
    lc.wait_matched()

    # Switch the raft leader, to check that storage_2 handled it correctly while
    # being blocked by raft entry application
    current_leader = cluster.wait_leader_elected()
    if current_leader != voter_2:
        current_leader.raft_transfer_leadership(voter_2.raft_id)
    assert cluster.leader() == voter_2

    # Kill the replicaset master to trigger master switchover
    storage_1.terminate()

    counter = voter_2.governor_progress()

    # Finally unblock the raft entry
    storage_2.call("pico._inject_error", injection, False)

    # Note: must notify the governor explicitly so that it updates the
    # replication & sharding configurations
    voter_2.retriable_sql(
        "UPDATE _pico_replicaset SET target_config_version = current_config_version + 1 WHERE tier = 'storage'"
    )
    voter_2.sql(
        "UPDATE _pico_tier SET target_vshard_config_version = current_vshard_config_version + 1 WHERE name = 'storage'"
    )

    # Wait until it catches up the raft state
    cluster.wait_governor_status("idle", old_progress=counter)

    # Make sure the DDL was applied
    assert storage_2.call("box.space._space.index.name:get", "top_g") is not None


@pytest.mark.skip_asan("Raft leader election timing is unreliable under ASan overhead")
def test_ddl_on_replica_at_catchup_via_log_with_raft_leader_switchover(cluster: Cluster):
    check_ddl_on_replica_at_catchup_with_raft_leader_switchover(cluster, via_snapshot=False)


@pytest.mark.skip_asan("Raft leader election timing is unreliable under ASan overhead")
def test_ddl_on_replica_at_catchup_via_snapshot_with_raft_leader_switchover(cluster: Cluster):
    check_ddl_on_replica_at_catchup_with_raft_leader_switchover(cluster, via_snapshot=True)


################################################################################
def test_ddl_drop_table_normal(cluster: Cluster):
    # 2 replicasets with 2 replicas each
    i1, *_ = cluster.deploy(instance_count=4, init_replication_factor=2)

    # Set up.
    space_name = "things"
    cluster.create_table(
        dict(
            name=space_name,
            format=[dict(name="id", type="unsigned", is_nullable=False)],
            primary_key=["id"],
            distribution="global",
        ),
    )

    for i in cluster.instances:
        assert i.call("box.space._space.index.name:get", space_name) is not None

    # Actual behaviour we're testing
    cluster.drop_table(space_name)

    for i in cluster.instances:
        assert i.call("box.space._space.index.name:get", space_name) is None

    # Now we can create another space with the same name.
    cluster.create_table(
        dict(
            name=space_name,
            format=[
                dict(name="id", type="unsigned", is_nullable=False),
                dict(name="value", type="double", is_nullable=False),
            ],
            primary_key=["id"],
            distribution="global",
        ),
    )

    for i in cluster.instances:
        assert i.call("box.space._space.index.name:get", space_name) is not None


################################################################################
def check_no_pending_schema_change(i: Instance):
    rows = i.sql("select count(*) from _pico_property where key = 'pending_schema_change'")
    assert rows == [[0]]


def test_ddl_drop_table_partial_failure(cluster: Cluster):
    # First 3 are fore quorum.
    i1, i2, i3 = cluster.deploy(instance_count=3, init_replication_factor=1)
    # Test subjects.
    i4 = cluster.add_instance(wait_online=True, replicaset_name="R99")
    i5 = cluster.add_instance(wait_online=True, replicaset_name="R99")

    # Calling wait_until_buckets_balanced explicitly after adding instances
    cluster.wait_until_buckets_balanced()

    # Set up.
    table_name = "trinkets"
    cluster.create_table(
        dict(
            name=table_name,
            format=[dict(name="id", type="unsigned", is_nullable=False)],
            primary_key=["id"],
            distribution="global",
        ),
    )
    index, _ = i1.cas("insert", table_name, [9])
    for i in cluster.instances:
        i.raft_wait_index(index)

    # Put a replicaset to sleep.
    i4.terminate()
    i5.terminate()

    table_id = i1.sql(
        """
        SELECT "id" FROM "_pico_table" WHERE "name"=?
        """,
        table_name,
        sudo=True,
    )[0][0]

    # Ddl fails because all masters must be present.
    with pytest.raises(TarantoolError, match="timeout"):
        i1.drop_table(table_name)

    # Has not yet been finalized
    pending_schema_change = i1.call("box.space._pico_property:get", "pending_schema_change")
    assert pending_schema_change[1][0] == "drop_table"
    assert pending_schema_change[1][1] == table_id

    # Space is not yet dropped.
    assert i1.call("box.space._space.index.name:get", table_name) is not None
    assert i2.call("box.space._space.index.name:get", table_name) is not None
    assert i3.call("box.space._space.index.name:get", table_name) is not None

    # And no data is lost yet.
    assert i1.call("box.space.trinkets:get", 9) == [9]
    assert i2.call("box.space.trinkets:get", 9) == [9]
    assert i3.call("box.space.trinkets:get", 9) == [9]

    # But the space is marked not operable.
    rows = i1.sql('select "operable" from "_pico_table" where "name" = ?', table_name)
    assert rows == [[False]]
    rows = i2.sql('select "operable" from "_pico_table" where "name" = ?', table_name)
    assert rows == [[False]]
    rows = i3.sql('select "operable" from "_pico_table" where "name" = ?', table_name)
    assert rows == [[False]]

    # TODO: test manual ddl abort

    # Wakeup the sleeping master.
    i4.start()
    i4.wait_online()

    # Wait until the schema change is finalized
    Retriable().call(check_no_pending_schema_change, i1)

    # Now space is dropped.
    assert i1.call("box.space._space.index.name:get", table_name) is None
    assert i2.call("box.space._space.index.name:get", table_name) is None
    assert i3.call("box.space._space.index.name:get", table_name) is None
    assert i4.call("box.space._space.index.name:get", table_name) is None

    # And a replica catches up by raft log successfully.
    i5.start()
    i5.wait_online()
    assert i5.call("box.space._space.index.name:get", table_name) is None


################################################################################
def test_ddl_drop_table_by_raft_log_at_catchup(cluster: Cluster):
    # i1 is for quorum
    i1, *_ = cluster.deploy(instance_count=1, init_replication_factor=1)
    i2 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    # This one will be catching up.
    i3 = cluster.add_instance(wait_online=True, replicaset_name="r99")

    # Calling wait_until_buckets_balanced explicitly after adding instances
    cluster.wait_until_buckets_balanced()

    # Set up.
    i1.sql(
        """
        CREATE TABLE replace_me (id UNSIGNED NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED BY (id)
        OPTION (TIMEOUT = 10)
        """
    )
    i1.sql("CREATE INDEX replace_skey ON replace_me (id)")
    for i in cluster.instances:
        assert i.call("box.space._space.index.name:get", "replace_me") is not None
        space_id = i.eval("return box.space.replace_me.id")
        assert i.call("box.space._index:get", [space_id, 1]) is not None

    i1.sql(
        """
        CREATE TABLE drop_me (id UNSIGNED NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    i1.sql("CREATE INDEX drop_skey ON drop_me (id)")
    for i in cluster.instances:
        assert i.call("box.space._space.index.name:get", "drop_me") is not None
        space_id = i.eval("return box.space.drop_me.id")
        assert i.call("box.space._index:get", [space_id, 1]) is not None

    # i3 will be catching up.
    i3.terminate()

    # Drop the spaces
    for space_name in ["replace_me", "drop_me"]:
        i1.sql(f"DROP TABLE {space_name} WAIT APPLIED LOCALLY OPTION (TIMEOUT = 10)")
        i2.raft_wait_index(i1.raft_get_index())
        assert i1.call("box.space._space.index.name:get", space_name) is None
        assert i2.call("box.space._space.index.name:get", space_name) is None

    #
    # We replace a sharded space with a global one to check indexes were dropped
    # correctly.
    i1.sql(
        """
        CREATE TABLE replace_me (# UNSIGNED NOT NULL, PRIMARY KEY (#))
        DISTRIBUTED GLOBALLY
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    i1.sql("CREATE INDEX replace_skey ON replace_me (#) WAIT APPLIED LOCALLY")
    i2.raft_wait_index(i1.raft_get_index())

    for i in (i1, i2):
        assert i.call("box.space._space.index.name:get", "replace_me") is not None
        space_id = i.eval("return box.space.replace_me.id")
        assert i.call("box.space._index:get", [space_id, 1]) is not None

    # Wake up the catching up instance.
    i3.start()
    i3.wait_online()
    # Wait for the raft index at which "drop_me" is dropped.
    i3.raft_wait_index(i1.raft_get_index())

    # The space was dropped.
    assert i3.call("box.space._space.index.name:get", "drop_me") is None

    # The space was dropped and a new one was created without conflict.
    format = i3.eval("return box.space[...]:format()", "replace_me")
    assert [f["name"] for f in format] == ["#"]
    # The secondary index was created.
    replace_space_id = i3.eval("return box.space.replace_me.id")
    assert i3.call("box.space._index:get", [replace_space_id, 1]) is not None


################################################################################
def test_ddl_drop_table_by_raft_log_at_boot(cluster: Cluster):
    # These guys are for quorum.
    i1, i2 = cluster.deploy(instance_count=2, init_replication_factor=1)

    #
    # Set up.
    #
    cluster.create_table(
        dict(
            name="replace_me",
            format=[dict(name="id", type="unsigned", is_nullable=False)],
            primary_key=["id"],
            distribution="sharded",
            sharding_key=["id"],
        ),
    )
    i1.sql("CREATE INDEX replace_skey ON replace_me (id)")
    i1_index = i1.raft_get_index()
    for i in cluster.instances:
        i.raft_wait_index(i1_index)
        assert i.call("box.space._space.index.name:get", "replace_me") is not None
        space_id = i.eval("return box.space.replace_me.id")
        assert i.call("box.space._index:get", [space_id, 1]) is not None

    cluster.create_table(
        dict(
            name="drop_me",
            format=[dict(name="id", type="unsigned", is_nullable=False)],
            primary_key=["id"],
            distribution="global",
        ),
    )
    i1.sql("CREATE INDEX drop_skey ON drop_me (id)")
    i1_index = i1.raft_get_index()
    for i in cluster.instances:
        i.raft_wait_index(i1_index)
        assert i.call("box.space._space.index.name:get", "drop_me") is not None
        space_id = i.eval("return box.space.drop_me.id")
        assert i.call("box.space._index:get", [space_id, 1]) is not None

    #
    # Drop spaces.
    #
    for space_name in ["replace_me", "drop_me"]:
        cluster.drop_table(space_name)
        assert i1.call("box.space._space.index.name:get", space_name) is None
        assert i2.call("box.space._space.index.name:get", space_name) is None

    #
    # We replace a sharded space with a global one to check indexes were dropped
    # correctly.
    cluster.create_table(
        dict(
            name="replace_me",
            format=[
                dict(name="#", type="unsigned", is_nullable=False),
            ],
            primary_key=["#"],
            distribution="global",
        ),
    )
    i1.sql("CREATE INDEX replace_skey ON replace_me (#)")
    i1_index = i1.raft_get_index()
    for i in cluster.instances:
        i.raft_wait_index(i1_index)
        assert i.call("box.space._space.index.name:get", "replace_me") is not None
        space_id = i.eval("return box.space.replace_me.id")
        assert i.call("box.space._index:get", [space_id, 1]) is not None

    # Let i3 finish receiving buckets before i4 joins. Otherwise the final
    # JOIN stream can include a synchronous _bucket write without its CONFIRM,
    # blocking i4's initial checkpoint.
    # See https://git.picodata.io/core/picodata/-/work_items/3009 for the same race on _cluster.
    i3 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    cluster.wait_until_buckets_balanced()
    i4 = cluster.add_instance(wait_online=True, replicaset_name="r99")

    #
    # Both caught up successfully.
    #
    for i in (i3, i4):
        assert i.call("box.space._space.index.name:get", "drop_me") is None

        format = i.eval("return box.space[...]:format()", "replace_me")
        assert [f["name"] for f in format] == ["#"]
        replace_space_id = i.eval("return box.space.replace_me.id")
        assert i.call("box.space._index:get", [replace_space_id, 1]) is not None


################################################################################
# Flaky, see https://git.picodata.io/core/picodata/-/work_items/3379
@pytest.mark.flaky(reruns=3)
def test_ddl_drop_table_by_snapshot_on_replica(cluster: Cluster):
    # i1 is for quorum
    i1, *_ = cluster.deploy(instance_count=1, init_replication_factor=1)
    i2 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    # This one will be catching up.
    i3 = cluster.add_instance(wait_online=True, replicaset_name="r99")

    # Calling wait_until_buckets_balanced explicitly after adding instances
    cluster.wait_until_buckets_balanced()

    # Set up.
    i1.sql(
        """
        CREATE TABLE replace_me (id UNSIGNED NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED BY (id)
        OPTION (TIMEOUT = 10)
        """
    )
    i1.sql("CREATE INDEX replace_skey ON replace_me (id)")
    for i in cluster.instances:
        replace_space_id = i.eval("return box.space.replace_me.id")
        assert i.call("box.space._space.index.name:get", "replace_me") is not None
        assert i.call("box.space._index:get", [replace_space_id, 1]) is not None

    i1.sql(
        """
        CREATE TABLE drop_me (id UNSIGNED NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED BY (id)
        OPTION (TIMEOUT = 10)
        """
    )
    i1.sql("CREATE INDEX drop_skey ON drop_me (id)")
    for i in cluster.instances:
        drop_space_id = i.eval("return box.space.drop_me.id")
        assert i.call("box.space._space.index.name:get", "drop_me") is not None
        assert i.call("box.space._index:get", [drop_space_id, 1]) is not None

    i1.sql(
        """
        CREATE TABLE drop_me_globally (id UNSIGNED NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED BY (id)
        OPTION (TIMEOUT = 10)
        """
    )
    for i in cluster.instances:
        assert i.call("box.space._space.index.name:get", "drop_me_globally") is not None

    # i3 will be catching up.
    i3.terminate()

    # Try to drop using WAIT APPLIED GLOBALLY
    i1.sql("DROP TABLE drop_me_globally WAIT APPLIED GLOBALLY OPTION (TIMEOUT = 10)")
    # It works, because Offline instances don't block the operation

    for space_name in ["replace_me", "drop_me"]:
        i1.sql(f"DROP TABLE {space_name} WAIT APPLIED LOCALLY OPTION (TIMEOUT = 10)")
        i2.raft_wait_index(i1.raft_get_index())
        for i in (i1, i2):
            assert i.call("box.space._space.index.name:get", space_name) is None

    # We replace a sharded space with a global one to check indexes were dropped
    # correctly.
    i1.sql(
        """
        CREATE TABLE replace_me (# UNSIGNED NOT NULL, PRIMARY KEY (#))
        DISTRIBUTED GLOBALLY
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    i1.sql("CREATE INDEX new_replace_skey ON replace_me (#) WAIT APPLIED LOCALLY")
    i2.raft_wait_index(i1.raft_get_index())

    for i in (i1, i2):
        assert i.call("box.space._space.index.name:get", "replace_me") is not None
        i_replace_space_id = i.eval("return box.space.replace_me.id")
        assert i.call("box.space._index:get", [i_replace_space_id, 1]) is not None

    # Compact raft log to trigger snapshot generation.
    i1.raft_compact_log()
    i2.raft_compact_log()

    # Wake up the catching up instance.
    i3.start()
    i3.wait_online()

    # The space was dropped.
    assert i3.call("box.space._space.index.name:get", "drop_me") is None

    # The space was dropped and a new one was created without conflict.
    format = i3.eval("return box.space[...]:format()", "replace_me")
    assert [f["name"] for f in format] == ["#"]

    # Secondary index created correctly.
    i3_replace_space_id = i3.eval("return box.space.replace_me.id")
    assert i3.call("box.space._index:get", [i3_replace_space_id, 1]) == [
        i3_replace_space_id,
        1,
        "new_replace_skey",
        "tree",
        {"unique": False},
        [{"field": 0, "is_nullable": False, "type": "unsigned"}],
    ]


################################################################################
def test_ddl_drop_table_by_snapshot_on_master(cluster: Cluster):
    # These ones are for quorum.
    i1, i2 = cluster.deploy(instance_count=2, init_replication_factor=1)
    # This is a replicaset master, who will be following along with the ddl.
    i3 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    # This is a replica, who will become master and be catching up.
    i4 = cluster.add_instance(wait_online=True, replicaset_name="r99")

    # Calling wait_until_buckets_balanced explicitly after adding instances
    cluster.wait_until_buckets_balanced()

    # Set up.
    i1.sql(
        """
        CREATE TABLE space_to_drop (id UNSIGNED NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    i1.sql(
        """
        CREATE TABLE space_to_replace (id UNSIGNED NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED BY (id)
        OPTION (TIMEOUT = 10)
        """
    )
    i1.sql("CREATE INDEX drop_skey ON space_to_drop (id)")
    i1.sql("CREATE INDEX replace_skey ON space_to_replace (id)")

    for space_name in ["space_to_drop", "space_to_replace"]:
        for i in cluster.instances:
            assert i.call("box.space._space.index.name:get", space_name) is not None
            space_id = i.eval(f"return box.space.{space_name}.id")
            assert i.call("box.space._index:get", [space_id, 1]) is not None

    # i4 will be catching up.
    i4.terminate()
    #
    # Drop spaces.
    #
    for space_name in ["space_to_drop", "space_to_replace"]:
        i1.sql(f"DROP TABLE {space_name} WAIT APPLIED LOCALLY OPTION (TIMEOUT = 10)")
        i1_index = i1.raft_get_index()
        for i in (i1, i2, i3):
            i.raft_wait_index(i1_index)
            assert i.call("box.space._space.index.name:get", space_name) is None

    # We replace a sharded space with a global one to check indexes were dropped
    # correctly.
    i1.sql(
        """
        CREATE TABLE space_to_replace (id UNSIGNED NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED GLOBALLY
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    i1.sql("CREATE INDEX replace_skey ON space_to_replace (id) WAIT APPLIED LOCALLY")
    i1_index = i1.raft_get_index()

    for i in (i1, i2, i3):
        i.raft_wait_index(i1_index)
        assert i.call("box.space._space.index.name:get", "space_to_replace") is not None
        space_id = i.eval("return box.space.space_to_replace.id")
        assert i.call("box.space._index:get", [space_id, 1]) is not None

    # Compact raft log to trigger snapshot generation.
    i1.raft_compact_log()
    i2.raft_compact_log()

    # Put i3 to sleep to trigger master switchover.
    i3.terminate()

    # Wake up the catching up instance. i4 has become master and.
    i4.start()
    i4.wait_online()

    # The space was dropped.
    assert i4.call("box.space._space.index.name:get", "space_to_drop") is None
    # The space was replaced.
    assert i4.call("box.space._space.index.name:get", "space_to_replace") is not None
    # Secondary index created correctly.
    i4_replace_space_id = i4.eval("return box.space.space_to_replace.id")
    assert i4.call("box.space._index:get", [i4_replace_space_id, 1]) == [
        i4_replace_space_id,
        1,
        "replace_skey",
        "tree",
        {"unique": False},
        [{"field": 0, "is_nullable": False, "type": "unsigned"}],
    ]


################################################################################
def test_local_spaces_dont_conflict_with_pico_create_table(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=1)

    cluster.create_table(
        dict(
            name="a space",
            format=[dict(name="id", type="unsigned", is_nullable=False)],
            primary_key=["id"],
            distribution="global",
        )
    )
    assert i1.eval("return box.space._space.index.name:get(...).id", "a space") == 1025

    i1.call("box.execute", 'create table "another space" ("id" unsigned primary key)')
    assert i1.eval("return box.space._space.index.name:get(...).id", "another space") == 1026

    cluster.create_table(
        dict(
            name="one more space",
            format=[dict(name="id", type="unsigned", is_nullable=False)],
            primary_key=["id"],
            distribution="global",
        )
    )
    assert i1.eval("return box.space._space.index.name:get(...).id", "one more space") == 1027


################################################################################
def test_pico_create_table_doesnt_conflict_with_local_spaces(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=1)

    # Tarantool doesn't care about _schema.max_id anymore and now if we want it
    # to put spaces into our id range, we have to do so explicitly, otherwise
    # space will have id in the picodata reserved range.
    i1.eval("box.schema.create_space(...)", "a space", dict(id=1025))
    assert i1.eval("return box.space._space.index.name:get(...).id", "a space") == 1025

    cluster.create_table(
        dict(
            name="another space",
            format=[dict(name="id", type="unsigned", is_nullable=False)],
            primary_key=["id"],
            distribution="global",
        )
    )
    assert i1.eval("return box.space._space.index.name:get(...).id", "another space") == 1026

    i1.call("box.execute", 'create table "one more space" ("id" unsigned primary key)')
    assert i1.eval("return box.space._space.index.name:get(...).id", "one more space") == 1027


################################################################################
def test_ddl_alter_space_by_snapshot(cluster: Cluster):
    # These ones are for quorum.
    i1 = cluster.add_instance(wait_online=True, replicaset_name="R1")
    i2 = cluster.add_instance(wait_online=True, replicaset_name="R1")
    i3 = cluster.add_instance(wait_online=True, replicaset_name="R1")
    i4 = cluster.add_instance(wait_online=True, replicaset_name="R2")
    i5 = cluster.add_instance(wait_online=True, replicaset_name="R2")

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    #
    # Set up.
    #
    space_name = "space_which_changes_format"
    i1.sql(
        f"""
        CREATE TABLE {space_name} (id UNSIGNED NOT NULL,value UNSIGNED NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )

    for i in cluster.instances:
        assert i.call("box.space._space.index.name:get", space_name) is not None

    for row in ([1, 10], [2, 20], [3, 30]):
        index, _ = cluster.cas("insert", space_name, row)
        cluster.raft_wait_index(index)

    #
    # This one will be catching up by snapshot.
    #
    i5.terminate()

    #
    # Change the space format.
    #
    i1.sql(f"DROP TABLE {space_name} WAIT APPLIED LOCALLY OPTION (TIMEOUT = 10)")
    cluster.raft_wait_index(i1.raft_get_index())
    assert i1.call("box.space._space.index.name:get", space_name) is None
    assert i2.call("box.space._space.index.name:get", space_name) is None
    assert i3.call("box.space._space.index.name:get", space_name) is None
    assert i4.call("box.space._space.index.name:get", space_name) is None

    i1.sql(
        f"""
        CREATE TABLE {space_name} (id UNSIGNED NOT NULL,value STRING NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED GLOBALLY
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    cluster.raft_wait_index(i1.raft_get_index())
    for row in ([1, "one"], [2, "two"], [3, "three"]):  # type: ignore
        index, _ = cluster.cas("insert", space_name, row)
        cluster.raft_wait_index(index)

    # Compact raft log to trigger snapshot generation.
    i1.raft_compact_log()
    i2.raft_compact_log()
    i3.raft_compact_log()
    i4.raft_compact_log()

    # Shut down the replicaset master to trigger switchover.
    i4.terminate()

    # Wake up the catching up instance which becomes the master.
    i5.start()
    i5.wait_online()

    # The space was replaced.
    rows = i5.eval("return box.space[...]:select()", space_name)
    assert rows == [[1, "one"], [2, "two"], [3, "three"]]


def test_ddl_when_box_cfg_read_only(cluster: Cluster):
    cluster.set_config_file(
        yaml="""
cluster:
    default_replication_factor: 2
    name: test
    tier:
        default:
"""
    )

    i1 = cluster.add_instance(tier="default")
    i1.start()
    i1.wait_online()

    i2 = cluster.add_instance(tier="default")
    i2.start()
    i2.wait_online()

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    i2.create_user(with_name="andy", with_password="Testpa55", with_auth="chap-sha1")
    i2.sql('GRANT CREATE TABLE TO "andy"', sudo=True)

    # The replica is read only because it's an election follower, not because
    # of box.cfg.read_only.
    assert i2.eval("return box.info.ro")
    assert i2.eval("return box.info.ro_reason") == "election"

    with i2.connect(timeout=5, user="andy", password="Testpa55") as conn:
        query = conn.sql(
            """
            CREATE TABLE ids
                (id INTEGER NOT NULL,
                 PRIMARY KEY(id))
                 USING MEMTX DISTRIBUTED BY (id);
            """,
        )
        assert query["row_count"] == 1


def test_long_term_transaction_causing_rpc_timeouts(cluster: Cluster):
    """
    This test is designed to reproduces the issue described in
    https://git.picodata.io/picodata/picodata/picodata/-/issues/748
    """
    i1, i2, _ = cluster.deploy(instance_count=3)

    ddl = i1.sql("CREATE TABLE t (id INT PRIMARY KEY, data INT, data2 INT)")
    assert ddl["row_count"] == 1

    current_term = i1.raft_term()

    # Simulate a long-term transaction by blocking the next schema change for 1.5 seconds.
    # The RPC timeout is set to 1 second, so this block will trigger an RPC timeout.
    # After the timeout occurs, another RPC will be re-sent and blocked by the schema change lock.
    # Once the injection is disabled, the initial RPC will create the index, complete
    # the transaction and release the lock, allowing subsequent RPC to begin and send an
    # acknowledgement to the governor.
    i2.eval(
        """
        local fiber = require('fiber')
        function block_next_apply_schema_change_transaction_for_one_and_a_half_secs()
            pico._inject_error("BLOCK_APPLY_SCHEMA_CHANGE_TRANSACTION", true)
            fiber.sleep(1.5)
            pico._inject_error("BLOCK_APPLY_SCHEMA_CHANGE_TRANSACTION", false)
        end
        fiber.create(block_next_apply_schema_change_transaction_for_one_and_a_half_secs)
        """
    )

    ddl = i1.sql("CREATE INDEX tdata ON t (data) OPTION (TIMEOUT = 10)")
    assert ddl["row_count"] == 1
    assert i1.raft_term() == current_term


def test_wait_applied_options(cluster: Cluster):
    i1, i2, _ = cluster.deploy(instance_count=3)

    # Wait applied options shouldn't affect operations in stable networks.
    ddl = i1.sql(
        """
        CREATE TABLE t1 (id INT PRIMARY KEY)
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    ddl = i2.sql(
        """
        CREATE TABLE t2 (id INT PRIMARY KEY)
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    ddl = i1.sql(
        """
        CREATE INDEX t1_index_1 ON t1 (id)
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    ddl = i1.sql(
        """
        CREATE INDEX t1_index_2 ON t1 (id)
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    # Simulate unstable network by injecting an error blocking wait index RPC
    # that is called by the client to get acknowledgements from other
    # replicasets that the DDL operation is committed locally.
    i2.call("pico._inject_error", "BLOCK_PROC_WAIT_INDEX", True)

    # i2 doesn't acknowledge operation commitment, so WAIT APPLIED GLOBALLY
    # option results in an error.
    with pytest.raises(
        TarantoolError,
        match="ddl operation committed, but failed to receive acknowledgements from all instances",
    ):
        i1.sql(
            """
            CREATE TABLE t3 (id INT PRIMARY KEY)
            WAIT APPLIED GLOBALLY
            OPTION (TIMEOUT = 1)
            """
        )

    # Verify that the table was created despite the timeout error.
    ddl = i1.sql(
        """
        CREATE TABLE IF NOT EXISTS t3 (id INT PRIMARY KEY)
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 1)
        """
    )
    assert ddl["row_count"] == 0

    # WAIT APPLIED LOCALLY doesn't require acknowlegments from other
    # replicasets, so operation should be performed with no errors.
    ddl = i1.sql(
        """
        CREATE TABLE t4 (id INT PRIMARY KEY)
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    # i2 doesn't acknowledge operation commitment, so WAIT APPLIED GLOBALLY
    # option results in an error.
    with pytest.raises(
        TarantoolError,
        match="ddl operation committed, but failed to receive acknowledgements from all instances",
    ):
        i1.sql(
            """
            ALTER INDEX t1_index_1 RENAME TO t1_index_3
            OPTION (TIMEOUT = 1)
            """
        )

    ddl = i1.sql(
        """
        ALTER INDEX t1_index_2 RENAME TO t1_index_4
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    # Disable injection.
    i2.call("pico._inject_error", "BLOCK_PROC_WAIT_INDEX", False)

    # WAIT APPLIED with other SQL commands
    ddl = i1.sql(
        """
        CREATE TABLE t (id INT PRIMARY KEY)
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    ddl = i1.sql(
        """
        CREATE INDEX index ON t (id)
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    ddl = i1.sql(
        """
        ALTER INDEX index RENAME to index2
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    ddl = i1.sql(
        """
        DROP INDEX index2
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    ddl = i1.sql(
        """
        CREATE PROCEDURE proc(INT)
        LANGUAGE SQL
        AS $$INSERT INTO t VALUES(?::int)$$
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    ddl = i1.sql(
        """
        DROP PROCEDURE proc
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1


def test_operability_of_global_and_sharded_table(cluster: Cluster):
    i1 = cluster.add_instance(wait_online=False, init_replication_factor=1)

    error_injection = "BLOCK_GOVERNOR_BEFORE_DDL_COMMIT"
    injection_log = f"ERROR INJECTION '{error_injection}'"
    lc = log_crawler(i1, injection_log)

    i1.env[f"PICODATA_ERROR_INJECTION_{error_injection}"] = "1"
    i1.start()
    i1.wait_online()

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    i1.sql("ALTER SYSTEM SET sql_runtime_concurrency_max = 2")

    # GLOBAL TABLE
    table_name = "global_warehouse"
    with pytest.raises(TimeoutError):
        i1.sql(
            f"""
            CREATE TABLE {table_name} (id INTEGER PRIMARY KEY);
            """,
            timeout=10,
        )

    with pytest.raises(TarantoolError) as err:
        i1.sql(
            f"""
               INSERT INTO {table_name} VALUES (1);
            """
        )
    assert err.value.args[:2] == (
        "CasTableNotOperable",
        "TableNotOperable: " + f"table {table_name} cannot be modified now as DDL operation is in progress",
    )
    lc.wait_matched()

    l2 = log_crawler(i1, "UNBLOCKING")
    i1.call("pico._inject_error", error_injection, False)
    l2.wait_matched()

    i1.call("pico._inject_error", error_injection, True)

    # SHARDED TABLE
    table_name = "sharded_warehouse"
    with pytest.raises(TimeoutError):
        i1.sql(
            f"""
            CREATE TABLE {table_name} (id INTEGER PRIMARY KEY) DISTRIBUTED GLOBALLY;
            """,
            timeout=10,
        )

    with pytest.raises(TarantoolError) as err:
        i1.sql(
            f"""
            INSERT INTO {table_name} VALUES (1);
            """
        )
    assert err.value.args[:2] == (
        "CasTableNotOperable",
        "TableNotOperable: " + f"table {table_name} cannot be modified now as DDL operation is in progress",
    )
    lc.wait_matched()


def test_add_replicaset_after_ddl(cluster: Cluster):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        voter:
            replication_factor: 1
            can_vote: true
        storage:
            replication_factor: 2
            can_vote: false
"""
    )

    leader = cluster.add_instance(tier="voter", wait_online=False)
    storage_1_1 = cluster.add_instance(tier="storage", wait_online=False)
    storage_1_2 = cluster.add_instance(tier="storage", wait_online=False)

    cluster.wait_online()

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    assert storage_1_1.replicaset_name == storage_1_2.replicaset_name

    # Create table while there's just one replicaset
    leader.sql(
        """
        CREATE TABLE test (id INT PRIMARY KEY, value TEXT)
        DISTRIBUTED BY (id) IN TIER storage
        WAIT APPLIED GLOBALLY
        """
    )

    # Add a new replicaset, which catches up by raft log
    storage_2_1 = cluster.add_instance(tier="storage", wait_online=True)
    storage_2_2 = cluster.add_instance(tier="storage", wait_online=True)
    assert storage_2_1.replicaset_name != storage_1_1.replicaset_name
    assert storage_2_1.replicaset_name == storage_2_2.replicaset_name

    # Create another table, everything's ok
    leader.sql(
        """
        CREATE TABLE test2 (id INT PRIMARY KEY, value TEXT)
        DISTRIBUTED BY (id) IN TIER storage
        WAIT APPLIED GLOBALLY
        """
    )

    # Trigger log compaction
    leader.sql("ALTER SYSTEM SET raft_wal_count_max TO 1")

    leader.sql("ALTER SYSTEM RESET raft_wal_count_max")

    # Add a new replicaset, which catches up by raft snapshot
    storage_3_1 = cluster.add_instance(tier="storage", wait_online=True)
    storage_3_2 = cluster.add_instance(tier="storage", wait_online=True)
    assert storage_3_1.replicaset_name != storage_1_1.replicaset_name
    assert storage_3_1.replicaset_name == storage_3_2.replicaset_name

    # Create yet another table, everything's ok
    leader.sql(
        """
        CREATE TABLE test3 (id INT PRIMARY KEY, value TEXT)
        DISTRIBUTED BY (id) IN TIER storage
        WAIT APPLIED GLOBALLY
        """
    )

    # All 3 tables exist on all instances
    table_ids = {}
    for i in cluster.instances:
        for table_name in ["test", "test2", "test3"]:
            table_id = i.eval(f"return box.space.{table_name}.id")
            if table_name not in table_ids:
                table_ids[table_name] = table_id
            assert table_ids[table_name] == table_id


def test_sql_truncate_of_system_table_is_denied(instance: Instance):
    # Like writes into system tables, TRUNCATE would bypass the checks which
    # keep picodata's own metadata consistent.
    for table in ["_pico_table", "_pico_index"]:
        with pytest.raises(TarantoolError, match=f"TRUNCATE on table '{table}' is denied for all users"):
            instance.sql(f"TRUNCATE {table}")
    assert instance.eval("return box.space._pico_index:len()") > 0


def test_truncate_stops_rebalancing_before(cluster: Cluster):
    # Initially cluster consists of single replicaset.
    r1 = cluster.deploy(instance_count=1)[0]

    r1.sql("""CREATE TABLE test (id INT PRIMARY KEY)""")

    # Fill table with data.
    for i in range(10):
        r1.sql(f"INSERT INTO test VALUES ({i})")

    # Disable rebalancing on the first replicaset.
    r1.call("vshard.storage.rebalancer_disable")

    # Pause DDL (TRUNCATE) application.
    error_injection = "BLOCK_GOVERNOR_BEFORE_DDL_COMMIT"
    injection_log = f"ERROR INJECTION '{error_injection}'"
    r1.call("pico._inject_error", error_injection, True)

    # Add a new replicaset, rebalancing shouldn't start
    # because being blocked on r1.
    r2 = cluster.add_instance(wait_online=True)

    lc = log_crawler(r1, injection_log)
    with pytest.raises(TimeoutError):
        # Send TRUNCATE request before rebalancing starts.
        # It should be blocked.
        r1.sql("TRUNCATE test", timeout=10)
    lc.wait_matched()

    # Check that all buckets are stored on the r1.
    # Disable rebalancing on the first replicaset.
    r1_active_buckets_count = r1.call("box.execute", """select count(*) from "_bucket" where "status" = 'active'""")[
        "rows"
    ][0][0]
    assert r1_active_buckets_count == 3000

    # Pause buckets receiving during rebalancing on a r2.
    r1.eval("vshard.storage.internal.errinj.ERRINJ_LAST_SEND_DELAY = true")

    # Rebalancer fiber works on a replicaset master with the smallest uuid.
    rebalancer_r = r1 if r1.uuid() < r2.uuid() else r2

    lc = log_crawler(rebalancer_r, "Some buckets are not active, retry rebalancing later")
    # Enable rebalancing and wakeup it forcibly on the r1.
    r1.call("vshard.storage.rebalancer_enable")
    r1.call("vshard.storage.rebalancer_wakeup")
    # Buckets receiving is paused on r2, check it.
    lc.wait_matched()

    # On r1 single bucket should be in a SENDING state.
    # `rebalancer_max_sending` parameter defines the number of rebalancer workers that
    # may work in parallel. By default it equals to 1, so buckets should be sending
    # one by one.
    r1_active_buckets_count = r1.call("box.execute", """select count(*) from "_bucket" where "status" = 'active'""")[
        "rows"
    ][0][0]
    assert r1_active_buckets_count == 2999
    r1_sending_buckets_count = r1.call("box.execute", """select count(*) from "_bucket" where "status" = 'sending'""")[
        "rows"
    ][0][0]
    assert r1_sending_buckets_count == 1

    # Resume DDL (TRUNCATE) execution.
    lc = log_crawler(r1, "UNBLOCKING")
    r1.call("pico._inject_error", error_injection, False)
    lc.wait_matched()

    # Resume buckets receiving on r2.
    lc = log_crawler(rebalancer_r, "The cluster is balanced ok")
    r1.eval("vshard.storage.internal.errinj.ERRINJ_LAST_SEND_DELAY = false")
    # Wait for rebalancing to finish.
    lc.wait_matched()

    # Test that no data is stored in rebalancing routes and that
    # TRUNCATE was executed successfully.
    assert r1.sql("SELECT * from test") == []


def test_truncate_stops_rebalancing_after(cluster: Cluster):
    # Tests almost the same scenario as `test_truncate_stops_rebalancing_before`
    # except that TRUNCATE is called after rebalancing is started. See comments there.

    r1 = cluster.deploy(instance_count=1)[0]

    r1.sql("""CREATE TABLE test (id INT PRIMARY KEY)""")

    for i in range(10):
        r1.sql(f"INSERT INTO test VALUES ({i})")

    r1.call("vshard.storage.rebalancer_disable")

    r2 = cluster.add_instance(wait_online=True)

    r1_active_buckets_count = r1.call("box.execute", """select count(*) from "_bucket" where "status" = 'active'""")[
        "rows"
    ][0][0]
    assert r1_active_buckets_count == 3000

    r1.eval("vshard.storage.internal.errinj.ERRINJ_LAST_SEND_DELAY = true")

    rebalancer_r = r1 if r1.uuid() < r2.uuid() else r2

    lc = log_crawler(rebalancer_r, "Some buckets are not active, retry rebalancing later")
    r1.call("vshard.storage.rebalancer_enable")
    r1.call("vshard.storage.rebalancer_wakeup")
    lc.wait_matched()

    r1_active_buckets_count = r1.call("box.execute", """select count(*) from "_bucket" where "status" = 'active'""")[
        "rows"
    ][0][0]
    assert r1_active_buckets_count == 2999
    r1_sending_buckets_count = r1.call("box.execute", """select count(*) from "_bucket" where "status" = 'sending'""")[
        "rows"
    ][0][0]
    assert r1_sending_buckets_count == 1

    with pytest.raises(TimeoutError):
        # Execute TRUNCATE while rebalancing is in progress.
        # If fails because rebalancer has refed storages.
        r1.sql("TRUNCATE test", timeout=10)

    lc = log_crawler(rebalancer_r, "The cluster is balanced ok")
    r1.eval("vshard.storage.internal.errinj.ERRINJ_LAST_SEND_DELAY = false")
    lc.wait_matched()

    # Execute TRUNCATE after rebalancing is finished.
    ddl = r1.sql("TRUNCATE test")
    assert ddl["row_count"] == 1

    assert r1.sql("SELECT * from test") == []


# TODO: Should be rewritten using error injection in case
#       https://git.picodata.io/core/picodata/-/issues/1286
#       is closed.
def test_truncate_deals_with_aba_problem(cluster: Cluster):
    i1, i2 = cluster.deploy(instance_count=2)

    cluster.wait_until_buckets_balanced()

    ddl = i1.sql("CREATE TABLE t (id INT PRIMARY KEY)")
    assert ddl["row_count"] == 1
    dml = i1.sql("INSERT INTO t values (1), (2), (3)")
    assert dml["row_count"] == 3

    ddl = i1.sql("TRUNCATE t")
    assert ddl["row_count"] == 1
    ddl = i2.sql("DROP TABLE t")
    assert ddl["row_count"] == 1
    # Create new table with the same name and format as previous.
    ddl = i2.sql("CREATE TABLE t (id INT PRIMARY KEY)")
    assert ddl["row_count"] == 1
    dml = i1.sql("INSERT INTO t values (4), (5), (6)")
    assert dml["row_count"] == 3

    # Local TRUNCATE is executed in parallel with other DDL operations.
    # We should test that it doesn't touch newly created table and its data.
    data = i1.sql("SELECT * from t")
    assert [[4], [5], [6]] == sorted(data)

    # Check that on leader operations were executed in the order above.
    i1.assert_raft_status("Leader")
    raft_log_rows = i1.call("box.execute", """ select * from "_raft_log" """)["rows"]
    ops = []
    for row in raft_log_rows:
        context = row[4]
        if not isinstance(context, list) or context[0] != "ddl_prepare":
            continue
        ops.append(context[2])
    assert ops[0][0] == "create_table"
    assert ops[1][0] == "truncate_table"
    assert ops[2][0] == "drop_table"
    assert ops[3][0] == "create_table"


def test_truncate_is_applied_during_replica_wakeup(cluster: Cluster):
    i1 = cluster.add_instance(replicaset_name="r1", wait_online=True)
    _i2 = cluster.add_instance(replicaset_name="r2", wait_online=True)
    i3 = cluster.add_instance(replicaset_name="r2", wait_online=True)

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    ddl = i1.sql("CREATE TABLE t(a int primary key) WAIT APPLIED GLOBALLY")
    assert ddl["row_count"] == 1

    for i in range(20):
        i1.sql(f"INSERT INTO t VALUES ({i})")

    i3_rows = i3.call("box.execute", 'select * from "t"')
    assert len(i3_rows) != 0

    # This is a replica which will be catching up
    i3.terminate()

    i1.sql("TRUNCATE t WAIT APPLIED LOCALLY")

    # i3 wakes up.
    i3.start()
    i3.wait_online()

    # Check that TRUNCATE is applied on i2 and that it doesn't contain data.
    i3_rows = i3.call("box.execute", 'select * from "t"')
    assert len(i3_rows) != 0


def test_truncate_is_applied_during_node_wakeup_for_sharded_table(cluster: Cluster):
    i1, i2, *_ = cluster.deploy(instance_count=5)

    i1.sql("CREATE TABLE t(a int primary key)")

    rows_to_insert_number = 10
    for i in range(rows_to_insert_number):
        i1.sql(f"INSERT INTO t VALUES ({i})")
    dql = i1.sql("SELECT * FROM t")
    assert [[i] for i in range(rows_to_insert_number)] == sorted(dql)

    # Put i2 to sleep.
    i2.terminate()

    with pytest.raises(TimeoutError):
        # TRUNCATE can't be executed because one of
        # the replicasets masters is down.
        i1.sql("TRUNCATE t", timeout=10)

    # Table should not be operable before schema change is completed (before TRUNCATE is applied
    # on all replicasets' masters).
    t_is_opearable = i1.sql("select operable from _pico_table where name = 't'")
    assert not t_is_opearable[0][0]

    # i2 wakes up.
    i2.start()
    i2.wait_online()

    # Wait until the schema change is finalized.
    Retriable().call(check_no_pending_schema_change, i1)

    # Check that data was erased by TRUNCATE.
    data = i1.sql("SELECT * FROM t")
    assert data == []


def test_truncate_is_applied_during_node_wakeup_for_global_table(cluster: Cluster):
    i1, i2, *_ = cluster.deploy(instance_count=5)

    i1.sql("CREATE TABLE gt(a INT PRIMARY KEY) DISTRIBUTED GLOBALLY")

    rows_to_insert_number = 10
    for i in range(rows_to_insert_number):
        i1.sql(f"INSERT INTO gt VALUES ({i})")
    dql = i1.sql("SELECT * FROM gt")
    assert [[i] for i in range(rows_to_insert_number)] == dql

    # Put i2 to sleep.
    i2.terminate()

    # TRUNCATE for global table is applied even though one of the masters is offline.
    i1.sql("TRUNCATE gt WAIT APPLIED LOCALLY")

    # Schema change is completed therefore table is operable
    [[gt_is_opearable]] = i1.sql("SELECT operable FROM _pico_table WHERE name = 'gt'")
    assert gt_is_opearable

    # i2 wakes up.
    i2.start()
    i2.wait_online()

    # Wait until the schema change is finalized.
    Retriable().call(check_no_pending_schema_change, i1)

    # Check that data was erased by TRUNCATE.
    data = i1.sql("SELECT * FROM gt")
    assert data == []

    for instance in cluster.instances:
        rows = instance.call("box.space.gt:select")
        assert rows == []


def test_truncate_is_applied_from_snapshot_for_sharded_table(cluster: Cluster):
    i1, i2, i3 = cluster.deploy(instance_count=3)

    ddl = i1.sql("CREATE TABLE t(a int primary key)")
    assert ddl["row_count"] == 1

    dml = i1.sql("INSERT INTO t VALUES (1), (2), (3), (4), (5), (6), (7)")
    assert dml["row_count"] == 7

    # Check i2 contains data.
    i2_rows = i2.call("box.execute", 'select * from "t"')
    assert len(i2_rows) != 0

    # i2 goes sleeping.
    i2.terminate()

    with pytest.raises(TimeoutError):
        i1.sql("TRUNCATE t", timeout=10)

    # Compact the log to trigger snapshot applying on the catching up instance.
    i1.raft_compact_log()
    i3.raft_compact_log()

    # i2 wakes up.
    i2.start()
    i2.wait_online()

    # # Wait until the schema change is finalized.
    Retriable().call(check_no_pending_schema_change, i1)
    t_is_opearable = i1.sql("select operable from _pico_table where name = 't'")
    assert t_is_opearable[0][0]

    dql = i1.sql("SELECT * FROM t")
    assert dql == []


def test_truncate_global_table(cluster: Cluster):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        raft:
        storage:
            can_vote: false
            replication_factor: 2
        """
    )
    leader = cluster.add_instance(tier="raft", wait_online=False)
    storage_1_1 = cluster.add_instance(tier="storage", wait_online=False)
    storage_1_2 = cluster.add_instance(tier="storage", wait_online=False)
    cluster.wait_online()

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    leader.sql("CREATE TABLE glob (id INT PRIMARY KEY, value TEXT) DISTRIBUTED GLOBALLY")
    leader.sql("INSERT INTO glob VALUES (1, 'foo'), (2, 'bar'), (3, 'kek')")
    latest_index = leader.raft_get_index()

    for i in [leader, storage_1_1, storage_1_2]:
        i.raft_wait_index(latest_index)
        rows = i.call("box.space.glob:select")
        assert rows == [[1, "foo"], [2, "bar"], [3, "kek"]]

    error_message = "ER_READONLY: Can't modify data on a read-only instance"
    lcs = [log_crawler(i, error_message) for i in (storage_1_1, storage_1_2)]

    leader.sql("TRUNCATE TABLE glob")

    latest_index = leader.raft_get_index()
    cluster.raft_wait_index(latest_index)

    for i in [leader, storage_1_1, storage_1_2]:
        rows = i.call("box.space.glob:select")
        assert rows == []

    for lc in lcs:
        assert not lc.matched


def test_truncate_is_applied_from_snapshot_for_global_table(cluster: Cluster):
    i1, i2, i3 = cluster.deploy(instance_count=3)

    ddl = i1.sql("CREATE TABLE gt(a INT PRIMARY KEY) DISTRIBUTED GLOBALLY")
    assert ddl["row_count"] == 1

    dml = i1.sql("INSERT INTO gt VALUES (1)")
    assert dml["row_count"] == 1

    # i2 goes sleeping.
    i2.terminate()

    # TRUNCATE for global table is applied even though one of the masters is offline.
    i1.sql("TRUNCATE gt WAIT APPLIED LOCALLY")

    # Compact the log to trigger snapshot applying on the catching up instance.
    i1.raft_compact_log()
    i3.raft_compact_log()

    # i2 wakes up.
    i2.start()
    i2.wait_online()

    # Wait until the schema change is finalized.
    Retriable().call(check_no_pending_schema_change, i2)
    [[t_is_opearable]] = i1.sql("SELECT operable FROM _pico_table WHERE name = 'gt'")
    assert t_is_opearable

    dql = i1.sql("SELECT * FROM gt")
    assert dql == []

    for i in cluster.instances:
        rows = i.call("box.space.gt:select")
        assert rows == []


def test_truncate_raises_local_schema_version_several_tiers(cluster: Cluster):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        tier_1:
            replication_factor: 2
            can_vote: true
        tier_2:
            replication_factor: 2
            can_vote: true
"""
    )

    # We need each replicaset to contain 2 instances because DDL application
    # differs on master and replica -- we want to check both cases here.
    i1 = cluster.add_instance(tier="tier_1", wait_online=False)
    cluster.add_instance(tier="tier_1", wait_online=False)
    i2 = cluster.add_instance(tier="tier_2", wait_online=False)
    cluster.add_instance(tier="tier_2", wait_online=False)
    cluster.wait_online()

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    ddl = i1.sql("CREATE TABLE t1(a int primary key) distributed by (a) in tier tier_1")
    assert ddl["row_count"] == 1

    # TRUNCATE should be applied only on the tier_1. On tier_2 it should only
    # raise local_schema_version so that consequitive operations (like creation
    # of new table below) are not broken.
    ddl = i1.sql("TRUNCATE TABLE t1 WAIT APPLIED GLOBALLY")
    assert ddl["row_count"] == 1

    ddl = i2.sql("CREATE TABLE t2(a int primary key) distributed by (a) in tier tier_2")
    assert ddl["row_count"] == 1


def test_wait_for_ddl_commit_is_reliable(cluster: Cluster):
    leader, i2, _ = cluster.deploy(instance_count=3)

    # Trigger log compaction on each raft op
    leader.sql("ALTER SYSTEM SET raft_wal_count_max TO 0")

    # Must wait until buckets are rebalanced, because otherwise TRUNCATE might hang for a long time
    cluster.wait_until_buckets_balanced()

    # Test that all other DDL operations work fine during truncation.
    i2.sql(
        """
        CREATE TABLE t1 (id INT PRIMARY KEY)
        OPTION (TIMEOUT = 10)
        """
    )
    Retriable().call(check_no_pending_schema_change, leader)

    i2.sql(""" TRUNCATE TABLE t1 OPTION (TIMEOUT = 10) """)
    Retriable().call(check_no_pending_schema_change, leader)

    i2.sql(""" ALTER TABLE t1 RENAME TO t2 OPTION (TIMEOUT = 10) """)
    Retriable().call(check_no_pending_schema_change, leader)

    i2.sql(""" CREATE INDEX t2_index ON t2 (id) OPTION (TIMEOUT = 10) """)
    Retriable().call(check_no_pending_schema_change, leader)

    i2.sql(""" DROP INDEX t2_index OPTION (TIMEOUT = 10) """)
    Retriable().call(check_no_pending_schema_change, leader)

    i2.sql(
        """
        CREATE PROCEDURE proc() AS $$ INSERT INTO t2 VALUES (1) $$
        OPTION (TIMEOUT = 10)
        """
    )
    Retriable().call(check_no_pending_schema_change, leader)

    i2.sql(""" DROP PROCEDURE proc OPTION (TIMEOUT = 10) """)
    Retriable().call(check_no_pending_schema_change, leader)

    i2.sql(""" DROP TABLE t2 OPTION (TIMEOUT = 10) """)
    Retriable().call(check_no_pending_schema_change, leader)

    # Test CREATE TABLE (commit and abort cases)
    # actually it's `not yet applied` case
    i2.sql(
        """
        CREATE TABLE t1 (id INT PRIMARY KEY)
        OPTION (TIMEOUT = 10)
        """
    )

    # Wait until the schema change is finalized
    Retriable().call(check_no_pending_schema_change, leader)

    # proof that it was `not yet applied` case - table should be operable
    rows = leader.sql("SELECT operable from _pico_table where name = 't1'")
    assert rows == [[True]]

    initial_schema_version = leader.sql("SELECT schema_version FROM _pico_table WHERE name = 't1'")
    initial_schema_version = int(initial_schema_version[0][0])

    result = leader.sql("SELECT * FROM _pico_property WHERE key = 'next_schema_version'")
    assert result == [["next_schema_version", initial_schema_version + 1]]

    # Create a conflict to force ddl abort.
    conflict_table_name = "conflict"
    i2.eval("box.schema.space.create(...)", conflict_table_name)

    # actually it's `abort` case
    msg = (
        "Log compaction happened during DDL execution. "
        "Table does not exist: either operation was aborted "
        "or table was dropped afterwards."
    )
    with pytest.raises(TarantoolError, match=msg):
        leader.sql(
            f"""
            CREATE TABLE {conflict_table_name} (id INT PRIMARY KEY)
            OPTION (TIMEOUT = 10)
            """
        )

    # Wait until the schema change is finalized
    Retriable().call(check_no_pending_schema_change, leader)

    # proof that it is `aborted`
    result = leader.sql(f"SELECT * FROM _pico_table WHERE name = '{conflict_table_name}'")
    assert result == []

    result = leader.sql("SELECT * FROM _pico_property WHERE key = 'next_schema_version'")
    assert result == [["next_schema_version", initial_schema_version + 2]]

    i2.eval(f"box.space.{conflict_table_name}:drop()")

    leader.sql("ALTER SYSTEM SET raft_wal_count_max TO 1000")

    # normal table creation works fine
    ddl = leader.sql(
        """
        CREATE TABLE t2 (id INT PRIMARY KEY)
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1


def test_alter_table_rename_ddl_execution(cluster: Cluster):
    r1_leader = cluster.add_instance(replicaset_name="r1", init_replication_factor=2)
    _ = cluster.add_instance(replicaset_name="r1", init_replication_factor=2)
    r2_leader = cluster.add_instance(replicaset_name="r2", init_replication_factor=2)
    r2_slave = cluster.add_instance(replicaset_name="r2", init_replication_factor=2)

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    table_name = "t1"
    r1_leader.sql(
        f"""
        CREATE TABLE {table_name} (id INT PRIMARY KEY)
        OPTION (TIMEOUT = 10)
        """
    )

    table_id = r1_leader.sql(f"SELECT id FROM _pico_table WHERE name = '{table_name}'")
    table_id = int(table_id[0][0])

    # Wait until the schema change is finalized
    Retriable().call(check_no_pending_schema_change, r1_leader)
    Retriable().call(check_no_pending_schema_change, r2_leader)

    initial_schema_version = r1_leader.sql(f"SELECT schema_version FROM _pico_table WHERE name = '{table_name}'")
    initial_schema_version = int(initial_schema_version[0][0])

    result = r1_leader.sql("SELECT * FROM _pico_property WHERE key = 'next_schema_version'")
    assert result == [["next_schema_version", initial_schema_version + 1]]

    # Create a conflict to force ddl abort.
    conflict_table_name = "conflict_name"
    r2_leader.eval("box.schema.space.create(...)", conflict_table_name)

    with pytest.raises(
        TarantoolError,
        match=f"error while renaming table with id {table_id} to conflict_name",
    ):
        r1_leader.sql(
            f"""
            ALTER TABLE {table_name} RENAME TO {conflict_table_name}
            """
        )

    # Wait until the schema change is finalized
    Retriable().call(check_no_pending_schema_change, r1_leader)
    Retriable().call(check_no_pending_schema_change, r2_leader)

    # proof that it is `aborted`
    result = r1_leader.sql(f"SELECT * FROM _pico_table WHERE name = '{conflict_table_name}'")
    assert result == []

    table_schema_version = r1_leader.sql(f"SELECT schema_version FROM _pico_table WHERE name = '{table_name}'")
    table_schema_version = int(table_schema_version[0][0])
    assert table_schema_version == initial_schema_version

    result = r1_leader.sql("SELECT * FROM _pico_property WHERE key = 'next_schema_version'")
    assert result == [["next_schema_version", initial_schema_version + 2]]

    new_table_name = "new_" + table_name
    r1_leader.sql(
        f"""
        ALTER TABLE {table_name} RENAME TO {new_table_name}
        """
    )

    # Wait until the schema change is finalized
    Retriable().call(check_no_pending_schema_change, r1_leader)
    Retriable().call(check_no_pending_schema_change, r2_leader)

    renamed_schema_version = r1_leader.sql(f"SELECT schema_version FROM _pico_table WHERE name = '{new_table_name}'")
    renamed_schema_version = int(renamed_schema_version[0][0])
    assert renamed_schema_version != initial_schema_version

    result = r1_leader.sql("SELECT * FROM _pico_property WHERE key = 'next_schema_version'")
    assert result == [["next_schema_version", renamed_schema_version + 1]]

    # ensure that `rename` replicated via tarantool replication
    r2_leader_vclock = r2_leader.get_vclock()
    r2_slave.wait_vclock(r2_leader_vclock)

    def check_for_local_table_existence(instance, table_name):
        return instance.eval(f"return box.space['{table_name}'] ~= nil")

    # actually, same situation with r1_slave, but it will slow down test
    assert check_for_local_table_existence(r2_slave, new_table_name)
    assert not check_for_local_table_existence(r2_slave, table_name)


def test_drop_table_pause_rebalancing(cluster: Cluster):
    r1_leader = cluster.add_instance(replicaset_name="r1")
    _ = cluster.add_instance(replicaset_name="r2")

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    ddl = r1_leader.sql(
        """
        CREATE TABLE sharded_table (id INT PRIMARY KEY)
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    # r1_leader is a raft leader, so injection in right place
    error_injection = "BLOCK_GOVERNOR_BEFORE_DDL_COMMIT"
    injection_log = f"ERROR INJECTION '{error_injection}'"
    r1_leader.call("pico._inject_error", error_injection, True)
    lc = log_crawler(r1_leader, injection_log)

    with pytest.raises(TimeoutError):
        # Shouldn't wait too long, because governor blocked
        r1_leader.sql("DROP TABLE sharded_table", timeout=3)

    lc.wait_matched()

    # Check that rebalancing is blocked
    for instance in cluster.instances:
        rebalancing_is_in_progress = instance.call("vshard.storage.rebalancing_is_in_progress")
        assert not rebalancing_is_in_progress

        is_rebalancer_fiber_on_this_instance = instance.eval("return vshard.storage.internal.rebalancer_fiber ~= nil")
        if is_rebalancer_fiber_on_this_instance:
            rebalancing_is_active = instance.eval("return vshard.storage.internal.is_rebalancer_active")
            assert not rebalancing_is_active

        active_buckets_count = instance.call(
            "box.execute", """SELECT count(*) FROM "_bucket" WHERE "status" = 'active'"""
        )["rows"][0][0]
        assert active_buckets_count == 1500

        sending_buckets_count = instance.call(
            "box.execute", """SELECT count(*) FROM "_bucket" WHERE "status" = 'sending'"""
        )["rows"][0][0]
        assert sending_buckets_count == 0

    lc = log_crawler(r1_leader, "UNBLOCKING")
    r1_leader.call("pico._inject_error", error_injection, False)
    lc.wait_matched()

    # Wait until the schema change is finalized
    Retriable().call(check_no_pending_schema_change, r1_leader)

    # Ensure that table deleted
    result = r1_leader.sql("SELECT * FROM _pico_table WHERE name = 'sharded_table'")
    assert result == []

    # Check that rebalancing is unlocked
    for instance in cluster.instances:
        rebalancing_is_active = instance.eval("return vshard.storage.internal.is_rebalancer_active")
        assert rebalancing_is_active


def test_drop_table_pauses_rebalancing_only_in_tables_tier(cluster: Cluster):
    """
    DROP TABLE pauses bucket rebalancing only in the tier which stores the
    table's data. Other tiers rebalance their own buckets independently, so
    their rebalancers must be left alone.
    """
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        red:
            replication_factor: 1
            can_vote: true
        blue:
            replication_factor: 1
            can_vote: false
"""
    )

    red = cluster.add_instance(name="red_1", tier="red", wait_online=False)
    blue = cluster.add_instance(name="blue_1", tier="blue", wait_online=False)
    cluster.wait_online()

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    ddl = red.sql(
        """
        CREATE TABLE red_table (id INT PRIMARY KEY)
        DISTRIBUTED BY (id) IN TIER "red"
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    def is_rebalancer_active(i: Instance) -> bool:
        return i.eval("return vshard.storage.internal.is_rebalancer_active")

    assert is_rebalancer_active(red)
    assert is_rebalancer_active(blue)

    # Block the governor after the DDL was applied on the masters but before it
    # was committed, i.e. while the rebalancer is supposed to be paused.
    leader = cluster.leader()
    error_injection = "BLOCK_GOVERNOR_BEFORE_DDL_COMMIT"
    leader.call("pico._inject_error", error_injection, True)
    lc = log_crawler(leader, f"ERROR INJECTION '{error_injection}'")

    with pytest.raises(TimeoutError):
        # Shouldn't wait too long, because governor is blocked
        red.sql("DROP TABLE red_table", timeout=3)

    lc.wait_matched()

    # Only the table's own tier pauses rebalancing.
    assert not is_rebalancer_active(red)
    assert is_rebalancer_active(blue)

    lc = log_crawler(leader, "UNBLOCKING")
    leader.call("pico._inject_error", error_injection, False)
    lc.wait_matched()

    Retriable().call(check_no_pending_schema_change, red)
    assert red.sql("SELECT * FROM _pico_table WHERE name = 'red_table'") == []

    # Rebalancing is back on everywhere.
    assert is_rebalancer_active(red)
    assert is_rebalancer_active(blue)


def test_drop_table_in_tier_with_unconfigured_vshard(cluster: Cluster):
    """
    A tier whose replicasets are not yet filled up to the replication factor
    never gets `vshard.storage.cfg` called (see `proc_sharding`). Dropping a
    table of such a tier must not crash its own instances either.
    """
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        red:
            replication_factor: 2
            can_vote: true
        blue:
            replication_factor: 1
            can_vote: false
"""
    )

    red = cluster.add_instance(name="red_1", tier="red", wait_online=False)
    blue = cluster.add_instance(name="blue_1", tier="blue", wait_online=False)
    cluster.wait_online()

    # The 'red' replicaset is not filled up to the replication factor, so vshard
    # storage is never configured on red_1, even though 'red' has buckets.
    [[vshard_bootstrapped]] = red.sql("SELECT vshard_bootstrapped FROM _pico_tier WHERE name = 'red'")
    assert vshard_bootstrapped is False
    assert not red.eval("return vshard.storage.internal.is_configured")
    assert blue.eval("return vshard.storage.internal.is_configured")

    ddl = blue.sql(
        """
        CREATE TABLE red_table (id INT PRIMARY KEY)
        DISTRIBUTED BY (id) IN TIER "red"
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    ddl = blue.sql("DROP TABLE red_table OPTION (TIMEOUT = 10)")
    assert ddl["row_count"] == 1

    red.check_process_alive()
    assert red.eval("return box.space.red_table == nil")
    cluster.wait_governor_status("idle")


def test_drop_table_with_zero_bucket_tier(cluster: Cluster):
    """
    DROP TABLE must not crash the instances of an arbiter tier (bucket_count=0).

    `vshard.storage.cfg` is never called on such instances (see `proc_sharding`),
    so `vshard.storage.rebalancer_enable()` fails there with
    'storage is not configured'.
    """
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        arbiter:
            replication_factor: 1
            can_vote: true
            bucket_count: 0
        storage:
            replication_factor: 1
            can_vote: false
"""
    )

    arbiter = cluster.add_instance(name="arbiter_1", tier="arbiter", wait_online=False)
    storage = cluster.add_instance(name="storage_1", tier="storage", wait_online=False)
    cluster.wait_online()

    # The arbiter instance has a vshard router for the 'storage' tier, but its
    # own vshard storage is not configured.
    assert arbiter.eval("return vshard ~= nil")
    assert not arbiter.eval("return vshard.storage.internal.is_configured")

    # A sharded table lives in the 'storage' tier, but the space itself is
    # created on every replicaset master, the arbiter one included.
    ddl = storage.sql(
        """
        CREATE TABLE sharded_table (id INT PRIMARY KEY)
        DISTRIBUTED BY (id) IN TIER "storage"
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1
    assert arbiter.eval("return box.space.sharded_table ~= nil")

    ddl = storage.sql("DROP TABLE sharded_table OPTION (TIMEOUT = 10)")
    assert ddl["row_count"] == 1

    # The arbiter instance must survive the DdlCommit and drop the space.
    arbiter.check_process_alive()
    assert arbiter.eval("return box.space.sharded_table == nil")
    assert arbiter.sql("SELECT * FROM _pico_table WHERE name = 'sharded_table'") == []

    # The cluster is still functional: another DDL goes through.
    ddl = storage.sql("CREATE TABLE global_table (id INT PRIMARY KEY) DISTRIBUTED GLOBALLY OPTION (TIMEOUT = 10)")
    assert ddl["row_count"] == 1
    cluster.wait_governor_status("idle")


def test_ddl_in_heterogeneous_cluster_is_prohibited(cluster: Cluster):
    error_injection = "UPDATE_PICODATA_VERSION"
    cluster.set_service_password("secret")

    i1 = cluster.add_instance()

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    i1_version = i1.picodata_version()

    ddl = i1.sql(
        """
        CREATE TABLE drop (id UNSIGNED NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED GLOBALLY
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    def upgrade_to_next_minor_version(version):
        major = int(version.split(".")[0])
        minor = int(version.split(".")[1]) + 1
        return f"{major}.{minor}.0-xxxx"

    def upgrade_to_next_patch_version(version):
        major = int(version.split(".")[0])
        minor = int(version.split(".")[1])
        patch = int(version.split(".")[1]) + 1
        return f"{major}.{minor}.{patch}-xxxx"

    picodata_version = i1.call("box.space._pico_property:get", "cluster_version")[1]
    i2_version = upgrade_to_next_patch_version(picodata_version)
    i3_version = upgrade_to_next_minor_version(picodata_version)

    # cluster still homogeneous
    i2 = cluster.add_instance(wait_online=False)
    i2.env[f"PICODATA_ERROR_INJECTION_{error_injection}"] = "1"
    i2.env["PICODATA_INTERNAL_VERSION_OVERRIDE"] = i2_version
    i2.start()
    i2.wait_online()

    ddl = i1.sql(
        """
        CREATE TABLE test (id UNSIGNED NOT NULL, PRIMARY KEY (id))
        DISTRIBUTED GLOBALLY
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    ddl = i1.sql(
        """
        DROP TABLE test
        """
    )
    assert ddl["row_count"] == 1

    i3 = cluster.add_instance(wait_online=False)
    i3.env[f"PICODATA_ERROR_INJECTION_{error_injection}"] = "1"
    i3.env["PICODATA_INTERNAL_VERSION_OVERRIDE"] = i3_version
    i3.start()
    i3.wait_online()

    # only i3 can conflict with others
    instances = [(i3.name, i3_version, i1.name, i1_version), (i3.name, i3_version, i2.name, i2_version)]
    mirrored = [(a2, v2, a1, v1) for (a1, v1, a2, v2) in instances]
    instances.extend(mirrored)

    pattern_parts = [
        rf"DDL in heterogeneous cluster is prohibited\. Found `{i1_name}` with version `{i1_version}`, `{i2_name}` with version `{i2_version}`"
        for i1_name, i1_version, i2_name, i2_version in instances
    ]

    pattern = re.compile("|".join(pattern_parts))

    with pytest.raises(TarantoolError, match=pattern):
        i1.sql(
            """
            CREATE TABLE ids (id UNSIGNED NOT NULL, PRIMARY KEY (id))
            DISTRIBUTED GLOBALLY
            WAIT APPLIED LOCALLY
            OPTION (TIMEOUT = 10)
            """
        )

    # but it's ok to drop
    ddl = i1.sql(
        """
        DROP TABLE drop
        """
    )
    assert ddl["row_count"] == 1


@pytest.mark.skip_asan("Master switchover-at-catchup timing exceeds even the 5x-scaled deadline under ASan overhead")
def test_no_deadlock_in_ddl_during_master_switchover_at_catchup_aka_gl_1294_regression(cluster: Cluster):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        default:
            can_vote: true
        storage:
            can_vote: false
            replication_factor: 2
"""
    )

    # Governor reaction timing is what this test asserts on, so keep the stock
    # governor rpc timeouts instead of the CI-tuned ones.
    cluster.tune_timeouts = False
    leader = cluster.add_instance(tier="default", wait_online=False)
    cluster.add_instance(tier="storage", wait_online=False)
    cluster.add_instance(tier="storage", wait_online=False)
    cluster.wait_online()

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    # Apply some DDL which is later going to be applied at catchup by a new replicaset
    leader.sql("CREATE TABLE i_have_no_brain_and_i_must_think (id UNSIGNED PRIMARY KEY)")

    # Add a replicaset with an injected error which will make it simpler to
    # catch the moment we're looking for
    error_injection = "STALL_BEFORE_APPLYING_DDL_PREPARE"

    storage_2_1 = cluster.add_instance(tier="storage", wait_online=False)
    storage_2_1.env[f"PICODATA_ERROR_INJECTION_{error_injection}"] = "1"
    storage_2_2 = cluster.add_instance(tier="storage", wait_online=False)
    storage_2_2.env[f"PICODATA_ERROR_INJECTION_{error_injection}"] = "1"

    storage_2_1.start()
    storage_2_2.start()

    # We're not doing wait_online, because the instances will not be able to
    # catchup with the raft log with that error injection

    # Must call instance_info() to update the replicaset_name field
    # (retriable, because there's no way to sync, because wait_online won't work)
    # Use a longer timeout (30s) because instances with error injection may take
    # longer to start accepting connections, especially under CI load.
    Retriable().call(storage_2_1.instance_info)
    Retriable().call(storage_2_2.instance_info)
    assert storage_2_1.replicaset_name == storage_2_2.replicaset_name
    replicaset_storage_2 = storage_2_1.replicaset_name

    counter = leader.governor_progress()

    # Trigger replicaset master switchover (Look at this monstrosity of a SQL
    # query! Normally I wouldn't do it this way, but I was curious if sbroad
    # could handle it, and it did, so hurray!)
    leader.sql(
        """
        UPDATE _pico_replicaset
            SET target_master_name = (
                SELECT i.name FROM _pico_instance AS i
                    JOIN _pico_replicaset AS r ON i.replicaset_name = r.name
                    WHERE i.name != r.current_master_name
                      AND r.name = ?
                    LIMIT 1
            )
            WHERE name = ?
        """,
        replicaset_storage_2,
        replicaset_storage_2,
    )

    # Wait until governor switches over the master
    # XXX: at this point we would timeout if the bug we're testing would reappear.
    # After that governor blocks trying to configure sharding, because the new
    # replicaset cannot advance in raft log application
    cluster.wait_governor_status("update current sharding configuration", old_progress=counter)

    # Unblock them
    storage_2_1.call("pico._inject_error", error_injection, False)
    storage_2_2.call("pico._inject_error", error_injection, False)

    # Now the new replicaset successfully finishes catching up
    cluster.wait_governor_status("idle")

    replication_errors = []
    try:
        storage_2_1.wait_online()
    except ReplicationBroken as e:
        replication_errors.append(e)

    try:
        storage_2_2.wait_online()
    except ReplicationBroken as e:
        replication_errors.append(e)

    # It's currently possible that master switchover during DDL will cause a
    # replication conflict. See https://git.picodata.io/core/picodata/-/issues/2701
    # But governor guarantees that replication conflicts are not propagated to
    # other replicas, so at most one instance will be broken.
    match replication_errors:
        case []:
            pass
        case [one_failure]:
            _ = one_failure
            pytest.xfail("https://git.picodata.io/core/picodata/-/issues/2701")
        case [e1, e2]:
            raise ReplicationBroken(e1.args[0] + "\n\n" + e2.args[0])

    # And the DDL was applied of course (sanity check)
    assert storage_2_1.eval("return box.space.i_have_no_brain_and_i_must_think.id") is not None
    assert storage_2_2.eval("return box.space.i_have_no_brain_and_i_must_think.id") is not None


def test_create_table_with_conflicting_pk(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=2)

    i1.sql("CREATE TABLE new_table (id int, text text, primary key (id)) DISTRIBUTED GLOBALLY")
    table_id = i1.sql("SELECT id FROM _pico_table WHERE name = 'new_table'")[0][0]

    next_table_id = int(table_id) + 1
    i1.sql(f'CREATE INDEX "{next_table_id}_pkey" ON new_table (id)')

    with pytest.raises(TarantoolError, match=f"primary key '{next_table_id}_pkey' already exists"):
        i1.sql("CREATE TABLE new_table2 (id int, text text, primary key (id)) DISTRIBUTED GLOBALLY")


def target_state_reason(peer: Instance, target: Instance) -> str:
    [[reason]] = peer.sql("SELECT target_state_reason FROM _pico_instance WHERE name = ?", target.name)
    return reason


def test_master_switchover_during_ddl(cluster: Cluster):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        default:
            can_vote: true
        storage:
            can_vote: false
            replication_factor: 2
"""
    )

    leader = cluster.add_instance(tier="default", wait_online=False)
    storage_1_1 = cluster.add_instance(tier="storage", wait_online=False)
    storage_1_2 = cluster.add_instance(tier="storage", wait_online=False)
    cluster.wait_online()

    # Calling wait_until_buckets_balanced explicitly
    # because Cluster.deploy is not used
    cluster.wait_until_buckets_balanced()

    # Make it so a crashed instance is detected faster, this is used later
    leader.sql("ALTER SYSTEM SET governor_auto_offline_timeout = 3")

    # Make sure `storage_1_1` is the master
    [[master_name]] = leader.sql("SELECT current_master_name FROM _pico_replicaset WHERE tier = 'storage'")
    if storage_1_1.name != master_name:
        storage_1_1, storage_1_2 = storage_1_2, storage_1_1

    storage_1_1.call("pico._inject_error", "EXIT_AFTER_PROC_APPLY_SCHEMA_CHANGE", True)

    # Cut `storage_1_2` off from the master, so that it doesn't receive the DDL.
    storage_1_2.call("pico._inject_error", "BROKEN_REPLICATION", True)

    leader.sql("UPDATE _pico_replicaset SET target_config_version = target_config_version + 1 WHERE tier = 'storage'")

    def check_replication_configured():
        [[current, target]] = leader.sql(
            "SELECT current_config_version, target_config_version FROM _pico_replicaset WHERE tier = 'storage'"
        )
        assert current == target

    Retriable().call(check_replication_configured)

    storage_1_2.call("pico._inject_error", "BROKEN_REPLICATION", False)

    # Before the replicaset ran elections, the master applied the DDL without
    # replicating it and crashed due to the injected error. `storage_1_2`
    # applied the DDL again after the switchover, so the deposed master
    # couldn't replicate from it until the conflict was fixed manually.
    #
    # Now the master loses the synchro quorum of 2 as soon as `storage_1_2`
    # stops replicating from it, so it becomes read-only.
    def check_fenced():
        assert storage_1_1.eval("return box.info.ro") is True
        assert storage_1_1.eval("return box.info.ro_reason") == "election"

    Retriable().call(check_fenced)

    # NOTE: WAIT APPLIED LOCALLY is needed because there's a bug in WAIT APPLIED
    # GLOBALLY logic which makes it so it's blocked by an offline master even
    # after it switched over.
    with pytest.raises(TimeoutError):
        leader.sql("CREATE TABLE test (id INT PRIMARY KEY) WAIT APPLIED LOCALLY", timeout=5)

    def table_operable() -> bool:
        [[operable]] = leader.sql("SELECT operable FROM _pico_table WHERE name = 'test'")
        return operable

    assert table_operable() is False

    # The governor keeps retrying the DDL on the master, but it fails with
    # ER_READONLY, so the DDL doesn't even get into the synchro queue, and the
    # injected error doesn't fire.
    storage_1_1.check_process_alive()
    assert storage_1_1.eval("return box.info.synchro.queue.len") == 0
    assert storage_1_1.eval("return box.space._space.index.name:get('test')") is None

    # The master is alive, so nobody takes over. Let it crash.
    storage_1_1.kill()

    # Wait until the crashed master is made auto-offline by sentinel.
    cluster.wait_has_states(storage_1_1, "Offline", "Offline")
    reason = target_state_reason(leader, target=storage_1_1)
    assert reason.startswith("No successful RPC for")

    # `storage_1_2` is automatically chosen as new replicaset master. Half of
    # the replicaset is offline, so the governor breaks the tie, and
    # `storage_1_2` is promoted with the quorum of 1. Then it applies the DDL.
    def check_ddl_committed():
        assert table_operable() is True

    Retriable().call(check_ddl_committed)

    [[master_name]] = leader.sql("SELECT current_master_name FROM _pico_replicaset WHERE tier = 'storage'")
    assert storage_1_2.name == master_name

    cluster.wait_governor_status("idle")

    # The deposed master has never applied the DDL, so it comes back without
    # a conflict and receives the DDL from the new master.
    storage_1_1.start()
    storage_1_1.wait_online()

    def check_replication_follows(instance: Instance):
        replication = instance.eval("return box.info.replication")
        assert isinstance(replication, dict)
        for k, v in replication.items():
            up = v.get("upstream")
            if up:
                assert up["status"] == "follow", yaml.dump({k: v})

    Retriable().call(check_replication_follows, storage_1_1)
    Retriable().call(check_replication_follows, storage_1_2)

    # Sanity check
    [[table_id]] = leader.sql("SELECT id FROM _pico_table WHERE name = 'test'")
    for instance in [storage_1_1, storage_1_2]:
        result = instance.call("box.execute", 'SELECT "id" FROM "_space" WHERE "name" = \'test\'')
        [[space_id]] = result["rows"]
        assert table_id == space_id


def test_replicaset_without_synchro_quorum_blocks_ddl_in_whole_cluster(cluster: Cluster):
    # The system spaces are synchronous in every tier, async ones included, so
    # every replicaset master needs the synchro quorum to apply a schema
    # change. A single replicaset below it blocks DDL in the whole cluster,
    # even for a table of another tier. DML isn't blocked. The case of a sync
    # tier whose own table is created is covered by
    # `test_sync_replication_terminate_replicas_rf3`.
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        arbiter:
            replication_factor: 1
            can_vote: true
            bucket_count: 0
        blue:
            replication_factor: 1
            can_vote: false
        red:
            replication_factor: 3
            can_vote: false
"""
    )
    leader = cluster.add_instance(wait_online=False, tier="arbiter")
    cluster.add_instance(wait_online=False, tier="blue")
    red = [cluster.add_instance(wait_online=False, tier="red") for _ in range(3)]
    cluster.wait_online()

    leader.sql("CREATE TABLE blue_table (id INT PRIMARY KEY) DISTRIBUTED BY (id) IN TIER blue")
    leader.sql("INSERT INTO blue_table VALUES (1)")

    master_name = red[0].replicaset_master_name()
    red_master = next(i for i in red if i.name == master_name)
    red_replicas = [i for i in red if i.name != master_name]

    def check_master_replicates_with(replica: Instance):
        assert red_master.eval("return box.info.ro") is False
        replica_id = replica.eval("return box.info.id")
        assert red_master.eval(
            """
            local r = box.info.replication[...]
            return r ~= nil
                and r.upstream ~= nil and r.upstream.status == 'follow'
                and r.downstream ~= nil and r.downstream.status == 'follow'
            """,
            replica_id,
        )

    # Take the red replicaset below its synchro quorum of 2. Its master is
    # alive, so the governor keeps sending it the schema changes.
    #
    # The replication reconfiguration which follows a member's departure may
    # depose the master for a moment, until it promotes itself again. Let it
    # settle before the next member leaves, otherwise the master may not
    # notice that it lost the quorum, see
    # `test_sync_replication_terminate_replicas_rf3`.
    for i in red_replicas:
        Retriable().call(check_master_replicates_with, i)
        i.terminate()
        cluster.wait_has_states(i, "Offline", "Offline")

    def check_fenced():
        assert red_master.eval("return box.info.ro") is True
        assert red_master.eval("return box.info.ro_reason") == "election"

    Retriable().call(check_fenced)

    with pytest.raises(TimeoutError):
        leader.sql("CREATE TABLE blue_table_2 (id INT PRIMARY KEY) DISTRIBUTED BY (id) IN TIER blue", timeout=3)

    def table_operable(name: str) -> bool:
        [[operable]] = leader.sql("SELECT operable FROM _pico_table WHERE name = ?", name)
        return operable

    assert table_operable("blue_table_2") is False

    leader.sql("INSERT INTO blue_table VALUES (2)")
    assert leader.sql("SELECT id FROM blue_table ORDER BY id") == [[1], [2]]

    # Once the quorum is back, the master promotes itself, and the schema
    # change is applied.
    red_replicas[0].start()
    red_replicas[0].wait_online()

    def check_ddl_committed():
        assert table_operable("blue_table_2") is True

    Retriable().call(check_ddl_committed)
    leader.sql("INSERT INTO blue_table_2 VALUES (1)")
    assert leader.sql("SELECT id FROM blue_table_2") == [[1]]

    red_replicas[1].start()
    red_replicas[1].wait_online()
    cluster.wait_governor_status("idle")


def test_vinyl_options_applied_to_indices(cluster: Cluster):
    """
    Verify that vinyl options are applied to indices correctly:
    1. Instance-level options (instance.vinyl.*) apply to all vinyl indexes by default
    2. Per-index options via CREATE INDEX ... WITH (...) override instance defaults

    Tests instance-level options (with non-default values):
    - page_size: 16K (default 8K)
    - range_size: 128M (default 1G)
    - bloom_fpr: 0.10 (default 0.05)
    - run_count_per_level: 3 (default 2)
    - run_size_ratio: 5.0 (default 3.5)

    Tests per-index options via WITH clause:
    - page_size, bloom_fpr, compression_level, compression_dict overrides
    """
    custom_page_size = 16384  # 16K
    custom_range_size = 128 * 1024 * 1024  # 128M
    custom_bloom_fpr = 0.10
    custom_run_count_per_level = 3
    custom_run_size_ratio = 5.0

    cluster.set_config_file(
        config=dict(
            cluster=dict(
                name="test",
                tier=dict(default=dict()),
            ),
            instance=dict(
                vinyl=dict(
                    page_size=custom_page_size,
                    range_size=custom_range_size,
                    bloom_fpr=custom_bloom_fpr,
                    run_count_per_level=custom_run_count_per_level,
                    run_size_ratio=custom_run_size_ratio,
                ),
            ),
        )
    )

    i1 = cluster.deploy(instance_count=1)[0]

    # Verify the vinyl options were set in box.cfg
    assert i1.eval("return box.cfg.vinyl_page_size") == custom_page_size
    assert i1.eval("return box.cfg.vinyl_range_size") == custom_range_size
    assert abs(i1.eval("return box.cfg.vinyl_bloom_fpr") - custom_bloom_fpr) < 0.001
    assert i1.eval("return box.cfg.vinyl_run_count_per_level") == custom_run_count_per_level
    assert abs(i1.eval("return box.cfg.vinyl_run_size_ratio") - custom_run_size_ratio) < 0.001

    # Create a sharded vinyl table - this creates:
    # - Primary key index (id=0)
    # - bucket_id index (id=1)
    i1.sql(
        """
        CREATE TABLE vinyl_options_test (
            id INT NOT NULL,
            data TEXT,
            PRIMARY KEY (id)
        ) USING vinyl
        DISTRIBUTED BY (id)
        """
    )

    space_id = i1.eval("return box.space.vinyl_options_test.id")

    def assert_vinyl_opts(index_tuple, index_name):
        """Helper to verify all vinyl options on an index."""
        opts = index_tuple[4]  # opts is at index 4
        assert opts.get("page_size") == custom_page_size, (
            f"{index_name} page_size mismatch: expected {custom_page_size}, got {opts}"
        )
        assert opts.get("range_size") == custom_range_size, (
            f"{index_name} range_size mismatch: expected {custom_range_size}, got {opts}"
        )
        assert abs(opts.get("bloom_fpr") - custom_bloom_fpr) < 0.001, (
            f"{index_name} bloom_fpr mismatch: expected {custom_bloom_fpr}, got {opts}"
        )
        assert opts.get("run_count_per_level") == custom_run_count_per_level, (
            f"{index_name} run_count_per_level mismatch: expected {custom_run_count_per_level}, got {opts}"
        )
        assert abs(opts.get("run_size_ratio") - custom_run_size_ratio) < 0.001, (
            f"{index_name} run_size_ratio mismatch: expected {custom_run_size_ratio}, got {opts}"
        )

    # Check primary key index (id=0)
    pk_index = i1.call("box.space._index:get", [space_id, 0])
    assert pk_index is not None, "Primary key index should exist"
    assert_vinyl_opts(pk_index, "Primary key")

    # Check bucket_id index (id=1)
    bucket_index = i1.call("box.space._index:get", [space_id, 1])
    assert bucket_index is not None, "bucket_id index should exist"
    assert bucket_index[2] == "bucket_id", "Index 1 should be bucket_id"
    assert_vinyl_opts(bucket_index, "bucket_id")

    # Also create an index via CREATE INDEX for comparison
    i1.sql("CREATE INDEX secondary ON vinyl_options_test (data)")

    secondary_index = i1.call("box.space._index:get", [space_id, 2])
    assert secondary_index is not None, "Secondary index should exist"
    assert_vinyl_opts(secondary_index, "Secondary index")
    assert i1.eval("return box.space.vinyl_options_test.index.secondary.options.compression_dict") is False

    # Test per-index options via CREATE INDEX ... WITH (...)
    # These should override instance-level defaults
    custom_index_page_size = 32768  # 32K (different from instance default 16K)
    custom_index_bloom_fpr = 0.02  # different from instance default 0.10
    custom_index_compression_level = 15

    i1.sql(
        f"CREATE INDEX with_custom_opts ON vinyl_options_test (id) "
        f"WITH (page_size = {custom_index_page_size}, "
        f"bloom_fpr = {custom_index_bloom_fpr}, "
        f"compression_level = {custom_index_compression_level}, "
        f"compression_dict = true)"
    )

    custom_opts_index = i1.call("box.space._index:get", [space_id, 3])
    assert custom_opts_index is not None, "Index with custom options should exist"
    opts = custom_opts_index[4]

    # Verify explicitly set options override instance defaults
    assert opts.get("page_size") == custom_index_page_size, (
        f"Custom page_size mismatch: expected {custom_index_page_size}, got {opts}"
    )
    assert abs(opts.get("bloom_fpr") - custom_index_bloom_fpr) < 0.001, (
        f"Custom bloom_fpr mismatch: expected {custom_index_bloom_fpr}, got {opts}"
    )
    assert opts.get("compression_level") == custom_index_compression_level, (
        f"Custom compression_level mismatch: expected {custom_index_compression_level}, got {opts}"
    )
    assert opts.get("compression_dict") is True, f"Custom compression_dict mismatch: got {opts}"

    # Verify non-overridden options still use instance defaults
    assert opts.get("range_size") == custom_range_size, (
        f"range_size should use instance default: expected {custom_range_size}, got {opts}"
    )
    assert opts.get("run_count_per_level") == custom_run_count_per_level, (
        f"run_count_per_level should use instance default: expected {custom_run_count_per_level}, got {opts}"
    )

    # Test per-table vinyl options via CREATE TABLE ... WITH (...)
    # These should override instance-level defaults for all implicit indexes
    table_page_size = 65536  # 64K (different from instance default 16K)
    table_bloom_fpr = 0.05
    table_compression_level = 10

    i1.sql(
        f"""
        CREATE TABLE vinyl_with_opts (
            id INT NOT NULL,
            data TEXT,
            PRIMARY KEY (id)
        ) USING vinyl
        WITH (
            page_size = {table_page_size},
            bloom_fpr = {table_bloom_fpr},
            compression_level = {table_compression_level},
            compression_dict = true
        )
        DISTRIBUTED BY (id)
        """
    )

    space_id_with_opts = i1.eval("return box.space.vinyl_with_opts.id")

    # Check primary key index has table-level options
    pk_with_opts = i1.call("box.space._index:get", [space_id_with_opts, 0])
    assert pk_with_opts is not None, "Primary key index should exist"
    pk_opts = pk_with_opts[4]
    assert pk_opts.get("page_size") == table_page_size, (
        f"Table pk page_size mismatch: expected {table_page_size}, got {pk_opts}"
    )
    assert abs(pk_opts.get("bloom_fpr") - table_bloom_fpr) < 0.001, (
        f"Table pk bloom_fpr mismatch: expected {table_bloom_fpr}, got {pk_opts}"
    )
    assert pk_opts.get("compression_level") == table_compression_level, (
        f"Table pk compression_level mismatch: expected {table_compression_level}, got {pk_opts}"
    )
    assert pk_opts.get("compression_dict") is True, f"Table pk compression_dict mismatch: got {pk_opts}"
    pico_pk_opts = i1.call("box.space._pico_index:get", [space_id_with_opts, 0])[4]
    assert {"compression_dict": True} in pico_pk_opts, f"_pico_index opts mismatch: got {pico_pk_opts}"

    # Check bucket_id index also has table-level options
    bucket_with_opts = i1.call("box.space._index:get", [space_id_with_opts, 1])
    assert bucket_with_opts is not None, "bucket_id index should exist"
    bucket_opts = bucket_with_opts[4]
    assert bucket_opts.get("page_size") == table_page_size, (
        f"Table bucket_id page_size mismatch: expected {table_page_size}, got {bucket_opts}"
    )
    assert abs(bucket_opts.get("bloom_fpr") - table_bloom_fpr) < 0.001, (
        f"Table bucket_id bloom_fpr mismatch: expected {table_bloom_fpr}, got {bucket_opts}"
    )
    assert bucket_opts.get("compression_level") == table_compression_level, (
        f"Table bucket_id compression_level mismatch: expected {table_compression_level}, got {bucket_opts}"
    )
    assert bucket_opts.get("compression_dict") is True, f"Table bucket_id compression_dict mismatch: got {bucket_opts}"

    # Verify non-specified options still use instance defaults
    assert pk_opts.get("range_size") == custom_range_size, (
        f"Table pk range_size should use instance default: expected {custom_range_size}, got {pk_opts}"
    )
    assert pk_opts.get("run_count_per_level") == custom_run_count_per_level, (
        f"Table pk run_count_per_level should use instance default: expected {custom_run_count_per_level}, got {pk_opts}"
    )

    # Test that vinyl options are rejected for memtx engine
    with pytest.raises(TarantoolError) as exc:
        i1.sql(
            """
            CREATE TABLE memtx_with_vinyl_opts (
                id INT NOT NULL,
                PRIMARY KEY (id)
            ) USING memtx
            WITH (page_size = 16384)
            DISTRIBUTED BY (id)
            """
        )
    assert "table engine memtx does not support option page_size" in str(exc.value)

    with pytest.raises(TarantoolError, match="table engine memtx does not support option compression_dict"):
        i1.sql(
            """
            CREATE TABLE memtx_with_vinyl_opts (
                id INT NOT NULL,
                PRIMARY KEY (id)
            ) USING memtx
            WITH (compression_dict = true)
            DISTRIBUTED BY (id)
            """
        )
    i1.sql("CREATE TABLE memtx_table (id INT NOT NULL, PRIMARY KEY (id)) USING memtx DISTRIBUTED BY (id)")
    with pytest.raises(TarantoolError, match="table engine memtx does not support option compression_dict"):
        i1.sql("CREATE INDEX memtx_index ON memtx_table (id) WITH (compression_dict = false)")

    # compression_dict takes a boolean only.
    with pytest.raises(TarantoolError, match="rule parsing error"):
        i1.sql("CREATE INDEX bad_compression_dict ON vinyl_options_test (data) WITH (compression_dict = 1)")


def test_cannot_drop_primary_index(instance: Instance):
    # Test on explicitly sharded table.

    instance.sql("""
        CREATE TABLE warehouse_implicit (
            id INTEGER NOT NULL,
            item TEXT NOT NULL,
            type TEXT NOT NULL,
            PRIMARY KEY (id))
        USING memtx
        OPTION (TIMEOUT = 3.0);
    """)

    with pytest.raises(
        expected_exception=TarantoolError,
        match="DROP INDEX on primary index is forbidden",
    ):
        instance.sql("""
            DROP INDEX "1025_pkey"
            OPTION (TIMEOUT = 3.0);
        """)

    # Test on explicitly sharded table.

    instance.sql("""
        CREATE TABLE warehouse_explicit (
            id INTEGER NOT NULL,
            item TEXT NOT NULL,
            type TEXT NOT NULL,
            PRIMARY KEY (id))
        USING memtx
        DISTRIBUTED BY (id)
        OPTION (TIMEOUT = 3.0);
    """)

    with pytest.raises(
        expected_exception=TarantoolError,
        match="DROP INDEX on primary index is forbidden",
    ):
        instance.sql("""
            DROP INDEX "1026_pkey"
            OPTION (TIMEOUT = 3.0);
        """)

    # Test on global table.

    instance.sql("""
        CREATE TABLE warehouse_global (
            id INTEGER NOT NULL,
            item TEXT NOT NULL,
            type TEXT NOT NULL,
            PRIMARY KEY (id))
        USING memtx
        DISTRIBUTED GLOBALLY
        OPTION (TIMEOUT = 3.0);
    """)

    with pytest.raises(
        expected_exception=TarantoolError,
        match="DROP INDEX on primary index is forbidden",
    ):
        instance.sql("""
            DROP INDEX "1027_pkey"
            OPTION (TIMEOUT = 3.0);
        """)


def test_do_not_panic_after_attempt_to_truncate_pico_db_config(cluster: Cluster):
    cluster.deploy(instance_count=3)

    with pytest.raises(
        expected_exception=TarantoolError,
        match="TRUNCATE on table '_pico_db_config' is denied for all users",
    ):
        cluster.leader().sql("TRUNCATE _pico_db_config")

    for instance in cluster.instances:
        instance.terminate()
        instance.start_and_wait()

    cluster.check_health()


def test_ddl_elevation_does_not_leak_into_the_session(cluster: Cluster):
    """While one request of a session is parked inside the schema change
    retry loop - elevated to admin - another request of the same session
    must keep running with the session's own user.

    The elevation is fiber-local (`with_su_admin`), so the parked request
    does not rewrite the shared session credentials. With the old
    session-wide su the second request inherited the admin credentials
    there: it could read `_raft_log`.
    """
    i1, i2 = cluster.deploy(instance_count=2)
    leader = cluster.leader()
    follower = next(i for i in (i1, i2) if i is not leader)

    user, password = "ddl_isolated_user", "T0psecret"
    leader.sql(f"CREATE USER {user} WITH PASSWORD '{password}' USING chap-sha1")
    leader.grant_privilege(user, "create", "table")
    # The probe of request B: a table the user has no grants on, so only
    # an elevated session could read it.
    leader.sql("CREATE TABLE probe_hidden (id INTEGER PRIMARY KEY) DISTRIBUTED GLOBALLY")

    # Shorten the ddl apply timeout, so the blocked apply turns into a fast
    # backoff instead of a 30s rpc wait.
    leader.sql("ALTER SYSTEM SET governor_ddl_rpc_timeout = 1", sudo=True)
    # Block the schema change apply on the follower, so the ddl of request
    # A below cannot commit and the request parks inside the retry loop.
    follower.call("pico._inject_error", "BLOCK_APPLY_SCHEMA_CHANGE_TRANSACTION", True)
    try:
        # Both requests ride one connection, hence one session: request A
        # is fired with `is_async` through the stored procedure entry and
        # parks in the retry loop.
        leader.eval(
            """
            local host, port, user, password = ...
            local conn = require('net.box').connect(
                ('%s:%s'):format(host, port), {user = user, password = password})
            assert(conn.state == 'active', 'user connection state: ' .. conn.state)
            _G.__su_ddl_conn = conn
            _G.__su_ddl_fut = conn:call('.proc_sql_dispatch',
                {'CREATE TABLE stuck_ddl_isolated (id INTEGER PRIMARY KEY)', {}},
                {is_async = true})
        """,
            leader.host,
            leader.port,
            user,
            password,
        )
        log_crawler(leader, BACKOFF_LOG_LINE).wait_matched()

        # Request B, same connection: served while the parked request A is
        # elevated, so it must be denied - the access check runs with the
        # session's own user, not with the elevation of request A.
        probe_ok, probe_err = leader.eval("""
            local conn = _G.__su_ddl_conn
            local ok, res = pcall(conn.call, conn, '.proc_sql_dispatch',
                                  {'SELECT * FROM probe_hidden', {}})
            return {ok, tostring(res)}
        """)
        assert not probe_ok and "denied" in probe_err, (
            f"the second request could read probe_hidden: it ran elevated ({probe_err})"
        )
    finally:
        with suppress(Exception):
            follower.call("pico._inject_error", "BLOCK_APPLY_SCHEMA_CHANGE_TRANSACTION", False)
        with suppress(Exception):
            leader.sql("ALTER SYSTEM RESET governor_ddl_rpc_timeout", sudo=True)

    # Request A completes once the apply is unblocked.
    leader.eval("_G.__su_ddl_fut:wait_result(30)")
