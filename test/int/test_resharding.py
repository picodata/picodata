import time

import pytest

from conftest import (
    Cluster,
    Retriable,
)


class OfflineReplicaRejectsBucketCleanup(Exception):
    pass


@pytest.mark.parametrize(
    "offline_replica",
    [
        pytest.param(False, id="online-replica"),
        pytest.param(
            True,
            id="offline-replica-with-read-ref",
            marks=pytest.mark.xfail(
                strict=True,
                raises=OfflineReplicaRejectsBucketCleanup,
                reason="The offline replica rejects the replicated garbage transition while holding a read ref (see also https://git.picodata.io/core/picodata/-/work_items/3141)",
            ),
        ),
    ],
)
def test_resharding_sent_bucket_range_cleanup(cluster: Cluster, offline_replica: bool):
    # The cleanup phase of a bucket range transfer, end to end on a real
    # cluster: storage_1 has (supposedly) handed the data of buckets
    # [SENT_START, SENT_END] over to storage_2, and the range is "sent" in
    # _pico_bucket. Nothing produces "sent" ranges in production yet, so the
    # test puts the cluster into that state by hand, the same way the
    # simulation's `commit_sent_bucket_range` does, and lets the governor wake
    # up the masters.
    #
    # On the way it holds vshard refs which the cleanup must wait out, the
    # counterparts of simulation_storage_ref_holds_up_activation and
    # simulation_ro_ref_on_replica_blocks_bucket_gc: a storage ref on the
    # receiver and an "ro" bucket ref on the sender's replica.
    SENT_START, SENT_END = 1, 10
    tier = "storage"
    sender_rs, receiver_rs = "storage_1", "storage_2"

    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        default:
        storage:
            can_vote: false
            replication_factor: 2
            experimental_sharding_implementation: true
"""
    )
    leader = cluster.add_instance(tier="default", wait_online=True)

    # Wait until both replicasets are full, so that the initial distribution
    # splits the buckets between them.
    block = "BLOCK_INITIAL_BUCKET_DISTRIBUTION"
    leader.call("pico._inject_error", block, True)
    instances = {}
    for rs in [sender_rs, receiver_rs]:
        for i in [1, 2]:
            name = f"{rs}_{i}"
            instances[name] = cluster.add_instance(name=name, replicaset_name=rs, tier=tier, wait_online=False)
            instances[name].start()

    def check_ready():
        rows = leader.sql("SELECT state FROM _pico_replicaset WHERE tier = ?", tier)
        assert rows == [["ready"], ["ready"]]

    Retriable().call(check_ready)
    leader.call("pico._inject_error", block, False)
    cluster.wait_online()

    rows = leader.sql("SELECT * FROM _pico_bucket")
    assert rows == [
        [tier, 1, 1500, "active", sender_rs, None],
        [tier, 1501, 3000, "active", receiver_rs, None],
    ]

    def replicaset_info(rs):
        [[uuid, master, current, target]] = leader.sql(
            """SELECT uuid, current_master_name, current_bucket_state_version, target_bucket_state_version
               FROM _pico_replicaset WHERE name = ?""",
            rs,
        )
        assert current == target
        [replica] = [instances[f"{rs}_{i}"] for i in [1, 2] if f"{rs}_{i}" != master]
        return uuid, instances[master], replica, current

    sender_uuid, sender, sender_replica, sender_version = replicaset_info(sender_rs)
    receiver_uuid, receiver, _, receiver_version = replicaset_info(receiver_rs)
    [[tier_version]] = leader.sql(
        "SELECT target_bucket_state_version FROM _pico_tier WHERE name = ? AND current_bucket_state_version = target_bucket_state_version",
        tier,
    )

    #
    # Sharded data
    #
    leader.sql(
        f"CREATE TABLE t1 (id INT PRIMARY KEY, v TEXT) DISTRIBUTED BY (id) IN TIER {tier} WAIT APPLIED GLOBALLY",
    )
    leader.sql(
        f"""CREATE TABLE t2 (a TEXT, b INT, c INT, PRIMARY KEY (a, b))
            DISTRIBUTED BY (a) IN TIER {tier} WAIT APPLIED GLOBALLY""",
    )

    # Rows are put into explicit buckets directly on the masters: which bucket
    # a row hashes into doesn't matter here, only which bucket it's in.
    def insert_rows(instance, bucket_ids):
        instance.eval(
            """
            local bucket_ids = { ... }
            box.begin()
            for _, bucket_id in ipairs(bucket_ids) do
                box.space.t1:insert(box.space.t1:frommap({ id = bucket_id, bucket_id = bucket_id, v = 'x' }))
                for b = 1, 3 do
                    box.space.t2:insert(box.space.t2:frommap({
                        a = tostring(bucket_id), b = b, c = 0, bucket_id = bucket_id,
                    }))
                end
            end
            box.commit()
            """,
            *bucket_ids,
        )

    sent = list(range(SENT_START, SENT_END + 1))
    # Buckets next to the sent range on both sides of the transfer, which
    # must survive it.
    sender_kept = list(range(SENT_END + 1, SENT_END + 11))
    receiver_kept = list(range(1501, 1511))
    insert_rows(sender, sent + sender_kept)
    # The receiver's copy of the transferred data.
    insert_rows(receiver, sent + receiver_kept)

    def local_buckets(instance, start, end):
        return instance.eval(
            """
            local start, end_ = ...
            local res = {}
            for _, t in box.space._bucket:pairs({ start }, { iterator = 'GE' }) do
                if t.id > end_ then break end
                table.insert(res, { t.id, t.status })
            end
            return res
            """,
            start,
            end,
        )

    def bucket_ids_in(instance, table):
        bucket_ids = instance.eval(
            """
            local res = {}
            for _, t in box.space[...].index.bucket_id:pairs() do
                table.insert(res, t.bucket_id)
            end
            return res
            """,
            table,
        )
        return sorted(set(bucket_ids))

    #
    # Hold the refs. Both must be taken while the buckets are still writable:
    # vshard grants a storage ref only when all of an instance's buckets are,
    # and a reader can't take a new ref on a bucket which isn't readable.
    #
    # A storage ref is what a map-reduce request (e.g. a broadcast SQL read)
    # holds for its whole duration. It's bound to a session; a session id of
    # our own keeps it from going away with the connection which took it.
    storage_ref = dict(rid=1, sid=1_000_000)
    receiver.eval(
        """
        local rid, sid = ...
        local ok, err = require('vshard.storage.ref').add(rid, sid, 300)
        if not ok then error(err) end
        """,
        storage_ref["rid"],
        storage_ref["sid"],
    )
    # A reader of the first transferred bucket on the sender's replica.
    sender_replica.eval(
        """
        local ok, err = require('vshard.storage').bucket_refro(...)
        if not ok then error(err) end
        """,
        SENT_START,
    )

    if offline_replica:
        # Simulate lost reachability without restarting the replica and losing
        # the in-memory bucket ref. Report it offline as the failure detector would.
        leader.sql("ALTER SYSTEM SET governor_check_replication_error = false")
        sender_replica.call("pico._inject_error", "IGNORE_ALL_RAFT_MESSAGES", True)
        sender_replica.call("pico._inject_error", "SENTINEL_CONNECTION_POOL_CALL_FAILURE", True)
        sender_replica.eval("_G.saved_replication = box.cfg.replication; box.cfg{replication = {}}")
        leader.call(
            ".proc_update_instance_v2",
            [
                sender_replica.name,
                sender_replica.cluster_name,
                sender_replica.cluster_uuid,
                None,
                "Offline",
                None,
                False,
                None,
            ],
            "injected offline",
        )

        def check_replica_offline():
            _, (target, _) = sender.states(sender_replica)
            assert target == "Offline"

        Retriable().call(check_replica_offline)

    #
    # Mark the range "sending" on the sender and "receiving" on the receiver,
    # together with the local bucket state version the global version bump
    # below makes them current at.
    #
    def write_local_buckets(instance, state, peer_uuid, version):
        instance.eval(
            """
            local start, end_, state, peer_uuid, version = ...
            box.begin()
            for bucket_id = start, end_ do
                box.space._bucket:replace({ bucket_id, state, peer_uuid })
            end
            box.space._schema:replace({ 'local_bucket_state_version', version })
            box.commit()
            """,
            SENT_START,
            SENT_END,
            state,
            peer_uuid,
            version,
        )

    write_local_buckets(sender, "sending", receiver_uuid, sender_version + 1)
    write_local_buckets(receiver, "receiving", sender_uuid, receiver_version + 1)

    # Hold the sender right before it hands the range over in _pico_bucket,
    # to see the state in between.
    handover = "BLOCK_RESHARDING_BEFORE_ACTUALIZE_GLOBAL_STATES"
    sender.call("pico._inject_error", handover, True)

    #
    # The global half: one batch, bumping both replicasets' versions.
    #
    def version_bump(rs, version):
        return dict(
            table="_pico_replicaset",
            kind="update",
            key=[rs],
            ops=[
                ["=", "current_bucket_state_version", version + 1],
                ["=", "target_bucket_state_version", version + 2],
            ],
        )

    index, _, _ = cluster.batch_cas(
        [
            version_bump(sender_rs, sender_version),
            version_bump(receiver_rs, receiver_version),
            dict(
                table="_pico_tier",
                kind="update",
                key=[tier],
                ops=[["=", "target_bucket_state_version", tier_version + 1]],
            ),
            # [1, 1500] -> [1, 10] "sent" + [11, 1500] "active". The
            # simulation goes through "sending" first, but only the result
            # matters to the cleanup.
            dict(
                table="_pico_bucket",
                kind="update",
                key=[tier, SENT_START],
                ops=[
                    ["=", "bucket_id_end", SENT_END],
                    ["=", "state", "sent"],
                    ["=", "target_replicaset_name", receiver_rs],
                ],
            ),
            dict(
                table="_pico_bucket",
                kind="insert",
                tuple=[tier, SENT_END + 1, 1500, "active", sender_rs, None],
            ),
        ]
    )
    if offline_replica:
        sender.raft_wait_index(index)
        receiver.raft_wait_index(index)
    else:
        cluster.raft_wait_index(index)

    def sched_state(instance):
        return instance.eval(
            """
            local sched = require('vshard.storage.sched')
            return { move_queue = sched.move_queue, move_count = sched.move_count }
            """
        )

    #
    # The receiver can't activate its copy of the range while the storage
    # ref is held: it waits in vshard's move queue. The sender gets as far as
    # marking its copy "sent", where the read ref on its replica keeps it from
    # collecting it.
    #
    def check_held_up():
        assert sched_state(receiver) == dict(move_queue=1, move_count=0)
        assert local_buckets(sender, SENT_START, SENT_END) == [[b, "sent"] for b in sent]

    Retriable().call(check_held_up)
    # Give them a few rounds of the loop to prove they stay put.
    if not offline_replica:
        time.sleep(3)
        check_held_up()
    assert local_buckets(receiver, SENT_START, SENT_END) == [[b, "receiving"] for b in sent]
    for table in ["t1", "t2"]:
        assert bucket_ids_in(sender, table) == sent + sender_kept

    #
    # Once the storage ref is gone the receiver activates its copy and gives
    # the move lock back. The sender still can't collect its own.
    #
    receiver.eval(
        """
        local rid, sid = ...
        local ok, err = require('vshard.storage.ref').del(rid, sid)
        if not ok then error(err) end
        """,
        storage_ref["rid"],
        storage_ref["sid"],
    )

    def check_receiver_activated():
        assert local_buckets(receiver, SENT_START, SENT_END) == [[b, "active"] for b in sent]
        assert sched_state(receiver) == dict(move_queue=0, move_count=0)

    Retriable().call(check_receiver_activated)
    if not offline_replica:
        time.sleep(3)
        assert local_buckets(sender, SENT_START, SENT_END) == [[b, "sent"] for b in sent]
        for table in ["t1", "t2"]:
            assert bucket_ids_in(sender, table) == sent + sender_kept

        sender_replica.eval(
            """
            local ok, err = require('vshard.storage').bucket_unrefro(...)
            if not ok then error(err) end
            """,
            SENT_START,
        )

    #
    # Now the sender deletes its copy of the range, data first, but doesn't
    # hand it over yet.
    #
    def check_sender_collected():
        assert local_buckets(sender, SENT_START, SENT_END) == []

    Retriable().call(check_sender_collected)

    for table in ["t1", "t2"]:
        assert bucket_ids_in(sender, table) == sender_kept
    assert local_buckets(receiver, SENT_START, SENT_END) == [[b, "active"] for b in sent]
    rows = leader.sql("SELECT state FROM _pico_bucket WHERE tier_name = ? AND bucket_id_start = ?", tier, SENT_START)
    assert rows == [["sent"]]

    sender.call("pico._inject_error", handover, False)

    #
    # The range now belongs to the receiver, and every version is actualized.
    #
    def check_versions():
        # How many times each side bumps its version on the way is its own
        # business: the sender bumps it for its replicas to catch up with
        # before it asks them about read refs.
        for rs, version in [(sender_rs, sender_version), (receiver_rs, receiver_version)]:
            [[current, target]] = leader.sql(
                "SELECT current_bucket_state_version, target_bucket_state_version FROM _pico_replicaset WHERE name = ?",
                rs,
            )
            assert current == target
            assert current >= version + 2
        rows = leader.sql(
            "SELECT current_bucket_state_version, target_bucket_state_version FROM _pico_tier WHERE name = ?",
            tier,
        )
        assert rows == [[tier_version + 1, tier_version + 1]]

    Retriable().call(check_versions)

    rows = leader.sql("SELECT * FROM _pico_bucket")
    assert rows == [
        [tier, 1, 10, "active", receiver_rs, None],
        [tier, 11, 1500, "active", sender_rs, None],
        [tier, 1501, 3000, "active", receiver_rs, None],
    ]

    for table in ["t1", "t2"]:
        assert bucket_ids_in(receiver, table) == sent + receiver_kept
        assert bucket_ids_in(sender, table) == sender_kept

    if offline_replica:
        # Restore replication with the read ref still held. Only the specific
        # vshard rejection is an expected failure; setup and cleanup must pass.
        sender_replica.eval("box.cfg{replication = _G.saved_replication}")

        def check_replica_caught_up():
            messages = sender_replica.eval(
                """
                local messages = {}
                for _, peer in pairs(box.info.replication) do
                    if peer.upstream and peer.upstream.message then
                        table.insert(messages, peer.upstream.message)
                    end
                end
                return messages
                """
            )
            for message in messages:
                if "'garbage' bucket can't have any refs" in message:
                    raise OfflineReplicaRejectsBucketCleanup(message)
            assert local_buckets(sender_replica, SENT_START, SENT_END) == []

        Retriable(fatal=OfflineReplicaRejectsBucketCleanup).call(check_replica_caught_up)
        return

    # Replicas end up with what their masters have.
    def check_replicas():
        for rs in [sender_rs, receiver_rs]:
            first, second = instances[f"{rs}_1"], instances[f"{rs}_2"]
            assert local_buckets(first, 1, 3000) == local_buckets(second, 1, 3000)
            for table in ["t1", "t2"]:
                assert bucket_ids_in(first, table) == bucket_ids_in(second, table)
            version = first.eval("return box.space._schema:get('local_bucket_state_version')[2]")
            assert version == second.eval("return box.space._schema:get('local_bucket_state_version')[2]")

    Retriable().call(check_replicas)
