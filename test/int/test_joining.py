import pytest
import uuid

from conftest import (
    Cluster,
    CommandFailed,
    Instance,
    Retriable,
    TarantoolError,
    log_crawler,
    ProcessDead,
)


@pytest.fixture
def cluster2(cluster: Cluster):
    cluster.deploy(instance_count=2)
    return cluster


@pytest.fixture
def cluster3(cluster: Cluster):
    cluster.deploy(instance_count=3)
    return cluster


def raft_join(
    instance: Instance,
    cluster_name: str,
    instance_name: str,
    uuid: str,
    timeout_seconds: float | int,
    failure_domain: dict[str, str] = dict(),
):
    replicaset_name = None
    # Workaround slow address resolving. Intentionally use
    # invalid address format to eliminate blocking DNS requests.
    # See https://git.picodata.io/picodata/picodata/tarantool-module/-/issues/81
    address = f"nowhere/{instance_name}"
    pg_address = f"pg_nowhere/{instance_name}"
    picodata_version = instance.call(".proc_version_info")["picodata_version"]
    return instance.call(
        ".proc_raft_join",
        cluster_name,
        instance_name,
        replicaset_name,
        address,
        pg_address,
        failure_domain,
        instance.tier if instance.tier is not None else "default",
        picodata_version,
        uuid,
        timeout=timeout_seconds,
    )


def replicaset_name(instance: Instance):
    return instance.eval("return box.space._pico_instance:get(...).replicaset_name", instance.name)


def count_instances_by_uuid(instance, uuid_str: str) -> int:
    return instance.sql('SELECT COUNT(*) FROM _pico_instance WHERE "uuid" = ?', uuid_str)[0][0]


def test_request_follower(cluster2: Cluster):
    i1, i2 = cluster2.instances
    i2.assert_raft_status("Follower")

    generated_uuid = str(uuid.uuid4())
    actual = raft_join(
        instance=i2,
        cluster_name=cluster2.name,
        instance_name="fake-0",
        uuid=generated_uuid,
        timeout_seconds=1,
    )
    # Even though a follower is called new instance is joined successfully
    assert actual["instance"]["raft_id"] == 3


def test_discovery(cluster3: Cluster):
    i1, i2, i3 = cluster3.instances

    # make sure i1 is leader
    cluster3.wait_leader_elected()

    # change leader via transfer (check_quorum prevents forced campaign
    # against an active leader)
    i1.raft_transfer_leadership(i2.raft_id)

    # Wait until i1 knows that i2 is elected to reduce test flakiness
    # (proc_discover may return an error during raft leader elections).
    Retriable().call(i1.assert_raft_status, "Follower", i2.raft_id)

    def req_discover(instance: Instance) -> dict:
        request = dict(tmp_id="unused", peers=["test:3301"], can_vote=True, votable_peers=[])
        request_to = instance.iproto_listen
        return instance.call(".proc_discover", request, request_to)

    # Run discovery against `--instance i1`.
    # It used to be a bootstrap leader, but now it's just a follower.
    assert req_discover(i1) == {"Done": {"NonLeader": {"leader": i2.iproto_listen}}}

    # add instance
    i4 = cluster3.add_instance(peers=[i1.iproto_listen])
    i4.assert_raft_status("Follower", leader_id=i2.raft_id)

    # Run discovery against `--instance i3`.
    # It has performed a rebootstrap after discovery,
    # and now has the discovery module uninitialized.
    assert req_discover(i3) == {"Done": {"NonLeader": {"leader": i2.iproto_listen}}}

    # add instance
    i5 = cluster3.add_instance(peers=[i3.iproto_listen])
    i5.assert_raft_status("Follower", leader_id=i2.raft_id)


def test_parallel(cluster3: Cluster):
    i1, i2, i3 = cluster3.instances

    # Make sure cluster is ready
    cluster3.wait_leader_elected()
    i2.assert_raft_status("Follower", leader_id=i1.raft_id)
    i3.assert_raft_status("Follower", leader_id=i1.raft_id)

    # Kill i1. With check_quorum, advance the raft clock on surviving
    # instances to trigger an immediate election.
    i1.terminate()
    for i in [i2, i3]:
        i.call("pico.raft_tick", 100)

    new_leader = cluster3.wait_leader_elected([i2, i3])

    # Add instance with the first instance being i1
    i4 = cluster3.add_instance(peers=[i1.iproto_listen, i2.iproto_listen, i3.iproto_listen])
    i4.assert_raft_status("Follower", leader_id=new_leader.raft_id)


def test_basic_replication_setup(cluster: Cluster):
    cluster.deploy(instance_count=2, init_replication_factor=2, service_password="secret")
    i1, i2 = cluster.instances

    assert i1.replicaset_uuid() == i2.replicaset_uuid()

    def check_replicated(instance):
        box_replication = instance.eval("return box.cfg.replication")
        assert sorted(box_replication, key=lambda d: d["uri"]) == [
            {"uri": f"pico_service:secret@{addr}"} for addr in [i1.iproto_listen, i2.iproto_listen]
        ], instance

    for instance in cluster.instances:
        raft_instance = instance.eval("return box.space._pico_instance:get(...):tomap()", instance.name)
        space_cluster = instance.call("box.space._cluster:select")

        expected = {
            "name": instance.name,
            "uuid": instance.eval("return box.info.uuid"),
            "raft_id": instance.raft_id,
            "replicaset_name": "default_1",
            "replicaset_uuid": instance.eval("return box.info.cluster.uuid"),
            "current_state": ["Online", 1],
            "target_state": ["Online", 1],
            "failure_domain": dict(),
            "tier": "default",
        }
        assert {k: v for k, v in raft_instance.items() if k in expected} == expected

        assert space_cluster == [
            [1, i1.uuid()],
            [2, i2.uuid()],
        ]

        Retriable().call(check_replicated, instance)

    # It doesn't affect replication setup
    # but speeds up the test by eliminating failover.
    cluster.wait_leader_elected()

    i2.assert_raft_status("Follower")
    i2.restart()
    Retriable().call(check_replicated, i2)

    i2.wait_online()
    i1.raft_transfer_leadership(i2.raft_id)

    i1.assert_raft_status("Follower")
    i1.restart()
    Retriable().call(check_replicated, i1)


def test_tier_replication_factor(cluster: Cluster):
    i1 = cluster.add_instance(init_replication_factor=2)
    cluster.add_instance()
    cluster.add_instance()

    replicaset_names = i1.eval(
        """
        return box.space._pico_instance:pairs()
            :map(function(instance)
                return instance.replicaset_name
            end)
            :totable()
    """
    )

    assert set(replicaset_names) == {"default_1", "default_2"}


def test_cluster_name_mismatch(instance: Instance):
    wrong_cluster_name = "wrong-cluster-name"

    assert instance.cluster_name != wrong_cluster_name

    with pytest.raises(TarantoolError) as e:
        raft_join(
            instance=instance,
            cluster_name=wrong_cluster_name,
            instance_name="whatever",
            uuid=instance.uuid(),
            timeout_seconds=1,
        )
    assert e.value.args[:2] == (
        "Other",
        f'cluster_name mismatch: cluster_name of the instance = "wrong-cluster-name", cluster_name of the cluster = "{instance.cluster_name}"',  # noqa: E501
    )


@pytest.mark.xfail(
    run=False,
    reason=(
        "failed reading instance with id `3`: instance with id 3 not found, "
        "thread 'main' panicked, src/traft/node.rs:1515:17"
    ),
)
def test_rebootstrap_follower(cluster3: Cluster):
    # Scenario: rebootstrap a follower in a cluster of 3+
    #   Given a cluster of 3 instances
    #   When i3 is down
    #   And i3 data dir is removed
    #   And i3 started with same command-line arguments as first time
    #   Then i3 should become a follower

    i1, i2, i3 = cluster3.instances
    i3.restart(remove_data=True)
    i3.wait_online()
    i3.assert_raft_status("Follower")

    # git.picodata.io: #114
    assert i1.terminate() == 0


def test_separate_clusters(cluster: Cluster):
    # See https://git.picodata.io/picodata/picodata/picodata/-/issues/680
    #
    # Despite two instances are added to the same cluster, we
    # intentionally clear peers so that `picodata run` is called without
    # `--peer` option specified. As a result two instances form their
    # own clusters and don't interact at all.
    #
    i1a = cluster.add_instance(wait_online=False)
    i1b = cluster.add_instance(wait_online=False)

    i1a.peers.clear()
    i1b.peers.clear()

    i1a.start()
    i1b.start()

    i1a.wait_online()
    i1b.wait_online()

    i1a_info = i1a.call(".proc_instance_info")
    i1b_info = i1b.call(".proc_instance_info")

    # We expect both instances to have raft_id 1, that means they form
    # separate clusters
    assert i1a_info["raft_id"] == 1
    assert i1b_info["raft_id"] == 1

    # See https://git.picodata.io/picodata/picodata/picodata/-/issues/390
    # Despite instance_name and replicaset_name are the same, their uuids differ

    assert i1a_info["name"] == "default_1_1"
    assert i1b_info["name"] == "default_1_1"
    assert i1a_info["uuid"] != i1b_info["uuid"]

    assert i1a_info["replicaset_name"] == "default_1"
    assert i1b_info["replicaset_name"] == "default_1"
    assert i1a_info["replicaset_uuid"] != i1b_info["replicaset_uuid"]


def test_join_without_explicit_instance_name(cluster: Cluster):
    # Scenario: bootstrap single instance without explicitly given instance name
    #   Given no instances started
    #   When two instances starts without instance_name given
    #   Then the one of the instances became Leader with instance name=1
    #   And the second one of the became Follower with instance name 2

    # don't generate instance_names so that the Leader
    # chooses ones for them when they join
    i1 = cluster.add_instance()
    i2 = cluster.add_instance()

    i1.assert_raft_status("Leader")
    assert i1.name == "default_1_1"
    i2.assert_raft_status("Follower")
    assert i2.name == "default_2_1"


def test_failure_domains(cluster: Cluster):
    i1 = cluster.add_instance(failure_domain=dict(planet="Earth"), init_replication_factor=2)
    i1.assert_raft_status("Leader")
    assert replicaset_name(i1) == "default_1"

    assert i1.cluster_name

    generated_uuid = str(uuid.uuid4())
    with pytest.raises(TarantoolError, match="missing failure domain names: PLANET"):
        raft_join(
            instance=i1,
            cluster_name=i1.cluster_name,
            instance_name="x1",
            uuid=generated_uuid,
            failure_domain=dict(os="Arch"),
            timeout_seconds=1,
        )

    i2 = cluster.add_instance(failure_domain=dict(planet="Mars", os="Arch"))
    i2.assert_raft_status("Follower", leader_id=i1.raft_id)
    assert replicaset_name(i2) == "default_1"

    generated_uuid2 = str(uuid.uuid4())
    with pytest.raises(TarantoolError, match="missing failure domain names: OS"):
        raft_join(
            instance=i1,
            cluster_name=i1.cluster_name,
            instance_name="x1",
            uuid=generated_uuid2,
            failure_domain=dict(planet="Venus"),
            timeout_seconds=1,
        )

    i3 = cluster.add_instance(failure_domain=dict(planet="Venus", os="BSD"))
    i3.assert_raft_status("Follower", leader_id=i1.raft_id)
    assert replicaset_name(i3) == "default_2"


def test_reconfigure_failure_domains(cluster: Cluster):
    i1 = cluster.add_instance(failure_domain=dict(planet="Earth"), init_replication_factor=2)
    i1.assert_raft_status("Leader")
    assert replicaset_name(i1) == "default_1"

    i2 = cluster.add_instance(failure_domain=dict(planet="Mars"))
    assert replicaset_name(i2) == "default_1"

    i2.terminate()
    # fail to start without needed domain subdivisions
    i2.failure_domain = dict(owner="Bob")
    i2.fail_to_start()

    i2.terminate()
    i2.failure_domain = dict(planet="Earth", owner="Bob")
    i2.start()
    i2.wait_online()
    # replicaset doesn't change automatically
    assert replicaset_name(i2) == "default_1"

    i2.terminate()
    # fail to remove domain subdivision
    i2.failure_domain = dict(planet="Mars")
    i2.fail_to_start()


def test_fail_to_join(cluster: Cluster):
    # Check scenarios in which instances fail to join the cluster for different
    # reasons

    i1 = cluster.add_instance(failure_domain=dict(owner="Tom"))

    # Cluster has a required failure domain,
    # so instance without the required failure domain cannot join
    # and therefore exits with failure
    cluster.fail_to_add_instance(failure_domain=dict())

    # An instance with the given instance_name is already present in the cluster
    # so this instance cannot join
    # and therefore exits with failure
    assert i1.name is not None
    cluster.fail_to_add_instance(name=i1.name, failure_domain=dict(owner="Jim"))

    # Tiers in cluster: storage
    # instance with unexisting tier cannot join and therefore exits with failure
    assert i1.name is not None
    cluster.fail_to_add_instance(tier="noexistent_tier")

    joined_instances = i1.eval(
        """
        return box.space._pico_instance:pairs()
            :map(function(instance)
                return { instance.name, instance.raft_id }
            end)
            :totable()
    """
    )
    assert {tuple(i) for i in joined_instances} == {(i1.name, i1.raft_id)}


def test_pico_service_invalid_existing_password(cluster: Cluster):
    password = "secret"
    i1 = cluster.add_instance(wait_online=False, service_password=password)
    i1.start()
    i1.wait_online()

    i2 = cluster.add_instance(wait_online=False)
    lc = log_crawler(i2, "User not found or supplied credentials are invalid")
    i2.start()
    # i2 blocks on the "discovery" stage, because only pico_service is allowed
    # to call .proc_discover, but i2 doesn't know the password.
    #
    # And we don't exit from "discovery" stage on error
    lc.wait_matched()
    i2.terminate()

    # Now i2 knows the password so it successfully joins
    i2.set_service_password(password)
    i2.start()
    i2.wait_online()
    i2.terminate()

    # # i2 forgets the password again, and now it should error during discovery,
    # # because self activation fails
    i2.set_service_password("wrongpassword")
    lc.matched = False
    i2.fail_to_start()
    lc.wait_matched()


def test_pico_service_invalid_requirements_password(cluster: Cluster):
    i1 = cluster.add_instance(wait_online=False)

    invalid_password = ""
    i1.set_service_password(invalid_password)
    i1.fail_to_start(expected_log="CRITICAL: service password cannot be empty")

    # manually overwrite the file with a non-ascii password
    assert i1.service_password_file
    with open(i1.service_password_file, "wb") as f:
        f.write(b"\x80")
    i1.fail_to_start(expected_log="CRITICAL: service password must be encoded as utf-8")

    invalid_password = "\n\n"
    i1.set_service_password(invalid_password)
    i1.fail_to_start(expected_log="CRITICAL: service password cannot start with a newline character")

    invalid_password = "\n\nnothing"
    i1.set_service_password(invalid_password)
    i1.fail_to_start(expected_log="CRITICAL: service password cannot start with a newline character")

    invalid_password = "hello\n\nworld"
    i1.set_service_password(invalid_password)
    i1.fail_to_start(expected_log="CRITICAL: service password cannot be split into multiple lines")

    invalid_password = "€"
    i1.set_service_password(invalid_password)
    i1.fail_to_start(expected_log="CRITICAL: service password characters must be within ascii range")

    invalid_password = "s3cr3t@M3ss4g3"
    i1.set_service_password(invalid_password)
    i1.fail_to_start(expected_log="CRITICAL: service password characters must be alphanumeric")


def test_join_with_duplicate_instance_name(cluster: Cluster):
    same_replicaset = "r1"
    cluster.set_service_password("secret")

    leader = cluster.add_instance(replicaset_name=same_replicaset, wait_online=False)
    # Quorum helper
    cluster.add_instance(replicaset_name=same_replicaset, wait_online=False)
    cluster.wait_online()

    namesakes = []
    log_crawlers = []
    for _ in range(5):
        i = cluster.add_instance(
            wait_online=False,
            name="original-name",
            replicaset_name=same_replicaset,
        )
        lc = log_crawler(i, "`original-name` is already joined")
        log_crawlers.append(lc)
        namesakes.append(i)

    for i in namesakes:
        i.start()

    sole_survivor = None
    for i, lc in zip(namesakes, log_crawlers):
        try:
            i.wait_online()
            assert sole_survivor is None
            sole_survivor = i
        except ProcessDead:
            assert lc.matched
    assert sole_survivor

    cluster.expel(sole_survivor, leader, force=True)

    #
    # After the instance got expelled it's ok to join a new one with the same name
    #
    namesakes = []
    log_crawlers = []
    for _ in range(5):
        i = cluster.add_instance(
            wait_online=False,
            name="original-name",
            replicaset_name=same_replicaset,
        )
        lc = log_crawler(i, "`original-name` is already joined")
        log_crawlers.append(lc)
        namesakes.append(i)

    for i in namesakes:
        i.start()

    sole_survivor = None
    for i, lc in zip(namesakes, log_crawlers):
        try:
            i.wait_online()
            assert sole_survivor is None
            sole_survivor = i
        except ProcessDead:
            lc.wait_matched()
    assert sole_survivor


def test_tier_mismatch_while_joining_by_the_same_replicaset_name(cluster: Cluster):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        default:
        router:
"""
    )
    _ = cluster.add_instance(replicaset_name="r1")
    _ = cluster.add_instance(replicaset_name="r2")

    instance = cluster.add_instance(replicaset_name="r2", tier="router", wait_online=False)

    msg = "tier mismatch: requested replicaset 'r2' is from tier 'default', but specified tier is 'router'"  # noqa E501

    lc = log_crawler(instance, msg)
    with pytest.raises(
        ProcessDead,
    ):
        instance.start()
        instance.wait_online()

    lc.wait_matched()


def test_proc_raft_join_is_idempotent(cluster: Cluster):
    """Calling .proc_raft_join multiple times with the same UUID should not
    create duplicates and should return the same record."""

    cluster.deploy(instance_count=1)
    leader = cluster.instances[0]

    instance = cluster.add_instance()
    instance.assert_raft_status("Follower", leader_id=leader.raft_id)

    instance_uuid = instance.uuid()

    assert count_instances_by_uuid(leader, instance_uuid) == 1

    instance.terminate()

    for i in range(3):
        result = raft_join(
            instance=leader,
            cluster_name=cluster.name,
            instance_name=str(instance.name),
            uuid=instance_uuid,
            timeout_seconds=1,
        )
        assert result["instance"]["uuid"] == instance_uuid

    assert count_instances_by_uuid(leader, instance_uuid) == 1


def test_proc_raft_join_fails_for_alive_instance(cluster: Cluster):
    """Calling .proc_raft_join for an alive instance should return an error."""

    cluster.deploy(instance_count=1)
    leader = cluster.instances[0]

    instance = cluster.add_instance()
    instance.assert_raft_status("Follower", leader_id=leader.raft_id)

    instance_uuid = instance.uuid()

    cluster.wait_has_states(instance, "Online", "Online")

    assert count_instances_by_uuid(leader, instance_uuid) == 1

    with pytest.raises(TarantoolError) as exc:
        raft_join(
            instance=leader,
            cluster_name=cluster.name,
            instance_name=str(instance.name),
            uuid=instance_uuid,
            timeout_seconds=1,
        )

    assert "is not in Offline state" in str(exc.value)

    assert count_instances_by_uuid(leader, instance_uuid) == 1


def test_retry_join_on_blocked_proc_raft_join(cluster: Cluster):
    cluster.deploy(instance_count=1)
    leader = cluster.instances[0]

    leader.call("pico._inject_error", "BLOCK_PROC_RAFT_JOIN", True)

    joining_instance = cluster.add_instance(wait_online=False)

    retry_lc = log_crawler(joining_instance, "join request timed out after")
    joining_instance.start()

    retry_lc.wait_matched()

    leader.call("pico._inject_error", "BLOCK_PROC_RAFT_JOIN", False)

    joining_instance.wait_online()
    joining_instance.assert_raft_status("Follower", leader_id=leader.raft_id)

    assert count_instances_by_uuid(leader, joining_instance.uuid()) == 1


def test_membership_inconsistency_at_raft_rejoin(cluster: Cluster):
    """
    1) make a cluster of one instance
    2) create follower candidate to be joined
    3) initiate raft join procedure
    4) after sending raft join from follower candidate, kill it before getting a response from leader
    5) check if follower candidate's instance uuid was noticed by a leader
    6) try to revive and rejoin killed follower candidate, but now successfully
    """
    leader_member_instance_name = "i_am_leader"
    leader_member = cluster.add_instance(name=leader_member_instance_name, wait_online=True)

    follower_candidate_instance_name = "i_am_candidate"
    follower_candidate = cluster.add_instance(name=follower_candidate_instance_name, wait_online=False)

    error_injection = "EXIT_AFTER_RPC_PROC_RAFT_JOIN"
    lc = log_crawler(follower_candidate, error_injection)

    follower_candidate.env[f"PICODATA_ERROR_INJECTION_{error_injection}"] = "1"
    follower_candidate.fail_to_start()

    # Make sure the error injection was triggered
    lc.wait_matched()

    current_cluster_members = leader_member.sql(
        """
        SELECT
            name
        FROM
            _pico_instance
        ORDER BY
            name
        """,
    )
    assert current_cluster_members == sorted([[leader_member_instance_name], [follower_candidate_instance_name]])

    leader_member_instance_uuid = leader_member.uuid()
    instance_uuid_select_result = leader_member.sql(
        """
        SELECT
            uuid
        FROM
            _pico_instance
        WHERE
            name=?
        """,
        follower_candidate_instance_name,
    )
    assert instance_uuid_select_result
    follower_candidate_instance_uuid = instance_uuid_select_result[0][0]
    assert follower_candidate_instance_uuid

    del follower_candidate.env[f"PICODATA_ERROR_INJECTION_{error_injection}"]

    # A corner case from https://git.picodata.io/core/picodata/-/issues/2077
    error_injection = "EXIT_AFTER_REBOOTSTRAP_BEFORE_STORAGE_INIT_IN_START_JOIN"
    lc = log_crawler(follower_candidate, error_injection)

    follower_candidate.env[f"PICODATA_ERROR_INJECTION_{error_injection}"] = "1"
    follower_candidate.fail_to_start()

    # Instance uuid was saved to the file
    instance_uuid_filepath = follower_candidate.instance_dir / "instance_uuid"
    instance_uuid_from_file = instance_uuid_filepath.open().read()
    assert follower_candidate_instance_uuid == instance_uuid_from_file

    # Make sure the error injection was triggered
    lc.wait_matched()

    # Remove all error injections, now the instance should successfully join
    del follower_candidate.env[f"PICODATA_ERROR_INJECTION_{error_injection}"]
    follower_candidate.start()
    follower_candidate.wait_online()

    current_cluster_members = leader_member.sql(
        """
        SELECT
            name, uuid
        FROM
            _pico_instance
        ORDER BY
            name
        """,
    )
    assert current_cluster_members == sorted(
        [
            [leader_member_instance_name, leader_member_instance_uuid],
            [follower_candidate_instance_name, follower_candidate_instance_uuid],
        ]
    )

    current_joining_raft_state = follower_candidate.eval(
        """
        return box.space._raft_state:get("join_state").value
        """
    )
    assert current_joining_raft_state == "confirm"

    # Instance uuid was removed automatically after successful boot
    assert not instance_uuid_filepath.exists()


@pytest.mark.skip_asan("Instance startup timeout (10s) is too short under ASan overhead")
def test_entrypoint_message_size(cluster: Cluster):
    leader = cluster.add_instance(wait_online=True)

    N = 100000

    # Simulate having a huge cluster of 5000 instances
    leader.eval(
        """
        local N = ...
        -- Start a 3, because 1 and 2 are the real instances
        for i = 3,N do
            box.space._pico_peer_address:put {i, string.format("prefix-%d-postfix.some.domains.su", i), "iproto"}
        end
        """,
        N,
    )

    # When a new instance is joined we send it the whole dump of
    # _pico_peer_address table. That response is then written into a file
    # and used after we restart with a clean slate. This means that we can have
    # a very very large number of instances in the cluster before the entrypoint
    # file becomes the bottleneck.
    #
    # This test checks that we can handle at least `N` entries in _pico_peer_address.
    #
    # However we really should just stop dumping the whole _pico_peer_address
    # on join. See https://git.picodata.io/core/picodata/-/issues/2349
    joiner = cluster.add_instance(wait_online=True)

    # Sanity check
    # NOTE: using LUA because because data was inserted circumventing picodata's
    # SQL engine, and using tarantool's SQL we get a "Reached a limit on max
    # executed vdbe opcodes" error.
    count = joiner.eval(
        """
        local N = 0
        for _, tuple in box.space._pico_peer_address:pairs() do
            if tuple.connection_type == 'iproto' then
                N = N + 1
            end
        end
        return N
        """
    )
    assert count == N


def test_increase_replication_factor(cluster: Cluster):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        arbiter:
            can_vote: true
            replication_factor: 1
        storage:
            can_vote: false
            replication_factor: 1
        """
    )

    arbiter_1 = cluster.add_instance(wait_online=False, tier="arbiter")
    arbiter_2 = cluster.add_instance(wait_online=False, tier="arbiter")
    storage_1 = cluster.add_instance(wait_online=False, tier="storage")
    storage_2 = cluster.add_instance(wait_online=False, tier="storage")

    cluster.wait_online()
    # A replica joining during rebalancing can receive a synchronous _bucket
    # write without its CONFIRM and stall at its first checkpoint.
    # See https://git.picodata.io/core/picodata/-/work_items/3009 for the same race on _cluster.
    cluster.wait_until_buckets_balanced()

    # Every instance is in it's own replicaset because of the replication_factor
    assert arbiter_1.replicaset_name != arbiter_2.replicaset_name
    assert storage_1.replicaset_name != storage_2.replicaset_name

    # Update replication_factor for all tiers at once
    res = arbiter_1.sql("UPDATE _pico_tier SET replication_factor = 2")
    # We had 2 tiers, all of them now have a changed replication_factor
    assert res["row_count"] == 2

    arbiter_3 = cluster.add_instance(wait_online=False, tier="arbiter")
    arbiter_4 = cluster.add_instance(wait_online=False, tier="arbiter")
    storage_3 = cluster.add_instance(wait_online=False, tier="storage")
    storage_4 = cluster.add_instance(wait_online=False, tier="storage")

    cluster.wait_online()

    # New instances are added to existing replicasets (new replication_factor is effective)
    assert arbiter_3.replicaset_name != arbiter_4.replicaset_name
    assert arbiter_3.replicaset_name in [arbiter_1.replicaset_name, arbiter_2.replicaset_name]
    assert arbiter_4.replicaset_name in [arbiter_1.replicaset_name, arbiter_2.replicaset_name]

    # New instances are added to existing replicasets (new replication_factor is effective)
    assert storage_3.replicaset_name != storage_4.replicaset_name
    assert storage_3.replicaset_name in [storage_1.replicaset_name, storage_2.replicaset_name]
    assert storage_4.replicaset_name in [storage_1.replicaset_name, storage_2.replicaset_name]


def test_no_failover_during_master_bootstrap(cluster: Cluster):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        arbiter:
            can_vote: true
            replication_factor: 1
        storage:
            can_vote: false
            replication_factor: 3
        """
    )

    cluster.add_instance(wait_online=False, tier="arbiter")
    cluster.add_instance(wait_online=False, tier="arbiter")
    cluster.wait_online()

    error_injection_for_all = "PICODATA_ERROR_INJECTION_USE_SHORT_REPLICATION_CONNECT_TIMEOUT"

    storage_1 = cluster.add_instance(wait_online=False, tier="storage", replicaset_name="r1")
    error_injection = "STALL_BEFORE_UPDATE_OUR_STATE_TO_ONLINE"  # stall for 5 sec
    lc = log_crawler(storage_1, error_injection)
    storage_1.env[f"PICODATA_ERROR_INJECTION_{error_injection}"] = "1"
    storage_1.env[error_injection_for_all] = "1"
    storage_1.start()
    lc.wait_matched()

    storage_2 = cluster.add_instance(wait_online=False, tier="storage", replicaset_name="r1")
    error_injection = "STALL_BEFORE_STORAGE_INIT_IN_START_JOIN"  # stall for 10 sec
    lc = log_crawler(storage_2, error_injection)
    storage_2.env[f"PICODATA_ERROR_INJECTION_{error_injection}"] = "1"
    storage_2.env[error_injection_for_all] = "1"
    storage_2.start()
    lc.wait_matched()

    storage_3 = cluster.add_instance(wait_online=False, tier="storage", replicaset_name="r1")
    storage_3.env[error_injection_for_all] = "1"
    storage_3.start_and_wait()

    storage_1.wait_online()
    storage_2.wait_online()

    assert storage_1.replicaset_master_name() == storage_1.name


def test_concurrent_join_does_not_fail_with_bootstrap_connection_error(cluster: Cluster):
    error_injection_for_all = "PICODATA_ERROR_INJECTION_USE_SHORT_REPLICATION_CONNECT_TIMEOUT"
    leader = cluster.add_instance(name="leader", wait_online=False)
    leader.env[error_injection_for_all] = "1"
    leader.start_and_wait()
    # For quorum
    quorum = cluster.add_instance(name="quorum", wait_online=False, replicaset_name=leader.replicaset_name)
    quorum.env[error_injection_for_all] = "1"
    quorum.start_and_wait()

    lagger = cluster.add_instance(name="lagger", wait_online=False, replicaset_name=leader.replicaset_name)
    error_injection = "STALL_BEFORE_STORAGE_INIT_IN_START_JOIN"
    lc = log_crawler(lagger, error_injection)
    lagger.env[f"PICODATA_ERROR_INJECTION_{error_injection}"] = "1"
    lagger.env[error_injection_for_all] = "1"
    lagger.start()
    lc.wait_matched()

    control_1 = cluster.add_instance(name="control_1", wait_online=False, replicaset_name=leader.replicaset_name)
    control_1.env[error_injection_for_all] = "1"
    control_2 = cluster.add_instance(name="control_2", wait_online=False, replicaset_name=leader.replicaset_name)
    control_2.env[error_injection_for_all] = "1"
    control_1.start_and_wait()
    control_2.start_and_wait()

    # cannot reach this if we get error ER_BOOTSTRAP_CONNECTION_NOT_TO_ALL
    lagger.wait_online()


# Instance with name that follows the standard naming scheme:
#     <replicaset_name>_<n>
# ...should prefer joining that replicaset over any other.
#
# See <https://git.picodata.io/core/picodata/issues/2320>.
def test_join_prefers_replicaset_matching_instance_name(cluster: Cluster):
    # XXX: Both replicasets should have a room for exactly one replica.
    cluster.add_instance(replicaset_name="default_1", init_replication_factor=2)
    cluster.add_instance(replicaset_name="default_2", init_replication_factor=2)

    # Instance name matches replicaset "default_2" and replicaset has
    # enough room for a new instance -> should join it respectively.
    r2_i2 = cluster.add_instance(name="default_2_2")
    assert r2_i2.replicaset_name == "default_2"

    # Instance name matches replicaset "default_2" and replicaset has NOT
    # enough room for a new instance -> instance is always allowed to join
    # the replicaset it explicitly asked for, and according to naming scheme
    # it should join it nevertheless.
    r2_i3 = cluster.add_instance(name="default_2_3")
    assert r2_i3.replicaset_name == "default_2"

    # Instance name does not match any existing replicaset -> fallback
    # to the default selection (which picks "default_1" since it's the
    # only one with room left on initial replication factor option).
    r1_i2 = cluster.add_instance(name="unrelated_name")
    assert r1_i2.replicaset_name == "default_1"

    # Verify all of the steps above related to the "default_1" replicaset.
    r1_all = cluster.leader().sql(
        """
        SELECT name
        FROM _pico_instance
        WHERE replicaset_name = 'default_1';
        """,
    )
    assert sorted(r1_all) == [["default_1_1"], ["unrelated_name"]]

    # Verify all of the steps above related to the "default_2" replicaset.
    r2_all = cluster.leader().sql(
        """
        SELECT name
        FROM _pico_instance
        WHERE replicaset_name = 'default_2';
        """,
    )
    assert sorted(r2_all) == [["default_2_1"], ["default_2_2"], ["default_2_3"]]

    # Set up a replicaset which is in the process of being expelled.
    r3_i1 = cluster.add_instance(name="default_3_1")
    assert r3_i1.replicaset_name == "default_3"

    # Terminate the sole (hence master) instance of "default_3" so that
    # expelling it gets stuck in the "to-be-expelled" state instead of
    # immediately finalizing (it cannot confirm while "Offline").
    r3_i1.terminate()
    with pytest.raises(expected_exception=CommandFailed):
        cluster.expel(r3_i1, force=True, timeout=1)
    cluster.wait_governor_status("transfer buckets from replicaset")
    [[r3_state]] = cluster.leader().sql(
        """
        SELECT state
        FROM _pico_replicaset
        WHERE name = 'default_3'
        """,
    )
    assert r3_state == "to-be-expelled"

    # Instance name matches replicaset "default_3" naming scheme, but the
    # replicaset is being expelled -> must not join it, even though the name
    # matches, and instead fall back to the default selection, which creates
    # a brand new replicaset since none of the existing ones have room.
    #
    # XXX: We do not use `wait_online=True` here, because that would also
    # call `Instance.wait_online` method, which blocks until the instance's
    # grade becomes "Online" - and that never happens in this scenario. The
    # governor is currently busy transferring buckets away from "default_3" (see
    # `Cluster.wait_governor_status` call above), and that step has a higher
    # priority than activating newly joined instances, so the governor won't
    # get around to onlining "default_3_2" until "default_3" is fully expelled,
    # which we don't wait for in this test. What we actually care about here -
    # which replicaset the instance got assigned to - is decided synchronously
    # during the join request, before the instance ever reaches "Online". So
    # we start the instance ourselves and poll instance info procedure (which
    # only requires the instance to be reachable via IPROTO) instead of waiting
    # for a grade that will never arrive. The same workaround is used in
    # `test_join_replicaset_after_expel` for exactly the same reason.
    r4_i1 = cluster.add_instance(name="default_3_2", wait_online=False)
    r4_i1.start()
    Retriable().call(r4_i1.instance_info)
    assert r4_i1.replicaset_name == "default_4"


def test_non_voter_peer(cluster: Cluster):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        arbiter:
            can_vote: true
        storage:
            can_vote: false
        """
    )

    voter = cluster.add_instance(wait_online=False, tier="arbiter")
    non_voter = cluster.add_instance(wait_online=False, tier="storage")

    assert non_voter.iproto_listen

    # Both instances have a non-voter instance in their `--peer` option
    voter.peers = [non_voter.iproto_listen]
    non_voter.peers = [non_voter.iproto_listen]

    # Cluster still successfully bootstraps, because instances share their own
    # addresses, and a voter instance if there is one is eventually chosen leader
    cluster.wait_online()

    # Sanity check that the voter for elected leader
    assert cluster.leader() == voter


def test_sentinel_does_not_panic_on_long_activation_wait(cluster: Cluster):
    cluster.add_instance(name="leader")

    instance = cluster.add_instance(name="instance", wait_online=False)
    instance.env["PICODATA_ERROR_INJECTION_SELF_ACTIVATION_WAITING_TIMEOUT"] = "1"
    instance.env["PICODATA_ERROR_INJECTION_DELAY_BEFORE_APPLYING_RAFT_ENTRY"] = "0.1"
    instance.start_and_wait()


def test_joiner_is_not_starved_after_uninitialized_response(cluster: Cluster):
    leader = cluster.add_instance(wait_online=True)
    # Heartbeats to online learners are throttled to governor_auto_offline_timeout / 3.
    # Make that period much longer than any wait_online timeout, so that the joiner
    # can only get Online in time if its heartbeats are not throttled.
    leader.sql("ALTER SYSTEM SET governor_auto_offline_timeout = 1800")

    # The postjoin script runs after the joiner starts listening on iproto but
    # before its raft node is initialized. Raft messages the leader sends it in
    # the meantime are answered with `Uninitialized`.
    script = f"{cluster.data_dir}/slow_postjoin.lua"
    with open(script, "w") as f:
        f.write("require('fiber').sleep(2)")

    uninitialized = log_crawler(leader, "Uninitialized: uninitialized yet")

    joiner = cluster.add_instance(wait_online=False)
    joiner.env["PICODATA_SCRIPT"] = script
    joiner.start_and_wait()

    assert uninitialized.matched
