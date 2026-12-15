from conftest import Cluster
from conftest import Retriable
from framework.registry import get_or_make_registry
from framework.registry import Registry
from framework.registry import _default_binary_lookup
from framework.util.build import Executable
from framework.util.build import cargo_features
from framework.util.build import picodata_executable_path
from framework.util.version import base_version
from framework.util.version import ExecutableVersion
from framework.util.version import parse_version_exc
from framework.util.version import VersionAlias
from framework.util import ExpectedError
from packaging.version import Version
from urllib.request import urlopen
import json
import pytest
import os
import signal


def assert_version(
    cluster: Cluster,
    version: ExecutableVersion,
    registry: Registry,
):
    executable = registry.get(version)
    assert executable is not None

    # Sometimes, a cluster version may not be clean, i.e. after an
    # upgrade, it may have a postfix component like `25.6.0.post277`.
    # This is fine in most cases, thus we do not want to raise here.
    lhs = base_version(executable.version)
    rhs = base_version(cluster.version())
    assert lhs == rhs


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        VersionAlias.PREVIOUS_MINOR,
        VersionAlias.CURRENT,
    ]
)
def test_upgrade_from_previous_minor_to_current(cluster: Cluster, registry: Registry):
    executable = registry.get_or_skip(VersionAlias.PREVIOUS_MINOR)

    cluster.deploy(
        executable=executable,
        instance_count=4,
        init_replication_factor=2,
    )
    cluster.check_health()

    current = registry.get(VersionAlias.CURRENT)
    assert current is not None

    cluster.change_executable(current)

    cluster.check_health()


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        Version("25.5.9"),
        get_or_make_registry().next_version(Version("25.5.9")),
    ]
)
def test_upgrade_from_previous_major_to_current(cluster: Cluster, registry: Registry):
    from_version = Version("25.5.9")
    from_executable = registry.get(from_version)
    assert from_executable is not None

    cluster.deploy(
        executable=from_executable,
        instance_count=4,
        init_replication_factor=2,
    )
    cluster.check_health()

    to_version = registry.next_version(from_version)
    to_executable = registry.get(to_version)
    assert to_executable is not None

    cluster.change_executable(to_executable)

    cluster.check_health()


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        VersionAlias.BEFORELAST_MINOR,
        VersionAlias.PREVIOUS_MINOR,
        VersionAlias.CURRENT,
    ]
)
def test_node_by_node_sequential_upgrade_success(cluster: Cluster, registry: Registry):
    """
    Verifies that upgrading node by node works smoothly:
    1. Start a cluster on the BEFORELAST version.
    2. Upgrade each node one at a time to the PREVIOUS version.
    3. Confirm the cluster stays healthy after all upgrades.
    4. Upgrade each node one at a time to the CURRENT version.
    5. Confirm the cluster stays healthy after all upgrades.
    """

    # step 1

    executable = registry.get_or_skip(VersionAlias.BEFORELAST_MINOR)

    cluster.deploy(
        executable=executable,
        instance_count=4,
        init_replication_factor=2,
    )
    cluster.check_health()

    # step 2

    executable = registry.get_or_skip(VersionAlias.PREVIOUS_MINOR)

    cluster.change_executable(executable)
    # step 3

    cluster.check_health()

    # step 4

    current = registry.get(VersionAlias.CURRENT)
    assert current is not None
    cluster.change_executable(current)
    # step 5

    cluster.check_health()


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        VersionAlias.BEFORELAST_MINOR,
        VersionAlias.CURRENT,
    ]
)
def test_node_by_node_leaping_upgrade_failure(cluster: Cluster, registry: Registry):
    """
    Verifies that leap upgrading node by node fails:
    1. Start a cluster on the BEFORELAST version.
    2. Upgrade each node one at a time to the CURRENT version.
    3. Confirm the whole cluster died successfully.
    """

    executable = registry.get_or_skip(VersionAlias.BEFORELAST_MINOR)

    cluster.deploy(
        executable=executable,
        instance_count=4,
        init_replication_factor=2,
    )
    cluster.check_health()

    current = registry.get(VersionAlias.CURRENT)
    assert current is not None

    error = ExpectedError(log_pattern="mismatches the leader's version")
    cluster.change_executable(current, error)

    cluster.check_health(error=error)


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        VersionAlias.PREVIOUS_MINOR,
        VersionAlias.CURRENT,
    ]
)
def test_successful_rollback_on_partial_upgrade_failure(cluster: Cluster, registry: Registry):
    """
    Checks that a partial upgrade can be safely rolled back:
    1. Start a cluster on the PREVIOUS version.
    2. Shut down one node.
    3. Upgrade the other two to the CURRENT version.
    4. Bring the old node back online.
    5. Roll the upgraded nodes back to the PREVIOUS version.
    6. Confirm that no full upgrade happened, but the cluster
       stayed healthy.
    """

    # step 1

    executable = registry.get_or_skip(VersionAlias.PREVIOUS_MINOR)

    cluster.deploy(
        executable=executable,
        instance_count=4,
        init_replication_factor=2,
    )
    cluster.check_health()

    # step 2

    shutdown_instance = cluster.pick_random_instance()
    shutdown_instance.terminate()

    cluster.check_health(exclude=[shutdown_instance])

    # step 3

    current = registry.get(VersionAlias.CURRENT)
    assert current is not None

    for instance in cluster.instances:
        if instance is not shutdown_instance:
            instance.change_executable(current)

    cluster.check_health(exclude=[shutdown_instance], homogeneous=False)

    # step 4

    executable = registry.get_or_skip(VersionAlias.PREVIOUS_MINOR)

    for instance in cluster.instances:
        if instance is not shutdown_instance:
            instance.change_executable(executable)

    cluster.check_health(exclude=[shutdown_instance])

    # step 5

    shutdown_instance.start_and_wait()

    # step 6

    cluster.check_health()


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        VersionAlias.PREVIOUS_MINOR,
        VersionAlias.CURRENT,
    ]
)
def test_reject_older_node_joining_newer_cluster(cluster: Cluster, registry: Registry):
    """
    Ensure an older node cannot rejoin a newer cluster.
    1. Start a cluster on the CURRENT version.
    2. Try to restart one node using the PREVIOUS version.
    3. Confirm that node fails to start (version too old),
       but the cluster remains healthy.
    """

    # step 1

    executable = registry.get(VersionAlias.CURRENT)
    assert executable is not None

    cluster.deploy(
        executable=executable,
        instance_count=4,
        init_replication_factor=2,
    )
    cluster.check_health()

    # step 2

    executable = registry.get_or_skip(VersionAlias.PREVIOUS_MINOR)

    error = ExpectedError(log_pattern="mismatches the leader's version")
    shutdown_instance = cluster.pick_random_instance()
    shutdown_instance.change_executable(executable, error)

    # step 3

    cluster.check_health(exclude=[shutdown_instance])


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        VersionAlias.PREVIOUS_MINOR,
        VersionAlias.CURRENT,
    ]
)
def test_successful_upgrade_then_failed_downgrade(cluster: Cluster, registry: Registry):
    """
    Test upgrade followed by a failed downgrade.
    1. Start a cluster on the PREVIOUS version.
    2. Upgrade all nodes to the CURRENT version - confirm success.
    3. Try to restart one node as the PREVIOUS version.
    4. Confirm that the node fails to start, but the cluster stays healthy.
    """

    # step 1

    executable = registry.get_or_skip(VersionAlias.PREVIOUS_MINOR)

    cluster.deploy(
        executable=executable,
        instance_count=4,
        init_replication_factor=2,
    )
    cluster.check_health()

    # step 2

    current = registry.get(VersionAlias.CURRENT)
    assert current is not None

    cluster.change_executable(current)

    cluster.check_health()
    # step 3

    executable = registry.get_or_skip(VersionAlias.PREVIOUS_MINOR)

    error = ExpectedError(log_pattern="mismatches the leader's version")
    shutdown_instance = cluster.pick_random_instance()
    shutdown_instance.change_executable(executable, error)

    # step 4

    cluster.check_health(exclude=[shutdown_instance])


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        Version("25.5.1"),
        Version("25.5.9"),
    ]
)
def test_upgrade_25_5_to_25_6_check_procs(cluster: Cluster, registry: Registry):
    from_version = Version("25.5.1")
    from_executable = registry.get(from_version)
    assert from_executable is not None

    to_version = Version("25.5.9")
    to_executable = registry.get(to_version)
    assert to_executable is not None

    procedures = ["json_extract_path"]

    cluster.deploy(
        executable=from_executable,
        instance_count=4,
        init_replication_factor=2,
    )
    cluster.check_health()

    for instance in cluster.instances:
        for procedure in procedures:
            result = instance.call("box.space._func.index.name:select", [procedure])
            assert result == []

    cluster.change_executable(to_executable)

    cluster.check_health()
    for instance in cluster.instances:
        for procedure in procedures:
            result = instance.call("box.space._func.index.name:select", [procedure])
            assert result[0][2] == procedure


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        Version("25.5.9"),
        get_or_make_registry().next_version(Version("25.5.9")),
    ]
)
def test_upgrade_unlogged_tables_existence(cluster: Cluster, registry: Registry):
    from_version = Version("25.5.9")
    from_executable = registry.get(from_version)
    assert from_executable is not None

    to_version = registry.next_version(from_version)
    to_executable = registry.get(to_version)
    assert to_executable is not None

    cluster.deploy(
        executable=from_executable,
        instance_count=4,
        init_replication_factor=2,
    )
    cluster.check_health()

    cluster.change_executable(to_executable)

    cluster.check_health()
    i = cluster.instances[0]
    res = i.sql("SELECT name, opts FROM _pico_table")
    for name, opts in res:
        if name == "_pico_table":
            assert opts == []
        else:
            assert opts is None

    i.sql("CREATE UNLOGGED TABLE t (a INT PRIMARY KEY)")
    res = i.sql("SELECT name, opts FROM _pico_table")
    for name, opts in res:
        if name == "_pico_table":
            assert opts == []
        elif name == "t":
            assert opts == [dict([("unlogged", [True])])]  # type: ignore
        else:
            assert opts is None


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        VersionAlias.PREVIOUS_MINOR,
        VersionAlias.CURRENT,
    ]
)
def test_sentinel_working_during_upgrade(cluster: Cluster, registry: Registry):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        arbiter:
            can_vote: true
        storage:
            can_vote: false
            replication_factor: 2
        """
    )

    executable = registry.get_or_skip(VersionAlias.PREVIOUS_MINOR)

    # fmt: off
    leader = cluster.add_instance(wait_online=False, name="leader", tier="arbiter", executable=executable)
    storage_A = cluster.add_instance(wait_online=False, name="storage_A", tier="storage", executable=executable)
    storage_B = cluster.add_instance(wait_online=False, name="storage_B", tier="storage", executable=executable)
    cluster.wait_online()
    # fmt: on

    # Check initial cluster version
    assert_version(cluster, VersionAlias.PREVIOUS_MINOR, registry)

    # Change auto-offline timeout to check senitnel's behaviour later
    leader.sql("ALTER SYSTEM SET governor_auto_offline_timeout = 3")

    # Turn off one of the instances to block upgrade
    storage_B.terminate()
    leader.wait_has_states("Offline", "Offline", target=storage_B)

    # Start upgrading instances one by one
    current = registry.get(VersionAlias.CURRENT)
    assert current is not None

    for instance in [storage_A, leader]:
        instance.change_executable(current)

    # Cluster wasn't upgraded yet, because `storage_B` is not online
    assert_version(cluster, VersionAlias.PREVIOUS_MINOR, registry)

    # Make sure graceful shutdown works during upgrade
    storage_A.terminate()
    leader.wait_has_states("Offline", "Offline", target=storage_A)
    storage_A.start()
    storage_A.wait_online()

    # Make sure sentinel successfully handles non-graceful shutdown (auto-offline)
    assert storage_A.process
    os.killpg(storage_A.process.pid, signal.SIGSTOP)
    leader.wait_has_states("Offline", "Offline", target=storage_A)

    # Make sure sentinel successfully handles wake-up after auto-offline
    os.killpg(storage_A.process.pid, signal.SIGCONT)
    leader.wait_has_states("Online", "Online", target=storage_A)

    # Finish the upgrade successfully as a sanity check
    storage_B.executable = current
    storage_B.start_and_wait()

    # Now cluster is successfully upgraded
    # NOTE: Needs to be retriable because upgrade happens asynchronously after all instances become Online.
    Retriable().call(assert_version, cluster, VersionAlias.CURRENT, registry)


# This test checks upgrade from 25.5.2 or lower to 25.5.3 or greater.
# We can drop it once we don't have any clients on picodata 25.5.2 or older.
@pytest.mark.required_rolling_versions(
    versions=[
        Version("25.5.2"),
        Version("25.5.7"),
    ]
)
@pytest.mark.xdist_group(name="rolling")
def test_ddl_catchup_by_log_during_upgrade(cluster: Cluster, registry: Registry):
    initial_version = Version("25.5.2")
    future_version = Version("25.5.7")

    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        arbiter:
            can_vote: true
        storage:
            can_vote: false
            replication_factor: 3
        """
    )
    executable = registry.get(initial_version)
    assert executable is not None

    # fmt: off
    leader = cluster.add_instance(wait_online=False, name="leader", tier="arbiter", executable=executable)
    storage_A = cluster.add_instance(wait_online=False, name="storage_A", tier="storage", executable=executable)
    storage_B = cluster.add_instance(wait_online=False, name="storage_B", tier="storage", executable=executable)
    storage_C = cluster.add_instance(wait_online=False, name="storage_C", tier="storage", executable=executable)
    cluster.wait_online()
    # fmt: on

    # Check initial cluster version
    assert_version(cluster, initial_version, registry)

    # Change auto-offline timeout to check senitnel's behaviour later
    leader.sql("ALTER SYSTEM SET governor_auto_offline_timeout = 3")

    # Turn off the replicas to block upgrade and to check how they handle
    # applying DdlCommit during catch-up
    storage_B.terminate()
    storage_C.terminate()
    leader.wait_has_states("Offline", "Offline", target=storage_B)
    leader.wait_has_states("Offline", "Offline", target=storage_C)

    # Introduce a DDL operation
    leader.sql("CREATE TABLE my_bass (id INT PRIMARY KEY, value TEXT) DISTRIBUTED GLOBALLY WAIT APPLIED LOCALLY")
    storage_A.raft_wait_index(leader.raft_get_index())

    # First upgrade the 2 up-to-date instances
    executable = registry.get(future_version)
    assert executable is not None

    for instance in [storage_A, leader]:
        instance.change_executable(executable)

    # Now let's try upgrading the lagging replicas
    for instance in [storage_B, storage_C]:
        instance.executable = executable
        instance.start_and_wait()

    # Now cluster is successfully upgraded
    # NOTE: needs to be retriable because upgrade happens asynchronously after all instances become Online
    Retriable().call(assert_version, cluster, future_version, registry)


@pytest.mark.required_rolling_versions(versions=[VersionAlias.PREVIOUS_MINOR, VersionAlias.CURRENT])
@pytest.mark.xdist_group(name="rolling")
def test_bucket_id_pk_ddl_catchup_from_previous_minor(cluster: Cluster, registry: Registry):
    old = registry.get_or_skip(VersionAlias.PREVIOUS_MINOR)
    current = registry.get(VersionAlias.CURRENT)
    assert current is not None

    cluster.deploy(executable=old, instance_count=4, init_replication_factor=2)
    cluster.check_health()

    leader = cluster.leader()
    # Keep vshard masters running: this test covers DDL catch-up, not master failover.
    lagging_candidates = [
        instance
        for instance in cluster.instances
        if instance is not leader and instance.replicaset_master_name() != instance.name
    ]
    assert lagging_candidates, "expected a non-leader replicaset follower"
    lagging = lagging_candidates[0]
    lagging.terminate()
    cluster.check_health(exclude=[lagging])

    leader.sql(
        "CREATE TABLE bucket_id_tail "
        "(a INT NOT NULL, PRIMARY KEY (bucket_id, a)) "
        "DISTRIBUTED BY (a) WAIT APPLIED LOCALLY"
    )
    ddl_index = leader.raft_get_index()
    for instance in cluster.instances:
        if instance is not lagging:
            instance.raft_wait_index(ddl_index)

    for instance in cluster.instances:
        if instance is not lagging:
            instance.change_executable(current)

    lagging.executable = current
    lagging.start_and_wait()
    lagging.raft_wait_index(ddl_index)
    Retriable().call(assert_version, cluster, VersionAlias.CURRENT, registry)
    cluster.check_health()

    [[table_id, table_format]] = lagging.sql("SELECT id, format FROM _pico_table WHERE name = 'bucket_id_tail'")
    assert table_format == [
        {"name": "bucket_id", "field_type": "unsigned", "is_nullable": False},
        {"name": "a", "field_type": "integer", "is_nullable": False},
    ]

    indexes = lagging.sql(f"SELECT id, parts FROM _pico_index WHERE table_id = {table_id}")
    assert indexes == [
        [
            0,
            [
                ["bucket_id", "unsigned", None, False, None],
                ["a", "integer", None, False, None],
            ],
        ]
    ]


@pytest.mark.webui
@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        VersionAlias.PREVIOUS_MINOR,
        VersionAlias.CURRENT,
    ]
)
def test_webui_during_upgrade(cluster: Cluster, registry: Registry):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        arbiter:
            can_vote: true
        storage:
            can_vote: false
            replication_factor: 2
        """
    )

    executable = registry.get_or_skip(VersionAlias.PREVIOUS_MINOR)

    leader = cluster.add_instance(wait_online=False, name="leader", tier="arbiter", executable=executable)

    http_listen = leader.http_listen

    # fmt: off
    storage = cluster.add_instance(wait_online=False, name="storage", tier="storage", executable=executable)
    # fmt: on

    cluster.wait_online()
    assert_version(cluster, VersionAlias.PREVIOUS_MINOR, registry)

    # Disable webui authentication for simplicity
    leader.sql("ALTER SYSTEM SET jwt_secret = ''")

    # Check initial cluster version
    with urlopen(f"http://{http_listen}/api/v1/cluster") as response:
        response = json.load(response)

        webui_leader_version = parse_version_exc(response["currentInstaceVersion"])
        webui_leader_executable = registry.get(base_version(webui_leader_version))
        assert webui_leader_executable is not None

        # The `currentInstaceVersion` is the same...
        assert leader.executable.version == webui_leader_executable.version

        # ...as well as the `clusterVersion`
        if "clusterVersion" in response:  # NOTE: on older versions it may be absent.
            webui_cluster_version = parse_version_exc(response["clusterVersion"])
            assert webui_cluster_version == cluster.version()

    # Turn off one of the instances to block upgrade
    storage.terminate()
    leader.wait_has_states("Offline", "Offline", target=storage)

    # Start upgrading instances one by one
    current = registry.get(VersionAlias.CURRENT)
    assert current is not None

    leader.change_executable(current)

    # Cluster wasn't upgraded yet, because `storage` is not online
    with urlopen(f"http://{http_listen}/api/v1/cluster") as response:
        response = json.load(response)

        webui_cluster_version = parse_version_exc(response["clusterVersion"])
        webui_leader_version = parse_version_exc(response["currentInstaceVersion"])
        webui_leader_executable = registry.get(base_version(webui_leader_version))
        assert webui_leader_executable is not None

        # The `currentInstaceVersion` is different now...
        webui_leader_executable_version = base_version(webui_leader_executable.version)
        assert leader.executable.version == webui_leader_executable_version

        # ...but the `clusterVersion` is the same.
        real_cluster_version = cluster.version()
        assert webui_cluster_version == real_cluster_version

    # Finish the upgrade successfully
    storage.executable = current
    storage.start_and_wait()

    # Now cluster is successfully upgraded
    # NOTE: Needs to be retriable because upgrade happens asynchronously after all instances become Online.
    Retriable().call(assert_version, cluster, VersionAlias.CURRENT, registry)
    with urlopen(f"http://{http_listen}/api/v1/cluster") as response:
        response = json.load(response)

        webui_leader_version = parse_version_exc(response["currentInstaceVersion"])
        webui_cluster_version = parse_version_exc(response["clusterVersion"])
        webui_leader_executable = registry.get(base_version(webui_leader_version))
        assert webui_leader_executable is not None

        # The `currentInstaceVersion` is the same...
        webui_leader_executable_version = base_version(webui_leader_executable.version)
        assert leader.executable.version == webui_leader_executable.version

        # ...as well as the `clusterVersion`.
        real_cluster_version = cluster.version()
        assert webui_cluster_version == real_cluster_version


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        VersionAlias.PREVIOUS_MINOR,
        VersionAlias.CURRENT,
    ]
)
def test_expel_working_during_upgrade(cluster: Cluster, registry: Registry):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        arbiter:
            can_vote: true
        storage:
            can_vote: false
            replication_factor: 2
        """
    )

    executable = registry.get_or_skip(VersionAlias.PREVIOUS_MINOR)

    # fmt: off
    leader = cluster.add_instance(wait_online=False, name="leader", tier="arbiter", executable=executable)
    storage_A = cluster.add_instance(wait_online=False, name="storage_A", tier="storage", executable=executable)
    storage_B = cluster.add_instance(wait_online=False, name="storage_B", tier="storage", executable=executable)
    cluster.wait_online()
    # fmt: on

    # Check initial cluster version
    assert_version(cluster, VersionAlias.PREVIOUS_MINOR, registry)

    # Change auto-offline timeout to check senitnel's behaviour later
    leader.sql("ALTER SYSTEM SET governor_auto_offline_timeout = 3")

    # Turn off one of the instances to block upgrade
    storage_B.terminate()
    leader.wait_has_states("Offline", "Offline", target=storage_B)

    # Start upgrading instances one by one
    current = registry.get(VersionAlias.CURRENT)
    assert current is not None

    for instance in [storage_A, leader]:
        instance.change_executable(current)

    # Cluster wasn't upgraded yet, because `storage_B` is not online
    assert_version(cluster, VersionAlias.PREVIOUS_MINOR, registry)

    # Expel the last instance which is currently blocking the upgrade
    cluster.expel(target=storage_B)

    # Now cluster is successfully upgraded
    # NOTE: Needs to be retriable because upgrade happens asynchronously after all instances become Online.
    Retriable().call(assert_version, cluster, VersionAlias.CURRENT, registry)


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        Version("25.3.8"),
        Version("25.4.1"),
        get_or_make_registry().next_version(Version("25.4.1")),
        get_or_make_registry().next_version(Version("25.5.7")),
    ]
)
def test_25_4_1_broken_pico_tier_migration(cluster: Cluster, registry: Registry):
    # This test validates the fix for https://git.picodata.io/core/picodata/-/issues/2683
    # For this we find a picodata version before the `26.1.0` migration that ought to fix it,
    #  and modify `_pico_tier` to simulate the breakage.
    # When the bug happens, `_pico_tier` contains a single tuple that has `is_default = false`.
    # The test checks that the 26.1.0 migration will fix it and set `is_default = true`.
    # It is expected that this test will stop working after 25.5.x stops being a valid upgrade starting point.
    # NB: consider removing this test once 26.1.x branch will stop being updated

    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        tier_name:
        """
    )

    # Deploy a single-node cluster before migration introduction.
    executable = registry.get(Version("25.3.8"))
    assert executable is not None

    instance = cluster.add_instance(name="tier_name_1_1", tier="tier_name", executable=executable)
    assert_version(cluster, Version("25.3.8"), registry)

    # Upgrade to a version with the expected missing default tier bug.
    executable = registry.get(Version("25.4.1"))
    assert executable is not None

    cluster.change_executable(executable)

    assert_version(cluster, Version("25.4.1"), registry)
    # This version should have this bug.
    [[tier_is_default]] = instance.sql("SELECT is_default FROM _pico_tier")
    assert tier_is_default is False

    # Transitively upgrade to a version with a fix.
    next_version = registry.next_version(Version("25.4.1"))
    executable = registry.get(next_version)
    assert executable is not None

    cluster.change_executable(executable)

    assert_version(cluster, next_version, registry)
    next_version = registry.next_version(Version("25.5.7"))
    executable = registry.get(next_version)
    assert executable is not None

    cluster.change_executable(executable)

    assert_version(cluster, next_version, registry)
    # The migration should have fixed the missing default tier bug.
    [[tier_is_default]] = instance.sql("SELECT is_default FROM _pico_tier")
    assert tier_is_default is True


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        Version("26.1.1"),
        get_or_make_registry().next_version(Version("26.1.1")),
    ]
)
def test_upgrade_check_proc_instance_details(cluster: Cluster, registry: Registry):
    from_version = Version("26.1.1")
    from_executable = registry.get(from_version)
    assert from_executable is not None

    to_version = registry.next_version(from_version)
    to_executable = registry.get(to_version)
    assert to_executable is not None

    # 1. Deploy cluster on the previous version (without proc_instance_details)
    cluster.deploy(
        executable=from_executable,
        instance_count=4,
        init_replication_factor=2,
    )
    cluster.check_health()
    assert_version(cluster, from_version, registry)

    # proc_instance_details was introduced in catalog version 26.2.1 and
    # must not be present on 26.1.x
    for instance in cluster.instances:
        result = instance.call("box.space._func.index.name:select", ["proc_instance_details"])
        assert result == []

    # 2. Upgrade all nodes to the current version
    cluster.change_executable(to_executable)
    cluster.check_health()
    assert_version(cluster, to_version, registry)

    # 3. After upgrade the proc must be registered on every instance and
    #    return a valid response with expected fields
    for instance in cluster.instances:
        result = instance.call(".proc_instance_details")
        assert result is not None
        assert "instance_dir" in result


def read_parameter(instance, key):
    """
    Read a global-scope parameter from `_pico_db_config`, or `None` if the
    cluster has no row for it.
    """
    res = instance.sql("SELECT value FROM _pico_db_config WHERE key = ?", key)
    if not res:
        return None
    assert len(res) == 1, res
    return res[0][0]


def read_catalog_version(instance):
    """System catalog version reached by the cluster."""
    [[version]] = instance.sql("SELECT value FROM _pico_property WHERE key = 'system_catalog_version'")
    return version


class CatalogUpgradeFailed(Exception):
    """A system catalog upgrade operation failed. The governor runs nothing more."""


def wait_catalog_upgraded(cluster, version):
    """
    Wait until the leader reports the system catalog version `version`. Fails
    at once if an upgrade operation fails, instead of keeping the upgrade
    stuck until the test timeout.
    """

    def upgraded():
        leader = cluster.leader()
        unfinished = leader.sql(
            "SELECT batch_id, op, status, status_description FROM _pico_governor_queue WHERE status != 'done'"
        )
        if any(row[2] == "failed" for row in unfinished):
            raise CatalogUpgradeFailed(f"failed upgrade operations: {unfinished}")
        assert read_catalog_version(leader) == version, f"upgrade still running: {unfinished}"

    Retriable(fatal=CatalogUpgradeFailed).call(upgraded)


def released(version: Version) -> Executable:
    """
    Locate the released `picodata-<version>` binary on PATH. The registry is
    of no use here: it replaces the entry of a version equal to the one `git
    describe` reports with the local build. `resolve` falls back to an
    earlier patch when the exact release is missing; the upgrade tests are
    patch-specific, an earlier binary does not do, so demand the exact one.
    """
    executable = Executable(version, binary_lookup=_default_binary_lookup)
    executable.resolve()
    assert executable.version == version, f"resolved an earlier patch: this test needs the exact picodata-{version}"
    return executable


def assert_upgrade_batches(leader, expected_batches):
    """Which catalog blocks ran. The queue keeps the finished operations,
    so the batches accumulate when a cluster goes through several releases."""
    batches = sorted(batch for [batch] in leader.sql("SELECT DISTINCT batch_id FROM _pico_governor_queue"))
    assert batches == expected_batches, batches


def assert_catalog_upgraded(leader, expected_batches):
    """The catalog upgrade which ships `raft_wal_mode` is finished: the seed
    operation is done, and nothing is left pending or failed in the queue."""
    assert_upgrade_batches(leader, expected_batches)
    [[batch, status]] = leader.sql(
        "SELECT batch_id, status FROM _pico_governor_queue WHERE op = 'ALTER SYSTEM RESET raft_wal_mode'"
    )
    assert (batch, status) == ("26.2.2", "done")
    assert leader.sql("SELECT DISTINCT status FROM _pico_governor_queue") == [["done"]]
    assert leader.sql("SELECT value FROM _pico_property WHERE key = 'pending_catalog_version'") == []


# The lists of 26.1.3-26.1.6 end with a block named `26.2.1` (holding the
# procedures of the unreleased 26.2 line, a quirk fixed in the 26.1.7
# block), so the 26.1.6 source records that name. The 26.1.2 source (the
# chain test below) records `26.1.1` instead.
@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        Version("26.1.6"),
        Version("26.1.7"),
        Version("26.2.1"),
        VersionAlias.CURRENT,
    ]
)
@pytest.mark.parametrize(
    "from_version, catalog_version_before, wal_mode_before, expected_batches",
    [
        pytest.param(Version("26.1.6"), "26.2.1", None, ["26.2.2"], id="26_1_6"),
        pytest.param(Version("26.1.7"), "26.1.7", "write", ["26.2.1", "26.2.2"], id="26_1_7"),
        pytest.param(Version("26.2.1"), "26.2.1", None, ["26.2.2"], id="26_2_1"),
    ],
)
def test_upgrade_seeds_raft_wal_mode(
    cluster: Cluster,
    registry: Registry,
    from_version: Version,
    catalog_version_before: str,
    wal_mode_before,
    expected_batches,
):
    """
    Upgrading to the release which ships `raft_wal_mode` seeds the parameter
    through a catalog upgrade operation, whatever release line the cluster
    came from: the 26.2 list has no `26.1.7` block, so the resume rule starts
    the upgrade at the first block whose name sorts above the recorded
    catalog version. The seeded setting works: SET propagates through raft
    to every instance, RESET restores the default.
    """
    cluster.deploy(executable=released(from_version), instance_count=2, init_replication_factor=2)
    leader = cluster.leader()
    replica = next(i for i in cluster.instances if i is not leader)

    # The recorded catalog version is what the source release's list ends
    # with, and the parameter holds what that release seeded or did not.
    assert read_catalog_version(leader) == catalog_version_before
    assert read_parameter(leader, "raft_wal_mode") == wal_mode_before
    assert read_parameter(replica, "raft_wal_mode") == wal_mode_before
    # Nothing is queued before the upgrade.
    assert leader.sql("SELECT count(*) FROM _pico_governor_queue") == [[0]]

    if from_version == Version("26.2.1"):
        # The released 26.2.1 binary reports exactly the cluster version, and
        # the governor ignores a binary whose version equals the cluster one
        # up to the patch: the cluster version update, which is what kicks
        # off the catalog upgrade, never happens. Pretend the binary is the
        # next release - 26.2.2, which carries this patch - via the version
        # override injections.
        if "error_injection" not in cargo_features(picodata_executable_path()):
            pytest.skip("the version override needs the error_injection feature")
        for instance in cluster.instances:
            instance.env["PICODATA_ERROR_INJECTION_UPDATE_PICODATA_VERSION"] = "1"
            instance.env["PICODATA_INTERNAL_VERSION_OVERRIDE"] = "26.2.2"

    current = registry.get(VersionAlias.CURRENT)
    assert current is not None
    cluster.change_executable(current)

    wait_catalog_upgraded(cluster, "26.2.2")
    assert_catalog_upgraded(leader, expected_batches)

    # The governor updates the cluster version, which starts the catalog
    # upgrade, only once every instance has reported the new binary, so
    # the versions in the global table are final by now.
    [[picodata_version]] = leader.sql("SELECT DISTINCT picodata_version FROM _pico_instance")
    assert leader.sql("SELECT count(*) FROM _pico_instance") == [[len(cluster.instances)]]
    if from_version == Version("26.2.1"):
        assert picodata_version == "26.2.2"
    else:
        # The instance reports the full `git describe`, while the registry
        # entry of the current build keeps only the version part of it.
        assert base_version(parse_version_exc(picodata_version)) == current.version

    # The seed landed and the only procedure unique to the `26.2.2` block
    # exists on every instance.
    for instance in cluster.instances:
        assert read_parameter(instance, "raft_wal_mode") == "write"
        [func] = instance.call("box.space._func.index.name:select", [".proc_replication_promote"])
        assert func[2] == ".proc_replication_promote"

    leader.sql("ALTER SYSTEM SET raft_wal_mode = 'sync'")

    def set_propagated():
        assert read_parameter(replica, "raft_wal_mode") == "sync"

    Retriable().call(set_propagated)

    leader.sql("ALTER SYSTEM RESET raft_wal_mode")

    def reset_propagated():
        assert read_parameter(replica, "raft_wal_mode") == "write"

    Retriable().call(reset_propagated)


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        Version("26.1.7"),
        VersionAlias.CURRENT,
    ]
)
def test_upgrade_raft_wal_mode_configured_sync(cluster: Cluster, registry: Registry):
    """
    A cluster which has configured `raft_wal_mode = 'sync'` on 26.1.7 comes
    out of the upgrade with the default `write`: the seed operation replaces
    the row. Preserving a configured value across release lines is a
    follow-up, but the upgrade must not break the cluster which explicitly
    asked for the durable mode.
    """
    cluster.deploy(executable=released(Version("26.1.7")), instance_count=2, init_replication_factor=2)
    leader = cluster.leader()
    replica = next(i for i in cluster.instances if i is not leader)

    leader.sql("ALTER SYSTEM SET raft_wal_mode = 'sync'")

    def set_propagated():
        assert read_parameter(replica, "raft_wal_mode") == "sync"

    Retriable().call(set_propagated)

    current = registry.get(VersionAlias.CURRENT)
    assert current is not None
    cluster.change_executable(current)

    wait_catalog_upgraded(cluster, "26.2.2")
    assert_catalog_upgraded(leader, ["26.2.1", "26.2.2"])

    for instance in cluster.instances:
        assert read_parameter(instance, "raft_wal_mode") == "write"


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        Version("26.1.4"),
        Version("26.1.7"),
        VersionAlias.CURRENT,
    ]
)
def test_upgrade_chain_26_1_4_via_26_1_7_to_current(cluster: Cluster, registry: Registry):
    """
    The whole chain 26.1.4 -> 26.1.7 -> current on one cluster. The 26.1
    releases between 26.1.4 and 26.1.7 ship the raft durability changes
    (durable term, vote and topology), and their catalog blocks run from an
    old 26.1 catalog. The cross-line hop 26.1.7 -> current then exercises
    the resume rule: the 26.2 list has no `26.1.7` block.
    """
    cluster.deploy(executable=released(Version("26.1.4")), instance_count=2, init_replication_factor=2)
    leader = cluster.leader()
    replica = next(i for i in cluster.instances if i is not leader)

    assert read_catalog_version(leader) == "26.2.1"
    assert read_parameter(leader, "raft_wal_mode") is None
    assert leader.sql("SELECT count(*) FROM _pico_governor_queue") == [[0]]

    # Hop 1: after the recorded `26.2.1` the 26.1.7 release runs only its
    # own block, which seeds `raft_wal_mode`.
    cluster.change_executable(released(Version("26.1.7")))
    wait_catalog_upgraded(cluster, "26.1.7")
    assert_upgrade_batches(leader, ["26.1.7"])
    assert leader.sql("SELECT DISTINCT status FROM _pico_governor_queue") == [["done"]]
    assert read_parameter(leader, "raft_wal_mode") == "write"
    assert read_parameter(replica, "raft_wal_mode") == "write"

    # Hop 2: the cross-line upgrade, the same expectations as the 26.1.7
    # source case of the seeding test. The batches accumulate: the queue
    # keeps the finished operations of both hops.
    current = registry.get(VersionAlias.CURRENT)
    assert current is not None
    cluster.change_executable(current)

    wait_catalog_upgraded(cluster, "26.2.2")
    assert_upgrade_batches(leader, ["26.1.7", "26.2.1", "26.2.2"])
    seed_rows = leader.sql(
        "SELECT batch_id, status FROM _pico_governor_queue WHERE op = 'ALTER SYSTEM RESET raft_wal_mode'"
    )
    assert sorted(seed_rows) == [["26.1.7", "done"], ["26.2.2", "done"]]
    assert leader.sql("SELECT DISTINCT status FROM _pico_governor_queue") == [["done"]]
    assert leader.sql("SELECT value FROM _pico_property WHERE key = 'pending_catalog_version'") == []

    [[picodata_version]] = leader.sql("SELECT DISTINCT picodata_version FROM _pico_instance")
    # The instance reports the full `git describe`, while the registry entry
    # of the current build keeps only the version part of it.
    assert base_version(parse_version_exc(picodata_version)) == current.version

    for instance in cluster.instances:
        assert read_parameter(instance, "raft_wal_mode") == "write"
        [func] = instance.call("box.space._func.index.name:select", [".proc_replication_promote"])
        assert func[2] == ".proc_replication_promote"

    leader.sql("ALTER SYSTEM SET raft_wal_mode = 'sync'")

    def set_propagated():
        assert read_parameter(replica, "raft_wal_mode") == "sync"

    Retriable().call(set_propagated)

    leader.sql("ALTER SYSTEM RESET raft_wal_mode")

    def reset_propagated():
        assert read_parameter(replica, "raft_wal_mode") == "write"

    Retriable().call(reset_propagated)


@pytest.mark.xdist_group(name="rolling")
@pytest.mark.required_rolling_versions(
    versions=[
        Version("26.1.2"),
        Version("26.1.6"),
        Version("26.1.7"),
        VersionAlias.CURRENT,
    ]
)
def test_upgrade_chain_26_1_2_via_26_1_6_to_current(cluster: Cluster, registry: Registry):
    """
    Upgrading from 26.1.2 through 26.1.6 leaves the cluster with a
    finished operation of the 26.1-line block named `26.2.1` (that block
    is the last one the 26.1.6 list carries; the name is a quirk fixed in
    the 26.1.7 block). The cross-line upgrade must not mistake the
    finished namesake
    for its own `26.2.1` block: the `26.2.2` block still runs, and with it
    the seed operations which backfill the missing `_pico_db_config` rows.
    """
    cluster.deploy(executable=released(Version("26.1.2")), instance_count=2, init_replication_factor=2)
    leader = cluster.leader()

    assert read_catalog_version(leader) == "26.1.1"
    assert read_parameter(leader, "raft_wal_mode") is None
    assert leader.sql("SELECT count(*) FROM _pico_governor_queue") == [[0]]

    # Hop 1: the 26.1.6 release runs only its block named `26.2.1`, which
    # leaves a finished operation of that batch in the queue.
    cluster.change_executable(released(Version("26.1.6")))
    wait_catalog_upgraded(cluster, "26.2.1")
    assert_upgrade_batches(leader, ["26.2.1"])
    [func] = leader.call("box.space._func.index.name:select", [".proc_raft_transfer_leader"])
    assert func[2] == ".proc_raft_transfer_leader"

    # Hop 2: the 26.1.7 release runs only its own block after the recorded
    # `26.2.1`, which seeds `raft_wal_mode`.
    cluster.change_executable(released(Version("26.1.7")))
    wait_catalog_upgraded(cluster, "26.1.7")
    assert_upgrade_batches(leader, ["26.1.7", "26.2.1"])
    assert read_parameter(leader, "raft_wal_mode") == "write"

    # Hop 3: the cross-line upgrade. The finished 26.1-line operation named
    # `26.2.1` does not hide our own blocks: the `26.2.2` block runs and
    # backfills the seed rows. The batches accumulate over all the hops.
    current = registry.get(VersionAlias.CURRENT)
    assert current is not None
    cluster.change_executable(current)

    wait_catalog_upgraded(cluster, "26.2.2")
    assert_upgrade_batches(leader, ["26.1.7", "26.2.1", "26.2.2"])
    seed_rows = leader.sql(
        "SELECT batch_id, status FROM _pico_governor_queue WHERE op = 'ALTER SYSTEM RESET raft_wal_mode'"
    )
    assert sorted(seed_rows) == [["26.1.7", "done"], ["26.2.2", "done"]]
    assert leader.sql("SELECT DISTINCT status FROM _pico_governor_queue") == [["done"]]
    assert leader.sql("SELECT value FROM _pico_property WHERE key = 'pending_catalog_version'") == []

    [[picodata_version]] = leader.sql("SELECT DISTINCT picodata_version FROM _pico_instance")
    # The instance reports the full `git describe`, while the registry entry
    # of the current build keeps only the version part of it.
    assert base_version(parse_version_exc(picodata_version)) == current.version

    for instance in cluster.instances:
        assert read_parameter(instance, "raft_wal_mode") == "write"
        [func] = instance.call("box.space._func.index.name:select", [".proc_replication_promote"])
        assert func[2] == ".proc_replication_promote"
