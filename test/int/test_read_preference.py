import pytest

from conftest import Cluster, Instance, Retriable, TarantoolError


def init_table(i: Instance):
    i.sql("create table wonderland (id int primary key, creature string, count int)")
    i.sql("insert into wonderland values (1, 'alice', 1), (2, 'krolik', 1), (3, 'gorilla', 0)")


def init_unlogged_table(i: Instance):
    i.sql("create unlogged table wonderland (id int primary key, creature string, count int)")
    i.sql("insert into wonderland values (1, 'alice', 1), (2, 'krolik', 1), (3, 'gorilla', 0)")


def disconnect_vshard_replica(router: Instance, replica: Instance, tier: str) -> None:
    is_connected = router.eval(
        """
        local target, tier = ...
        local vrouter = _G.pico.get_router_for_tier(tier)
        for _, replicaset in pairs(vrouter:routeall()) do
            for _, replica in pairs(replicaset.replicas) do
                if replica.name == target then
                    replica.conn:close()
                    return replica:is_connected()
                end
            end
        end
        error('replica is missing from vshard route map')
        """,
        replica.name,
        tier,
    )
    assert not is_connected


def wait_vshard_replicas_healthy(router: Instance, tier: str) -> None:
    """
    Waits until vshard on the router considers every replica of the tier healthy.

    A join reconfigures replication in its replicaset. If vshard pings a replica
    before the new upstream gets a row from the master, it sees an infinite lag
    and keeps the replica unhealthy until the next ping, 10 s later. Wakes the
    pings up instead of waiting for them.
    """

    def all_healthy():
        unhealthy = router.eval(
            """
            local tier = ...
            local status = require('vshard.consts').STATUS
            local vrouter = _G.pico.get_router_for_tier(tier)
            local unhealthy = {}
            for _, replicaset in pairs(vrouter:routeall()) do
                for _, replica in pairs(replicaset.replicas) do
                    if replica.health_status ~= status.GREEN then
                        table.insert(unhealthy, replica.name)
                        replica.worker:wakeup_service('replica_failover')
                    end
                end
            end
            return unhealthy
            """,
            tier,
        )
        assert not unhealthy

    Retriable().call(all_healthy)


def mark_vshard_replica_unhealthy(router: Instance, replica: Instance, tier: str) -> None:
    router.eval(
        """
        local target, tier = ...
        local status = require('vshard.consts').STATUS
        local vrouter = _G.pico.get_router_for_tier(tier)
        local found = false
        for _, replicaset in pairs(vrouter:routeall()) do
            for _, replica in pairs(replicaset.replicas) do
                found = found or replica.name == target
                replica.health_status = replica.name == target and status.RED or status.GREEN
            end
        end
        assert(found, 'replica is missing from vshard route map')
        """,
        replica.name,
        tier,
    )


def test_default(cluster: Cluster):
    i1 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    i2 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    # i1 is master as the first member of the replicaset
    assert i2.replicaset_master_name() == i1.name

    # prepare data for DQL
    init_table(i1)
    dql_query = """
        select pico_instance_name(pico_instance_uuid()), creature
        from wonderland
        order by creature
    """
    dql_expect = [[i1.name, "alice"], [i1.name, "gorilla"], [i1.name, "krolik"]]

    # i1 handles DQL by default
    dql = i1.sql(dql_query)
    assert dql == dql_expect
    dql = i2.sql(dql_query)
    assert dql == dql_expect


def test_leader(cluster: Cluster):
    i1 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    i2 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    # i1 is leader as the first member of the replicaset
    assert i2.replicaset_master_name() == i1.name

    # prepare data for DQL
    init_table(i1)
    dql_query = """
        select pico_instance_name(pico_instance_uuid()), creature
        from wonderland
        order by creature
        option(read_preference = leader)
    """
    dql_expect = [[i1.name, "alice"], [i1.name, "gorilla"], [i1.name, "krolik"]]

    # i1 handles DQL on read_preference = leader
    dql = i1.sql(dql_query)
    assert dql == dql_expect
    dql = i2.sql(dql_query)
    assert dql == dql_expect


def test_replica(cluster: Cluster):
    i1 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    i2 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    # i1 is leader as the first member of the replicaset
    assert i2.replicaset_master_name() == i1.name

    # prepare data for DQL
    init_table(i1)
    dql_query = """
        select pico_instance_name(pico_instance_uuid()), creature
        from wonderland
        order by creature
        option(read_preference = replica)
    """
    dql_expect = [[i2.name, "alice"], [i2.name, "gorilla"], [i2.name, "krolik"]]

    # i2 handles DQL on read_preference = replica
    dql = i1.sql(dql_query)
    assert dql == dql_expect
    dql = i2.sql(dql_query)
    assert dql == dql_expect


def test_replica_sql_preemption_error(cluster: Cluster):
    i1 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    i2 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    assert i2.replicaset_master_name() == i1.name

    i1.sql("alter system set sql_preemption = true")
    i1.sql("alter system set sql_preemption_interval_us = 100")

    init_table(i1)
    dql_query = """
        select pico_instance_name(pico_instance_uuid()), creature
        from wonderland
        order by creature
        option(read_preference = replica)
    """

    # only 'leader' is supported
    with pytest.raises(TarantoolError, match="read_preference must be set to 'leader' when sql_preemption is enabled"):
        i1.sql(dql_query)


def test_replica_error(cluster: Cluster):
    i1 = cluster.add_instance(wait_online=True, replicaset_name="r99")

    # prepare data for DQL
    init_table(i1)
    dql_query = """
        select pico_instance_name(pico_instance_uuid()), creature
        from wonderland
        order by creature
        option(read_preference = replica)
    """

    # i1 is the only node in replicaset (leader)
    with pytest.raises(TimeoutError):
        i1.sql(dql_query, timeout=10)


def test_replica_alter_system(cluster: Cluster):
    i1 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    i2 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    # i1 is leader as the first member of the replicaset
    assert i2.replicaset_master_name() == i1.name

    # prepare data for DQL
    init_table(i1)
    dql_query = """
        select pico_instance_name(pico_instance_uuid()), creature
        from wonderland
        order by creature
    """
    dql_expect = [[i2.name, "alice"], [i2.name, "gorilla"], [i2.name, "krolik"]]

    i1.sql("alter system set read_preference = 'replica'")
    dql = i1.sql(dql_query)
    assert dql == dql_expect


def test_any(cluster: Cluster):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        router:
            replication_factor: 1
            can_vote: true
        storage:
            replication_factor: 2
            can_vote: true
"""
    )

    router = cluster.add_instance(wait_online=True, tier="router")
    i1 = cluster.add_instance(wait_online=True, tier="storage", replicaset_name="r99")
    i2 = cluster.add_instance(wait_online=True, tier="storage", replicaset_name="r99")
    # i1 is leader as the first member of the replicaset
    assert i2.replicaset_master_name() == i1.name

    i1.sql(
        """
        create table wonderland (
            id int primary key,
            creature string,
            count int
        ) distributed by (id) in tier storage
        """
    )
    i1.sql("insert into wonderland values (1, 'alice', 1), (2, 'krolik', 1), (3, 'gorilla', 0)")

    dql_query = """
        select pico_instance_name(pico_instance_uuid()), creature
        from wonderland
        order by creature
        option(read_preference = any)
    """
    dql_expect_1 = ["alice", "gorilla", "krolik"]
    dql_names = set()

    def collect_one_query_target() -> None:
        dql = router.sql(dql_query)
        names = set(map(lambda x: x[0], dql))
        # sanity check
        assert len(names) == 1
        dql_names.update(names)
        assert dql_names <= {i1.name, i2.name}
        assert list(map(lambda x: x[1], dql)) == dql_expect_1

    def assert_replica_used() -> None:
        collect_one_query_target()
        assert i2.name in dql_names

    collect_one_query_target()
    Retriable().call(assert_replica_used)


def test_any_one(cluster: Cluster):
    i1 = cluster.add_instance(wait_online=True, replicaset_name="r99")

    # prepare data for DQL
    init_table(i1)
    dql_query = """
        select pico_instance_name(pico_instance_uuid()), creature
        from wonderland
        order by creature
        option(read_preference = any)
    """
    dql_expect = [[i1.name, "alice"], [i1.name, "gorilla"], [i1.name, "krolik"]]

    # dql must not failed
    dql = i1.sql(dql_query)
    assert dql == dql_expect


def test_any_local_path_uses_current_instance(cluster: Cluster):
    i1 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    i2 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    assert i2.replicaset_master_name() == i1.name

    i1.sql(
        """
        create table wonderland (
            id int primary key,
            creature string,
            count int
        ) distributed by (id)
        """
    )
    i1.sql("insert into wonderland values (1, 'alice', 1), (2, 'krolik', 1), (3, 'gorilla', 0)")

    def assert_uses_current_instance(query: str, expected_creatures: list[str]) -> None:
        dql = i1.sql(query)
        assert dql == [[i1.name, creature] for creature in expected_creatures]

    # The whole-table query goes through `Buckets::All`.
    assert_uses_current_instance(
        """
        select pico_instance_name(pico_instance_uuid()), creature
        from wonderland
        order by creature
        option(read_preference = any)
        """,
        ["alice", "gorilla", "krolik"],
    )

    # Equality on the sharding key produces a filtered single-RS route.
    assert_uses_current_instance(
        """
        select pico_instance_name(pico_instance_uuid()), creature
        from wonderland
        where id = 1
        option(read_preference = any)
        """,
        ["alice"],
    )


def test_replica_many(cluster: Cluster):
    i1 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    repl = [cluster.add_instance(wait_online=True, replicaset_name="r99") for _ in range(5)]
    # i1 is leader as the first member of the replicaset
    for i in repl:
        assert i.replicaset_master_name() == i1.name

    # prepare data for DQL
    init_table(i1)
    dql_query = """
        select pico_instance_name(pico_instance_uuid()), creature
        from wonderland
        order by creature
        option(read_preference = replica)
    """
    dql_expect_0 = ["alice", "gorilla", "krolik"]

    balance = set()
    for i in [i1] + repl:
        for _ in range(3):
            dql = i.sql(dql_query)
            # not i1 handles DQL on read_preference = replica
            assert any(map(lambda i: dql == [[i.name, x] for x in dql_expect_0], repl))
            balance.add(next(map(lambda x: x[0], dql)))
    # balancer works
    assert len(balance) > 1


def test_replica_ignores_disconnected_online_peer(cluster: Cluster):
    """
    Verify that replica routing does not wait for every vshard connection:

    1. Start one leader and two replicas in the same replicaset, and wait
       until vshard considers both replicas healthy.
    2. Close one vshard connection while the Picodata instance stays Online.
    3. Check that REPLICA uses the remaining connected replica.
    4. Check that the closed connection comes back: vshard restores it only
       on a request to the replica, and SQL sends none through vshard.
    5. Check that a connection closed again at once, as on a uuid mismatch,
       is not opened anew on every read.
    """

    leader = cluster.add_instance(wait_online=True, replicaset_name="r99")
    available_replica = cluster.add_instance(wait_online=True, replicaset_name="r99")
    disconnected_replica = cluster.add_instance(wait_online=True, replicaset_name="r99")
    assert leader.replicaset_master_name() == leader.name

    init_table(leader)
    wait_vshard_replicas_healthy(leader, "default")

    disconnect_vshard_replica(leader, disconnected_replica, "default")
    assert leader.current_state(disconnected_replica)[0] == "Online"

    query = """
        SELECT pico_instance_name(pico_instance_uuid()), creature
        FROM wonderland
        ORDER BY creature
        OPTION (READ_PREFERENCE = REPLICA)
    """
    rows = leader.sql(query)

    assert rows == [
        [available_replica.name, "alice"],
        [available_replica.name, "gorilla"],
        [available_replica.name, "krolik"],
    ]

    def reconnected_replica_reads():
        assert leader.sql(query)[0][0] == disconnected_replica.name

    Retriable().call(reconnected_replica_reads)

    connections = leader.eval(
        """
        local target, tier = ...
        local vrouter = _G.pico.get_router_for_tier(tier)
        for uuid, replicaset in pairs(vrouter:routeall()) do
            for _, replica in pairs(replicaset.replicas) do
                if replica.name == target then
                    local seen, count = {}, 0
                    for _ = 1, 10 do
                        replica.conn:close()
                        pico.dispatch.replicaset_read_candidates(uuid, tier)
                        if not seen[replica.conn] then
                            seen[replica.conn] = true
                            count = count + 1
                        end
                    end
                    return count
                end
            end
        end
        error('replica is missing from vshard route map')
        """,
        disconnected_replica.name,
        "default",
    )
    # One more if the throttle interval of the reconnect above ends inside
    # the loop: the closes yield.
    assert connections <= 2


def test_replica_reads_from_writable_non_master(cluster: Cluster):
    """
    Verify that REPLICA works on a writable instance the catalog does not name
    the master, e.g. a new master after it won the election and before the
    master change in the catalog:

    1. Start a leader and a replica in the same replicaset of a storage tier.
    2. Make the replica the election leader behind the governor's back.
    3. Check that REPLICA from a router in another tier still reads from it:
       the storage pins its buckets itself instead of using a ref the router
       never took.

    The router is not the leader: once the leader is a read-only follower, it
    would run a REPLICA query on its own replicaset locally.
    """

    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        router:
            replication_factor: 1
            can_vote: true
        storage:
            replication_factor: 2
            can_vote: true
"""
    )

    router = cluster.add_instance(wait_online=True, tier="router")
    leader = cluster.add_instance(wait_online=True, tier="storage", replicaset_name="r99")
    replica = cluster.add_instance(wait_online=True, tier="storage", replicaset_name="r99")
    assert leader.replicaset_master_name() == leader.name

    leader.sql(
        """
        CREATE TABLE wonderland (
            id INT PRIMARY KEY,
            creature STRING,
            count INT
        ) DISTRIBUTED BY (id) IN TIER storage
        """
    )
    leader.sql(
        """
        INSERT INTO wonderland
        VALUES (1, 'alice', 1), (2, 'krolik', 1), (3, 'gorilla', 0)
        """
    )

    # Every tier runs elections, so only the election leader is writable. The
    # promotion fails with an outdated term if the leader has just bumped it.
    def promote_replica():
        replica.eval("box.ctl.promote()")
        assert replica.eval("return box.info.ro") is False

    Retriable().call(promote_replica)
    assert leader.replicaset_master_name() == leader.name

    rows = router.sql(
        """
        SELECT pico_instance_name(pico_instance_uuid()), creature
        FROM wonderland
        ORDER BY creature
        OPTION (READ_PREFERENCE = REPLICA)
        """
    )

    assert rows == [
        [replica.name, "alice"],
        [replica.name, "gorilla"],
        [replica.name, "krolik"],
    ]


def test_any_prefers_replica_and_falls_back_to_leader(cluster: Cluster):
    """
    Verify the documented remote READ_PREFERENCE = ANY order:

    1. Send a query from a router to a storage replicaset with a healthy replica.
    2. Check that the replica, not the leader, executes it.
    3. Mark the connected replica unhealthy in vshard while it remains Online.
    4. Check that the same query falls back to the leader.
    """

    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        router:
            replication_factor: 1
            can_vote: true
        storage:
            replication_factor: 2
            can_vote: true
"""
    )

    router = cluster.add_instance(wait_online=True, tier="router")
    leader = cluster.add_instance(wait_online=True, tier="storage", replicaset_name="r99")
    replica = cluster.add_instance(wait_online=True, tier="storage", replicaset_name="r99")
    assert leader.replicaset_master_name() == leader.name

    leader.sql(
        """
        CREATE TABLE wonderland (
            id INT PRIMARY KEY,
            creature STRING,
            count INT
        ) DISTRIBUTED BY (id) IN TIER storage
        """
    )
    leader.sql(
        """
        INSERT INTO wonderland
        VALUES (1, 'alice', 1), (2, 'krolik', 1), (3, 'gorilla', 0)
        """
    )

    query = """
        SELECT pico_instance_name(pico_instance_uuid()), creature
        FROM wonderland
        ORDER BY creature
        OPTION (READ_PREFERENCE = ANY)
    """

    def query_target() -> str:
        rows = router.sql(query)
        targets = {row[0] for row in rows}
        assert len(targets) == 1, rows
        assert [row[1] for row in rows] == ["alice", "gorilla", "krolik"]
        return targets.pop()

    wait_vshard_replicas_healthy(router, "storage")
    assert query_target() == replica.name

    mark_vshard_replica_unhealthy(router, replica, "storage")
    assert router.current_state(replica)[0] == "Online"

    assert query_target() == leader.name


def test_replica_balancing_is_independent_per_replicaset(cluster: Cluster):
    """
    Verify that fan-out reads balance each replicaset independently:

    1. Start two storage replicasets with two replicas each.
    2. Execute the same broadcast REPLICA query several times.
    3. Check that both replicas of each replicaset serve reads.
    """

    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        router:
            replication_factor: 1
            can_vote: true
        storage:
            replication_factor: 3
            can_vote: true
"""
    )

    router = cluster.add_instance(wait_online=True, tier="router")
    first_leader = cluster.add_instance(wait_online=True, tier="storage", replicaset_name="r1")
    first_replicas = [cluster.add_instance(wait_online=True, tier="storage", replicaset_name="r1") for _ in range(2)]
    second_leader = cluster.add_instance(wait_online=True, tier="storage", replicaset_name="r2")
    second_replicas = [cluster.add_instance(wait_online=True, tier="storage", replicaset_name="r2") for _ in range(2)]
    cluster.wait_until_buckets_balanced()

    first_leader.sql("CREATE TABLE balance_test (id INT PRIMARY KEY) DISTRIBUTED BY (id) IN TIER storage")
    values = ", ".join(f"({value})" for value in range(100))
    first_leader.sql(f"INSERT INTO balance_test VALUES {values}")

    replicaset_by_instance = {
        **{replica.name: "r1" for replica in first_replicas},
        **{replica.name: "r2" for replica in second_replicas},
    }
    observed: dict[str, set[str]] = {"r1": set(), "r2": set()}
    wait_vshard_replicas_healthy(router, "storage")
    query = """
        SELECT pico_instance_name(pico_instance_uuid()), id
        FROM balance_test
        OPTION (READ_PREFERENCE = REPLICA)
    """

    for _ in range(4):
        targets = {row[0] for row in router.sql(query)}
        assert first_leader.name not in targets
        assert second_leader.name not in targets
        for target in targets:
            observed[replicaset_by_instance[target]].add(target)

    assert observed == {
        "r1": {replica.name for replica in first_replicas},
        "r2": {replica.name for replica in second_replicas},
    }


def test_replica_custom_plan(cluster: Cluster):
    i1 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    i2 = cluster.add_instance(wait_online=True, replicaset_name="r99")
    # i1 is leader as the first member of the replicaset
    assert i2.replicaset_master_name() == i1.name

    # prepare data for DQL
    # base table and data
    init_table(i1)
    # second table with the same columns but different sharding key to force motion segment
    i1.sql("create table zoo (id int primary key, creature string, count int) distributed by (creature)")
    i1.sql("insert into zoo select * from wonderland")

    dql_query = """
        select pico_instance_name(pico_instance_uuid()), count(*)
        from wonderland
        join zoo on wonderland.id = zoo.id
        option(read_preference = replica)
    """

    dql = i1.sql(dql_query)
    # it's ok for custom plan to return data from the router
    assert dql == [[i1.name, 3]]
    dql = i2.sql(dql_query)
    assert dql == [[i2.name, 3]]


@pytest.mark.parametrize(
    "should_succeed, read_preference",
    [
        (True, "leader"),
        (False, "replica"),
        (False, "any"),
    ],
)
def test_replica_alter_system_unlogged(cluster: Cluster, should_succeed: bool, read_preference: str):
    """
    Test that unlogged tables are forbidden to read from replicas when read_preference is not set to leader system-wise
    """
    i1 = cluster.add_instance(wait_online=True, replicaset_name="unlogged_rs")
    i2 = cluster.add_instance(wait_online=True, replicaset_name="unlogged_rs")
    # i1 is leader as the first member of the replicaset
    assert i2.replicaset_master_name() == i1.name

    # prepare data for DQL
    init_unlogged_table(i1)
    dql_query = """
        select pico_instance_name(pico_instance_uuid()), creature
        from wonderland
        order by creature
    """

    i1.sql(f"alter system set read_preference = '{read_preference}'")
    if should_succeed:
        dql_expect = [[i1.name, "alice"], [i1.name, "gorilla"], [i1.name, "krolik"]]

        dql = i1.sql(dql_query)
        assert dql == dql_expect
        dql = i2.sql(dql_query)
        assert dql == dql_expect
    else:
        error_message = "read_preference must be set to 'leader' when querying unlogged tables"
        with pytest.raises(TarantoolError, match=error_message):
            i1.sql(dql_query)
        with pytest.raises(TarantoolError, match=error_message):
            i2.sql(dql_query)


@pytest.mark.parametrize(
    "should_succeed, read_preference_option",
    [
        (True, ""),
        (True, "option(read_preference = leader)"),
        (False, "option(read_preference = replica)"),
        (False, "option(read_preference = any)"),
    ],
)
def test_unlogged_table_read_preference(cluster: Cluster, should_succeed: bool, read_preference_option: str):
    """
    Test that unlogged tables are forbidden to read from replicas when read_preference is not set to leader as a DQL option
    """
    i1 = cluster.add_instance(wait_online=True, replicaset_name="unlogged_rs")
    i2 = cluster.add_instance(wait_online=True, replicaset_name="unlogged_rs")
    assert i2.replicaset_master_name() == i1.name

    init_unlogged_table(i1)

    dql_query = f"""
        select pico_instance_name(pico_instance_uuid()), creature
        from wonderland
        order by creature
        {read_preference_option}
    """

    if should_succeed:
        dql_expect = [[i1.name, "alice"], [i1.name, "gorilla"], [i1.name, "krolik"]]

        dql = i1.sql(dql_query)
        assert dql == dql_expect
        dql = i2.sql(dql_query)
        assert dql == dql_expect
    else:
        error_message = "read_preference must be set to 'leader' when querying unlogged tables"
        with pytest.raises(TarantoolError, match=error_message):
            i1.sql(dql_query)
        with pytest.raises(TarantoolError, match=error_message):
            i2.sql(dql_query)


def test_user_can_specify_read_preference(cluster: Cluster):
    cluster.deploy(instance_count=2, init_replication_factor=2)

    master = cluster.masters()[0]
    master.sql("""CREATE USER postgres WITH PASSWORD 'Passw0rd'""", sudo=True)
    master.sql("""GRANT CREATE TABLE TO postgres""", sudo=True)

    master_conn = master.connect_via_pgproto(user="postgres", password="Passw0rd")
    master_conn.execute("CREATE TABLE t (a INT PRIMARY KEY)")
    master_conn.execute("SELECT * FROM t WHERE a = 1 OPTION(READ_PREFERENCE = REPLICA)")
