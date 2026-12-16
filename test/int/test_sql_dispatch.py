import threading
import time

import pytest

from conftest import Cluster, Instance, Retriable, TarantoolError, log_crawler


def lref_count(instance: Instance) -> int:
    return instance.eval("return require('vshard.storage.ref').count")


def sched_ref_count(instance: Instance) -> int:
    # Holds bucket moves back, unlike `lref_count`.
    return instance.eval("return tonumber(require('vshard.registry').storage_sched.state.ref_count)")


def replace_lref_add(instance: Instance, body: str) -> None:
    # The router calls `pico.dispatch.lref.add` by name over IPROTO, so a
    # replaced function takes effect on the next call.
    instance.eval(
        f"""
        local lref = _G.pico.dispatch.lref
        assert(_G.sql_dispatch_original_lref_add == nil)
        _G.sql_dispatch_original_lref_add = lref.add
        lref.add = function() {body} end
        """
    )


def log_lref_del(instance: Instance) -> None:
    # Called by name like `lref.add`, so the router's calls log too.
    instance.eval(
        """
        local lref = _G.pico.dispatch.lref
        local lref_del = lref.del
        lref.del = function(...)
            local res, err = lref_del(...)
            require('log').info('test: lref.del, refs left: %d', lref.count)
            return res, err
        end
        """
    )


def restore_lref_add(instance: Instance) -> None:
    instance.eval(
        """
        local lref = _G.pico.dispatch.lref
        assert(_G.sql_dispatch_original_lref_add ~= nil)
        lref.add = _G.sql_dispatch_original_lref_add
        _G.sql_dispatch_original_lref_add = nil
        """
    )


def test_two_step_dispatch_releases_refs(cluster: Cluster):
    """
    Check the refs of a two-step leader dispatch on two replicasets:

    1. A successful query releases the refs on both replicasets.
    2. When lref.add fails on one replicaset, with an exception or with
       `nil, err`, the error reaches the client and the ref on the other
       replicaset is released.
    3. When lref.use fails in `.proc_sql_execute`, all refs are released.
    """

    first = cluster.add_instance(wait_online=True, replicaset_name="r1")
    second = cluster.add_instance(wait_online=True, replicaset_name="r2")
    cluster.wait_until_buckets_balanced()

    first.sql("CREATE TABLE test_dispatch (id INT PRIMARY KEY, value STRING)")
    first.sql("INSERT INTO test_dispatch VALUES (1, 'one'), (2, 'two')")
    query = "SELECT * FROM test_dispatch ORDER BY id"

    def assert_no_refs():
        assert lref_count(first) == 0
        assert lref_count(second) == 0

    # The router deletes the refs of a failed query without waiting for the
    # responses, so a test of a failed query waits for the deletes in the log.
    for instance in (first, second):
        log_lref_del(instance)

    def watch_lref_del():
        return [log_crawler(i, "test: lref.del, refs left: 0") for i in (first, second)]

    def wait_no_refs(crawlers):
        for crawler in crawlers:
            crawler.wait_matched()
        assert_no_refs()

    assert first.sql(query) == [[1, "one"], [2, "two"]]
    assert_no_refs()

    crawlers = watch_lref_del()
    replace_lref_add(second, "error('injected lref.add exception')")
    try:
        with pytest.raises(TarantoolError, match="failed to add bucket reference.*injected lref.add exception"):
            first.sql(query)
    finally:
        restore_lref_add(second)
    wait_no_refs(crawlers)

    # vshard reports a failed ref as `nil, err`, not as an exception.
    crawlers = watch_lref_del()
    replace_lref_add(
        second,
        "return nil, require('vshard.error').vshard(require('vshard.error').code.STORAGE_IS_DISABLED, 'injected')",
    )
    try:
        with pytest.raises(TarantoolError, match="failed to add bucket reference.*Storage is disabled: injected"):
            first.sql(query)
    finally:
        restore_lref_add(second)
    wait_no_refs(crawlers)

    crawlers = watch_lref_del()
    injection = "SQL_STORAGE_REF_USE_FAIL"
    second.call("pico._inject_error", injection, True)
    try:
        with pytest.raises(TarantoolError, match="Failed to use a storage reference: injected error"):
            first.sql(query)
    finally:
        second.call("pico._inject_error", injection, False)
    wait_no_refs(crawlers)

    assert first.sql(query) == [[1, "one"], [2, "two"]]
    assert_no_refs()


def test_dispatch_does_not_need_catalog_privileges(cluster: Cluster):
    """
    The first query to a peer creates the connection to it, which reads
    `_pico_instance` and `_pico_peer_address`. The SQL user doesn't need
    privileges on them: the public role may have lost them.
    """

    first = cluster.add_instance(wait_online=True, replicaset_name="r1")
    second = cluster.add_instance(wait_online=True, replicaset_name="r2")
    cluster.wait_until_buckets_balanced()

    user, password = "dispatch_user", "Passw0rd#1"
    first.sql("CREATE TABLE test_dispatch (id INT PRIMARY KEY)", sudo=True)
    first.sql(f"CREATE USER \"{user}\" WITH PASSWORD '{password}' USING chap-sha1", sudo=True)
    first.sql(f'GRANT READ ON TABLE "test_dispatch" TO "{user}"', sudo=True)
    first.sql('REVOKE READ ON TABLE "_pico_instance" FROM "public"', sudo=True)
    first.sql('REVOKE READ ON TABLE "_pico_peer_address" FROM "public"', sudo=True)

    # Insert on the second instance, so that the first one has no SQL
    # connection to the second one yet.
    rows = [[i] for i in range(1, 101)]
    values = ", ".join(f"({i})" for [i] in rows)
    second.sql(f"INSERT INTO test_dispatch VALUES {values}", sudo=True)

    query = "SELECT * FROM test_dispatch ORDER BY id"
    assert first.sql(query, user=user, password=password) == rows


def test_dispatch_waits_for_restarting_master(cluster: Cluster):
    """
    A query to a master that refuses connections while it restarts waits for
    it within the query timeout, as the vshard router did, instead of failing
    with `Connection refused`. Only connecting is retried, never a sent
    request, so DML waits too.

    The master is killed: a graceful shutdown makes it Offline, and the
    vshard reconfiguration that follows drops the cached bucket routes of the
    router, which then waits for route discovery before dispatching.
    """

    router = cluster.add_instance(wait_online=True, replicaset_name="r1")
    storage = cluster.add_instance(wait_online=True, replicaset_name="r2")
    # A third voter keeps the Raft quorum while the storage is down.
    cluster.add_instance(wait_online=True, replicaset_name="r3")
    cluster.wait_until_buckets_balanced()

    router.sql("CREATE TABLE test_dispatch (id INT PRIMARY KEY, value INT)")
    values = ", ".join(f"({i}, {i})" for i in range(1, 101))
    router.sql(f"INSERT INTO test_dispatch VALUES {values}")
    key = storage.eval("return box.space.test_dispatch:select(nil, {limit = 1})[1].id")

    queries = [
        ("SELECT value FROM test_dispatch WHERE id = ?", [key], [[key]]),
        ("UPDATE test_dispatch SET value = ? WHERE id = ?", [-key, key], {"row_count": 1}),
    ]
    for query, params, expected in queries:
        # The router has the bucket route cached and an SQL connection to the
        # storage.
        assert router.sql("SELECT id FROM test_dispatch WHERE id = ?", key) == [[key]]
        storage.kill()

        result: list = []
        thread = threading.Thread(target=lambda: result.append(_sql_or_error(router, query, *params)))
        thread.start()
        # The query is waiting for the storage, not failed.
        time.sleep(1)
        assert thread.is_alive()

        storage.start()
        thread.join()
        assert result == [expected]
        storage.wait_online()

    assert router.sql("SELECT value FROM test_dispatch WHERE id = ?", key) == [[-key]]


def _sql_or_error(instance: Instance, query: str, *params):
    try:
        return instance.sql(query, *params, timeout=60)
    except Exception as e:
        return e


def test_failed_dispatch_does_not_send_waiting_parts(cluster: Cluster):
    """
    A DML over two replicasets fails at once on one of them while the master
    of the other one restarts. The part that waits for the connection to the
    restarting master is never sent: the client has got the error already, and
    a retry of the DML must not meet the part applied behind its back.
    """

    router = cluster.add_instance(wait_online=True, replicaset_name="r1")
    storage = cluster.add_instance(wait_online=True, replicaset_name="r2")
    # A third voter keeps the Raft quorum while the storage is down.
    cluster.add_instance(wait_online=True, replicaset_name="r3")
    cluster.wait_until_buckets_balanced()

    router.sql("CREATE TABLE test_dispatch (id INT PRIMARY KEY, value INT)")
    values = ", ".join(f"({i}, {i})" for i in range(1, 101))
    router.sql(f"INSERT INTO test_dispatch VALUES {values}")
    # A key taken on the router's replicaset, and a free key on the storage.
    taken = router.eval("return box.space.test_dispatch:select(nil, {limit = 1})[1].id")
    free = storage.eval("return box.space.test_dispatch:select(nil, {limit = 1})[1].id")
    # Also caches the route of the free key's bucket on the router.
    assert router.sql("DELETE FROM test_dispatch WHERE id = ?", free) == {"row_count": 1}

    storage.kill()
    started = time.monotonic()
    with pytest.raises(TarantoolError, match="Duplicate key exists"):
        router.sql("INSERT INTO test_dispatch VALUES (?, 0), (?, 0)", taken, free, timeout=60)
    # The query failed on the router's replicaset without waiting for the storage.
    assert time.monotonic() - started < 10

    storage.start()
    storage.wait_online()
    # A part sent on the first connection attempt after the restart would have
    # run by now.
    time.sleep(1)
    assert router.sql("SELECT id FROM test_dispatch WHERE id = ?", free) == []


def test_dispatch_follows_reused_instance_name(cluster: Cluster):
    """
    The name of an expelled instance may be given to a new one, with another
    raft id and address. The router sends SQL to the new instance, not to the
    address of the expelled one it has connected to before.
    """

    cluster.set_service_password("secret")
    router = cluster.add_instance(wait_online=True, replicaset_name="r1")
    master = cluster.add_instance(wait_online=True, replicaset_name="r2")
    replica = cluster.add_instance(wait_online=True, replicaset_name="r2", name="sql_replica")
    cluster.wait_until_buckets_balanced()

    router.sql("CREATE TABLE test_dispatch (id INT PRIMARY KEY)")
    router.sql("INSERT INTO test_dispatch VALUES " + ", ".join(f"({i})" for i in range(1, 101)))
    key = master.eval("return box.space.test_dispatch:select(nil, {limit = 1})[1].id")
    query = """
        SELECT pico_instance_uuid() FROM test_dispatch WHERE id = ?
        OPTION (read_preference = replica)
    """
    assert router.sql(query, key, timeout=30) == [[replica.uuid()]]

    replica.terminate()
    cluster.expel(replica)
    cluster.wait_has_states(replica, "Expelled", "Expelled")
    new_replica = cluster.add_instance(wait_online=True, replicaset_name="r2", name="sql_replica")
    assert new_replica.port != replica.port

    assert router.sql(query, key, timeout=30) == [[new_replica.uuid()]]


def test_waiting_request_does_not_reach_former_master(cluster: Cluster):
    """
    Requests for the master wait for their connection while the master is down.
    Once it is marked offline and its replicaset gets a new master, they fail
    instead of waiting for the former master till their deadline: once back, it
    would answer a read with stale data.
    """

    router = cluster.add_instance(wait_online=True, replicaset_name="r1")
    former = cluster.add_instance(wait_online=True, replicaset_name="r2")
    master = cluster.add_instance(wait_online=True, replicaset_name="r2")
    cluster.wait_until_buckets_balanced()
    assert former.replicaset_master_name() == former.name

    router.sql("ALTER SYSTEM SET governor_auto_offline_timeout = 3")
    router.sql("CREATE TABLE test_dispatch (id INT PRIMARY KEY, value INT)")
    router.sql("INSERT INTO test_dispatch VALUES " + ", ".join(f"({i}, 0)" for i in range(1, 101)))
    key = former.eval("return box.space.test_dispatch:select(nil, {limit = 1})[1].id")
    # Caches the route of the bucket on the router.
    read = "SELECT value FROM test_dispatch WHERE id = ?"
    assert router.sql(read, key) == [[0]]

    former.kill()
    queries = [
        (read, [key]),
        # A two-step query, its refs wait for the connection.
        ("SELECT sum(value) FROM test_dispatch", []),
        ("UPDATE test_dispatch SET value = 2 WHERE id = ?", [key]),
    ]
    results: dict = {}

    def run(query, params):
        results[query] = _sql_or_error(router, query, *params)

    threads = [threading.Thread(target=run, args=query) for query in queries]
    for thread in threads:
        thread.start()

    def master_is_switched():
        rows = router.sql("SELECT current_master_name FROM _pico_replicaset WHERE name = 'r2'")
        assert rows == [[master.name]]

    Retriable().call(master_is_switched)
    for thread in threads:
        # They give up between two connection attempts, 100 ms apart.
        thread.join(timeout=10)
        assert not thread.is_alive()
    for query, _ in queries:
        # The former master is first marked offline, then replaced.
        error = str(results[query])
        assert "is going offline" in error or "is no longer the master" in error, query

    assert master.sql("UPDATE test_dispatch SET value = 1 WHERE id = ?", key) == {"row_count": 1}
    former.start()
    former.wait_online()
    assert router.sql(read, key) == [[1]]


def test_full_scan_during_sync_tier_expansion(cluster: Cluster):
    """
    In a sync tier a replicaset has no `_bucket` until it has gathered its
    replication factor and its master has configured vshard. A full scan fails
    in the meantime, but leaves no ref on the replicaset: vshard used to count
    the ref, fail on the missing `_bucket` and never let buckets move there.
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
        sync_tier:
            replication_factor: 2
            can_vote: false
            replication_mode: sync
            bucket_count: 30
"""
    )
    arbiter = cluster.add_instance(tier="arbiter", wait_online=True)
    router = cluster.add_instance(tier="sync_tier", replicaset_name="r1", wait_online=False)
    cluster.add_instance(tier="sync_tier", replicaset_name="r1", wait_online=False)
    cluster.wait_online()

    router.sql('CREATE TABLE test_dispatch (id INT PRIMARY KEY) DISTRIBUTED BY (id) IN TIER "sync_tier"')
    router.sql("INSERT INTO test_dispatch VALUES " + ", ".join(f"({i})" for i in range(1, 17)))
    query = "SELECT count(*) FROM test_dispatch"
    assert router.sql(query) == [[16]]

    storage = cluster.add_instance(tier="sync_tier", replicaset_name="r2", wait_online=True)
    cluster.wait_governor_status("idle")
    with pytest.raises(TarantoolError, match="replicaset r2 has no master"):
        router.sql(query)
    assert sched_ref_count(storage) == 0

    # The replicaset is marked ready before its master creates `_bucket`.
    injection = "BLOCK_BEFORE_VSHARD_RECONFIGURATION"
    storage.call("pico._inject_error", injection, True)
    cluster.add_instance(tier="sync_tier", replicaset_name="r2", wait_online=False).start()

    def replicaset_is_ready():
        assert router.sql("SELECT state FROM _pico_replicaset WHERE name = 'r2'") == [["ready"]]

    Retriable().call(replicaset_is_ready)
    with pytest.raises(TarantoolError, match="Configuration of the storage is in progress"):
        router.sql(query)
    assert sched_ref_count(storage) == 0

    # vshard creates `_bucket` and then its indexes, each waiting for the quorum.
    storage.eval("box.schema.space.create('_bucket'):create_index('pk')")
    with pytest.raises(TarantoolError, match="Configuration of the storage is in progress"):
        router.sql(query)
    assert sched_ref_count(storage) == 0
    storage.eval("box.space._bucket:drop()")
    storage.call("pico._inject_error", injection, False)

    cluster.wait_online()
    cluster.wait_until_buckets_balanced(exclude=[arbiter])
    assert sched_ref_count(storage) == 0

    def all_rows_are_read():
        assert router.sql(query) == [[16]]

    Retriable().call(all_rows_are_read)
