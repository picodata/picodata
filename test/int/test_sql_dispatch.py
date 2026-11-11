import pytest

from conftest import Cluster, Instance, TarantoolError, log_crawler


def lref_count(instance: Instance) -> int:
    return instance.eval("return require('vshard.storage.ref').count")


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
