from conftest import Cluster

from test_plugin import make_context

# The cas route is registered by testservice_3 when its config has
# test_type == "cas_restricted_user" (see testplug/src/lib.rs).
PLUGIN = "testplug_sdk"
VERSION = "0.1.0"
SERVICE = "testservice_3"

PASSWORD = "T0psecret"
USER = "cas_user"
USER_NOACCESS = "cas_user_noaccess"
ACCESS_DENIED_MSG = b"Write access to space 'cas_table' is denied for user 'cas_user_noaccess'"


def _setup_cas(cluster: Cluster, instance_count: int):
    """Install the plugin with the cas route, create a global table and two
    users: `cas_user` with full access to the table and `cas_user_noaccess`
    without any grants. Neither gets access to the internal `_raft_*` spaces.

    Returns (instances, space_id).
    """
    instances = cluster.deploy(instance_count=instance_count)
    i1 = instances[0]

    # The config is set before the plugin is enabled: the service must not
    # start with the manifest default `internal` test type, which does a cas
    # in on_start and aborts the instance when it is repeated on a restart.
    i1.call("pico.install_plugin", PLUGIN, VERSION)
    i1.call("pico.migration_up", PLUGIN, VERSION, timeout=30)
    i1.sql(f"ALTER PLUGIN {PLUGIN} {VERSION} SET {SERVICE}.test_type = 'cas_restricted_user'")
    i1.call("pico.service_append_tier", PLUGIN, VERSION, SERVICE, "default")
    i1.call("pico.enable_plugin", PLUGIN, VERSION, timeout=30)

    # A cas dml is applied through the raft log on every instance, so the
    # target must be a global table.
    i1.sql(
        "CREATE TABLE cas_table (id INTEGER NOT NULL, value TEXT NOT NULL, "
        "PRIMARY KEY (id)) USING MEMTX DISTRIBUTED GLOBALLY"
    )
    i1.sql(f"CREATE USER {USER} WITH PASSWORD '{PASSWORD}' USING chap-sha1")
    i1.sql(f"GRANT READ ON TABLE cas_table TO {USER}")
    i1.sql(f"GRANT WRITE ON TABLE cas_table TO {USER}")
    i1.sql(f"CREATE USER {USER_NOACCESS} WITH PASSWORD '{PASSWORD}' USING chap-sha1")

    # The request carries the space id instead of the name: a name lookup
    # reads `_space` under the caller's credentials.
    space_id = i1.eval("return box.space.cas_table.id")
    return instances, space_id


def _call_cas(instance, user: str, space_id: int, id: int, value: str) -> bytes:
    with instance.connect(timeout=5, user=user, password=PASSWORD) as conn:
        return conn.call(
            ".proc_rpc_dispatch",
            "/cas",
            f"{space_id};{id};{value}".encode(),
            make_context(service=SERVICE),
        )


def test_plugin_cas_restricted_user(cluster: Cluster):
    """A user without access to the internal `_raft_*` spaces can use the
    plugin cas API (picodata#3381): before the fix, the cas read them under
    the caller's credentials, which aborted the instance. Access to the
    target space is still checked against the caller.

    The only instance of the cluster is the raft leader, so this covers the
    leader-local execution path.
    """
    (i1,), space_id = _setup_cas(cluster, 1)

    res = _call_cas(i1, USER, space_id, 1, "hello")
    assert res.startswith(b"ok:")
    assert i1.sql("SELECT id, value FROM cas_table WHERE id = 1") == [[1, "hello"]]

    res = _call_cas(i1, USER_NOACCESS, space_id, 2, "world")
    assert res.startswith(b"err:")
    assert ACCESS_DENIED_MSG in res
    assert i1.sql("SELECT id, value FROM cas_table WHERE id = 2") == []


def test_plugin_cas_forwarded_to_leader(cluster: Cluster):
    """A route call handled by a follower is forwarded to the raft leader,
    where the access check must be enforced as well.
    """
    instances, space_id = _setup_cas(cluster, 2)
    leader = cluster.wait_leader_elected(instances)
    follower = next(i for i in instances if i is not leader)

    res = _call_cas(follower, USER, space_id, 1, "hello")
    assert res.startswith(b"ok:")
    # The route returns after the entry is applied locally, so the follower
    # sees the row
    query = "SELECT id, value FROM cas_table WHERE id = 1"
    assert follower.sql(query) == [[1, "hello"]]

    # But the leader is not guaranateed to have applied the committed entry yet, need explicit sync
    _, index, _ = res.split(b":")
    leader.raft_wait_index(int(index))
    assert leader.sql(query) == [[1, "hello"]]

    res = _call_cas(follower, USER_NOACCESS, space_id, 2, "world")
    assert res.startswith(b"err:")
    assert ACCESS_DENIED_MSG in res
    assert leader.sql("SELECT id, value FROM cas_table WHERE id = 2") == []
