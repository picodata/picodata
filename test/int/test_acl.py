import pytest
from conftest import MAX_LOGIN_ATTEMPTS, Cluster, Instance, TarantoolError, make_config
from tarantool.error import NetworkError  # type: ignore
from tarantool.connection import Connection  # type: ignore

VALID_PASSWORD = "L0ng enough"
PASSWORD_MIN_LENGTH_KEY = "password_min_length"


def expected_min_password_violation_error(min_length: int):
    return f"invalid password: too short (expected at least {min_length} characters, got"


def set_min_password_len(cluster: Cluster, i1: Instance, min_password_len: int):
    read_index = cluster.instances[0].raft_read_index()

    # Successful insert
    ret, _ = cluster.cas(
        "replace",
        "_pico_property",
        [PASSWORD_MIN_LENGTH_KEY, min_password_len],
        index=read_index,
    )
    assert ret == read_index + 1
    cluster.raft_wait_index(ret)
    check = i1.call("box.space._pico_property:get", PASSWORD_MIN_LENGTH_KEY)
    assert check[1] == min_password_len


def test_max_login_attempts(cluster: Cluster):
    i1, i2, _ = cluster.deploy(instance_count=3)

    i1.sql(""" CREATE USER "foo" WITH PASSWORD 'T0psecret' USING chap-sha1 OPTION (timeout = 3) """)

    def connect(i: Instance, user: str | None = None, password: str | None = None) -> Connection:
        return Connection(
            i.host,
            i.port,
            user=user,
            password=password,
            connect_now=True,
            reconnect_max_attempts=0,
        )

    def assert_current_user(c: Connection, user: str):
        assert c.call(".proc_sql_dispatch", "SELECT CURRENT_USER", [])[0][0]["rows"] == [[user]]

    # First login is successful
    c = connect(i1, user="foo", password="T0psecret")
    assert c
    assert_current_user(c, "foo")

    # Several failed login attempts but one less than maximum
    for _ in range(MAX_LOGIN_ATTEMPTS - 1):
        with pytest.raises(NetworkError, match="User not found or supplied credentials are invalid"):
            # incorrect password
            connect(i1, user="foo", password="baz")

    # Still possible to login. Resets the attempts counter
    c = connect(
        i1,
        user="foo",
        password="T0psecret",
    )
    assert c
    assert_current_user(c, "foo")

    # Maximum failed login attempts
    for _ in range(MAX_LOGIN_ATTEMPTS):
        with pytest.raises(NetworkError, match="User not found or supplied credentials are invalid"):
            # incorrect password
            connect(i1, user="foo", password="baz")

    # Next login even with correct password fails as the limit is reached
    with pytest.raises(NetworkError, match="Maximum number of login attempts exceeded"):
        connect(i1, user="foo", password="T0psecret")

    # Unlock user - alter user login is interpreted as grant session
    # which resets the login attempts counter.
    # Works from any peer
    acl = i2.sql('alter user "foo" with login', sudo=True)
    assert acl["row_count"] == 1

    # Now user can connect again
    c = connect(i1, user="foo", password="T0psecret")
    assert c


def test_sql_inside_session_su(cluster: Cluster):
    i1 = cluster.add_instance()
    i1.sql(""" CREATE USER "alice" WITH PASSWORD 'T0psecret' USING chap-sha1 """)
    i1.sql(""" CREATE TABLE "secret" ("id" INT PRIMARY KEY) DISTRIBUTED GLOBALLY """)

    # The session user is pico_service, the effective one is alice.
    sql_as_alice = """
        local query = ...
        return box.session.su('alice', function()
            local res, err = pico.sql(query)
            return {rows = res and res.rows, err = err and tostring(err)}
        end)
    """

    # The first run misses the plan cache, the second one hits it,
    # both must run as alice.
    for _ in range(2):
        res = i1.eval(sql_as_alice, "SELECT CURRENT_USER")
        assert res == {"rows": [["alice"]]}

        res = i1.eval(sql_as_alice, """ SELECT * FROM "secret" """)
        assert "Read access to space 'secret' is denied for user 'alice'" in res["err"]


def test_anonymous_block_checks_table_privileges(cluster: Cluster):
    i1 = cluster.add_instance()
    i1.sql(f""" CREATE USER alice WITH PASSWORD '{VALID_PASSWORD}' USING chap-sha1 """)
    for distribution in ("GLOBALLY", "BY (id)"):
        suffix = "g" if distribution == "GLOBALLY" else "s"
        secret, writable = f"secret_{suffix}", f"writable_{suffix}"
        for table in (secret, writable):
            i1.sql(f"CREATE TABLE {table} (id INT PRIMARY KEY, a INT) DISTRIBUTED {distribution}")
            i1.sql(f"INSERT INTO {table} VALUES (1, 1)")
        i1.sql(f"GRANT WRITE ON TABLE {writable} TO alice", sudo=True)

        def block_as_alice(body: str):
            return i1.sql(f"DO $$ BEGIN {body} END $$", user="alice", password=VALID_PASSWORD)

        with pytest.raises(TarantoolError, match=f"Read access to space '{secret}' is denied for user 'alice'"):
            block_as_alice(f"RETURN QUERY SELECT * FROM {secret} WHERE id = 1;")
        with pytest.raises(TarantoolError, match=f"Write access to space '{secret}' is denied for user 'alice'"):
            block_as_alice(f"INSERT INTO {secret} VALUES (2, 2);")
        # As outside a block, UPDATE and DELETE need Read and Write.
        with pytest.raises(TarantoolError, match=f"Read access to space '{writable}' is denied for user 'alice'"):
            block_as_alice(f"UPDATE {writable} SET a = 2 WHERE id = 1;")
        with pytest.raises(TarantoolError, match=f"Read access to space '{writable}' is denied for user 'alice'"):
            block_as_alice(f"DELETE FROM {writable} WHERE id = 1;")
        # A statement that is not permitted stops the whole block.
        with pytest.raises(TarantoolError, match=f"Read access to space '{secret}' is denied for user 'alice'"):
            block_as_alice(f"RETURN QUERY SELECT * FROM {secret} WHERE id = 3; INSERT INTO {writable} VALUES (3, 3);")
        assert i1.sql(f"SELECT * FROM {secret}") == [[1, 1]]
        assert i1.sql(f"SELECT * FROM {writable}") == [[1, 1]]

        block_as_alice(f"INSERT INTO {writable} VALUES (2, 2);")
        i1.sql(f"GRANT READ ON TABLE {writable} TO alice", sudo=True)
        block_as_alice(f"UPDATE {writable} SET a = 3 WHERE id = 2;")
        assert block_as_alice(f"RETURN QUERY SELECT * FROM {writable} WHERE id = 2;") == [[2, 3]]


def test_acl_basic(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=4, init_replication_factor=2)

    user = "Bobby"
    v = 3

    # Initial state.
    for i in cluster.instances:
        assert i.call("box.space._pico_property:get", "global_schema_version")[1] == v
        assert i.call("box.space._user.index.name:get", user) is None

    #
    #
    # Create user.
    i1.sql(f"CREATE USER \"{user}\" WITH PASSWORD '{VALID_PASSWORD}' using chap-sha1")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)
    v += 1

    # Schema was updated.
    for i in cluster.instances:
        assert i.call("box.space._pico_property:get", "global_schema_version")[1] == v
        assert i.call("box.space._user.index.name:get", user) is not None

    # Check that user by default has access to read _pico_instance and _pico_peer_address
    for i in cluster.instances:
        data_instances = i.sql("select * from _pico_instance", user=user, password=VALID_PASSWORD)
        data_peer_addresses = i.sql("select * from _pico_peer_address", user=user, password=VALID_PASSWORD)
        assert data_instances is not None
        assert data_peer_addresses is not None

    #
    #
    # Create a table to have something to grant privileges to.
    cluster.create_table(
        dict(
            name="money",
            format=[
                dict(name="owner", type="string", is_nullable=False),
                dict(name="amount", type="integer", is_nullable=False),
            ],
            primary_key=["owner"],
            distribution="sharded",
            sharding_key=["owner"],
            sharding_fn="murmur3",
        )
    )
    v += 1

    # TODO: remove this
    user_id = i1.eval("return box.space._user.index.name:get(...).id", user)

    # Grant some privileges.
    # Doing anything via remote function execution requires execute access
    # to the "universe"
    cluster.grant_box_privilege(user, "execute", "universe")

    i1.grant_privilege(user, "read", "table", "money")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)
    v += 1

    # Schema was updated once more.
    for i in cluster.instances:
        assert i.call("box.space._pico_property:get", "global_schema_version")[1] == v
        assert i.call("box.space._user:get", user_id) is not None
        assert i.eval(
            """return box.execute([[
                select count(*) from "_priv" where "grantee" = ?
            ]], {...}).rows""",
            user_id,
        ) != [[0]]

    # Find replicasets masters.
    # TODO: use picodata's routing facilities.
    masters = [i for i in cluster.instances if not i.eval("return box.info.ro")]

    # Make sure we actually do call to somebody.
    assert len(masters) != 0

    # Try writing into table on behalf of the user.
    for i in masters:
        dummy_bucket_id = 69
        with pytest.raises(
            TarantoolError,
            match="Write access to space 'money' is denied for user 'Bobby'",
        ):
            i.call(
                "box.space.money:insert",
                [user, dummy_bucket_id, 1_000_000],
                user=user,
                password=VALID_PASSWORD,
            )

    # Try reading from table on behalf of the user.
    for i in cluster.instances:
        assert i.call("box.space.money:select", user=user, password=VALID_PASSWORD) == []

    #
    #
    # Revoke the privilege.
    i1.revoke_privilege(user, "read", "table", "money")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)
    v += 1

    # Try reading from table on behalf of the user again.
    for i in cluster.instances:
        with pytest.raises(
            TarantoolError,
            match="Read access to space 'money' is denied for user 'Bobby'",
        ):
            assert i.call("box.space.money:select", user=user, password=VALID_PASSWORD) == []

    #
    #
    # Change user's password.
    old_password = VALID_PASSWORD
    new_password = "L0ng$3kr3T"
    i1.sql(f"ALTER USER \"{user}\" WITH PASSWORD '{new_password}' using chap-sha1")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)
    v += 1

    # Old password doesn't work.
    for i in cluster.instances:
        with pytest.raises(NetworkError, match="User not found or supplied credentials are invalid"):
            i.eval("return 1", user=user, password=old_password)

    # New password works.
    for i in cluster.instances:
        assert i.eval("return 1", user=user, password=new_password) == 1

    #
    #
    # Drop user.
    i1.sql(f'DROP USER "{user}"')
    index = i1.call(".proc_get_index")

    for i in cluster.instances:
        i.raft_wait_index(index)

    # Schema was updated yet again.
    v += 1
    for i in cluster.instances:
        assert i.call("box.space._pico_property:get", "global_schema_version")[1] == v
        assert i.call("box.space._user:get", user_id) is None
        assert i.eval(
            """return box.execute([[
                select count(*) from "_priv" where "grantee" = ?
            ]], {...}).rows""",
            user_id,
        ) == [[0]]

    # User was actually dropped.
    for i in cluster.instances:
        with pytest.raises(NetworkError, match="User not found or supplied credentials are invalid"):
            i.eval("return 1", user=user, password=new_password)


def test_acl_roles_basic(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=4, init_replication_factor=2)

    user = "Steven"

    # Create user.
    i1.sql(f"CREATE USER \"{user}\" WITH PASSWORD '{VALID_PASSWORD}' using chap-sha1")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    # Doing anything via remote function execution requires execute access
    # to the "universe"
    cluster.grant_box_privilege(user, "execute", "universe", None)

    # Try reading from table on behalf of the user.
    for i in cluster.instances:
        with pytest.raises(
            TarantoolError,
            match="Read access to space '_pico_property' is denied for user 'Steven'",
        ):
            i.call("box.space._pico_property:select", user=user, password=VALID_PASSWORD)

    #
    #
    # Create role.
    role = "PropertyReader"
    i1.sql(f'CREATE ROLE "{role}"')
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    # Grant the role read access.
    i1.grant_privilege(role, "read", "table", "_pico_property")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    # Assign role to user.
    i1.grant_privilege(user, "execute", "role", role)
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    # Try reading from table on behalf of the user again. Now succeed.
    for i in cluster.instances:
        rows = i.call("box.space._pico_property:select", user=user, password=VALID_PASSWORD)
        assert len(rows) > 0

    # Revoke read access from the role.
    i1.revoke_privilege(role, "read", "table", "_pico_property")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    # Try reading from table on behalf of the user yet again, which fails again.
    for i in cluster.instances:
        with pytest.raises(
            TarantoolError,
            match="Read access to space '_pico_property' is denied for user 'Steven'",
        ):
            i.call("box.space._pico_property:select", user=user, password=VALID_PASSWORD)

    # Drop the role.
    i1.sql(f'DROP ROLE "{role}"')
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    # Nothing changed here.
    for i in cluster.instances:
        with pytest.raises(
            TarantoolError,
            match="Read access to space '_pico_property' is denied for user 'Steven'",
        ):
            i.call("box.space._pico_property:select", user=user, password=VALID_PASSWORD)


def test_acl_alter(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=4, init_replication_factor=2)

    user = "Steven"

    # Create user.
    i1.sql(f"CREATE USER \"{user}\" WITH PASSWORD '{VALID_PASSWORD}' using chap-sha1")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    # Create a table to have something to grant privileges to.
    cluster.create_table(
        dict(
            name="zoo",
            format=[
                dict(name="animal", type="string", is_nullable=False),
                dict(name="age", type="integer", is_nullable=False),
            ],
            primary_key=["animal"],
            distribution="sharded",
            sharding_key=["animal"],
            sharding_fn="murmur3",
        )
    )

    # Assign useless role to user.
    i1.grant_privilege(user, "write", "table")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    # Try mutating table schema.
    with pytest.raises(TarantoolError, match="Alter access to space 'zoo' is denied for user 'Steven'"):
        i1.sql("ALTER TABLE zoo ADD COLUMN price INT", user=user, password=VALID_PASSWORD)

    # Try mutating system table schema.
    with pytest.raises(TarantoolError, match="Alter access to space '_pico_table' is denied for user 'Steven'"):
        i1.sql("ALTER TABLE _pico_table ADD COLUMN kek INT", user=user, password=VALID_PASSWORD)

    # Try renaming table.
    with pytest.raises(TarantoolError, match="Alter access to space 'zoo' is denied for user 'Steven'"):
        i1.sql("ALTER TABLE zoo RENAME TO circus", user=user, password=VALID_PASSWORD)

    # Try mutating table schema.
    with pytest.raises(TarantoolError, match="Alter access to space 'zoo' is denied for user 'Steven'"):
        i1.sql("ALTER TABLE zoo RENAME COLUMN age TO price", user=user, password=VALID_PASSWORD)

    # Assign useful role to user.
    i1.grant_privilege(user, "alter", "table")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    # Now mutating table schema works.
    i1.sql("ALTER TABLE zoo ADD COLUMN geo STRING", user=user, password=VALID_PASSWORD)
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    # Now mutating system table schema works.
    i1.sql("ALTER TABLE _pico_table ADD COLUMN kek INT", user=user, password=VALID_PASSWORD)
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    # Now renaming table works.
    i1.sql("ALTER TABLE zoo RENAME TO circus", user=user, password=VALID_PASSWORD)
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    # Now mutating table schema works.
    i1.sql("ALTER TABLE circus RENAME COLUMN age TO price", user=user, password=VALID_PASSWORD)
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)


def test_cas_permissions(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=4, init_replication_factor=2)

    user = "Steven"

    # Create user.
    i1.sql(f"CREATE USER \"{user}\" WITH PASSWORD '{VALID_PASSWORD}' using chap-sha1")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    with pytest.raises(
        Exception,
        match="Write access to table '_pico_property' is denied for all users",
    ):
        cluster.cas(
            "replace",
            "_pico_property",
            ["foo", 128],
            user=user,
        )

    i1.grant_privilege(user, "write", "table", "_pico_property")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    with pytest.raises(
        Exception,
        match="Write access to table '_pico_property' is denied for all users",
    ):
        cluster.cas(
            "replace",
            "_pico_property",
            ["foo", 128],
            user=user,
        )


def to_set_of_tuples(list_of_lists):
    return set((tuple(list) for list in list_of_lists))


# Flaky, see https://git.picodata.io/core/picodata/-/work_items/3371
@pytest.mark.flaky(reruns=3)
def test_acl_from_snapshot(cluster: Cluster):
    cluster.set_config_file(yaml=make_config(2))
    i1 = cluster.add_instance(wait_online=False, tier="arbiter")
    cluster.add_instance(wait_online=False, tier="storage")
    cluster.add_instance(wait_online=False, tier="storage")
    cluster.wait_online()
    cluster.wait_until_buckets_balanced()
    i4, [i5] = cluster.replicaset_instances(tier="storage")

    #
    # Initial state.
    #
    i1.sql(f"CREATE USER \"Sam\" WITH PASSWORD '{VALID_PASSWORD}'")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    i1.sql('CREATE ROLE "Captain"')
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    i1.grant_privilege("Sam", "read", "table", "_pico_property")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    i1.grant_privilege("Captain", "read", "table", "_pico_table")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    #
    # Before:
    #
    for i in [i4, i5]:
        assert to_set_of_tuples(i.call("box.schema.user.info", "Sam")) == {
            ("execute", "role", "public"),
            ("read", "space", "_pico_property"),
            ("session,usage", "universe", ""),
            ("alter", "user", "Sam"),
        }

        with pytest.raises(TarantoolError, match="User 'Blam' is not found"):
            i.call("box.schema.user.info", "Blam")

        assert to_set_of_tuples(i.call("box.schema.role.info", "Captain")) == {
            ("read", "space", "_pico_table"),
        }

        with pytest.raises(TarantoolError, match="Role 'Writer' is not found"):
            i.call("box.schema.role.info", "Writer")

    #
    # These will be catching up by snapshot.
    #
    i5.terminate()
    i4.terminate()

    #
    # These changes will arive by snapshot.
    #
    i1.sql('DROP USER "Sam"')
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    i1.sql(f"CREATE USER \"Blam\" WITH PASSWORD '{VALID_PASSWORD}'")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    i1.revoke_privilege("Captain", "read", "table", "_pico_table")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    i1.grant_privilege("Captain", "read", "table", "_pico_instance")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    i1.sql('CREATE ROLE "Writer"')
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    i1.grant_privilege("Writer", "write", "table")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    i1.grant_privilege("Blam", "execute", "role", "Writer")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    # Compact log to trigger snapshot generation.
    i1.raft_compact_log()

    #
    # Catchup by snapshot.
    #
    i4.start()
    i5.start()
    i4.wait_online()
    i5.wait_online()

    #
    # After:
    #
    for i in [i4, i5]:
        with pytest.raises(TarantoolError, match="User 'Sam' is not found"):
            i.call("box.schema.user.info", "Sam")

        assert to_set_of_tuples(i.call("box.schema.user.info", "Blam")) == {
            ("execute", "role", "public"),
            ("execute", "role", "Writer"),
            ("session,usage", "universe", ""),
            ("alter", "user", "Blam"),
        }

        assert to_set_of_tuples(i.call("box.schema.role.info", "Captain")) == {
            ("read", "space", "_pico_instance"),
        }

        assert to_set_of_tuples(i.call("box.schema.role.info", "Writer")) == {
            ("write", "space", ""),
        }


def test_acl_drop_table_with_privileges(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=1)

    # Check that we can drop a table with privileges granted on it.
    i1.sql(f"CREATE USER \"Dave\" WITH PASSWORD '{VALID_PASSWORD}'")
    index = i1.call(".proc_get_index")

    dave_id = i1.sql(""" select "id" from "_pico_user" where "name" = 'Dave' """)[0][0]

    def dave_privileges_count():
        return i1.sql(
            f""" select count(*) from "_pico_privilege" where "grantee_id" = {dave_id} """,
        )[0][0]

    dave_privileges_count_at_start = dave_privileges_count()

    cluster.raft_wait_index(index)
    ddl = i1.sql(
        """
        create table t (a int not null, primary key (a)) distributed by (a)
        """
    )
    assert ddl["row_count"] == 1
    assert dave_privileges_count_at_start == dave_privileges_count()

    i1.grant_privilege("Dave", "read", "table", "t")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)

    assert dave_privileges_count_at_start + 1 == dave_privileges_count()

    ddl = i1.sql(""" drop table t """)
    assert ddl["row_count"] == 1

    # Check that the picodata privilege on table t are gone.
    assert dave_privileges_count_at_start == dave_privileges_count()


def test_builtin_users_and_roles(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=1)

    # validate that builtin users and roles can be referenced in the GRANT command
    for user in ["admin", "guest", "public", "super", "replication"]:
        i1.grant_privilege(user, "read", "table", "_pico_property")

    i1.sql(f"CREATE USER \"Dave\" WITH PASSWORD '{VALID_PASSWORD}'")
    index = i1.call(".proc_get_index")
    i1.raft_wait_index(index)

    # granting already granted privilege does not raise an error
    index = i1.call(".proc_get_index")
    i1.sql('ALTER USER "Dave" WITH LOGIN')
    new_index = i1.call(".proc_get_index")
    assert index != new_index

    i1.grant_privilege("Dave", "execute", "role", "super")
    new_index = i1.call(".proc_get_index")
    assert index != new_index


def test_create_table_smoke(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=1)

    i1.sql(f"CREATE USER \"Dave\" WITH PASSWORD '{VALID_PASSWORD}' using chap-sha1")
    index = i1.call(".proc_get_index")
    cluster.raft_wait_index(index)
    with pytest.raises(
        Exception,
        match="Create access to space 't' is denied for user 'Dave'",
    ):
        i1.sql(
            """
            create table t (a int not null, primary key (a)) distributed by (a)
            """,
            user="Dave",
            password=VALID_PASSWORD,
        )

    i1.grant_privilege("Dave", "create", "table")

    with i1.connect(timeout=1, user="Dave", password=VALID_PASSWORD) as conn:
        ddl = conn.sql(
            """
            create table t (a int not null, primary key (a)) distributed by (a)
            """,
        )
        assert ddl["row_count"] == 1

        # Dave is the owner thus has all privileges on t
        ret = conn.sql("insert into t values(1);")
        assert ret["row_count"] == 1

        ret = conn.sql("select * from t")

        assert ret == {"metadata": [{"name": "a", "type": "int"}], "rows": [[1]]}

        ddl = conn.sql("drop table t")
        assert ddl["row_count"] == 1


def test_grant_and_revoke_default_users_privileges(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=1)

    i1.sql(f"CREATE USER \"Dave\" WITH PASSWORD '{VALID_PASSWORD}'")
    index = i1.call(".proc_get_index")

    # granting default privilege does not raise an error
    i1.grant_privilege("Dave", "execute", "role", "public")
    new_index = i1.call(".proc_get_index")
    assert index == new_index

    # granting default privilege does not raise an error
    i1.sql('ALTER USER "Dave" WITH LOGIN')
    new_index = i1.call(".proc_get_index")
    assert index != new_index  # AlterUser is always executed trough raft

    # granting default privilege does not raise an error
    i1.grant_privilege("Dave", "alter", "user", "Dave")
    new_index = i1.call(".proc_get_index")
    assert index != new_index  # AlterUser is always executed trough raft

    # revoke default privilege does not raise an error
    i1.sql('ALTER USER "Dave" WITH NOLOGIN')
    new_index = i1.call(".proc_get_index")
    assert index != new_index  # AlterUser is always executed trough raft

    index = new_index
    # already revoked, so it should be idempotent
    i1.sql('ALTER USER "Dave" WITH NOLOGIN')
    new_index = i1.call(".proc_get_index")
    assert index != new_index  # AlterUser is always executed trough raft


# it's part of https://git.picodata.io/picodata/picodata/picodata/-/issues/421
# https://git.picodata.io/picodata/tarantool/-/blob/82123356764155d1f4b294c0f2b96d919c2a8ec7/test/box/role.test.lua#L34
def test_circular_grants_for_role(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=1)

    i1.sql("CREATE ROLE Grandfather")

    i1.sql("CREATE ROLE Father")

    i1.sql("CREATE ROLE Son")

    i1.sql("CREATE ROLE Daughter")

    i1.sql("GRANT Father to Grandfather")

    i1.sql("GRANT Son to Father")

    i1.sql("GRANT Daughter to Father")

    # Graph of grants isn't tree
    i1.sql("GRANT Son to Daughter")

    # At this point graph of grants looks like:
    #               Grandfather
    #              /
    #             /
    #            /--->   Father
    #                /           \
    #               /             \
    #              /               \
    #             /                 \
    #            /                   \
    #           /                     \
    #          /->  Son <-- Daugther <-\

    def throws_on_grant(grantee, granted):
        with pytest.raises(
            TarantoolError,
            match=f"Granting role {granted.lower()} to role {grantee.lower()} would create a loop",
        ):
            i1.sql(f"GRANT {granted} to {grantee}")

    # Following grants creating a loop
    throws_on_grant("Son", "Grandfather")
    throws_on_grant("Son", "Father")
    throws_on_grant("Son", "Daughter")
    throws_on_grant("Daughter", "Grandfather")
    throws_on_grant("Daughter", "Father")
    throws_on_grant("Father", "Grandfather")

    # Giving user nested roles is allowed
    i1.sql(f"CREATE USER Dave WITH PASSWORD '{VALID_PASSWORD}'")

    i1.sql("GRANT Grandfather to Dave")

    i1.sql("GRANT Father to Dave")

    i1.sql("GRANT Son to Dave")

    # Granting role to itself isn't allowed
    throws_on_grant("Son", "Son")


def test_alter_system_roles(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=1)

    with pytest.raises(
        TarantoolError,
        match="role replication already exists",
    ):
        i1.sql("create user replication with password '111!aaaA'")

    with pytest.raises(
        TarantoolError,
        match="role replication already exists",
    ):
        i1.sql('create role "replication"')

    with pytest.raises(
        TarantoolError,
        match="dropping system role is not allowed",
    ):
        i1.sql('drop role "replication"')

    with pytest.raises(
        TarantoolError,
        match="dropping system role is not allowed",
    ):
        i1.sql('drop role "super"')

    with pytest.raises(
        TarantoolError,
        match="dropping system role is not allowed",
    ):
        i1.sql('drop role "public"')


def test_alter_system_user(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=1)

    with pytest.raises(
        TarantoolError,
        match="altering guest user's password is not allowed",
    ):
        i1.sql("alter user \"guest\" with password 'Validpa55word'")

    with pytest.raises(
        TarantoolError,
        match="dropping system user is not allowed",
    ):
        i1.sql('drop user "guest"')

    with pytest.raises(
        TarantoolError,
        match="dropping system user is not allowed",
    ):
        i1.sql('drop user "admin"')

    with pytest.raises(
        TarantoolError,
        match="dropping system user is not allowed",
    ):
        i1.sql('drop user "pico_service"')


def test_submit_sql_after_revoke_login(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=1)

    password = "Validpa55word"

    acl = i1.sql(f"create user \"alice\" with password '{password}' using chap-sha1", sudo=True)
    assert acl["row_count"] == 1

    acl = i1.sql('grant create table to "alice"', sudo=True)
    assert acl["row_count"] == 1

    with i1.connect(timeout=2, user="alice", password=password) as conn:
        assert conn.sql("SELECT CURRENT_USER")["rows"] == [["alice"]]

        ddl = conn.sql(
            """
            create table t (a int not null, primary key (a)) distributed by (a)
            """,
        )
        assert ddl["row_count"] == 1

        # alice is the owner thus has all privileges on t
        dml = conn.sql("insert into t values(1);")
        assert dml["row_count"] == 1

        # admin revokes login privilege
        acl = i1.sql('alter user "alice" with nologin', sudo=True)
        assert acl["row_count"] == 1

        # alice on the same connection should receive error that access is denied
        with pytest.raises(
            Exception,
            match="Execute access to function '.proc_sql_dispatch' is denied for user 'alice'",
        ):
            conn.sql("insert into t values(2);")

    # alice on a new connection should not ba able to login
    with pytest.raises(
        Exception,
        match="User does not have login privilege",
    ):
        i1.sql("insert into t values(2);", user="alice", password=password)


# TODO: test acl get denied when there's an unfinished ddl
# TODO: check various retryable cas outcomes when doing schema change requests


def test_admin_set_password(cluster: Cluster):
    import os

    os.environ["PICODATA_ADMIN_PASSWORD"] = "#AdminX12345"

    i1 = cluster.add_instance(wait_online=False)
    i1.env.update(os.environ)
    i1.start()
    i1.wait_online()

    password = os.getenv("PICODATA_ADMIN_PASSWORD")
    i1.sql(f"ALTER USER admin WITH PASSWORD '{password}' USING chap-sha1")
    with i1.connect(timeout=5, user="admin", password=password) as conn:
        assert conn.sql("SELECT CURRENT_USER")["rows"] == [["admin"]]

        query = conn.sql(
            'select * from "_pico_user"',
        )

        users = query["rows"]
        user_id = 1
        expected_user = "admin"
        expected_hash = ["chap-sha1", "oRcPNLNmy72trKXUATrE3RFCYtw="]
        for user in users:
            if user[0] == user_id:
                assert expected_user in user
                assert expected_hash in user

    i2 = cluster.add_instance(wait_online=False)
    i2.env.update(os.environ)
    i2.start()
    i2.wait_online()

    is_connected = False
    try:
        with i2.connect(timeout=5, user="admin", password="") as conn:
            conn.sql(
                'select * from "_pico_user"',
            )
        is_connected = True
    except Exception as err:
        print(f"Expected error occurred: {err}")

    assert not is_connected


def test_revoke_role_public(cluster: Cluster):
    i1 = cluster.add_instance(wait_online=False)
    i1.start()
    i1.wait_online()

    user = "billy"
    password = "Password1#"

    i1.sql('CREATE ROLE "reader";')
    i1.sql(f"""CREATE USER "{user}" WITH PASSWORD '{password}' USING chap-sha1;""")
    i1.sql(f"""GRANT "reader" TO "{user}";""")
    with pytest.raises(
        TarantoolError,
        match="Revoking role 'public' is denied",
    ):
        i1.sql(f"""REVOKE "public" FROM "{user}";""")

    i1.grant_privilege(user, "create", "table")
    with i1.connect(timeout=5, user=user, password=password) as conn:
        conn.sql(
            "CREATE TABLE warehouse (id INTEGER PRIMARY KEY);",
        )


def test_acl_try_drop_system_table(cluster: Cluster):
    i1, *_ = cluster.deploy(instance_count=1)

    user = "alex"
    password = "Validpa55word"
    sys_table = "_pico_plugin_config"
    i1.sql(f"CREATE USER \"{user}\" WITH PASSWORD '{password}' USING chap-sha1;")

    with pytest.raises(
        TarantoolError,
        match=f"Drop access to table '{sys_table}' is denied for all users",
    ):
        i1.sql(f"GRANT DROP ON TABLE {sys_table} TO {user};", sudo=True)

    with pytest.raises(
        TarantoolError,
        match=f"Drop access to table '{sys_table}' is denied for all users",
    ):
        i1.grant_privilege("alex", "drop", "table", sys_table)

    with pytest.raises(
        TarantoolError,
        match=f"Drop access to table '{sys_table}' is denied for all users",
    ):
        i1.sql(f"DROP TABLE {sys_table}", user=user, password=password)

    with pytest.raises(
        TarantoolError,
        match=f"Drop access to table '{sys_table}' is denied for all users",
    ):
        i1.sql(f"DROP TABLE {sys_table}", sudo=True)


def test_acl_audit_policy_statement(cluster: Cluster):
    i1, i2 = cluster.deploy(instance_count=2)

    with pytest.raises(
        TarantoolError,
        match="user my_user does not exist",
    ):
        i1.sql("AUDIT POLICY dml_default BY my_user")

    with pytest.raises(
        TarantoolError,
        match="the statement works for users only, not for roles",
    ):
        i1.sql("AUDIT POLICY dml_default BY public")

    res = i1.sql("AUDIT POLICY dml_default BY pico_service OPTION (timeout = 3)")
    assert res == {"row_count": 1}
    cluster.raft_wait_index(i1.raft_get_index())

    res = i2.sql("SELECT policy_id FROM _pico_user_audit_policy WHERE user_id = 32")
    assert res == [[0]]

    res = i1.sql("AUDIT POLICY dml_default BY pico_service")
    assert res == {"row_count": 0}

    res = i1.sql("AUDIT POLICY dml_default EXCEPT pico_service")
    assert res == {"row_count": 1}
    cluster.raft_wait_index(i1.raft_get_index())

    res = i2.sql("SELECT policy_id FROM _pico_user_audit_policy WHERE user_id = 32")
    assert res == []

    user = "test_user"
    password = "P@ssw0rd"
    res = i1.sql(f"CREATE USER {user} WITH PASSWORD '{password}' USING chap-sha1")
    assert res == {"row_count": 1}
    cluster.raft_wait_index(i1.raft_get_index())

    res = i1.sql(f"AUDIT POLICY dml_default BY {user}")
    assert res == {"row_count": 1}
    cluster.raft_wait_index(i1.raft_get_index())

    with pytest.raises(
        TarantoolError,
        match="Audit policy access is denied for user 'test_user'",
    ):
        i1.sql(f"AUDIT POLICY dml_default EXCEPT {user}", user=user, password=password)


def test_same_error_from_different_auth_methods(cluster: Cluster):
    """
    Check that auth methods fail with the same error
    """
    (i1,) = cluster.deploy(instance_count=1)
    errors = []
    for idx, m in enumerate(["chap-sha1", "md5", "scram-sha256"]):
        i1.sql(f"CREATE USER u{idx} WITH PASSWORD 'Admin1234' USING {m}")

        with pytest.raises(NetworkError) as e:
            i1.sql("SELECT * FROM _pico_instance", user=f"u{idx}", password="not-the-correct-one")

        # this is the error value: (47, 'User not found or supplied credentials are invalid')
        errors.append(e.value.args[0].args)

    assert set(errors) == set(((47, "User not found or supplied credentials are invalid"),))


def test_acl_wait_applied_options(cluster: Cluster):
    i1, i2, _ = cluster.deploy(instance_count=3)

    # WAIT APPLIED options shouldn't affect operations in stable networks.
    acl = i1.sql(
        """
        CREATE USER u1 WITH PASSWORD 'Passw0rd'
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i2.sql(
        """
        CREATE USER u2 WITH PASSWORD 'Passw0rd'
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        CREATE ROLE r1
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        CREATE ROLE r2
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        ALTER USER u1 WITH PASSWORD 'Newpassw0rd'
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        GRANT r1 TO u1
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        REVOKE r1 FROM u1
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        DROP USER u1
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        DROP USER u2
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        DROP ROLE r1
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        DROP ROLE r2
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    # Simulate unstable network by injecting an error blocking wait index RPC
    # that is called by the client to get acknowledgements from other
    # replicasets that the ACL operation is applied.
    i2.call("pico._inject_error", "BLOCK_PROC_WAIT_INDEX", True)

    # i2 doesn't acknowledge operation commitment, so WAIT APPLIED GLOBALLY
    # (which is the default) results in an error.
    with pytest.raises(
        TarantoolError,
        match="acl operation committed, but failed to receive acknowledgements from all instances",
    ):
        i1.sql(
            """
            CREATE USER u3 WITH PASSWORD 'Passw0rd'
            WAIT APPLIED GLOBALLY
            OPTION (TIMEOUT = 1)
            """
        )

    # Verify that the user was created despite the timeout error.
    acl = i1.sql(
        """
        CREATE USER IF NOT EXISTS u3 WITH PASSWORD 'Passw0rd'
        OPTION (TIMEOUT = 1)
        """
    )
    assert acl["row_count"] == 0

    # Default behavior (no explicit WAIT APPLIED) should also be globally.
    with pytest.raises(
        TarantoolError,
        match="acl operation committed, but failed to receive acknowledgements from all instances",
    ):
        i1.sql(
            """
            CREATE ROLE r3
            OPTION (TIMEOUT = 1)
            """
        )

    # WAIT APPLIED LOCALLY doesn't require acknowledgements from other
    # replicasets, so operation should be performed with no errors.
    acl = i1.sql(
        """
        CREATE USER u4 WITH PASSWORD 'Passw0rd'
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        CREATE ROLE r4
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        GRANT r4 TO u4
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        REVOKE r4 FROM u4
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        ALTER USER u4 WITH PASSWORD 'Newpassw0rd'
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        DROP USER u4
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        DROP ROLE r4
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    # Disable injection.
    i2.call("pico._inject_error", "BLOCK_PROC_WAIT_INDEX", False)

    # After disabling injection, WAIT APPLIED GLOBALLY should work again.
    acl = i1.sql(
        """
        CREATE USER u5 WITH PASSWORD 'Passw0rd'
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        DROP USER u3
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        DROP USER u5
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1

    acl = i1.sql(
        """
        DROP ROLE r3
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert acl["row_count"] == 1


def test_cert_auth_without_mtls(cluster: Cluster):
    """
    Check that `cert` authentication fails if there's no client certificate.
    """
    (i1,) = cluster.deploy(instance_count=1)
    i1.sql("CREATE USER cert_user USING cert")

    # This instance's iproto listener has no TLS configured, so the connection
    # can't present a client certificate. Note that tarantool authenticates the
    # user right away if the certificate matches (see `try_authenticate_iproto`),
    # so our auth method is only reached when that check didn't succeed.
    error = i1.eval(
        """
        local netbox = require('net.box')
        local conn = netbox.connect(..., {
            user = 'cert_user',
            password = '',
            auth_type = 'cert',
            wait_connected = 5,
        })
        local err = tostring(conn.error)
        conn:close()
        return err
        """,
        f"{i1.host}:{i1.port}",
    )

    assert error == "client certificate is missing"


def test_table_owner_is_the_creator(cluster: Cluster):
    """The recorded owner of a table is the user who ran the CREATE TABLE,
    not the elevation used inside the DDL machinery: the schema change
    loop runs elevated to admin, but the operation is attributed to the
    initiator.
    """
    (i1,) = cluster.deploy(instance_count=1)
    user, password = "table_owner_user", "T0psecret"
    i1.sql(f"CREATE USER {user} WITH PASSWORD '{password}' USING chap-sha1")
    i1.grant_privilege(user, "create", "table")
    [[uid]] = i1.sql("SELECT id FROM _pico_user WHERE name = ?", user)

    with i1.connect(timeout=5, user=user, password=password) as conn:
        conn.sql("CREATE TABLE owned_by_user (id INTEGER PRIMARY KEY)")
    # The instance connection runs as `pico_service`; sudo to admin, so the
    # expected owner of this table is admin and nothing else.
    i1.sql("CREATE TABLE owned_by_admin (id INTEGER PRIMARY KEY)", sudo=True)

    owners = i1.sql(
        "SELECT name, owner FROM _pico_table WHERE name IN ('owned_by_user', 'owned_by_admin') ORDER BY name"
    )
    assert owners == [["owned_by_admin", 1], ["owned_by_user", uid]]
