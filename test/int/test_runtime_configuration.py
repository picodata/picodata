import threading

import pytest
from conftest import Cluster, TarantoolError, log_crawler


def test_alter_system_appends_application_barrier(cluster: Cluster):
    instance = cluster.add_instance()
    index_before = instance.raft_get_index()
    injection = "BLOCK_BEFORE_APPLYING_DYNAMIC_CONFIG"
    instance.call("pico._inject_error", injection, True)
    blocked = log_crawler(instance, f"ERROR INJECTION '{injection}': BLOCKING")

    result = None

    def alter_system():
        nonlocal result
        try:
            result = instance.sql(
                "ALTER SYSTEM SET sql_motion_row_max = 1 WAIT APPLIED LOCALLY",
                timeout=30,
            )
        except Exception as error:
            result = error

    thread = threading.Thread(target=alter_system, daemon=True)
    try:
        thread.start()
        blocked.wait_matched()

        # The parameter entry has published its applied index, but its runtime
        # effect is deliberately blocked. ALTER SYSTEM must still be waiting.
        assert instance.raft_get_index() == index_before + 1
        thread.join(timeout=1)
        assert thread.is_alive()
    finally:
        instance.call("pico._inject_error", injection, False)
        thread.join(timeout=30)

    assert not thread.is_alive()
    if isinstance(result, Exception):
        raise result
    assert result == {"row_count": 1}

    # The following no-op is the application barrier returned to the client.
    assert instance.raft_get_index() == index_before + 2


def test_set_via_alter_system(cluster: Cluster):
    instance = cluster.add_instance()

    # default values
    box_config = instance.eval("return box.cfg")
    assert box_config["net_msg_max"] == 768
    assert box_config["checkpoint_interval"] == 3600
    assert box_config["checkpoint_count"] == 1
    assert box_config["sql_cache_size"] == 5242880

    # picodata parameters names are slightly different from the tarantools
    instance.sql("ALTER SYSTEM SET iproto_net_msg_max TO 100 FOR ALL TIERS")
    instance.sql("ALTER SYSTEM SET memtx_checkpoint_interval TO 100 FOR ALL TIERS")
    instance.sql("ALTER SYSTEM SET memtx_checkpoint_count TO 100 FOR ALL TIERS")

    # parameters values changed
    box_config = instance.eval("return box.cfg")
    assert box_config["net_msg_max"] == 100
    assert box_config["checkpoint_interval"] == 100
    assert box_config["checkpoint_count"] == 100

    # box settings isn't persistent, so it should be reapplied
    instance.restart()
    instance.wait_online()

    # parameters values are correct even after restart
    box_config = instance.eval("return box.cfg")
    assert box_config["net_msg_max"] == 100
    assert box_config["checkpoint_interval"] == 100
    assert box_config["checkpoint_count"] == 100

    # bad values for parameters shouldn't pass validation
    # stage before creating DML from ir node
    with pytest.raises(
        TarantoolError,
        match="""invalid value for 'iproto_net_msg_max': expected unsigned, got integer""",
    ):
        instance.sql("ALTER SYSTEM SET iproto_net_msg_max = -1")

    with pytest.raises(
        TarantoolError,
        match="""invalid value for 'memtx_checkpoint_interval': expected unsigned, got decimal""",
    ):
        instance.sql("ALTER SYSTEM SET memtx_checkpoint_interval = -1.0")

    with pytest.raises(
        TarantoolError,
        match="""invalid value for 'memtx_checkpoint_count': value must be between 1 and 2147483647""",
    ):
        instance.sql("ALTER SYSTEM SET memtx_checkpoint_count = -1")

    # can't specify non existent parameter
    with pytest.raises(
        TarantoolError,
        match="""unknown parameter: \'non_existing_name\'""",
    ):
        instance.sql("ALTER SYSTEM SET non_existing_name = -1")

    # can't specify non existent parameter
    with pytest.raises(
        TarantoolError,
        match="""unknown parameter: \'non_existing_name\'""",
    ):
        instance.sql("ALTER SYSTEM SET non_existing_name = -1 FOR TIER non_existent")

    # can't specify non existent parameter
    with pytest.raises(
        TarantoolError,
        match="""unknown parameter: \'non_existing_name\'""",
    ):
        instance.sql("ALTER SYSTEM SET non_existing_name = -1 FOR ALL TIERS")

    # can't specify tier for global parameter
    with pytest.raises(
        TarantoolError,
        match="""parameter with global scope can\'t be configured for tier \'default\'""",
    ):
        instance.sql("ALTER SYSTEM SET raft_wal_count_max = 10 FOR TIER default")

    # can't specify tier for global parameter
    with pytest.raises(
        TarantoolError,
        match="""parameter with global scope can\'t be configured for tier \'default\'""",
    ):
        instance.sql("ALTER SYSTEM SET pg_statement_max = 10 FOR TIER default")

    # but it's ok to specify `for all tiers` for parameter with global scope
    instance.sql("ALTER SYSTEM SET pg_statement_max = 2000 FOR ALL TIERS")

    # but it's ok to specify `for all tiers` for parameter with tier scope
    instance.sql("ALTER SYSTEM SET memtx_checkpoint_count = 200 FOR ALL TIERS")

    # but it's ok not to specify `for all tiers` for parameter with tier scope, this
    # behaviour will be used by default
    instance.sql("ALTER SYSTEM SET memtx_checkpoint_count = 200")

    # can't specify non existent tier
    with pytest.raises(
        TarantoolError,
        match='tier with name "non_existent" not found',
    ):
        instance.sql("ALTER SYSTEM SET memtx_checkpoint_count = 200 FOR TIER non_existent")

    # reset part

    # can't specify tier for global parameter in reset too
    with pytest.raises(
        TarantoolError,
        match="""parameter with global scope can\'t be configured for tier \'default\'""",
    ):
        instance.sql("ALTER SYSTEM RESET raft_wal_count_max FOR TIER default")

    # but it's ok to use both `FOR ALL TIERS` and nothing
    instance.sql("ALTER SYSTEM RESET raft_wal_count_max FOR ALL TIERS")
    instance.sql("ALTER SYSTEM RESET raft_wal_count_max")

    # any combination valid
    instance.sql("ALTER SYSTEM RESET memtx_checkpoint_interval")
    instance.sql("ALTER SYSTEM RESET memtx_checkpoint_interval FOR ALL TIERS")
    instance.sql("ALTER SYSTEM RESET memtx_checkpoint_interval FOR TIER default")


def test_snapshot_and_dynamic_parameters(cluster: Cluster):
    i1, i2, _ = cluster.deploy(instance_count=3)

    i2.kill()

    i1.sql("ALTER SYSTEM SET iproto_net_msg_max = 100 FOR ALL TIERS WAIT APPLIED LOCALLY")

    # Trigger raft log compaction
    i1.sql("ALTER SYSTEM SET raft_wal_count_max TO 1 WAIT APPLIED LOCALLY")

    # Add a new instance and restart `i2`, which catches up by raft snapshot
    i2.start_and_wait()
    i4 = cluster.add_instance()

    for catched_up_by_snapshot in [i2, i4]:
        box_config = catched_up_by_snapshot.eval("return box.cfg")
        assert box_config["net_msg_max"] == 100


def test_set_parameters_with_tier_scope(cluster: Cluster):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        red:
        blue:
"""
    )

    red_instance = cluster.add_instance(tier="red")
    blue_instance = cluster.add_instance(tier="blue")

    blue_config = blue_instance.eval("return box.cfg")
    assert blue_config["checkpoint_interval"] == 3600
    red_config = red_instance.eval("return box.cfg")
    assert red_config["checkpoint_interval"] == 3600

    red_instance.sql("ALTER SYSTEM SET memtx_checkpoint_interval TO 100 FOR TIER blue")

    blue_config = blue_instance.eval("return box.cfg")
    assert blue_config["checkpoint_interval"] == 100
    red_config = red_instance.eval("return box.cfg")
    assert red_config["checkpoint_interval"] == 3600

    blue_instance.sql("ALTER SYSTEM SET memtx_checkpoint_interval TO 10 FOR TIER red")

    blue_config = blue_instance.eval("return box.cfg")
    assert blue_config["checkpoint_interval"] == 100
    red_config = red_instance.eval("return box.cfg")
    assert red_config["checkpoint_interval"] == 10

    # check that reset works
    red_instance.sql("ALTER SYSTEM RESET memtx_checkpoint_interval FOR TIER blue")
    blue_config = blue_instance.eval("return box.cfg")
    assert blue_config["checkpoint_interval"] == 3600

    # check that reset for all tiers works
    red_instance.sql("ALTER SYSTEM RESET memtx_checkpoint_interval FOR ALL TIERS")
    blue_config = blue_instance.eval("return box.cfg")
    assert blue_config["checkpoint_interval"] == 3600
    red_config = red_instance.eval("return box.cfg")
    assert red_config["checkpoint_interval"] == 3600

    # check that set for all tiers works without 'for all tiers' clause works
    red_instance.sql("ALTER SYSTEM SET memtx_checkpoint_interval TO 3500")
    blue_config = blue_instance.eval("return box.cfg")
    assert blue_config["checkpoint_interval"] == 3500
    red_config = red_instance.eval("return box.cfg")
    assert red_config["checkpoint_interval"] == 3500

    # check that reset all works
    red_instance.sql("ALTER SYSTEM SET memtx_checkpoint_interval TO 10 FOR TIER blue")
    red_instance.sql("ALTER SYSTEM SET memtx_checkpoint_interval TO 20 FOR TIER red")

    red_instance.sql("ALTER SYSTEM RESET ALL")
    blue_config = blue_instance.eval("return box.cfg")
    assert blue_config["checkpoint_interval"] == 3600
    red_config = red_instance.eval("return box.cfg")
    assert red_config["checkpoint_interval"] == 3600


def test_alter_system_iproto_net_msg_max(cluster: Cluster):
    instance = cluster.add_instance()
    iproto_net_msg_max = "iproto_net_msg_max"

    # normal value
    instance.sql(f"ALTER SYSTEM SET {iproto_net_msg_max} = 420")

    bad_value = 0
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{iproto_net_msg_max}': value must be between 2 and 2147483647""",
    ):
        instance.sql(f"ALTER SYSTEM SET {iproto_net_msg_max} = {bad_value}")

    bad_value = 1
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{iproto_net_msg_max}': value must be between 2 and 2147483647""",
    ):
        instance.sql(f"ALTER SYSTEM SET {iproto_net_msg_max} = {bad_value}")

    bad_value = 2147483648
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{iproto_net_msg_max}': value must be between 2 and 2147483647""",
    ):
        instance.sql(f"ALTER SYSTEM SET {iproto_net_msg_max} = {bad_value}")

    bad_value = False
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{iproto_net_msg_max}': expected unsigned, got boolean""",
    ):
        instance.sql(f"ALTER SYSTEM SET {iproto_net_msg_max} = {bad_value}")

    str_value = "str"
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{iproto_net_msg_max}': expected unsigned, got string""",
    ):
        instance.sql(f"ALTER SYSTEM SET {iproto_net_msg_max} = '{str_value}'")


def test_alter_system_memtx_checkpoint_count(cluster: Cluster):
    instance = cluster.add_instance()
    memtx_checkpoint_count = "memtx_checkpoint_count"

    # normal value
    instance.sql(f"ALTER SYSTEM SET {memtx_checkpoint_count} = 4")

    bad_value = -1
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{memtx_checkpoint_count}': value must be between 1 and 2147483647""",
    ):
        instance.sql(f"ALTER SYSTEM SET {memtx_checkpoint_count} = {bad_value}")

    bad_value = 0
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{memtx_checkpoint_count}': value must be between 1 and 2147483647""",
    ):
        instance.sql(f"ALTER SYSTEM SET {memtx_checkpoint_count} = {bad_value}")

    bad_value = 2147483648
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{memtx_checkpoint_count}': value must be between 1 and 2147483647""",
    ):
        instance.sql(f"ALTER SYSTEM SET {memtx_checkpoint_count} = {bad_value}")

    bad_value = True
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{memtx_checkpoint_count}': expected int, got boolean""",
    ):
        instance.sql(f"ALTER SYSTEM SET {memtx_checkpoint_count} = {bad_value}")

    str_value = "str"
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{memtx_checkpoint_count}': expected int, got string""",
    ):
        instance.sql(f"ALTER SYSTEM SET {memtx_checkpoint_count} = '{str_value}'")


def test_alter_system_memtx_checkpoint_interval(cluster: Cluster):
    instance = cluster.add_instance()
    memtx_checkpoint_interval = "memtx_checkpoint_interval"

    # normal value
    instance.sql(f"ALTER SYSTEM SET {memtx_checkpoint_interval} = 3600")

    bad_value = -1
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{memtx_checkpoint_interval}': expected unsigned, got int""",
    ):
        instance.sql(f"ALTER SYSTEM SET {memtx_checkpoint_interval} = {bad_value}")

    bad_value = False
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{memtx_checkpoint_interval}': expected unsigned, got boolean""",
    ):
        instance.sql(f"ALTER SYSTEM SET {memtx_checkpoint_interval} = {bad_value}")


def test_alter_system_sql_storage_cache_size_max(cluster: Cluster):
    instance = cluster.add_instance()
    sql_storage_cache_size_max = "sql_storage_cache_size_max"

    # normal vlaue
    instance.sql(f"ALTER SYSTEM SET {sql_storage_cache_size_max} = 15000")

    bad_value = 0
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{sql_storage_cache_size_max}': value must be between 1 and 2147483647""",
    ):
        instance.sql(f"ALTER SYSTEM SET {sql_storage_cache_size_max} = {bad_value}")

    # can shrink cache
    instance.sql("SELECT 1")
    instance.sql(f"ALTER SYSTEM SET {sql_storage_cache_size_max} = 1")

    bad_value = -1
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{sql_storage_cache_size_max}': expected unsigned, got integer""",
    ):
        instance.sql(f"ALTER SYSTEM SET {sql_storage_cache_size_max} = {bad_value}")

    bad_value = True
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{sql_storage_cache_size_max}': expected unsigned, got boolean""",
    ):
        instance.sql(f"ALTER SYSTEM SET {sql_storage_cache_size_max} = {bad_value}")


def test_alter_system_sql_storage_cache_count_max(cluster: Cluster):
    instance = cluster.add_instance()
    sql_storage_cache_count_max = "sql_storage_cache_count_max"

    instance.sql(f"ALTER SYSTEM SET {sql_storage_cache_count_max} = 15000")

    bad_value = 0
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{sql_storage_cache_count_max}': value must be between 1 and 9223372036854775807""",
    ):
        instance.sql(f"ALTER SYSTEM SET {sql_storage_cache_count_max} = {bad_value}")

    bad_value = -1
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{sql_storage_cache_count_max}': expected unsigned, got integer""",
    ):
        instance.sql(f"ALTER SYSTEM SET {sql_storage_cache_count_max} = {bad_value}")

    bad_value = False
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{sql_storage_cache_count_max}': expected unsigned, got boolean""",
    ):
        instance.sql(f"ALTER SYSTEM SET {sql_storage_cache_count_max} = {bad_value}")


def test_alter_system_sql_runtime_concurrency_max(cluster: Cluster):
    instance = cluster.add_instance()
    db_config = instance.sql("""
                SELECT key, value FROM _pico_db_config
                WHERE key='sql_runtime_concurrency_max'
                """)
    assert db_config == [["sql_runtime_concurrency_max", 50]]

    instance.sql("ALTER SYSTEM SET sql_runtime_concurrency_max = 4")
    assert instance.sql("SELECT key, value FROM _pico_db_config WHERE key = 'sql_runtime_concurrency_max'") == [
        ["sql_runtime_concurrency_max", 4]
    ]

    bad_value = 0
    with pytest.raises(
        TarantoolError,
        match="""invalid value for 'sql_runtime_concurrency_max': value must be between 1 and 9223372036854775807""",
    ):
        instance.sql(f"ALTER SYSTEM SET sql_runtime_concurrency_max = {bad_value}")

    bad_value = -1
    with pytest.raises(
        TarantoolError,
        match="""invalid value for 'sql_runtime_concurrency_max': expected unsigned, got integer""",
    ):
        instance.sql(f"ALTER SYSTEM SET sql_runtime_concurrency_max = {bad_value}")

    bad_value = False
    with pytest.raises(
        TarantoolError,
        match="""invalid value for 'sql_runtime_concurrency_max': expected unsigned, got boolean""",
    ):
        instance.sql(f"ALTER SYSTEM SET sql_runtime_concurrency_max = {bad_value}")


def test_alter_system_motion_row_param(cluster: Cluster):
    instance = cluster.add_instance(init_replication_factor=2)
    i2 = cluster.add_instance()
    sql_motion_row_max = "sql_motion_row_max"

    db_config = instance.sql(f"""
                SELECT key, value FROM _pico_db_config
                WHERE key='{sql_motion_row_max}'
                """)
    assert db_config == [["sql_motion_row_max", 5000]]

    # limit the parameter
    limit = 25
    instance.sql(f"ALTER SYSTEM SET {sql_motion_row_max} TO {limit}")
    assert instance.sql(f"SELECT key, value FROM _pico_db_config WHERE key = '{sql_motion_row_max}'") == [
        ["sql_motion_row_max", limit]
    ]

    i2.sql("CREATE TABLE t1(id INT PRIMARY KEY) DISTRIBUTED BY (id)")
    i2.sql("CREATE TABLE t2(id INT PRIMARY KEY) DISTRIBUTED BY (id)")
    size = limit * 2
    for x in range(size):
        i2.sql(f"INSERT INTO t1 VALUES ({x})")
        i2.sql(f"INSERT INTO t2 VALUES ({x})")

    with pytest.raises(TarantoolError, match="Exceeded maximum number of rows"):
        instance.sql("SELECT * FROM t1 JOIN t2 ON true")

    # set to 0 to disable limit and verify the same query now succeeds
    limit = 0
    instance.sql(f"ALTER SYSTEM SET {sql_motion_row_max} TO {limit}")
    assert instance.sql(f"SELECT key, value FROM _pico_db_config WHERE key = '{sql_motion_row_max}'") == [
        ["sql_motion_row_max", limit]
    ]

    row_count = instance.sql("SELECT COUNT(*) FROM t1 JOIN t2 ON true")
    # 50 * 50 = 2500 rows total
    assert row_count[0][0] == 2500

    # bad values for parameters shouldn't pass validation
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{sql_motion_row_max}': expected unsigned, got integer""",
    ):
        instance.sql(f"ALTER SYSTEM SET {sql_motion_row_max} = -1")

    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{sql_motion_row_max}': expected unsigned, got string""",
    ):
        instance.sql(f"ALTER SYSTEM SET {sql_motion_row_max} = 'x'")


def test_alter_system_vbde_opcode_param(cluster: Cluster):
    instance = cluster.add_instance(init_replication_factor=2)
    sql_vdbe_opcode_max = "sql_vdbe_opcode_max"

    db_config = instance.sql(f"""
                SELECT key, value FROM _pico_db_config
                WHERE key='{sql_vdbe_opcode_max}'
                """)
    assert db_config == [["sql_vdbe_opcode_max", 45000]]

    # limit the parameter
    limit = 100
    instance.sql(f"ALTER SYSTEM SET {sql_vdbe_opcode_max} TO {limit}")
    assert instance.sql(f"SELECT key, value FROM _pico_db_config WHERE key = '{sql_vdbe_opcode_max}'") == [
        ["sql_vdbe_opcode_max", limit]
    ]

    with pytest.raises(TarantoolError, match=f"Reached a limit on max executed vdbe opcodes. Limit: {limit}"):
        instance.sql("SELECT * FROM _pico_db_config")

    # set 0 to disable limits
    limit = 0
    instance.sql(f"ALTER SYSTEM SET {sql_vdbe_opcode_max} TO {limit}")
    row_count = instance.sql("SELECT * FROM _pico_db_config")
    assert row_count != 0

    # bad values for parameters shouldn't pass validation
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{sql_vdbe_opcode_max}': expected unsigned, got integer""",
    ):
        instance.sql(f"ALTER SYSTEM SET {sql_vdbe_opcode_max} = -1")

    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{sql_vdbe_opcode_max}': expected unsigned, got string""",
    ):
        instance.sql(f"ALTER SYSTEM SET {sql_vdbe_opcode_max} = 'x'")


def test_alter_system_sql_parse_step_max(cluster: Cluster):
    instance = cluster.add_instance()
    sql_parse_step_max = "sql_parse_step_max"

    def step_max():
        return instance.sql(f"SELECT value FROM _pico_db_config WHERE key = '{sql_parse_step_max}'")

    assert step_max() == [[30000000]]

    # 40 KB, about 2.7 million parser steps. The syntax error at the end
    # keeps the query out of the plan cache, so every run parses it.
    query = "SELECT " + "1," * 20_000 + ")"

    def parses():
        with pytest.raises(TarantoolError, match="rule parsing error") as error:
            instance.sql(query)
        assert "too complex" not in str(error.value)

    def capped():
        with pytest.raises(
            TarantoolError,
            match="query is too complex to parse: it takes over 1300000 parser steps, the limit of sql_parse_step_max",
        ):
            instance.sql(query)

    parses()
    instance.sql(f"ALTER SYSTEM SET {sql_parse_step_max} = 1300000")
    capped()
    # The cap lives in the memory of the process: a restart sets it again.
    instance.restart()
    instance.wait_online()
    capped()

    instance.sql(f"ALTER SYSTEM RESET {sql_parse_step_max}")
    assert step_max() == [[30000000]]
    parses()

    # 0 disables the limit, but not the budget per byte of the query.
    instance.sql(f"ALTER SYSTEM SET {sql_parse_step_max} = 0")
    parses()
    deep = "SELECT " + "1 IN (" * 40 + "1 +" + ")" * 40
    with pytest.raises(TarantoolError, match="query is too complex to parse: .* reduce its nesting"):
        instance.sql(deep)

    # A lower limit would reject short queries, this ALTER SYSTEM among them.
    with pytest.raises(
        TarantoolError,
        match=rf"invalid value for '{sql_parse_step_max}': value must be 0 or between 900000 and 9223372036854775807",
    ):
        instance.sql(f"ALTER SYSTEM SET {sql_parse_step_max} = 899999")
    instance.sql(f"ALTER SYSTEM SET {sql_parse_step_max} = 900000")
    assert step_max() == [[900000]]


def test_alter_system_sql_predicate_propagation(cluster: Cluster):
    instance = cluster.add_instance()
    name = "sql_predicate_propagation"

    def value():
        return instance.sql(f"SELECT value FROM _pico_db_config WHERE key = '{name}'")

    instance.sql("CREATE TABLE t (a INT PRIMARY KEY, b INT) DISTRIBUTED BY (a)")
    # Propagation replaces `a = b` with `a = 1`. The router caches the plan of
    # this text, so the same text tells that a change drops the cached plans.
    query = "EXPLAIN SELECT a FROM t WHERE a = b AND b = 1"

    def as_written():
        return any("t.a::int = t.b::int" in line for line in instance.sql(query))

    assert value() == [[True]]
    assert not as_written()

    instance.sql(f"ALTER SYSTEM SET {name} = false")
    assert value() == [[False]]
    assert as_written()
    # The switch lives in the memory of the process: a restart sets it again.
    instance.restart()
    instance.wait_online()
    assert as_written()

    instance.sql(f"ALTER SYSTEM RESET {name}")
    assert value() == [[True]]
    assert not as_written()


def test_alter_system_pg_params(cluster: Cluster):
    instance = cluster.add_instance()
    pg_portal_max = "pg_portal_max"
    pg_statement_max = "pg_statement_max"

    # default values
    db_config = instance.sql(f"""
                SELECT key, value FROM _pico_db_config
                WHERE key IN ('{pg_portal_max}', '{pg_statement_max}')
                ORDER BY key
                """)
    assert db_config == [["pg_portal_max", 100000], ["pg_statement_max", 100000]]

    # set 0 to disable limits
    instance.sql(f"ALTER SYSTEM SET {pg_portal_max} TO 0")
    instance.sql(f"ALTER SYSTEM SET {pg_statement_max} TO 0")

    # parameters values changed
    db_config = instance.sql(f"""
                SELECT key, value FROM _pico_db_config
                WHERE key IN ('{pg_portal_max}', '{pg_statement_max}')
                ORDER BY key
                """)
    assert db_config == [["pg_portal_max", 0], ["pg_statement_max", 0]]

    # bad values for parameters shouldn't pass validation
    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{pg_portal_max}': expected unsigned, got integer""",
    ):
        instance.sql(f"ALTER SYSTEM SET {pg_portal_max} = -1")

    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{pg_portal_max}': expected unsigned, got string""",
    ):
        instance.sql(f"ALTER SYSTEM SET {pg_portal_max} = 'x'")

    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{pg_statement_max}': expected unsigned, got integer""",
    ):
        instance.sql(f"ALTER SYSTEM SET {pg_statement_max} = -1")

    with pytest.raises(
        TarantoolError,
        match=f"""invalid value for '{pg_statement_max}': expected unsigned, got string""",
    ):
        instance.sql(f"ALTER SYSTEM SET {pg_statement_max} = 'y'")


def test_alter_system_wait_applied_options(cluster: Cluster):
    i1, i2, _ = cluster.deploy(instance_count=3)

    # WAIT APPLIED options shouldn't affect operations in stable networks.
    ddl = i1.sql(
        """
        ALTER SYSTEM SET auth_password_enforce_digits TO false
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    ddl = i2.sql(
        """
        ALTER SYSTEM SET auth_password_enforce_digits TO true
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    # Simulate unstable network by injecting an error blocking wait index RPC
    # that is called by the client to get acknowledgements from other
    # replicasets that the operation is applied.
    i2.call("pico._inject_error", "BLOCK_PROC_WAIT_INDEX", True)

    # i2 doesn't acknowledge operation commitment, so WAIT APPLIED GLOBALLY
    # (which is the default) results in an error.
    with pytest.raises(
        TarantoolError,
        match="alter system operation committed, but failed to receive acknowledgements from all instances",
    ):
        i1.sql(
            """
            ALTER SYSTEM SET auth_password_enforce_digits TO false
            WAIT APPLIED GLOBALLY
            OPTION (TIMEOUT = 1)
            """
        )

    # Default behavior (no explicit WAIT APPLIED) should also be globally.
    with pytest.raises(
        TarantoolError,
        match="alter system operation committed, but failed to receive acknowledgements from all instances",
    ):
        i1.sql(
            """
            ALTER SYSTEM SET auth_password_enforce_digits TO true
            OPTION (TIMEOUT = 1)
            """
        )

    # WAIT APPLIED LOCALLY doesn't require acknowledgements from other
    # replicasets, so operation should be performed with no errors.
    ddl = i1.sql(
        """
        ALTER SYSTEM SET auth_password_enforce_digits TO false
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    # RESET with WAIT APPLIED LOCALLY should also work.
    ddl = i1.sql(
        """
        ALTER SYSTEM RESET auth_password_enforce_digits
        WAIT APPLIED LOCALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    # Disable injection.
    i2.call("pico._inject_error", "BLOCK_PROC_WAIT_INDEX", False)

    # After disabling injection, WAIT APPLIED GLOBALLY should work again.
    ddl = i1.sql(
        """
        ALTER SYSTEM SET auth_password_enforce_digits TO false
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    # RESET with WAIT APPLIED GLOBALLY.
    ddl = i1.sql(
        """
        ALTER SYSTEM RESET auth_password_enforce_digits
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    # FOR TIER with WAIT APPLIED GLOBALLY.
    ddl = i1.sql(
        """
        ALTER SYSTEM SET auth_password_enforce_digits TO true
        FOR ALL TIERS
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
    assert ddl["row_count"] == 1

    # Cleanup.
    i1.sql(
        """
        ALTER SYSTEM RESET auth_password_enforce_digits
        WAIT APPLIED GLOBALLY
        OPTION (TIMEOUT = 10)
        """
    )
