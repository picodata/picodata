from typing import Callable, Dict

import psycopg
import pytest
import requests  # type: ignore
from conftest import (
    Cluster,
    Instance,
    TarantoolError,
    find_routed_pk,
)
from prometheus_client import Metric
from prometheus_client.samples import Sample


def test_metrics_ok(instance: Instance) -> None:
    http_listen = instance.http_listen
    response = requests.get(f"http://{http_listen}/metrics")
    assert response.ok


# Verifies that all picodata metrics are present
# and accessible on /metrics endpoint
def test_picodata_metrics(cluster: Cluster) -> None:
    instance = cluster.add_instance(name="i1", init_replication_factor=2)
    i2 = cluster.add_instance(name="i2")

    instance.wait_online()
    instance.sql("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT) DISTRIBUTED GLOBALLY")
    instance.sql("INSERT INTO test VALUES (1, 'one')")

    with pytest.raises(TarantoolError) as e:
        i2.sql("INSERT INTO test VALUES (1, 'one')")
        assert e.value.args[:2] == ("SbroadError", "Lua error (IR dispatch)")

    i2.sql("INSERT INTO test VALUES (2, 'two')")
    with pytest.raises(TarantoolError) as e:
        instance.sql("INSERT INTO test VALUES (2, 'two')")
        assert e.value.args[:2] == ("SbroadError", "Lua error (IR dispatch)")

    http_listen = instance.http_listen
    url = f"http://{http_listen}/metrics"
    response = requests.get(url)
    assert response.ok, f"Metrics endpoint {url} did not return OK: {response.status_code}"
    metrics_output = response.text
    expected_metrics = [
        "pico_governor_changes_total",
        "pico_sql_query_total",
        "pico_sql_query_errors_total",
        "pico_sql_query_duration",
        "pico_rpc_request_total",
        "pico_rpc_request_errors_total",
        "pico_rpc_request_duration",
        "pico_cas_records_total",
        "pico_cas_errors_total",
        "pico_cas_ops_duration",
        "pico_instance_state",
        "pico_raft_applied_index",
        "pico_raft_commit_index",
        "pico_raft_term",
        "pico_raft_state",
        "pico_raft_leader_id",
        "pico_table_len",
        "pico_table_size_bytes",
        "tnt_space_len",
        "tnt_space_bsize",
        "tnt_space_index_bsize",
        "tnt_space_total_bsize",
        "tnt_slab_arena_size",
        "tnt_slab_arena_used",
        "tnt_slab_arena_used_ratio",
        "tnt_slab_items_size",
        "tnt_slab_items_used",
        "tnt_slab_items_used_ratio",
        "tnt_slab_quota_size",
        "tnt_slab_quota_used",
        "tnt_slab_quota_used_ratio",
        "tnt_slab_system_arena_size",
        "tnt_slab_system_arena_used",
        "tnt_slab_system_arena_used_ratio",
        "tnt_slab_system_items_size",
        "tnt_slab_system_items_used",
        "tnt_slab_system_items_used_ratio",
        "tnt_slab_system_quota_size",
        "tnt_slab_system_quota_used",
        "tnt_slab_system_quota_used_ratio",
    ]

    for metric in expected_metrics:
        assert metric in metrics_output, f"Metric '{metric}' not found in /metrics output"


def test_slab_system_metrics_after_startup(instance: Instance) -> None:
    """
    On a freshly started instance with no user data, the user memtx allocator
    must report zero usage while the system allocator must already hold the
    system catalog (raft state, _pico_*, _space, etc.).

    Validates the routing rule documented in architecture/memtx_allocator.md:
    tables with id <= SPACE_ID_INTERNAL_MAX (1024) go to the system arena.
    """
    metrics = instance.get_metrics()

    def gauge(name: str) -> float:
        family = metrics.get(name)
        assert family is not None, f"Metric '{name}' not found in /metrics output"
        assert len(family.samples) == 1, f"Metric '{name}' has {len(family.samples)} samples, expected 1"
        return family.samples[0].value

    # User allocator: no user tables exist yet, so every *_used must be 0.
    assert gauge("tnt_slab_arena_used") == 0
    assert gauge("tnt_slab_items_used") == 0
    assert gauge("tnt_slab_quota_used") == 0

    # User quota itself is non-zero (matches --memtx-memory).
    assert gauge("tnt_slab_quota_size") > 0

    # System allocator already holds the system catalog and raft state.
    assert gauge("tnt_slab_system_arena_used") > 0
    assert gauge("tnt_slab_system_items_used") > 0
    assert gauge("tnt_slab_system_quota_used") > 0

    # System quota itself is non-zero (matches --memtx-system-memory).
    assert gauge("tnt_slab_system_quota_size") > 0


def table_metric_sample(instance: Instance, metric_name: str, table_name: str) -> Sample | None:
    family = instance.get_metrics().get(metric_name)
    if family is None:
        return None

    samples = [sample for sample in family.samples if sample.labels.get("table_name") == table_name]
    assert len(samples) <= 1, f"Found duplicate {metric_name} metrics for '{table_name}'"
    return samples[0] if samples else None


def table_size_sample(instance: Instance, table_name: str) -> Sample | None:
    return table_metric_sample(instance, "pico_table_size_bytes", table_name)


def table_length_sample(instance: Instance, table_name: str) -> Sample | None:
    return table_metric_sample(instance, "pico_table_len", table_name)


def actual_table_size(instance: Instance, table_name: str) -> int:
    return instance.eval(
        """
        local space = box.space[...]
        local size = tonumber(space:bsize())
        for index_id, index in pairs(space.index) do
            if type(index_id) == 'number' then
                local ok, index_size = pcall(index.bsize, index)
                if ok then
                    size = size + tonumber(index_size)
                end
            end
        end
        return size
        """,
        table_name,
    )


def actual_table_length(instance: Instance, table_name: str) -> int:
    return instance.eval("return box.space[...]:len()", table_name)


# Report every memtx and vinyl data space, including system and temporary spaces.
def test_table_metrics_classification(instance: Instance) -> None:
    # Create regular and low-level user spaces covering the supported cases.
    instance.sql("CREATE TABLE metrics_user (id INTEGER PRIMARY KEY, value TEXT)")
    instance.eval(
        """
        local function next_id()
            local id = 1025
            while box.space._space:get{id} ~= nil do
                id = id + 1
            end
            return id
        end

        local underscore = box.schema.space.create('_metrics_user', {id = next_id()})
        underscore:create_index('pk')
        local named_tmp = box.schema.space.create('_tmp_user', {id = next_id()})
        named_tmp:create_index('pk')
        local no_primary = box.schema.space.create('metrics_no_primary', {id = next_id()})
        local vinyl = box.schema.space.create('metrics_vinyl', {
            id = next_id(),
            engine = 'vinyl',
        })
        vinyl:create_index('pk')
        """
    )

    instance.eval(
        """
        local space = box.schema.space.create('metrics_temporary', {temporary = true})
        space:create_index('pk')
        """
    )
    instance.get_metrics()  # Populate the schema-versioned index cache first.
    instance.eval(
        """
        local space = box.schema.space.create('metrics_fully_temporary', {type = 'temporary'})
        space:create_index('pk')
        """
    )

    # Tarantool and Picodata system tables both have IDs in the reserved range
    # and must expose their current size and tuple count as system metrics.
    for table_name in ("_space", "_pico_table"):
        sample = table_size_sample(instance, table_name)
        assert sample is not None, table_name
        assert sample.labels["table_kind"] == "system", table_name
        assert sample.labels["engine"] == "memtx", table_name
        assert sample.labels["instance_name"] == instance.name, table_name
        assert sample.value == actual_table_size(instance, table_name), table_name

        length_sample = table_length_sample(instance, table_name)
        assert length_sample is not None, table_name
        assert length_sample.value == actual_table_length(instance, table_name), table_name

    # Memtx spaces expose total size; memtx and vinyl spaces expose tuple count.
    for table_name, engine in (
        ("metrics_user", "memtx"),
        ("_metrics_user", "memtx"),
        ("_tmp_user", "memtx"),
        ("metrics_no_primary", "memtx"),
    ):
        sample = table_size_sample(instance, table_name)
        assert sample is not None, table_name
        assert sample.labels["table_kind"] == "user", table_name
        assert sample.labels["engine"] == engine, table_name
        assert sample.value == actual_table_size(instance, table_name), table_name

        length_sample = table_length_sample(instance, table_name)
        assert length_sample is not None, table_name
        expected_length = 0 if table_name == "metrics_no_primary" else actual_table_length(instance, table_name)
        assert length_sample.value == expected_length

    assert table_size_sample(instance, "metrics_vinyl") is None
    vinyl_length = table_length_sample(instance, "metrics_vinyl")
    assert vinyl_length is not None
    assert vinyl_length.value == actual_table_length(instance, "metrics_vinyl")

    sample = table_size_sample(instance, "metrics_temporary")
    assert sample is not None
    assert sample.labels["table_kind"] == "user"
    assert sample.labels["engine"] == "memtx"
    assert sample.value == actual_table_size(instance, "metrics_temporary")
    length_sample = table_length_sample(instance, "metrics_temporary")
    assert length_sample is not None
    assert length_sample.value == actual_table_length(instance, "metrics_temporary")

    sample = table_size_sample(instance, "metrics_fully_temporary")
    assert sample is not None
    assert sample.labels["table_kind"] == "temporary"
    assert sample.value == actual_table_size(instance, "metrics_fully_temporary")
    length_sample = table_length_sample(instance, "metrics_fully_temporary")
    assert length_sample is not None
    assert length_sample.value == actual_table_length(instance, "metrics_fully_temporary")

    # Without a primary index the length is zero and size excludes that index.
    instance.eval("box.space['_metrics_user'].index[0]:drop()")
    sample = table_size_sample(instance, "_metrics_user")
    assert sample is not None, "_metrics_user without primary index"
    assert sample.value == actual_table_size(instance, "_metrics_user"), "_metrics_user without primary index"
    length_sample = table_length_sample(instance, "_metrics_user")
    assert length_sample is not None
    assert length_sample.value == 0

    # Virtual system views do not store data and must not produce time series.
    assert table_size_sample(instance, "_vspace") is None, "_vspace"
    assert table_length_sample(instance, "_vspace") is None, "_vspace"


# Refresh values and remove stale series after table renames and drops.
def test_table_metrics_lifecycle(instance: Instance) -> None:
    # Create a persistent table and verify its initial exported values.
    instance.sql("CREATE TABLE metrics_lifecycle (id INTEGER PRIMARY KEY, value TEXT)")
    initial = table_size_sample(instance, "metrics_lifecycle")
    assert initial is not None, "metrics_lifecycle"
    assert initial.value == actual_table_size(instance, "metrics_lifecycle"), "metrics_lifecycle"
    initial_length = table_length_sample(instance, "metrics_lifecycle")
    assert initial_length is not None, "metrics_lifecycle"
    assert initial_length.value == 0, "metrics_lifecycle"

    # Add data and verify that the next scrape updates both existing series.
    instance.sql("INSERT INTO metrics_lifecycle VALUES (1, 'some metric data')")
    updated = table_size_sample(instance, "metrics_lifecycle")
    assert updated is not None, "metrics_lifecycle after INSERT"
    assert updated.value == actual_table_size(instance, "metrics_lifecycle"), "metrics_lifecycle after INSERT"
    assert updated.value > initial.value, f"size before={initial.value}, after={updated.value}"
    updated_length = table_length_sample(instance, "metrics_lifecycle")
    assert updated_length is not None, "metrics_lifecycle after INSERT"
    assert updated_length.value == 1, "metrics_lifecycle after INSERT"

    # Rename the table and verify that the old label sets are removed
    # and the new label sets contain the same table's current values.
    instance.sql("ALTER TABLE metrics_lifecycle RENAME TO metrics_renamed")
    assert table_size_sample(instance, "metrics_lifecycle") is None, "old table name"
    assert table_length_sample(instance, "metrics_lifecycle") is None, "old table name"
    renamed = table_size_sample(instance, "metrics_renamed")
    assert renamed is not None, "new table name"
    assert renamed.value == actual_table_size(instance, "metrics_renamed"), "metrics_renamed"
    renamed_length = table_length_sample(instance, "metrics_renamed")
    assert renamed_length is not None, "new table name"
    assert renamed_length.value == 1, "metrics_renamed"

    # Drop the table and verify that its series disappear on the next scrape.
    instance.sql("DROP TABLE metrics_renamed")
    assert table_size_sample(instance, "metrics_renamed") is None, "dropped table"
    assert table_length_sample(instance, "metrics_renamed") is None, "dropped table"


def check_metric(
    families: Dict[str, Metric], name: str, value: float | None, aggregate: Callable | None = None, **labels
):
    found_family = families.get(name)
    if value is None:
        if not labels:
            # Labelled-vector families register at startup but stay empty until first observation.
            # Treat "no samples" the same as "no family" so callers can probe absence without
            # caring about the family's registration state.
            assert found_family is None or not found_family.samples, "Metric {} found".format(name)
        elif found_family is not None:
            for sample in found_family.samples:
                match_all_labels = all([sample.labels.get(lbl) == val for lbl, val in labels.items()])
                assert not match_all_labels, "Labeled {} metric found".format(name)
    else:
        if not labels:
            # Sum across all label combinations so multi-tier / multi-replicaset fixtures and
            # vector counters with one sample per (tier, replicaset) both work.
            # A missing family means "no observations yet"; aggregate = 0.
            real_value = sum(s.value for s in found_family.samples) if found_family else 0
            assert real_value == value, "Metric {} aggregate {} != {}".format(name, real_value, value)
            return
        assert found_family is not None, "Metric {} not found".format(name)
        filtered_samples = []
        for sample in found_family.samples:
            if all([sample.labels.get(label) == value for label, value in labels.items()]):
                filtered_samples.append(sample)
        if aggregate:
            real_value = aggregate(filtered_samples)
        else:
            assert len(filtered_samples) == 1, "Labeled metric has {} samples instead of 1".format(
                len(filtered_samples)
            )
            sample = filtered_samples[0]
            real_value = sample.value
        assert real_value == value, "Labeled metric has unexpected value"


def test_pgproto_metrics_collected(instance: Instance) -> None:
    check_metric(instance.get_metrics(), "pico_sql_query", None)

    # make a non-privileged user with iproto
    instance.sql("CREATE USER postgres WITH PASSWORD 'Passw0rd'")

    # creating a user for postgress will increase the metric value, so check it
    check_metric(instance.get_metrics(), "pico_sql_query", 1.0)

    # execute a query through postgresql
    host, port = instance.pg_host, instance.pg_port
    conn = psycopg.connect(f"postgres://postgres:Passw0rd@{host}:{port}")
    conn.autocommit = True  # do not make a transaction

    conn.execute("SELECT 1").fetchall()

    # the select above should've increase the metric value too
    check_metric(instance.get_metrics(), "pico_sql_query", 2.0)


def test_router_and_storage_cache_metrics(instance: Instance):
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_misses", 0)

    ################
    # Run ACL query
    ################

    # Create a postgres user to test caches via pgproto
    instance.sql("CREATE USER postgres WITH PASSWORD 'Passw0rd'")
    host, port = instance.pg_host, instance.pg_port
    pgproto = psycopg.connect(f"postgres://postgres:Passw0rd@{host}:{port}")
    pgproto.autocommit = True  # do not make a transaction

    metrics = instance.get_metrics()

    # ACL is not cached
    check_metric(metrics, "pico_router_cache_statements_added", 0)
    check_metric(metrics, "pico_storage_cache_statements_added", 0)

    # Every query (even ACL) is looked in the router cache so miss is reported
    check_metric(metrics, "pico_router_cache_misses", 1)
    # ACL is not executed on storage so no requests are reported
    check_metric(metrics, "pico_storage_1st_requests", None)
    check_metric(metrics, "pico_storage_2nd_requests", None)

    ################
    # Run DDL query
    ################

    instance.sql("CREATE TABLE t (a INT PRIMARY KEY, b INT)")

    metrics = instance.get_metrics()

    # Every query (even DDL) is looked in the router cache so miss is reported
    check_metric(metrics, "pico_router_cache_misses", 2)
    # ACL is not executed on storage so no requests are reported
    check_metric(metrics, "pico_storage_1st_requests", None)
    check_metric(metrics, "pico_storage_2nd_requests", None)
    # No .proc_sql_execute invocations -> no storage-side duration observations.
    check_metric(metrics, "pico_sql_storage_query_duration", None)

    ################
    # Run DML query
    ################

    instance.sql("INSERT INTO t VALUES (1,2)")

    metrics = instance.get_metrics()

    # Every query is looked in the router cache so miss is reported
    check_metric(metrics, "pico_router_cache_misses", 3)
    # DML is cached on the router
    check_metric(metrics, "pico_router_cache_statements_added", 1)
    # DML is executed via local fast-path on single-rs buckets.
    check_metric(metrics, "pico_sql_local_query", 1, query_type="dml", result="ok")
    check_metric(metrics, "pico_storage_2nd_requests", None)

    ##########################
    # Execute first DQL query
    ##########################

    instance.sql("SELECT * FROM t")

    # DQL statement is cached
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_statements_added", 2)
    check_metric(metrics, "pico_storage_cache_statements_added", 1)

    # Router cache miss is reported
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_misses", 4)

    # DQL on all buckets is executed via local fast-path on a single-rs cluster.
    check_metric(metrics, "pico_sql_local_query", 1, query_type="dql", result="ok")
    check_metric(metrics, "pico_storage_1st_requests", None, query_type="dql", result="ok")
    check_metric(metrics, "pico_storage_2nd_requests", None, query_type="dql", result="ok")
    check_metric(metrics, "pico_sql_storage_query_duration", None, query_type="dql", result="ok")

    #####################################
    # Run the same DQL query via pgproto
    #####################################

    instance.sql("SELECT * FROM t")

    # Statement wasn't cached again
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_statements_added", 2)
    check_metric(metrics, "pico_storage_cache_statements_added", 1)

    # Cache hit is reported on the router
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_hits", 1)

    # Repeated all-buckets DQL is still local, so storage request counters stay untouched.
    check_metric(metrics, "pico_sql_local_query", 2, query_type="dql", result="ok")
    check_metric(metrics, "pico_storage_1st_requests", None, query_type="dql", result="ok")
    check_metric(metrics, "pico_storage_2nd_requests", None, query_type="dql", result="ok")
    check_metric(metrics, "pico_sql_storage_query_duration", None, query_type="dql", result="ok")

    ##############################################
    # Ensure storage cache evictions are reported
    ##############################################

    # Make storage cache full
    instance.sql("ALTER SYSTEM SET sql_storage_cache_count_max = 1")
    # Nothing evicted yet
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_storage_cache_statements_evicted", 0)
    check_metric(metrics, "pico_storage_cache_statements_added", 1)
    # Overflow the cache
    instance.sql("SELECT a + b FROM t")
    # Ensure eviction is reported
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_storage_cache_statements_evicted", 1)
    check_metric(metrics, "pico_storage_cache_statements_added", 2)

    #############################################
    # Ensure router cache evictions are reported
    #############################################

    # There is already 3 entries in the cache
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_statements_added", 3)
    # Make router cache full
    for i in range(0, 47):
        instance.sql(f"SELECT a + {i} FROM t")
    # Nothing evicted yet
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_statements_added", 50)
    check_metric(metrics, "pico_router_cache_statements_evicted", 0)
    # Overflow the cache
    instance.sql("SELECT a + b + 1 FROM t")
    # Ensure eviction is reported
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_statements_added", 51)
    check_metric(metrics, "pico_router_cache_statements_evicted", 1)

    ##########################################################
    # Ensure cache size is correctly reported after shrinking
    ##########################################################

    # Pollute storage cache
    instance.sql("ALTER SYSTEM SET sql_storage_cache_count_max = 4")
    instance.sql("SELECT (1) FROM t")
    instance.sql("SELECT (1), (2) FROM t")
    instance.sql("SELECT (1), (2), (3) FROM t")
    instance.sql("SELECT (1), (2), (3), (4) FROM t")

    metrics = instance.get_metrics()
    check_metric(metrics, "pico_storage_cache_statements_added", 8)
    check_metric(metrics, "pico_storage_cache_statements_evicted", 4)

    # Shrink the cache using count_max parameter
    instance.sql("ALTER SYSTEM SET sql_storage_cache_count_max = 2")
    # size = added - evicted
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_storage_cache_statements_added", 8)
    check_metric(metrics, "pico_storage_cache_statements_evicted", 6)

    # Shrink the cache using size_max parameter
    instance.sql("ALTER SYSTEM SET sql_storage_cache_size_max = 1")
    # size = added - evicted
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_storage_cache_statements_added", 8)
    check_metric(metrics, "pico_storage_cache_statements_evicted", 8)

    # Still can do some queries
    instance.sql("SELECT * FROM t JOIN t t2 on t.a = t2.a")


def test_storage_block_vdbe_cache_metrics(instance: Instance):
    instance.sql("CREATE TABLE bc (pk INT PRIMARY KEY, a INT)")
    instance.sql("INSERT INTO bc VALUES (1, 10)")
    instance.sql("INSERT INTO bc VALUES (2, 20)")

    def metric_total(name: str, **labels) -> float:
        family = instance.get_metrics().get(name)
        if not family:
            return 0
        return sum(s.value for s in family.samples if all(s.labels.get(lbl) == val for lbl, val in labels.items()))

    # The storage VDBE cache is shared with regular queries, so the DDL/DML
    # above already populate it. Track block caching as a delta from this base.
    added = "pico_storage_cache_statements_added"
    base = metric_total(added)

    def hits():
        return metric_total("pico_storage_cache_hits", query_type="txn")

    def misses(miss_type=None):
        labels = {"query_type": "txn"}
        if miss_type is not None:
            labels["miss_type"] = miss_type
        return metric_total("pico_storage_cache_misses", **labels)

    # First block execution misses, compiles and caches the block VDBE.
    instance.sql("DO $$ BEGIN RETURN QUERY SELECT a FROM bc WHERE pk = 1; END $$;")
    assert metric_total(added) == base + 1
    assert (hits(), misses("true")) == (0, 1)

    # Re-running the identical block is served from the cache: a hit, nothing added.
    instance.sql("DO $$ BEGIN RETURN QUERY SELECT a FROM bc WHERE pk = 1; END $$;")
    assert metric_total(added) == base + 1
    assert (hits(), misses("true")) == (1, 1)

    # Only the parameter value differs: the rendered pattern (and VDBE) is reused.
    instance.sql("DO $$ BEGIN RETURN QUERY SELECT a FROM bc WHERE pk = 2; END $$;")
    assert metric_total(added) == base + 1
    assert (hits(), misses("true")) == (2, 1)

    # A structurally different block misses and is cached under a separate key.
    instance.sql("DO $$ BEGIN RETURN QUERY SELECT a FROM bc WHERE pk = 1 LIMIT 1; END $$;")
    assert metric_total(added) == base + 2
    assert (hits(), misses("true")) == (2, 2)

    # An unrelated DDL bumps tarantool's global SQL schema version, so the next
    # run finds a valid cache entry but a stale VDBE: it is recompiled in place
    # and reported as a stale miss, not a hit and not a newly added entry.
    instance.sql("CREATE TABLE bc_unrelated (pk INT PRIMARY KEY)")
    instance.sql("DO $$ BEGIN RETURN QUERY SELECT a FROM bc WHERE pk = 1; END $$;")
    assert metric_total(added) == base + 2
    assert (hits(), misses("stale")) == (2, 1)

    # The recompiled entry is now fresh, so re-running it is a plain hit.
    instance.sql("DO $$ BEGIN RETURN QUERY SELECT a FROM bc WHERE pk = 1; END $$;")
    assert metric_total(added) == base + 2
    assert (hits(), misses("stale")) == (3, 1)

    # A DDL on the block's own table changes its per-table schema version, which
    # invalidates the cache entry itself (rather than just the global version):
    # the next run is a true miss that recompiles and re-adds the entry.
    instance.sql("CREATE INDEX bc_a ON bc (a)")
    instance.sql("DO $$ BEGIN RETURN QUERY SELECT a FROM bc WHERE pk = 1; END $$;")
    assert metric_total(added) == base + 3
    assert (hits(), misses("true"), misses("stale")) == (3, 3, 1)

    # Shrinking the cache below its current size evicts entries.
    evicted = "pico_storage_cache_statements_evicted"
    base_evicted = metric_total(evicted)
    instance.sql("ALTER SYSTEM SET sql_storage_cache_count_max = 1")
    # With capacity 1, caching another distinct block evicts the previous entry.
    instance.sql("DO $$ BEGIN RETURN QUERY SELECT a FROM bc WHERE pk = 1; END $$;")
    instance.sql("DO $$ BEGIN RETURN QUERY SELECT a FROM bc WHERE pk = 1 LIMIT 1; END $$;")
    assert metric_total(evicted) > base_evicted


def test_storage_block_vdbe_cache_insert_do_update_invalidated_by_index_ddl(instance: Instance):
    instance.sql(
        """
        CREATE TABLE bc_iocdu_ddl (
            sk INT,
            id INT,
            val INT,
            note INT,
            PRIMARY KEY (sk, id)
        ) DISTRIBUTED BY (sk)
        """
    )
    instance.sql("CREATE UNIQUE INDEX bc_iocdu_ddl_val ON bc_iocdu_ddl (sk, val)")
    instance.sql("INSERT INTO bc_iocdu_ddl VALUES (1, 1, 10, 1), (1, 2, 20, 2)")

    def metric_total(name: str, **labels) -> float:
        family = instance.get_metrics().get(name)
        if not family:
            return 0
        return sum(s.value for s in family.samples if all(s.labels.get(lbl) == val for lbl, val in labels.items()))

    added = "pico_storage_cache_statements_added"
    base_added = metric_total(added)

    def hits():
        return metric_total("pico_storage_cache_hits", query_type="txn")

    def misses():
        return metric_total("pico_storage_cache_misses", query_type="txn")

    base_hits = hits()
    base_misses = misses()
    block = """
        DO $$
        BEGIN
            INSERT INTO bc_iocdu_ddl VALUES (1, 3, 20, 99)
            ON CONFLICT (sk, val) DO UPDATE SET note = note + 1;
        END $$;
    """

    instance.sql(block)
    assert metric_total(added) == base_added + 1
    assert (hits(), misses()) == (base_hits, base_misses + 1)

    instance.sql(block)
    assert metric_total(added) == base_added + 1
    assert (hits(), misses()) == (base_hits + 1, base_misses + 1)

    instance.sql("DROP INDEX bc_iocdu_ddl_val")
    instance.sql("CREATE UNIQUE INDEX bc_iocdu_ddl_val ON bc_iocdu_ddl (sk, val)")

    instance.sql(block)
    assert metric_total(added) == base_added + 2
    assert (hits(), misses()) == (base_hits + 1, base_misses + 2)

    instance.sql(block)
    assert metric_total(added) == base_added + 2
    assert (hits(), misses()) == (base_hits + 2, base_misses + 2)
    assert instance.sql("SELECT note FROM bc_iocdu_ddl WHERE sk = 1 AND val = 20") == [[6]]


def test_router_block_pattern_cache_metrics(instance: Instance):
    instance.sql("CREATE TABLE bc (pk INT PRIMARY KEY, a INT)")
    instance.sql("INSERT INTO bc VALUES (1, 10)")

    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_block_pattern_cache_hits", 0)
    check_metric(metrics, "pico_router_block_pattern_cache_misses", 0)
    check_metric(metrics, "pico_router_block_pattern_cache_statements_added", 0)
    check_metric(metrics, "pico_router_block_pattern_cache_statements_evicted", 0)

    # First block execution: miss + added.
    instance.sql("DO $$ BEGIN RETURN QUERY SELECT a FROM bc WHERE pk = 1; END $$;")
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_block_pattern_cache_misses", 1)
    check_metric(metrics, "pico_router_block_pattern_cache_statements_added", 1)
    check_metric(metrics, "pico_router_block_pattern_cache_hits", 0)

    # Re-running the same block hits the cache.
    instance.sql("DO $$ BEGIN RETURN QUERY SELECT a FROM bc WHERE pk = 1; END $$;")
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_block_pattern_cache_hits", 1)
    check_metric(metrics, "pico_router_block_pattern_cache_misses", 1)
    check_metric(metrics, "pico_router_block_pattern_cache_statements_added", 1)

    # A structurally different block misses again.
    instance.sql("DO $$ BEGIN RETURN QUERY SELECT a FROM bc WHERE pk = 1 LIMIT 1; END $$;")
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_block_pattern_cache_misses", 2)
    check_metric(metrics, "pico_router_block_pattern_cache_statements_added", 2)

    # Fill the cache up to its default capacity (50) and then overflow it.
    def select_n_cols(n: int) -> str:
        cols = ", ".join(f"a AS c{j}" for j in range(n))
        return f"DO $$ BEGIN RETURN QUERY SELECT {cols} FROM bc WHERE pk = 1; END $$;"

    for i in range(48):
        instance.sql(select_n_cols(i + 2))
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_block_pattern_cache_statements_added", 50)
    check_metric(metrics, "pico_router_block_pattern_cache_statements_evicted", 0)

    instance.sql(select_n_cols(50))
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_block_pattern_cache_statements_added", 51)
    check_metric(metrics, "pico_router_block_pattern_cache_statements_evicted", 1)


def test_router_block_pattern_cache_insert_do_update_metrics(instance: Instance):
    instance.sql("CREATE TABLE bc_iocdu (pk INT PRIMARY KEY, a INT)")
    instance.sql("INSERT INTO bc_iocdu VALUES (1, 10)")

    def metric_total(name: str) -> float:
        family = instance.get_metrics().get(name)
        return sum(s.value for s in family.samples) if family else 0

    hits = "pico_router_block_pattern_cache_hits"
    misses = "pico_router_block_pattern_cache_misses"
    added = "pico_router_block_pattern_cache_statements_added"
    base_hits = metric_total(hits)
    base_misses = metric_total(misses)
    base_added = metric_total(added)

    block_add_1 = """
        DO $$
        BEGIN
            INSERT INTO bc_iocdu VALUES (1, 1)
            ON CONFLICT (pk) DO UPDATE SET a = a + 1;
        END $$;
    """
    instance.sql(block_add_1)
    assert metric_total(misses) == base_misses + 1
    assert metric_total(added) == base_added + 1
    assert metric_total(hits) == base_hits

    instance.sql(block_add_1)
    assert metric_total(hits) == base_hits + 1
    assert metric_total(misses) == base_misses + 1
    assert metric_total(added) == base_added + 1

    block_add_2 = block_add_1.replace("a + 1", "a + 2")
    instance.sql(block_add_2)
    assert metric_total(misses) == base_misses + 2
    assert metric_total(added) == base_added + 2
    assert instance.sql("SELECT a FROM bc_iocdu WHERE pk = 1") == [[14]]

    instance.sql("CREATE UNIQUE INDEX bc_iocdu_a ON bc_iocdu (pk, a)")
    instance.sql(block_add_1)
    assert metric_total(hits) == base_hits + 1
    assert metric_total(misses) == base_misses + 3
    assert metric_total(added) == base_added + 3

    instance.sql(block_add_1)
    assert metric_total(hits) == base_hits + 2
    assert metric_total(misses) == base_misses + 3
    assert metric_total(added) == base_added + 3
    assert instance.sql("SELECT a FROM bc_iocdu WHERE pk = 1") == [[16]]


def test_router_block_pattern_cache_insert_do_update_params(instance: Instance):
    instance.sql("CREATE TABLE bc_iocdu_params (pk INT PRIMARY KEY, a INT, b INT, c INT)")
    instance.sql("INSERT INTO bc_iocdu_params VALUES (1, 10, 100, 1000)")

    def metric_total(name: str) -> float:
        family = instance.get_metrics().get(name)
        return sum(s.value for s in family.samples) if family else 0

    hits = "pico_router_block_pattern_cache_hits"
    misses = "pico_router_block_pattern_cache_misses"
    added = "pico_router_block_pattern_cache_statements_added"
    base_hits = metric_total(hits)
    base_misses = metric_total(misses)
    base_added = metric_total(added)

    block = """
        DO $$
        BEGIN
            INSERT INTO bc_iocdu_params VALUES (1, 0, 0, 0)
            ON CONFLICT (pk) DO UPDATE SET a = a + $1, b = b + 1, c = c + $2;
        END $$;
    """
    instance.sql(block, 2, 3)
    assert metric_total(hits) == base_hits
    assert metric_total(misses) == base_misses + 1
    assert metric_total(added) == base_added + 1

    instance.sql(block, 5, 7)
    assert metric_total(hits) == base_hits + 1
    assert metric_total(misses) == base_misses + 1
    assert metric_total(added) == base_added + 1
    assert instance.sql("SELECT * FROM bc_iocdu_params WHERE pk = 1") == [[1, 17, 102, 1010]]


def test_router_block_pattern_cache_insert_do_update_params_raw_explain(instance: Instance):
    instance.sql("CREATE TABLE bc_iocdu_raw_params (pk INT PRIMARY KEY, a INT, b INT, c INT)")

    def metric_total(name: str) -> float:
        family = instance.get_metrics().get(name)
        return sum(s.value for s in family.samples) if family else 0

    hits = "pico_router_block_pattern_cache_hits"
    misses = "pico_router_block_pattern_cache_misses"
    added = "pico_router_block_pattern_cache_statements_added"
    base_hits = metric_total(hits)
    base_misses = metric_total(misses)
    base_added = metric_total(added)

    block = """
        DO $$
        BEGIN
            INSERT INTO bc_iocdu_raw_params VALUES (1, 0, 0, 0)
            ON CONFLICT (pk) DO UPDATE SET a = a + $1, b = b + 1, c = c + $2;
        END $$;
    """
    raw_rows = instance.sql("EXPLAIN (raw) " + block, 11, 13)
    raw_explain = "\n".join(raw_rows)

    assert 'picodata: ON CONFLICT ("pk") UPDATE "a" += 11, "b" += 1, "c" += 13' in raw_explain
    assert metric_total(hits) == base_hits
    assert metric_total(misses) == base_misses
    assert metric_total(added) == base_added


def test_router_cache_caches_blocks(instance: Instance):
    instance.sql("CREATE TABLE rc_block (pk INT PRIMARY KEY, a INT)")
    instance.sql("INSERT INTO rc_block VALUES (1, 10), (2, 20)")

    def metric_total(name: str) -> float:
        family = instance.get_metrics().get(name)
        return sum(s.value for s in family.samples) if family else 0

    hits = "pico_router_cache_hits"
    added = "pico_router_cache_statements_added"
    base_hits = metric_total(hits)
    base_added = metric_total(added)

    block = "DO $$ BEGIN RETURN QUERY SELECT a FROM rc_block WHERE pk = $1; END $$;"

    # The first execution plans the block and caches the plan on the router.
    assert instance.sql(block, 1) == [[10]]
    assert metric_total(hits) == base_hits
    assert metric_total(added) == base_added + 1

    # The next one reuses the cached plan with another parameter value.
    assert instance.sql(block, 2) == [[20]]
    assert metric_total(hits) == base_hits + 1
    assert metric_total(added) == base_added + 1

    # EXPLAIN (RAW) of a block is not cached, as for DQL and DML.
    instance.sql("EXPLAIN (RAW) " + block, 1)
    instance.sql("EXPLAIN (RAW) " + block, 1)
    assert metric_total(hits) == base_hits + 1
    assert metric_total(added) == base_added + 1


def test_temp_table_lock_metrics(instance: Instance) -> None:
    instance.sql("CREATE TABLE temp_metrics (id INTEGER PRIMARY KEY, name TEXT)")
    instance.sql("INSERT INTO temp_metrics VALUES (1, 'one')")

    metrics = instance.get_metrics()
    lease_metric = metrics.get("pico_sql_temp_table_leases")
    assert lease_metric is not None, "pico_sql_temp_table_leases not found"
    assert len(lease_metric.samples) == 1
    initial_leases = lease_metric.samples[0].value

    waits_metric = metrics.get("pico_sql_temp_table_lock_waits")
    assert waits_metric is not None, "pico_sql_temp_table_lock_waits not found"
    assert len(waits_metric.samples) == 1
    initial_waits = waits_metric.samples[0].value

    instance.sql("SELECT * FROM temp_metrics")

    metrics = instance.get_metrics()
    lease_metric = metrics.get("pico_sql_temp_table_leases")
    assert lease_metric is not None, "pico_sql_temp_table_leases not found"
    assert lease_metric.samples[0].value >= initial_leases + 1

    waits_metric = metrics.get("pico_sql_temp_table_lock_waits")
    assert waits_metric is not None, "pico_sql_temp_table_lock_waits not found"
    assert waits_metric.samples[0].value == initial_waits


def get_instance_state_metric(instance: Instance) -> Dict[str, Sample]:
    metric = instance.get_metrics()["pico_instance_state"]
    samples_by_instance_name = {}
    for sample in metric.samples:
        samples_by_instance_name[sample.labels["instance"]] = sample

    return samples_by_instance_name


def all_but_first_report_online(cluster: Cluster, offline_name):
    for instance_to_fetch_metric in cluster.instances[1:]:
        samples_by_instance_name = get_instance_state_metric(instance_to_fetch_metric)

        for instance_to_check_state in cluster.instances:
            assert instance_to_check_state.name is not None  # mypy
            sample = samples_by_instance_name[instance_to_check_state.name]
            if instance_to_check_state.name == offline_name:
                assert sample.labels["state"] == "Offline"
            else:
                assert sample.labels["state"] == "Online"


def test_instance_state_metric(cluster: Cluster):
    i1, i2, i3 = cluster.deploy(instance_count=3)

    # check after startup all instances report all other instances as Online
    for instance in cluster.instances:
        samples_by_instance_name = get_instance_state_metric(instance)

        for instance in cluster.instances:
            assert instance.name is not None  # mypy
            sample = samples_by_instance_name.get(instance.name)
            assert sample is not None
            assert sample.labels["tier"] == "default"
            assert sample.labels["state"] == "Online"

    # shut down one instance, ensure others see it as offline.
    # With check_quorum, advance the raft clock to trigger immediate election.
    i1.terminate()
    for i in [i2, i3]:
        i.call("pico.raft_tick", 100)

    cluster.wait_leader_elected([i2, i3])

    all_but_first_report_online(cluster, i1.name)

    i1.start_and_wait()

    # check that after instance became online again we see it everywhere as online
    for instance_with_metrics in cluster.instances:
        samples_by_instance_name = get_instance_state_metric(instance_with_metrics)

        for instance in cluster.instances:
            assert instance.name is not None  # mypy
            sample = samples_by_instance_name.get(instance.name)
            assert sample is not None, f"Missing {instance.name} in {instance_with_metrics} metrics"
            assert sample.labels["tier"] == "default"
            assert sample.labels["state"] == "Online"

    # make it offline again to check in snapshot later
    i1.terminate()

    all_but_first_report_online(cluster, i1.name)

    # resest raft_wal_count_max to trigger snapshot transfer
    i3.sql("ALTER SYSTEM SET raft_wal_count_max = 1")
    # The ALTER SYSTEM entry triggers compaction.
    # ALTER SYSTEM results in the parameter entry and Nop raft entry.
    # So Nop remains as the only log entry because the threshold is not exceeded.
    assert i3.call("box.space._raft_log:len") == 1

    # add new instance to trigger snapshot transfer, to check that metrics are updated with snapshot
    i4 = cluster.add_instance(peers=[i2.iproto_listen])

    for instance in cluster.instances[1:]:
        samples_by_instance_name = get_instance_state_metric(instance)
        assert i4.name in samples_by_instance_name

        all_but_first_report_online(cluster, i1.name)


def test_storage_cache_mestrics(cluster: Cluster):
    cluster.set_config_file(
        yaml="""
cluster:
    name: test
    tier:
        router:
            replication_factor: 1
            can_vote: true
        storage:
            replication_factor: 1
            can_vote: true
"""
    )

    router = cluster.add_instance(wait_online=True, tier="router")
    storage_1 = cluster.add_instance(wait_online=True, tier="storage")
    storage_2 = cluster.add_instance(wait_online=True, tier="storage")

    # All metrics uninitialized on storage nodes.
    for instance in (storage_1, storage_2):
        metrics = instance.get_metrics()
        check_metric(metrics, "pico_storage_cache_hits", None, query_type="dql", rpc_type="1st")
        check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="true")

    # Create a postgres user to test metrics via pgproto
    router.sql("CREATE USER postgres WITH PASSWORD 'Passw0rd'")
    host, port = router.pg_host, router.pg_port
    pgproto = psycopg.connect(f"postgres://postgres:Passw0rd@{host}:{port}")
    pgproto.autocommit = True  # do not make a transaction
    router.sql("GRANT CREATE TABLE TO postgres", sudo=True)

    # ACL does not access the storage cache.
    for instance in (storage_1, storage_2):
        metrics = instance.get_metrics()
        check_metric(metrics, "pico_storage_cache_hits", None, query_type="dql", rpc_type="1st")
        check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="true")

    # Create and fill table
    pgproto.execute("CREATE TABLE t (a INT PRIMARY KEY, b INT) DISTRIBUTED BY (a) IN TIER storage")
    pgproto.execute("INSERT INTO t VALUES (1,2)")
    pgproto.execute("INSERT INTO t VALUES (2,3)")

    # DDL and DML do not access the storage cache.
    for instance in (storage_1, storage_2):
        metrics = instance.get_metrics()
        check_metric(metrics, "pico_storage_cache_hits", None, query_type="dql", rpc_type="1st")
        check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="true")

    # DQL true cache misses are reported
    pgproto.execute("SELECT a FROM t")
    for instance in (storage_1, storage_2):
        metrics = instance.get_metrics()
        check_metric(metrics, "pico_storage_cache_hits", None, query_type="dql", rpc_type="1st")
        check_metric(metrics, "pico_storage_cache_misses", 1, query_type="dql", rpc_type="1st", miss_type="true")
        check_metric(metrics, "pico_storage_cache_misses", 1, query_type="dql", rpc_type="2nd", miss_type="true")

    # DQL cache hits are reported
    pgproto.execute("SELECT a FROM t")
    for instance in (storage_1, storage_2):
        metrics = instance.get_metrics()
        check_metric(metrics, "pico_storage_cache_hits", 1, query_type="dql", rpc_type="1st")

    # DQL stale cache misses are reported after schema changes.
    pgproto.execute("CREATE TABLE t2 (a INT PRIMARY KEY, b INT) DISTRIBUTED BY (a) IN TIER storage")
    pgproto.execute("SELECT a FROM t")
    for instance in (storage_1, storage_2):
        metrics = instance.get_metrics()
        check_metric(metrics, "pico_storage_cache_hits", 1, query_type="dql", rpc_type="1st")
        check_metric(metrics, "pico_storage_cache_misses", 1, query_type="dql", rpc_type="1st", miss_type="stale")

    # Index DDL invalidates the cache entry before execution, so the next
    # execution is reported as a true miss rather than a stale miss.
    pgproto.execute("CREATE INDEX ib ON t(b)")
    pgproto.execute("SELECT a FROM t")
    for instance in (storage_1, storage_2):
        metrics = instance.get_metrics()
        check_metric(metrics, "pico_storage_cache_hits", 1, query_type="dql", rpc_type="1st")
        check_metric(metrics, "pico_storage_cache_misses", 1, query_type="dql", rpc_type="1st", miss_type="stale")
        check_metric(metrics, "pico_storage_cache_misses", 2, query_type="dql", rpc_type="1st", miss_type="true")
        check_metric(metrics, "pico_storage_cache_misses", 2, query_type="dql", rpc_type="2nd", miss_type="true")

    # ALTER TABLE changes picodata's schema version leading to
    # complete recompilation of the plan and the statement from scratch.
    pgproto.execute("ALTER TABLE t ADD COLUMN c INT")
    pgproto.execute("SELECT a FROM t")
    for instance in (storage_1, storage_2):
        metrics = instance.get_metrics()
        check_metric(metrics, "pico_storage_cache_hits", 1, query_type="dql", rpc_type="1st")
        check_metric(metrics, "pico_storage_cache_misses", 3, query_type="dql", rpc_type="1st", miss_type="true")
        check_metric(metrics, "pico_storage_cache_misses", 3, query_type="dql", rpc_type="2nd", miss_type="true")
        check_metric(metrics, "pico_storage_cache_hits", None, query_type="dql", rpc_type="local")
        check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="local", miss_type="true")
        check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="local", miss_type="stale")

    # `pico_storage_cache_busy_misses_total` cannot be reported at the moment
    # due to the lock on the storage cache.
    for instance in (storage_1, storage_2):
        metrics = instance.get_metrics()
        check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="busy")
        check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="2nd", miss_type="busy")

    # SQL metrics carry the tier and the replicaset of their own instance.
    for instance, name in (
        (router, "pico_sql_query"),
        (storage_1, "pico_storage_cache_misses"),
        (storage_2, "pico_storage_cache_misses"),
    ):
        info = instance.instance_info()
        samples = instance.get_metrics()[name].samples
        assert samples
        for sample in samples:
            assert sample.labels["tier"] == info["tier"]
            assert sample.labels["replicaset"] == info["replicaset_name"]


def test_local_sql_collisions_gl_2367(cluster: Cluster):
    i1 = cluster.add_instance(name="i1")
    i2 = cluster.add_instance(name="i2")

    # Create a postgres user to test metrics via pgproto
    i1.sql("CREATE USER postgres WITH PASSWORD 'Passw0rd'")
    host, port = i1.pg_host, i1.pg_port
    pgproto = psycopg.connect(f"postgres://postgres:Passw0rd@{host}:{port}")
    pgproto.autocommit = True  # do not make a transaction
    i1.sql("GRANT CREATE TABLE TO postgres", sudo=True)

    # Create and fill table
    pgproto.execute("CREATE TABLE t (a INT PRIMARY KEY, b INT)")
    pgproto.execute("INSERT INTO t VALUES (1,2)")

    # Two instances create two replica sets, so the query uses both protocol and local paths.
    metrics = i1.get_metrics()
    check_metric(metrics, "pico_storage_cache_hits", None, query_type="dql", rpc_type="1st")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="true")
    metrics = i2.get_metrics()
    check_metric(metrics, "pico_storage_cache_hits", None, query_type="dql", rpc_type="1st")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="true")

    # Assert local SQL collides.
    raw1 = pgproto.execute("EXPLAIN (raw) SELECT DISTINCT * FROM t ORDER BY 1").fetchall()
    raw2 = pgproto.execute("EXPLAIN (raw) SELECT * FROM t GROUP BY a, b ORDER BY 1").fetchall()
    assert raw1[1] == raw2[1]

    # EXPLAIN shouldn't be reported.
    metrics = i1.get_metrics()
    check_metric(metrics, "pico_storage_cache_hits", None, query_type="dql", rpc_type="1st")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="true")
    metrics = i2.get_metrics()
    check_metric(metrics, "pico_storage_cache_hits", None, query_type="dql", rpc_type="1st")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="true")

    # Cache statements.
    assert pgproto.execute("SELECT DISTINCT * FROM t ORDER BY 1").fetchall() == [(1, 2)]
    metrics = i1.get_metrics()
    check_metric(metrics, "pico_storage_cache_misses", 1, query_type="dql", rpc_type="1st", miss_type="true")
    check_metric(metrics, "pico_storage_cache_misses", 1, query_type="dql", rpc_type="local", miss_type="true")
    metrics = i2.get_metrics()
    check_metric(metrics, "pico_storage_cache_misses", 1, query_type="dql", rpc_type="1st", miss_type="true")
    check_metric(metrics, "pico_storage_cache_misses", 1, query_type="dql", rpc_type="2nd", miss_type="true")

    # Cache another statements with the same local SQL.
    assert pgproto.execute("SELECT * FROM t GROUP BY a, b ORDER BY 1").fetchall() == [(1, 2)]
    metrics = i1.get_metrics()
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="stale")
    check_metric(metrics, "pico_storage_cache_misses", 2, query_type="dql", rpc_type="local", miss_type="true")
    metrics = i2.get_metrics()
    check_metric(metrics, "pico_storage_cache_hits", 1, query_type="dql", rpc_type="1st")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="stale")

    # Run cached statements, temporary spaces creation does not matter.
    assert pgproto.execute("SELECT DISTINCT * FROM t ORDER BY 1").fetchall() == [(1, 2)]
    assert pgproto.execute("SELECT * FROM t GROUP BY a, b ORDER BY 1").fetchall() == [(1, 2)]
    metrics = i1.get_metrics()
    check_metric(metrics, "pico_storage_cache_hits", 3, query_type="dql", rpc_type="1st")
    check_metric(metrics, "pico_storage_cache_hits", 2, query_type="dql", rpc_type="local")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="stale")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="local", miss_type="stale")
    metrics = i2.get_metrics()
    check_metric(metrics, "pico_storage_cache_hits", 3, query_type="dql", rpc_type="1st")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="stale")

    # Run cached statements again.
    assert pgproto.execute("SELECT DISTINCT * FROM t ORDER BY 1").fetchall() == [(1, 2)]
    assert pgproto.execute("SELECT * FROM t GROUP BY a, b ORDER BY 1").fetchall() == [(1, 2)]
    metrics = i1.get_metrics()
    check_metric(metrics, "pico_storage_cache_hits", 5, query_type="dql", rpc_type="1st")
    check_metric(metrics, "pico_storage_cache_hits", 4, query_type="dql", rpc_type="local")
    metrics = i2.get_metrics()
    check_metric(metrics, "pico_storage_cache_hits", 5, query_type="dql", rpc_type="1st")

    # Run cached statements one more time.
    assert pgproto.execute("SELECT DISTINCT * FROM t ORDER BY 1").fetchall() == [(1, 2)]
    assert pgproto.execute("SELECT * FROM t GROUP BY a, b ORDER BY 1").fetchall() == [(1, 2)]
    metrics = i1.get_metrics()
    check_metric(metrics, "pico_storage_cache_hits", 7, query_type="dql", rpc_type="1st")
    check_metric(metrics, "pico_storage_cache_hits", 6, query_type="dql", rpc_type="local")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="stale")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="local", miss_type="stale")
    metrics = i2.get_metrics()
    check_metric(metrics, "pico_storage_cache_hits", 7, query_type="dql", rpc_type="1st")

    assert pgproto.execute(
        "SELECT * FROM t WHERE a < %s UNION ALL SELECT * FROM t WHERE a < %s and b < %s", (2, 3, 4)
    ).fetchall() == [(1, 2), (1, 2)]
    metrics = i1.get_metrics()
    check_metric(metrics, "pico_storage_cache_misses", 2, query_type="dql", rpc_type="1st", miss_type="true")
    check_metric(metrics, "pico_storage_cache_misses", 2, query_type="dql", rpc_type="local", miss_type="true")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="local", miss_type="stale")
    metrics = i2.get_metrics()
    check_metric(metrics, "pico_storage_cache_misses", 2, query_type="dql", rpc_type="2nd", miss_type="true")

    assert pgproto.execute(
        "SELECT * FROM t WHERE a < %s and b < %s UNION ALL SELECT * FROM t WHERE a < %s", (2, 3, 4)
    ).fetchall() == [(1, 2), (1, 2)]
    metrics = i1.get_metrics()
    check_metric(metrics, "pico_storage_cache_misses", 3, query_type="dql", rpc_type="1st", miss_type="true")
    check_metric(metrics, "pico_storage_cache_misses", 2, query_type="dql", rpc_type="local", miss_type="true")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="local", miss_type="stale")
    metrics = i2.get_metrics()
    check_metric(metrics, "pico_storage_cache_hits", None, query_type="dql", rpc_type="local")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="1st", miss_type="stale")
    check_metric(metrics, "pico_storage_cache_misses", 3, query_type="dql", rpc_type="2nd", miss_type="true")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="local", miss_type="true")
    check_metric(metrics, "pico_storage_cache_misses", None, query_type="dql", rpc_type="local", miss_type="stale")


def test_plan_id_sql_collisions(instance: Instance):
    def sum_samples(samples: list[Sample]) -> float:
        return sum(map(lambda s: s.value, samples))

    instance.sql("CREATE TABLE t (a INT PRIMARY KEY, b INT)")
    instance.sql("CREATE TABLE g (a INT PRIMARY KEY, b INT) DISTRIBUTED GLOBALLY")

    dml = instance.sql("INSERT INTO t VALUES (1,2),(2,3),(3,4)")
    assert dml["row_count"] == 3
    dml = instance.sql("INSERT INTO g VALUES (3,1),(2,2),(1,4)")
    assert dml["row_count"] == 3

    dql = instance.sql("SELECT * FROM t GROUP BY a, b ORDER BY 1")  # top + motion = 2
    assert dql == [[1, 2], [2, 3], [3, 4]]
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_hits", 0)
    check_metric(metrics, "pico_router_cache_misses", 5)
    check_metric(metrics, "pico_storage_cache_hits", None, query_type="dql", rpc_type="local")
    check_metric(metrics, "pico_storage_cache_misses", 3, aggregate=sum_samples, query_type="dql", rpc_type="local")

    dql = instance.sql("SELECT * FROM t GROUP BY a, b ORDER BY 1")
    assert dql == [[1, 2], [2, 3], [3, 4]]
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_hits", 1)
    check_metric(metrics, "pico_router_cache_misses", 5)
    check_metric(metrics, "pico_storage_cache_hits", 2, query_type="dql", rpc_type="local")
    check_metric(metrics, "pico_storage_cache_misses", 3, aggregate=sum_samples, query_type="dql", rpc_type="local")

    dql = instance.sql("SELECT * FROM g GROUP BY a, b ORDER BY 1")  # top = 1
    assert dql == [[1, 4], [2, 2], [3, 1]]
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_hits", 1)
    check_metric(metrics, "pico_router_cache_misses", 6)
    check_metric(metrics, "pico_storage_cache_hits", 2, query_type="dql", rpc_type="local")
    check_metric(metrics, "pico_storage_cache_misses", 4, aggregate=sum_samples, query_type="dql", rpc_type="local")

    dql = instance.sql("SELECT * FROM g GROUP BY a, b ORDER BY 1")
    assert dql == [[1, 4], [2, 2], [3, 1]]
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_hits", 2)
    check_metric(metrics, "pico_router_cache_misses", 6)
    check_metric(metrics, "pico_storage_cache_hits", 3, query_type="dql", rpc_type="local")
    check_metric(metrics, "pico_storage_cache_misses", 4, aggregate=sum_samples, query_type="dql", rpc_type="local")

    dml = instance.sql("INSERT INTO t VALUES($1, 2+$1)", 5)  # motion + values = 2
    assert dml["row_count"] == 1

    dql = instance.sql("SELECT * FROM t UNION SELECT $2-$1, 5 ORDER BY b DESC", 5, 9)  # top + motion = 2
    assert dql == [[5, 7], [4, 5], [3, 4], [2, 3], [1, 2]]
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_hits", 2)
    check_metric(metrics, "pico_router_cache_misses", 8)
    check_metric(metrics, "pico_storage_cache_hits", 3, query_type="dql", rpc_type="local")
    check_metric(metrics, "pico_storage_cache_misses", 7, aggregate=sum_samples, query_type="dql", rpc_type="local")

    dml = instance.sql("UPDATE t SET b = b + 2 WHERE a >= 3+2")  # top = 1
    assert dml["row_count"] == 1
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_hits", 2)
    check_metric(metrics, "pico_router_cache_misses", 9)
    check_metric(metrics, "pico_storage_cache_hits", 3, query_type="dql", rpc_type="local")
    check_metric(metrics, "pico_storage_cache_misses", 8, aggregate=sum_samples, query_type="dql", rpc_type="local")

    dml = instance.sql("UPDATE t SET b = b + 2 WHERE a >= 3+2")  # top = 1
    assert dml["row_count"] == 1
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_hits", 3)
    check_metric(metrics, "pico_router_cache_misses", 9)
    check_metric(metrics, "pico_storage_cache_hits", 4, query_type="dql", rpc_type="local")
    check_metric(metrics, "pico_storage_cache_misses", 8, aggregate=sum_samples, query_type="dql", rpc_type="local")

    dml = instance.sql("DELETE FROM g WHERE b = ?", 1)  # motion = 1
    assert dml["row_count"] == 1
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_hits", 3)
    check_metric(metrics, "pico_router_cache_misses", 10)
    check_metric(metrics, "pico_storage_cache_hits", 4, query_type="dql", rpc_type="local")
    check_metric(metrics, "pico_storage_cache_misses", 9, aggregate=sum_samples, query_type="dql", rpc_type="local")

    dql = instance.sql("SELECT * FROM t JOIN g ON t.a = g.b OR t.a = 5")  # top = 1
    assert dql == [[5, 11, 1, 4], [2, 3, 2, 2], [5, 11, 2, 2]]
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_router_cache_hits", 3)
    check_metric(metrics, "pico_router_cache_misses", 11)
    check_metric(metrics, "pico_storage_cache_hits", 4, query_type="dql", rpc_type="local")
    check_metric(metrics, "pico_storage_cache_misses", 10, aggregate=sum_samples, query_type="dql", rpc_type="local")


def test_filtered_local_dql_bypasses_iproto(instance: Instance):
    instance.sql("""CREATE TABLE t (a INT NOT NULL, b INT, PRIMARY KEY (a)) DISTRIBUTED BY (a)""")
    instance.sql("""INSERT INTO t VALUES (1, 2)""")

    metrics = instance.get_metrics()
    check_metric(metrics, "pico_sql_local_query", None, query_type="dql", result="ok")

    assert instance.sql("""SELECT * FROM t WHERE a = 1""") == [[1, 2]]

    metrics = instance.get_metrics()
    check_metric(metrics, "pico_sql_local_query", 1, query_type="dql", result="ok")

    assert instance.sql("""SELECT * FROM t WHERE a = 1""") == [[1, 2]]

    metrics = instance.get_metrics()
    check_metric(metrics, "pico_sql_local_query", 2, query_type="dql", result="ok")


def test_all_buckets_local_dql_bypasses_iproto(instance: Instance):
    instance.sql("""CREATE TABLE t (a INT NOT NULL, b INT, PRIMARY KEY (a)) DISTRIBUTED BY (a)""")
    instance.sql("""INSERT INTO t VALUES (1, 2), (2, 3)""")

    metrics = instance.get_metrics()
    check_metric(metrics, "pico_sql_local_query", None, query_type="dql", result="ok")
    check_metric(metrics, "pico_storage_1st_requests", None, query_type="dql", result="ok")
    check_metric(metrics, "pico_storage_2nd_requests", None, query_type="dql", result="ok")

    assert instance.sql("""SELECT * FROM t ORDER BY a""") == [[1, 2], [2, 3]]

    metrics = instance.get_metrics()
    check_metric(metrics, "pico_sql_local_query", 1, query_type="dql", result="ok")
    check_metric(metrics, "pico_storage_1st_requests", None, query_type="dql", result="ok")
    check_metric(metrics, "pico_storage_2nd_requests", None, query_type="dql", result="ok")


def test_all_buckets_local_custom_dql_skips_routing(instance: Instance):
    # Count the bucket routes: SQL pins the Lua function on its first call.
    instance.eval(
        """
        local route = pico.dispatch.bucket_into_rs
        _G.bucket_routes = 0
        pico.dispatch.bucket_into_rs = function(...)
            _G.bucket_routes = _G.bucket_routes + 1
            return route(...)
        end
        """
    )
    instance.sql("""CREATE TABLE t (a INT NOT NULL, b INT, PRIMARY KEY (a)) DISTRIBUTED BY (a)""")
    instance.sql("""CREATE TABLE g (a INT PRIMARY KEY, b INT) DISTRIBUTED GLOBALLY""")
    instance.sql("""INSERT INTO t VALUES (1, 2), (2, 3)""")
    instance.sql("""INSERT INTO g VALUES (3, 4)""")
    assert instance.eval("return _G.bucket_routes") > 0

    instance.eval("_G.bucket_routes = 0")
    # A custom plan: the global table must be read once.
    data = instance.sql("""SELECT * FROM t UNION ALL SELECT * FROM g""")
    assert sorted(data) == [[1, 2], [2, 3], [3, 4]]
    # The only replicaset holds all the buckets: they need no grouping.
    assert instance.eval("return _G.bucket_routes") == 0

    metrics = instance.get_metrics()
    check_metric(metrics, "pico_sql_local_query", 1, query_type="dql", result="ok")
    check_metric(metrics, "pico_storage_1st_requests", None, query_type="dql", result="ok")


def test_replica_local_dql_bypasses_iproto(instance: Instance):
    leader = instance
    assert leader.cluster is not None
    replica = leader.cluster.add_instance(wait_online=True, replicaset_name=leader.replicaset_name)
    assert replica.replicaset_master_name() == leader.name

    leader.sql("""CREATE TABLE t (a INT NOT NULL, b INT, PRIMARY KEY (a)) DISTRIBUTED BY (a)""")
    leader.sql("""INSERT INTO t VALUES (1, 2), (2, 3)""")

    query = """
        SELECT pico_instance_name(pico_instance_uuid()), a, b
        FROM t
        WHERE a = 1
        OPTION (read_preference = replica)
    """

    def histogram_count(samples: list[Sample]) -> float:
        return next((s.value for s in samples if s.name.endswith("_count")), 0)

    leader_metrics = leader.get_metrics()
    replica_metrics = replica.get_metrics()
    check_metric(leader_metrics, "pico_sql_local_query", None, query_type="dql", result="ok")
    check_metric(replica_metrics, "pico_sql_local_query", None, query_type="dql", result="ok")
    check_metric(leader_metrics, "pico_sql_replicas_read", None)
    check_metric(replica_metrics, "pico_sql_replicas_read", None)
    check_metric(replica_metrics, "pico_storage_1st_requests", None, query_type="dql", result="ok")
    check_metric(replica_metrics, "pico_storage_2nd_requests", None, query_type="dql", result="ok")
    check_metric(replica_metrics, "pico_sql_storage_query_duration", None, query_type="dql", result="ok")

    # A leader cannot use the local fast-path for read_preference=replica.
    assert leader.sql(query) == [[replica.name, 1, 2]]

    leader_metrics = leader.get_metrics()
    replica_metrics = replica.get_metrics()
    check_metric(leader_metrics, "pico_sql_local_query", None, query_type="dql", result="ok")
    check_metric(leader_metrics, "pico_sql_replicas_read", None)
    check_metric(replica_metrics, "pico_sql_local_query", None, query_type="dql", result="ok")
    check_metric(replica_metrics, "pico_sql_replicas_read", 1)
    check_metric(replica_metrics, "pico_storage_1st_requests", 1, query_type="dql", result="ok")
    check_metric(replica_metrics, "pico_storage_2nd_requests", 1, query_type="dql", result="ok")
    # Each .proc_sql_execute call observes the histogram once; _count == 1st request count.
    check_metric(
        replica_metrics,
        "pico_sql_storage_query_duration",
        1,
        aggregate=histogram_count,
        query_type="dql",
        result="ok",
    )

    # The same query on the replica stays on the current instance and bypasses iproto.
    assert replica.sql(query) == [[replica.name, 1, 2]]

    leader_metrics = leader.get_metrics()
    replica_metrics = replica.get_metrics()
    check_metric(leader_metrics, "pico_sql_local_query", None, query_type="dql", result="ok")
    check_metric(leader_metrics, "pico_sql_replicas_read", None)
    check_metric(replica_metrics, "pico_sql_local_query", 1, query_type="dql", result="ok")
    check_metric(replica_metrics, "pico_sql_replicas_read", 1)
    check_metric(replica_metrics, "pico_storage_1st_requests", 1, query_type="dql", result="ok")
    check_metric(replica_metrics, "pico_storage_2nd_requests", 1, query_type="dql", result="ok")
    check_metric(
        replica_metrics,
        "pico_sql_storage_query_duration",
        1,
        aggregate=histogram_count,
        query_type="dql",
        result="ok",
    )


def test_filtered_local_dml_bypasses_iproto(instance: Instance):
    instance.sql("""CREATE TABLE t (a INT NOT NULL, b INT, PRIMARY KEY (a)) DISTRIBUTED BY (a)""")

    metrics = instance.get_metrics()
    check_metric(metrics, "pico_sql_local_query", None, query_type="dml", result="ok")

    instance.sql("""INSERT INTO t VALUES (1, 2)""")
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_sql_local_query", 1, query_type="dml", result="ok")
    assert instance.sql("""SELECT * FROM t WHERE a = 1""") == [[1, 2]]

    instance.sql("""UPDATE t SET b = 3 WHERE a = 1""")
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_sql_local_query", 2, query_type="dml", result="ok")
    assert instance.sql("""SELECT * FROM t WHERE a = 1""") == [[1, 3]]

    instance.sql("""DELETE FROM t WHERE a = 1""")
    metrics = instance.get_metrics()
    check_metric(metrics, "pico_sql_local_query", 3, query_type="dml", result="ok")
    assert instance.sql("""SELECT * FROM t WHERE a = 1""") == []


def test_filtered_local_block_bypasses_iproto(cluster: Cluster):
    leader, *_ = cluster.deploy(instance_count=2)
    cluster.wait_until_buckets_balanced()

    leader.sql("CREATE USER postgres WITH PASSWORD 'Passw0rd'")
    leader.sql("GRANT CREATE TABLE TO postgres", sudo=True)

    host, port = leader.pg_host, leader.pg_port
    pgproto = psycopg.connect(f"postgres://postgres:Passw0rd@{host}:{port}")
    pgproto.autocommit = True  # do not make a transaction

    local_pk = find_routed_pk(leader, is_local=True)

    with pgproto.cursor() as cur:
        cur.execute("CREATE TABLE t (pk INTEGER PRIMARY KEY, a INTEGER)")
        cur.execute("INSERT INTO t (pk, a) VALUES (%s, %s)", (local_pk, 10))

        for instance in cluster.instances:
            metrics = instance.get_metrics()
            check_metric(metrics, "pico_storage_1st_requests", None, query_type="block", result="ok")
            check_metric(metrics, "pico_storage_2nd_requests", None, query_type="block", result="ok")

        cur.execute(
            """
            DO $$ BEGIN
                RETURN QUERY SELECT a FROM t WHERE pk = %s;
                UPDATE t SET a = a + 1 WHERE pk = %s;
            END $$;
            """,
            (local_pk, local_pk),
        )
        assert cur.fetchall() == [(10,)]

    for instance in cluster.instances:
        metrics = instance.get_metrics()
        check_metric(metrics, "pico_storage_1st_requests", None, query_type="block", result="ok")
        check_metric(metrics, "pico_storage_2nd_requests", None, query_type="block", result="ok")

    assert leader.sql(f"SELECT * FROM t WHERE pk = {local_pk}") == [[local_pk, 11]]


def test_all_buckets_local_dml_bypasses_iproto(instance: Instance):
    instance.sql("""CREATE TABLE t (a INT NOT NULL, b INT, PRIMARY KEY (a)) DISTRIBUTED BY (a)""")
    instance.sql("""INSERT INTO t VALUES (1, 2), (2, 3)""")

    metrics = instance.get_metrics()
    check_metric(metrics, "pico_sql_local_query", 1, query_type="dml", result="ok")
    check_metric(metrics, "pico_storage_1st_requests", None, query_type="dml", result="ok")
    check_metric(metrics, "pico_storage_2nd_requests", None, query_type="dml", result="ok")

    dml = instance.sql("""UPDATE t SET b = b + 10""")
    assert dml["row_count"] == 2

    metrics = instance.get_metrics()
    check_metric(metrics, "pico_sql_local_query", 2, query_type="dml", result="ok")
    check_metric(metrics, "pico_storage_1st_requests", None, query_type="dml", result="ok")
    check_metric(metrics, "pico_storage_2nd_requests", None, query_type="dml", result="ok")
    assert instance.sql("""SELECT * FROM t ORDER BY a""") == [[1, 12], [2, 13]]

    # A DELETE without a filter runs as one local SQL statement.
    dml = instance.sql("""DELETE FROM t""")
    assert dml["row_count"] == 2

    metrics = instance.get_metrics()
    check_metric(metrics, "pico_sql_local_query", 3, query_type="dml", result="ok")
    check_metric(metrics, "pico_storage_1st_requests", None, query_type="dml", result="ok")
    check_metric(metrics, "pico_storage_2nd_requests", None, query_type="dml", result="ok")
    assert instance.sql("""SELECT * FROM t""") == []
