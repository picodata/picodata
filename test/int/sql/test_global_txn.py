"""Tests for transactional blocks writing to global tables.

Such blocks are dry-run on the router and committed as a single CAS
(raft) operation, retrying the whole block on conflicts. See
src/sql/global_txn.rs.
"""

import threading

import psycopg
import pytest
from conftest import Cluster, Postgres, Retriable, TarantoolError, log_crawler


def setup_user(instance):
    user = "postgres"
    password = "Passw0rd"
    instance.sql(f"CREATE USER {user} WITH PASSWORD '{password}'", sudo=True)
    instance.sql(f"GRANT CREATE TABLE TO {user}", sudo=True)
    return f"host={instance.pg_host} port={instance.pg_port} user={user} password = {password}"


def test_global_block_visibility_across_instances(cluster: Cluster):
    i1, i2, i3 = cluster.deploy(instance_count=3)

    i1.sql("CREATE TABLE gt (id INT PRIMARY KEY, val INT) DISTRIBUTED GLOBALLY")
    i1.sql("INSERT INTO gt VALUES (1, 0)")

    # Run the write block through a follower coordinator: the CAS request
    # travels to the raft leader over RPC.
    for coordinator in (i2, i3, i1):
        coordinator.sql(
            """
            DO $$
            BEGIN
                UPDATE gt SET val = val + 1 WHERE id = 1;
            END $$;
            """
        )

    # The coordinator observes its own write immediately...
    assert i1.sql("SELECT val FROM gt WHERE id = 1") == [[3]]

    # ...and every other instance observes it eventually.
    for i in (i2, i3):

        def check(instance=i):
            assert instance.sql("SELECT val FROM gt WHERE id = 1") == [[3]]

        Retriable().call(check)


def test_global_r_block_atomicity(postgres: Postgres):
    """
    Two reads of the same global row within one block must return the same
    value despite concurrent block writers.
    """
    conn_info = setup_user(postgres.instance)

    with psycopg.connect(conn_info, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE gt (id INTEGER PRIMARY KEY, val INTEGER) DISTRIBUTED GLOBALLY;")
            cur.execute("INSERT INTO gt VALUES (1, 0);")

    failures = []

    def reader():
        thread_failures = []
        with psycopg.connect(conn_info, autocommit=True) as conn:
            with conn.cursor() as cur:
                for _ in range(200):
                    cur.execute("""
                        DO $$
                        BEGIN
                            RETURN QUERY SELECT val FROM gt WHERE id = 1;
                            RETURN QUERY SELECT val FROM gt WHERE id = 1;
                        END $$;
                    """)
                    results = cur.fetchall()
                    if results[0] != results[1]:
                        thread_failures.append((results[0], results[1]))
        failures.extend(thread_failures)

    def writer():
        with psycopg.connect(conn_info, autocommit=True) as conn:
            with conn.cursor() as cur:
                for _ in range(200):
                    cur.execute("""
                        DO $$
                        BEGIN
                            UPDATE gt SET val = val + 1 WHERE id = 1;
                        END $$;
                    """)

    threads = []
    for _ in range(2):
        threads.append(threading.Thread(target=writer))
        threads.append(threading.Thread(target=reader))
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert failures == [], f"global block reads are not atomic: {failures}"

    # No lost updates either.
    with psycopg.connect(conn_info, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT val FROM gt WHERE id = 1;")
            assert cur.fetchall() == [(400,)]


def test_global_rw_block_atomicity(postgres: Postgres):
    """
    Lost-update check: concurrent read-modify-write blocks on a global row.
    Every block reads the value and increments it twice; an intermediate
    (odd) value read by another block or a lost increment means the CAS
    conflict detection is broken.
    """
    conn_info = setup_user(postgres.instance)

    with psycopg.connect(conn_info, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE gt (id INTEGER PRIMARY KEY, val INTEGER) DISTRIBUTED GLOBALLY;")
            cur.execute("INSERT INTO gt VALUES (1, 0);")

    n_workers = 4
    n_iters = 200
    failures = []

    def worker():
        thread_failures = []
        with psycopg.connect(conn_info, autocommit=True) as conn:
            with conn.cursor() as cur:
                for _ in range(n_iters):
                    cur.execute("""
                        DO $$
                        BEGIN
                            RETURN QUERY SELECT val FROM gt WHERE id = 1;
                            UPDATE gt SET val = val + 1 WHERE id = 1;
                            UPDATE gt SET val = val + 1 WHERE id = 1;
                        END $$;
                    """)
                    results = cur.fetchall()
                    if results[0][0] % 2 != 0:
                        thread_failures.append(results)
        failures.extend(thread_failures)

    threads = [threading.Thread(target=worker) for _ in range(n_workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert failures == [], f"global blocks are not atomic: {failures}"

    with psycopg.connect(conn_info, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT val FROM gt WHERE id = 1;")
            assert cur.fetchall() == [(n_workers * n_iters * 2,)]


def test_global_block_write_skew(postgres: Postgres):
    """
    Write-skew check: each block reads *both* rows and decrements only its
    own if the invariant allows. Detecting this anomaly requires the CAS
    predicate to cover the block's read set, not just its writes.
    """
    conn_info = setup_user(postgres.instance)

    with psycopg.connect(conn_info, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE gt (id INTEGER PRIMARY KEY, val INTEGER) DISTRIBUTED GLOBALLY;")
            cur.execute("INSERT INTO gt VALUES (1, 50), (2, 50);")

    def worker(row_id):
        with psycopg.connect(conn_info, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(f"""
                    DO $$
                    BEGIN
                        LET a = (SELECT val FROM gt WHERE id = 1);
                        LET b = (SELECT val FROM gt WHERE id = 2);
                        IF a + b >= 100 THEN
                            UPDATE gt SET val = val - 100 WHERE id = {row_id};
                        END IF;
                    END $$;
                """)

    for round_no in range(30):
        with psycopg.connect(conn_info, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE gt SET val = 50 WHERE id = 1;")
                cur.execute("UPDATE gt SET val = 50 WHERE id = 2;")

        threads = [threading.Thread(target=worker, args=(i,)) for i in (1, 2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        with psycopg.connect(conn_info, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT val FROM gt WHERE id = 1;")
                a = cur.fetchall()[0][0]
                cur.execute("SELECT val FROM gt WHERE id = 2;")
                b = cur.fetchall()[0][0]
        # Serializable outcome: exactly one worker decremented.
        assert a + b == 0, f"write skew detected on round {round_no}: a={a}, b={b}"


def test_global_block_fractured_reads(postgres: Postgres):
    """
    A block writing two global tables must never be observed half-applied
    by a block reading both.
    """
    conn_info = setup_user(postgres.instance)

    with psycopg.connect(conn_info, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE ga (id INTEGER PRIMARY KEY, val INTEGER) DISTRIBUTED GLOBALLY;")
            cur.execute("CREATE TABLE gb (id INTEGER PRIMARY KEY, val INTEGER) DISTRIBUTED GLOBALLY;")
            cur.execute("INSERT INTO ga VALUES (1, 0);")
            cur.execute("INSERT INTO gb VALUES (1, 0);")

    failures = []

    def reader():
        thread_failures = []
        with psycopg.connect(conn_info, autocommit=True) as conn:
            with conn.cursor() as cur:
                for _ in range(200):
                    cur.execute("""
                        DO $$
                        BEGIN
                            RETURN QUERY SELECT val FROM ga WHERE id = 1;
                            RETURN QUERY SELECT val FROM gb WHERE id = 1;
                        END $$;
                    """)
                    results = cur.fetchall()
                    if results[0] != results[1]:
                        thread_failures.append((results[0], results[1]))
        failures.extend(thread_failures)

    def writer():
        with psycopg.connect(conn_info, autocommit=True) as conn:
            with conn.cursor() as cur:
                for _ in range(200):
                    cur.execute("""
                        DO $$
                        BEGIN
                            UPDATE ga SET val = val + 1 WHERE id = 1;
                            UPDATE gb SET val = val + 1 WHERE id = 1;
                        END $$;
                    """)

    threads = [threading.Thread(target=writer), threading.Thread(target=reader)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert failures == [], f"fractured reads detected: {failures}"


def test_global_block_row_limit(cluster: Cluster):
    """
    A block that changes more rows of global tables than
    `sql_motion_row_max` fails, as global DML outside a block does. The
    rows go to one raft entry.
    """
    [i1] = cluster.deploy(instance_count=1)
    i1.sql("CREATE TABLE gt (id INT PRIMARY KEY, val INT) DISTRIBUTED GLOBALLY")
    i1.sql("INSERT INTO gt VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)")
    i1.sql("ALTER SYSTEM SET sql_motion_row_max = 3", sudo=True)

    with pytest.raises(TarantoolError, match=r"Exceeded maximum number of rows \(3\) in virtual table: 5"):
        i1.sql("DO $$ BEGIN DELETE FROM gt; END $$")
    assert i1.sql("SELECT count(*) FROM gt") == [[5]]

    i1.sql("DO $$ BEGIN DELETE FROM gt WHERE id <= 3; END $$")
    assert i1.sql("SELECT id FROM gt ORDER BY id") == [[4], [5]]


def test_global_block_conflicts_with_system_table_write(cluster: Cluster):
    """
    A block that reads a system table and writes a global table conflicts
    with a concurrent write to the system table and runs again.
    """
    [i1] = cluster.deploy(instance_count=1)
    i1.sql("CREATE TABLE gt (id INT PRIMARY KEY, val INT) DISTRIBUTED GLOBALLY")
    i1.sql("INSERT INTO gt VALUES (1, 0)")

    blocked = log_crawler(i1, "ERROR INJECTION 'BLOCK_GLOBAL_TXN_BEFORE_CAS': BLOCKING")
    i1.call("pico._inject_error", "BLOCK_GLOBAL_TXN_BEFORE_CAS", True)

    errors = []

    def run_block():
        try:
            i1.sql(
                """
                DO $$ BEGIN
                    LET n = (SELECT count(*) FROM _pico_db_config);
                    UPDATE gt SET val = n WHERE id = 1;
                END $$
                """,
                sudo=True,
            )
        except Exception as e:
            errors.append(e)

    thread = threading.Thread(target=run_block)
    thread.start()
    blocked.wait_matched()

    # Writes `_pico_db_config` between the dry run and the CAS of the block.
    i1.sql("ALTER SYSTEM SET sql_motion_row_max = 4000", sudo=True)

    retried = log_crawler(i1, "global txn block failed")
    i1.call("pico._inject_error", "BLOCK_GLOBAL_TXN_BEFORE_CAS", False)
    thread.join()

    assert errors == []
    assert retried.matched
    [[count]] = i1.sql("SELECT count(*) FROM _pico_db_config", sudo=True)
    assert i1.sql("SELECT val FROM gt WHERE id = 1") == [[count]]


def test_global_block_query_metric(cluster: Cluster):
    """`pico_sql_global_dml_query` counts only blocks that commit a write."""
    [i1] = cluster.deploy(instance_count=1)
    i1.sql("CREATE TABLE gt (id INT PRIMARY KEY, val INT) DISTRIBUTED GLOBALLY")
    i1.sql("INSERT INTO gt VALUES (1, 0)")

    def global_dml_total():
        [sample] = i1.get_metrics()["pico_sql_global_dml_query"].samples
        return sample.value

    before = global_dml_total()
    i1.sql(
        """
        DO $$ BEGIN
            LET v = (SELECT val FROM gt WHERE id = 1);
            IF v > 0 THEN
                UPDATE gt SET val = 0 WHERE id = 1;
            END IF;
        END $$
        """
    )
    assert global_dml_total() == before

    i1.sql("DO $$ BEGIN UPDATE gt SET val = 1 WHERE id = 1; END $$")
    assert global_dml_total() == before + 1
