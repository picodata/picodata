"""A view after a change of the table behind it.

Only system migrations create views, and they do not rename a column or drop
a table or a column that a view reads. The query of a view lists its columns
(CREATE VIEW rejects `*`) and is stored as text, planned anew on each use: it
reads the columns of a table by name. The tests here hold the behavior that
picodata gives today, which is incorrect. In PostgreSQL a view is bound to the
columns themselves: it follows a renamed column and keeps its own column
names, and a table or a column that a view reads cannot be dropped. When
picodata gets the support, a test fails here. Then the test moves to
test/int/sql with the correct result. In each case the instance must answer
the next query.
"""

import psycopg
import pytest
from conftest import Cluster, Instance, TarantoolError, allow_view_ddl
from framework.util.build import has_debug_assertions

DROP_COLUMN = "ALTER TABLE t DROP COLUMN b"
# The error of a view whose table is gone: it names the view that fails.
TABLE_IS_GONE = 'cannot plan the query of view "v": table with name "t" not found'


def create_tables_and_views(i1: Instance):
    i1.sql("CREATE TABLE t (a INT PRIMARY KEY, b INT) DISTRIBUTED BY (a)")
    i1.sql("INSERT INTO t VALUES (1, 10)")
    i1.sql("CREATE VIEW v AS SELECT a, b FROM t")
    i1.sql("CREATE VIEW w (x, y) AS SELECT a, b FROM t")
    i1.sql("CREATE VIEW total AS SELECT count(*) AS n FROM v")
    assert names(i1, "SELECT * FROM v") == ["a", "b"]
    assert names(i1, "SELECT * FROM w") == ["x", "y"]
    assert i1.sql("SELECT n FROM total") == [[1]]


def names(i1: Instance, sql: str):
    """The names of the columns of the result of `sql`.

    The query runs twice: the second run takes the plan from the cache.
    """
    result = i1.sql(sql, strip_metadata=False)
    assert i1.sql(sql, strip_metadata=False) == result
    return [column["name"] for column in result["metadata"]]


def fails(instance: Instance, sql: str, error: str):
    """`sql` gives the SQL error `error` on both runs. A failed plan is not
    cached: the second run plans the query again."""
    for _ in range(2):
        with pytest.raises(TarantoolError, match=error):
            instance.sql(sql)


def cache_agrees_with_the_catalog(instance: Instance):
    """The catalog cache of the instance agrees with `_pico_view` and the
    other system tables. The check is in a debug build only."""
    if has_debug_assertions(instance.executable.command):
        instance.eval("pico._catalog_cache_check()")


def test_view_fails_after_its_column_is_renamed(cluster: Cluster):
    i1, i2 = cluster.deploy(instance_count=2)
    allow_view_ddl(i1, i2)
    create_tables_and_views(i1)
    cluster.raft_wait_index(i1.raft_get_index())

    i1.sql("ALTER TABLE t RENAME COLUMN b TO bb")
    cluster.raft_wait_index(i1.raft_get_index())

    # Correct (as in PostgreSQL): `v` keeps its column `b` and reads `bb`,
    # `w` reads `bb` as `y`. Today: the stored queries read `b` by name.
    for instance in (i1, i2):
        for view in ("v", "w"):
            fails(instance, f"SELECT * FROM {view}", f'cannot plan the query of view "{view}"')
        # A view that reads the view.
        fails(instance, "SELECT n FROM total", 'cannot plan the query of view "v"')
        assert instance.sql("SELECT bb FROM t") == [[10]]
        cache_agrees_with_the_catalog(instance)


def test_view_reads_a_new_column_with_the_old_name(cluster: Cluster):
    i1 = cluster.deploy(instance_count=1)[0]
    allow_view_ddl(i1)
    create_tables_and_views(i1)

    i1.sql("ALTER TABLE t RENAME COLUMN b TO c")
    i1.sql("ALTER TABLE t ADD COLUMN b INT")

    # Correct (as in PostgreSQL): the views read `c`, the column they were
    # created with. Today: the stored queries read the new column `b`.
    assert names(i1, "SELECT * FROM v") == ["a", "b"]
    assert i1.sql("SELECT * FROM v") == [[1, None]]
    assert i1.sql("SELECT * FROM w") == [[1, None]]
    cache_agrees_with_the_catalog(i1)


def test_prepared_statement_fails_after_its_column_is_renamed(cluster: Cluster):
    i1 = cluster.deploy(instance_count=1)[0]
    allow_view_ddl(i1)
    create_tables_and_views(i1)
    i1.sql("CREATE USER reader WITH PASSWORD 'Passw0rd'", sudo=True)
    i1.sql("GRANT READ ON TABLE t TO reader", sudo=True)
    conn = i1.connect_via_pgproto(user="reader", password="Passw0rd")
    # The statement is prepared and run before the rename, and the client
    # runs the same prepared statement after it.
    cursor = conn.execute("SELECT * FROM v", prepare=True)
    assert [column.name for column in cursor.description] == ["a", "b"]
    assert cursor.fetchall() == [(1, 10)]

    i1.sql("ALTER TABLE t RENAME COLUMN b TO bb")

    # Correct (as in PostgreSQL): the statement gives `b` and 10. Today: it
    # fails. The error comes from the storage: a prepared statement is not
    # planned again after RENAME COLUMN, with or without a view.
    with pytest.raises(psycopg.errors.InternalError_, match="Field 'b' was not found in space 't'"):
        conn.execute("SELECT * FROM v", prepare=True)
    conn.rollback()
    assert conn.execute("SELECT 1").fetchall() == [(1,)]
    cache_agrees_with_the_catalog(i1)


def test_view_fails_when_the_table_comes_back_with_fewer_columns(cluster: Cluster):
    i1, i2 = cluster.deploy(instance_count=2)
    allow_view_ddl(i1, i2)
    create_tables_and_views(i1)
    cluster.raft_wait_index(i1.raft_get_index())

    # Correct: a table with a view is not dropped. Today: the table is
    # dropped.
    i1.sql("DROP TABLE t")
    cluster.raft_wait_index(i1.raft_get_index())
    # While the table is gone, the error names the view that fails.
    for instance in (i1, i2):
        with pytest.raises(TarantoolError, match=TABLE_IS_GONE):
            instance.sql("SELECT * FROM v")
        with pytest.raises(TarantoolError, match=TABLE_IS_GONE):
            instance.sql("SELECT n FROM total")
    with pytest.raises(TarantoolError, match='"v" is a view, not a table'):
        i1.sql("INSERT INTO v VALUES (1, 'one')")
    i1.sql("CREATE TABLE t (a INT PRIMARY KEY) DISTRIBUTED BY (a)")
    i1.sql("INSERT INTO t VALUES (5), (6)")
    cluster.raft_wait_index(i1.raft_get_index())

    # Today: the stored queries read `b`, which the new table does not have.
    for instance in (i1, i2):
        for view in ("v", "w"):
            fails(instance, f"SELECT * FROM {view}", f'cannot plan the query of view "{view}"')
        fails(instance, "SELECT n FROM total", 'cannot plan the query of view "v"')
        assert instance.sql("SELECT 1") == [[1]]
        cache_agrees_with_the_catalog(instance)


def test_table_with_a_view_is_dropped_and_created_with_other_columns(cluster: Cluster):
    i1, i2 = cluster.deploy(instance_count=2)
    allow_view_ddl(i1, i2)
    create_tables_and_views(i1)
    cluster.raft_wait_index(i1.raft_get_index())

    # Correct: a table with a view is not dropped. Today: the table is
    # dropped, and the views read the columns of the new table by name, in
    # the order of their queries. A new column does not reach them.
    i1.sql("DROP TABLE t")
    i1.sql("CREATE TABLE t (b INT, a INT PRIMARY KEY, c INT) DISTRIBUTED BY (a)")
    i1.sql("INSERT INTO t VALUES (50, 5, 500)")
    cluster.raft_wait_index(i1.raft_get_index())
    for instance in (i1, i2):
        assert names(instance, "SELECT * FROM v") == ["a", "b"]
        assert instance.sql("SELECT * FROM v") == [[5, 50]]
        assert names(instance, "SELECT * FROM w") == ["x", "y"]
        assert instance.sql("SELECT * FROM w") == [[5, 50]]
        assert instance.sql("SELECT n FROM total") == [[1]]
        cache_agrees_with_the_catalog(instance)


def test_drop_column_is_not_supported_behind_a_view(cluster: Cluster):
    i1 = cluster.deploy(instance_count=1)[0]
    allow_view_ddl(i1)
    create_tables_and_views(i1)

    # Correct: a column that a view reads is not dropped. Today: DROP COLUMN
    # is not supported for any table, with or without a view.
    with pytest.raises(TarantoolError, match="ALTER TABLE _ DROP COLUMN.*is not yet supported"):
        i1.sql(DROP_COLUMN)
    assert names(i1, "SELECT * FROM v") == ["a", "b"]
    assert i1.sql("SELECT * FROM v") == [[1, 10]]
    assert i1.sql("SELECT * FROM w") == [[1, 10]]
    assert i1.sql("SELECT n FROM total") == [[1]]
    cache_agrees_with_the_catalog(i1)
