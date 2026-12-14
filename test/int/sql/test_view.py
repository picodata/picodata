import pytest
from conftest import Cluster, Instance, Retriable, TarantoolError, allow_view_ddl
from framework.util.build import has_debug_assertions

# CREATE VIEW and DROP VIEW are available only to system migrations so far:
# the tests create views with `allow_view_ddl`. See test_view_gating.py for
# the test of the restriction itself.


def create_tables(instance: Instance):
    instance.sql(
        """
        CREATE TABLE t (a INT PRIMARY KEY, b TEXT NOT NULL)
        DISTRIBUTED BY (a)
        """
    )
    instance.sql("INSERT INTO t VALUES (1, 'one'), (2, 'two'), (3, 'three')")
    instance.sql("CREATE TABLE g (a INT PRIMARY KEY, c INT) DISTRIBUTED GLOBALLY")
    instance.sql("INSERT INTO g VALUES (1, 10), (3, 30)")


def view_rows(instance: Instance):
    return instance.sql("SELECT * FROM _pico_view", sudo=True)


def test_create_and_query_view(cluster: Cluster):
    i1, i2 = cluster.deploy(instance_count=2)
    allow_view_ddl(i1, i2)
    create_tables(i1)

    ddl = i1.sql("CREATE VIEW v AS SELECT a, b FROM t WHERE a > 1")
    assert ddl["row_count"] == 1

    # The view is a record in `_pico_view`, there is no space behind it.
    # `format` holds the columns of the view with their types, as the `format`
    # of a table in `_pico_table` does. Every column of a view counts as
    # nullable: the plan tracks the nullability of no expression.
    [[id, name, format, query, operable, schema_version, owner]] = view_rows(i1)
    assert [id, name, query, operable] == [1, "v", "SELECT a, b FROM t WHERE a > 1", True]
    assert format == [
        {"name": "a", "field_type": "integer", "is_nullable": True},
        {"name": "b", "field_type": "string", "is_nullable": True},
    ]
    assert schema_version > 0
    assert [[owner]] == i1.sql("SELECT id FROM _pico_user WHERE name = 'pico_service'", sudo=True)
    assert i1.sql("SELECT name FROM _pico_table WHERE name = 'v'", sudo=True) == []

    # A view is a named query: it reads the tables through the query.
    assert i1.sql("SELECT * FROM v ORDER BY a") == [[2, "two"], [3, "three"]]
    assert i1.sql("SELECT b FROM v WHERE a = 3") == [["three"]]
    assert i1.sql("SELECT v.a, x.b FROM v JOIN v AS x ON v.a = x.a ORDER BY 1") == [
        [2, "two"],
        [3, "three"],
    ]
    assert i1.sql("SELECT v.b, g.c FROM v JOIN g ON v.a = g.a") == [["three", 30]]
    assert i1.sql("SELECT count(*) FROM v") == [[2]]
    assert i1.sql("SELECT a FROM t WHERE a IN (SELECT a FROM v) ORDER BY a") == [[2], [3]]
    assert i1.sql("WITH c AS (SELECT a FROM v) SELECT * FROM c ORDER BY a") == [[2], [3]]
    assert i1.sql("SELECT * FROM v ORDER BY a LIMIT 1 OPTION (SQL_VDBE_OPCODE_MAX = 0)") == [[2, "two"]]
    assert i1.sql("SELECT * FROM v WHERE a = ? ORDER BY a", 2) == [[2, "two"]]

    # The column names of the query are the column names of the view.
    result = i1.sql("SELECT * FROM v", strip_metadata=False)
    assert [column["name"] for column in result["metadata"]] == ["a", "b"]

    # The names of a view rename the columns of its query.
    i1.sql("CREATE VIEW named (x, y) AS SELECT a, b FROM t")
    assert i1.sql("SELECT * FROM named WHERE x = 1") == [[1, "one"]]
    assert i1.sql("SELECT y FROM named WHERE x > 1 ORDER BY y") == [["three"], ["two"]]
    i1.sql("DROP VIEW named")

    # The other instance sees the view through raft.
    cluster.raft_wait_index(i1.raft_get_index())
    assert i2.sql("SELECT * FROM v ORDER BY a") == [[2, "two"], [3, "three"]]
    assert view_rows(i2) == view_rows(i1)

    # The query of a view is inlined as a subquery named after the view.
    explain = i1.sql("EXPLAIN (LOGICAL) SELECT a FROM v")
    assert "\n".join(explain) == (
        "projection (v.a::int -> a)\n"
        "  scan v\n"
        "    projection (t.a::int -> a, t.b::text -> b)\n"
        "      selection (t.a::int > 1::int)\n"
        "        scan t"
    ), explain

    # Aggregates and window functions in the query of a view.
    i1.sql("CREATE VIEW agg AS SELECT b, count(*) AS n FROM t GROUP BY b HAVING count(*) > 0")
    assert i1.sql("SELECT b, n FROM agg WHERE n = 1 ORDER BY b") == [["one", 1], ["three", 1], ["two", 1]]
    assert i1.sql("SELECT agg.b, t.a FROM agg JOIN t ON agg.b = t.b ORDER BY t.a") == [
        ["one", 1],
        ["two", 2],
        ["three", 3],
    ]
    i1.sql("CREATE VIEW ranked AS SELECT a, row_number() OVER (ORDER BY a DESC) AS r FROM t")
    assert i1.sql("SELECT r FROM ranked WHERE a = 1") == [[3]]
    i1.sql("DROP VIEW agg")
    i1.sql("DROP VIEW ranked")

    # DML reads a view as a query does.
    i1.sql("CREATE TABLE copy (a INT PRIMARY KEY, b TEXT) DISTRIBUTED BY (a)")
    assert i1.sql("INSERT INTO copy SELECT * FROM v")["row_count"] == 2
    assert i1.sql("UPDATE copy SET b = 'x' WHERE a IN (SELECT a FROM v WHERE a = 2)")["row_count"] == 1
    assert i1.sql("SELECT * FROM copy ORDER BY a") == [[2, "x"], [3, "three"]]
    assert i1.sql("DELETE FROM copy WHERE a IN (SELECT a FROM v)")["row_count"] == 2

    # The same view twice in a query takes an alias, as a table does.
    with pytest.raises(TarantoolError, match='table name "v" specified more than once'):
        i1.sql("SELECT * FROM v JOIN v ON true")

    ddl = i1.sql("DROP VIEW v")
    assert ddl["row_count"] == 1
    assert view_rows(i1) == []
    with pytest.raises(TarantoolError, match='table with name "v" not found'):
        i1.sql("SELECT * FROM v")
    cluster.raft_wait_index(i1.raft_get_index())
    with pytest.raises(TarantoolError, match='table with name "v" not found'):
        i2.sql("SELECT * FROM v")


def test_view_column_names_and_bodies(cluster: Cluster):
    i1 = cluster.deploy(instance_count=1)[0]
    allow_view_ddl(i1)
    create_tables(i1)

    # An explicit column list renames the columns of the query.
    i1.sql('CREATE VIEW named (x, "Y") AS SELECT a, b FROM t')
    result = i1.sql('SELECT "Y", x FROM named WHERE x = 1', strip_metadata=False)
    assert result["metadata"] == [{"name": "Y", "type": "string"}, {"name": "x", "type": "int"}]
    assert result["rows"] == [["one", 1]]
    # `format` keeps the names of all the columns of the view: the explicit
    # one and the one that comes from the query.
    assert [column["name"] for column in view_rows(i1)[0][2]] == ["x", "Y"]

    # A view can name only its first columns. The names come from `format`
    # each time the view is planned.
    i1.sql("CREATE VIEW part (x) AS SELECT a, b FROM t")
    result = i1.sql("SELECT b, x FROM part WHERE x = 1", strip_metadata=False)
    assert result["metadata"] == [{"name": "b", "type": "string"}, {"name": "x", "type": "int"}]
    assert result["rows"] == [["one", 1]]
    [[part_format]] = i1.sql("SELECT format FROM _pico_view WHERE name = 'part'", sudo=True)
    assert [column["name"] for column in part_format] == ["x", "b"]

    # A view without a column list takes the names of its query. The planner
    # gives the names of `format` to the columns of each view: the names the
    # query gives itself rename nothing, so a body with LIMIT, a set
    # operation or VALUES gets no extra subquery.
    i1.sql("CREATE VIEW limited AS SELECT a, b FROM t LIMIT 2")
    result = i1.sql("SELECT * FROM limited", strip_metadata=False)
    assert [column["name"] for column in result["metadata"]] == ["a", "b"]
    assert len(result["rows"]) == 2
    explain = "\n".join(i1.sql("EXPLAIN (LOGICAL) SELECT * FROM limited"))
    assert explain.count("scan limited") == 1, explain
    i1.sql("CREATE VIEW united AS SELECT a FROM t UNION SELECT a FROM g")
    result = i1.sql("SELECT * FROM united", strip_metadata=False)
    assert [column["name"] for column in result["metadata"]] == ["a"]
    assert sorted(result["rows"]) == [[1], [2], [3]]
    i1.sql("CREATE VIEW vals AS VALUES (1, 'x'), (2, 'y')")
    result = i1.sql("SELECT * FROM vals ORDER BY 1", strip_metadata=False)
    assert [column["name"] for column in result["metadata"]] == ["COLUMN_1", "COLUMN_2"]
    assert result["rows"] == [[1, "x"], [2, "y"]]
    # A column of an expression without an alias has a generated name, which
    # `format` keeps.
    i1.sql("CREATE VIEW computed AS SELECT a + 1, b FROM t WHERE a = 1")
    result = i1.sql("SELECT * FROM computed", strip_metadata=False)
    assert [column["name"] for column in result["metadata"]] == ["col_1", "b"]
    assert result["rows"] == [[2, "one"]]
    # A quoted name with a space and a name that is not in ASCII stay as
    # they are.
    i1.sql('CREATE TABLE q ("my col" INT PRIMARY KEY, "Коля" INT) DISTRIBUTED BY ("my col")')
    i1.sql("INSERT INTO q VALUES (1, 10)")
    i1.sql('CREATE VIEW odd AS SELECT "my col", "Коля" FROM q')
    result = i1.sql('SELECT "Коля" FROM odd', strip_metadata=False)
    assert [column["name"] for column in result["metadata"]] == ["Коля"]
    assert result["rows"] == [[10]]

    # The query may be a set operation, a VALUES or a query with a CTE.
    i1.sql("CREATE VIEW u (a) AS SELECT a FROM t UNION ALL SELECT a FROM g")
    assert i1.sql("SELECT a FROM u ORDER BY a") == [[1], [1], [2], [3], [3]]
    i1.sql("CREATE VIEW consts (p, q) AS VALUES (1, 'x'), (2, 'y')")
    assert i1.sql("SELECT q FROM consts WHERE p = 2") == [["y"]]
    i1.sql("CREATE VIEW with_cte AS WITH c AS (SELECT a FROM t WHERE a < 3) SELECT a FROM c")
    assert i1.sql("SELECT * FROM with_cte ORDER BY a") == [[1], [2]]

    # Views nest, and a view may use a subquery.
    i1.sql("CREATE VIEW outer_view AS SELECT x FROM named WHERE x IN (SELECT a FROM g)")
    assert i1.sql("SELECT * FROM outer_view ORDER BY x") == [[1], [3]]
    i1.sql("CREATE VIEW deeper AS SELECT count(*) AS n FROM outer_view")
    assert i1.sql("SELECT n FROM deeper") == [[2]]

    # A view may call functions and table functions.
    i1.sql("CREATE VIEW arr AS SELECT value FROM unnest(ARRAY[1, 2, 3])")
    assert i1.sql("SELECT * FROM arr") == [[1], [2], [3]]
    i1.sql("CREATE VIEW funcs AS SELECT upper(b) AS u, trim(b) AS r FROM t WHERE b LIKE 't%'")
    assert i1.sql("SELECT lower(u), r FROM funcs ORDER BY r") == [["three", "three"], ["two", "two"]]
    # The same views in subqueries.
    assert i1.sql("SELECT a FROM t WHERE a IN (SELECT * FROM arr) AND b IN (SELECT r FROM funcs) ORDER BY a") == [
        [2],
        [3],
    ]
    i1.sql("CREATE VIEW sub AS SELECT a FROM t WHERE b IN (SELECT r FROM funcs)")
    assert i1.sql("SELECT * FROM sub ORDER BY a") == [[2], [3]]

    # The trailing DDL options are not a part of the query.
    i1.sql("CREATE VIEW opts AS SELECT a FROM t WAIT APPLIED GLOBALLY OPTION (TIMEOUT = 10)")
    assert i1.sql("SELECT query FROM _pico_view WHERE name = 'opts'", sudo=True) == [["SELECT a FROM t"]]
    assert i1.sql("DROP VIEW opts WAIT APPLIED LOCALLY OPTION (TIMEOUT = 10)")["row_count"] == 1
    i1.sql("CREATE VIEW IF NOT EXISTS opts AS SELECT a AS wait FROM t WAIT APPLIED GLOBALLY")
    assert i1.sql("SELECT query FROM _pico_view WHERE name = 'opts'", sudo=True) == [["SELECT a AS wait FROM t"]]

    # The query is stored formatted on one line, as EXPLAIN (RAW) shows it,
    # also when it is long.
    i1.sql("CREATE VIEW messy AS SELECT  a,b\n  FROM t\n  WHERE a>1")
    assert i1.sql("SELECT query FROM _pico_view WHERE name = 'messy'", sudo=True) == [
        ["SELECT a, b FROM t WHERE a > 1"]
    ]
    i1.sql(
        """
        CREATE VIEW long AS
        SELECT t.a AS first_column, t.b AS second_column, g.c AS third_column
        FROM t JOIN g ON t.a = g.a
        """
    )
    assert i1.sql("SELECT query FROM _pico_view WHERE name = 'long'", sudo=True) == [
        ["SELECT t.a AS first_column, t.b AS second_column, g.c AS third_column FROM t JOIN g ON t.a = g.a"]
    ]
    assert i1.sql("SELECT * FROM long ORDER BY first_column") == [[1, "one", 10], [3, "three", 30]]

    # The formatter reads a backslash in a string as an escape and would
    # change the string, so this query is stored as it is.
    i1.sql("CREATE VIEW backslash AS SELECT  b FROM t WHERE b <> '\\'")
    assert i1.sql("SELECT query FROM _pico_view WHERE name = 'backslash'", sudo=True) == [
        ["SELECT  b FROM t WHERE b <> '\\'"]
    ]
    assert i1.sql("SELECT * FROM backslash ORDER BY b") == [["one"], ["three"], ["two"]]

    # A CTE shadows a view with the same name.
    assert i1.sql("WITH consts AS (SELECT 7 AS p) SELECT p FROM consts") == [[7]]


def test_view_names_and_existence_checks(cluster: Cluster):
    i1 = cluster.deploy(instance_count=1)[0]
    allow_view_ddl(i1)
    create_tables(i1)
    i1.sql("CREATE VIEW v AS SELECT a FROM t")

    # Tables and views share one namespace.
    with pytest.raises(TarantoolError, match="view v already exists"):
        i1.sql("CREATE VIEW v AS SELECT b FROM t")
    assert i1.sql("CREATE VIEW IF NOT EXISTS v AS SELECT b FROM t")["row_count"] == 0
    with pytest.raises(TarantoolError, match="table t already exists"):
        i1.sql("CREATE VIEW t AS SELECT a FROM g")
    with pytest.raises(TarantoolError, match="view v already exists"):
        i1.sql("CREATE TABLE v (a INT PRIMARY KEY) DISTRIBUTED GLOBALLY")
    with pytest.raises(TarantoolError, match="view v already exists"):
        i1.sql("ALTER TABLE g RENAME TO v")

    # A view is dropped only with DROP VIEW.
    with pytest.raises(TarantoolError, match="v is a view, use DROP VIEW to drop it"):
        i1.sql("DROP TABLE v")
    with pytest.raises(TarantoolError, match="t is a table, use DROP TABLE to drop it"):
        i1.sql("DROP VIEW t")
    with pytest.raises(TarantoolError, match="view nope does not exist"):
        i1.sql("DROP VIEW nope")
    assert i1.sql("DROP VIEW IF EXISTS nope")["row_count"] == 0

    # A view cannot be modified.
    for sql in [
        "INSERT INTO v VALUES (10)",
        "UPDATE v SET a = 10",
        "DELETE FROM v",
        "TRUNCATE v",
        "ALTER TABLE v ADD COLUMN c INT",
        "ALTER TABLE v RENAME TO w",
        "ALTER TABLE v RENAME COLUMN a TO x",
    ]:
        with pytest.raises(TarantoolError, match='"v" is a view, not a table'):
            i1.sql(sql)
    with pytest.raises(TarantoolError, match="table nope does not exist"):
        i1.sql("ALTER TABLE nope ADD COLUMN c INT")

    # The query of a view is checked when the view is created.
    with pytest.raises(TarantoolError, match='table with name "nope" not found'):
        i1.sql("CREATE VIEW bad AS SELECT a FROM nope")
    # The names of a view rename the columns of its query by position each
    # time the query is planned anew, so the query lists its columns: `*`
    # would take a column added to a table later.
    for query in [
        "SELECT * FROM t",
        "SELECT t.* FROM t",
        "SELECT a FROM (SELECT * FROM t)",
        "SELECT a FROM t WHERE EXISTS (SELECT * FROM g)",
    ]:
        with pytest.raises(TarantoolError, match=r'the query of view "bad" must list its columns instead of \*'):
            i1.sql(f"CREATE VIEW bad AS {query}")
    with pytest.raises(TarantoolError, match='the query of view "bad" must not have parameters'):
        i1.sql("CREATE VIEW bad AS SELECT a FROM t WHERE a = $1")
    with pytest.raises(TarantoolError, match="expected 1 columns in view, got 2"):
        i1.sql("CREATE VIEW bad (x, y) AS SELECT a FROM t")
    with pytest.raises(TarantoolError, match='column "a" is not found in grouping expressions'):
        i1.sql("CREATE VIEW bad AS SELECT b, a, count(a) AS n FROM t GROUP BY b")
    with pytest.raises(TarantoolError, match='column "x" specified more than once'):
        i1.sql("CREATE VIEW bad (x, x) AS SELECT a, b FROM t")
    with pytest.raises(TarantoolError, match='column "x" specified more than once'):
        i1.sql("CREATE VIEW bad AS SELECT a AS x, b AS x FROM t")
    with pytest.raises(TarantoolError, match="rule parsing error"):
        i1.sql("CREATE VIEW bad AS DELETE FROM t")
    with pytest.raises(TarantoolError, match="rule parsing error"):
        i1.sql("CREATE VIEW bad AS SELECT a FROM t OPTION (SQL_VDBE_OPCODE_MAX = 0)")
    assert i1.sql("SELECT name FROM _pico_view ORDER BY name", sudo=True) == [["v"]]

    i1.sql("DROP VIEW v")
    assert i1.sql("CREATE TABLE v (a INT PRIMARY KEY) DISTRIBUTED GLOBALLY")["row_count"] == 1


def test_view_reaches_new_instance_with_snapshot(cluster: Cluster):
    i1 = cluster.deploy(instance_count=1)[0]
    allow_view_ddl(i1)
    create_tables(i1)
    i1.sql("CREATE VIEW v AS SELECT a, b FROM t WHERE a > 1")

    # Without the raft log, a new instance gets `_pico_view` from the
    # snapshot.
    i1.raft_compact_log()
    i2 = cluster.add_instance(wait_online=True)
    allow_view_ddl(i2)
    assert view_rows(i2) == view_rows(i1)
    assert i2.sql("SELECT * FROM v ORDER BY a") == [[2, "two"], [3, "three"]]

    i1.sql("DROP VIEW v")
    cluster.raft_wait_index(i1.raft_get_index())
    assert view_rows(i2) == []


def test_view_follows_schema_changes(cluster: Cluster):
    i1, i2 = cluster.deploy(instance_count=2, init_replication_factor=2)
    allow_view_ddl(i1, i2)
    create_tables(i1)

    # Run every query twice: the second run takes the plan from the cache,
    # which must notice the new definition of the view.
    def select(instance: Instance, sql: str):
        first = instance.sql(sql)
        assert instance.sql(sql) == first
        return first

    i1.sql("CREATE VIEW v AS SELECT a, b FROM t")
    i1.sql("CREATE VIEW total AS SELECT count(*) AS n FROM v")
    i1.sql("CREATE VIEW named (x, y) AS SELECT a, b FROM t")
    i1.sql("CREATE VIEW over_v AS SELECT a, b FROM v")
    assert select(i1, "SELECT * FROM v WHERE a = 1") == [[1, "one"]]
    assert select(i2, "SELECT * FROM v WHERE a = 1") == [[1, "one"]]
    assert select(i1, "SELECT n FROM total") == [[3]]

    # A new column of the table does not reach the view: its query lists
    # the columns.
    i1.sql("ALTER TABLE t ADD COLUMN c INT")
    assert select(i1, "SELECT * FROM v WHERE a = 1") == [[1, "one"]]
    assert select(i2, "SELECT * FROM v WHERE a = 1") == [[1, "one"]]
    result = i1.sql("SELECT * FROM named WHERE x = 1", strip_metadata=False)
    assert [column["name"] for column in result["metadata"]] == ["x", "y"]
    assert result["rows"] == [[1, "one"]]

    # A new query of the view reaches the queries that use the view, and
    # the views that use the view.
    i1.sql("DROP VIEW v")
    i1.sql("CREATE VIEW v AS SELECT a, b FROM t WHERE a > 1")
    assert select(i1, "SELECT * FROM v WHERE a = 1") == []
    assert select(i2, "SELECT * FROM v WHERE a = 1") == []
    assert select(i1, "SELECT n FROM total") == [[2]]
    assert select(i2, "SELECT n FROM total") == [[2]]

    # A view reads the columns of a view behind it by name: the view behind
    # it created again with its columns in another order changes nothing.
    i1.sql("DROP VIEW v")
    i1.sql("CREATE VIEW v AS SELECT b, a FROM t WHERE a > 1")
    result = i1.sql("SELECT * FROM over_v WHERE a = 2", strip_metadata=False)
    assert [column["name"] for column in result["metadata"]] == ["a", "b"]
    assert result["rows"] == [[2, "two"]]

    # A view cannot be made to reference itself through another view: the
    # view it references is planned when the view is created.
    i1.sql("CREATE VIEW v1 AS SELECT a FROM g")
    i1.sql("CREATE VIEW v2 AS SELECT a FROM v1")
    i1.sql("DROP VIEW v1")
    with pytest.raises(TarantoolError, match='table with name "v1" not found'):
        i1.sql("CREATE VIEW v1 AS SELECT a FROM v2")
    # A table behind a view is not renamed or dropped: only system
    # migrations create views. A view after such a change is in
    # test/known_defects/sql/test_view_table_changes.py.


def test_view_works_again_when_its_table_is_back(cluster: Cluster):
    i1, i2 = cluster.deploy(instance_count=2)
    allow_view_ddl(i1, i2)
    create_tables(i1)
    i1.sql("CREATE VIEW v AS SELECT a, b FROM t WHERE a > 1")
    i1.sql("CREATE VIEW total AS SELECT count(*) AS n FROM v")
    cluster.raft_wait_index(i1.raft_get_index())

    # Run every query twice: the second run takes the plan from the cache.
    def select(instance: Instance, sql: str):
        first = instance.sql(sql)
        assert instance.sql(sql) == first
        return first

    for instance in (i1, i2):
        assert select(instance, "SELECT * FROM v ORDER BY a") == [[2, "two"], [3, "three"]]
        assert select(instance, "SELECT n FROM total") == [[2]]

    # While the table of a view is gone, the error names the view that
    # fails, also for a query that reads a view of the view.
    i1.sql("DROP TABLE t")
    cluster.raft_wait_index(i1.raft_get_index())
    error = 'cannot plan the query of view "v": table with name "t" not found'
    for instance in (i1, i2):
        for _ in range(2):
            with pytest.raises(TarantoolError, match=error):
                instance.sql("SELECT * FROM v")
            with pytest.raises(TarantoolError, match=error):
                instance.sql("SELECT n FROM total")
    with pytest.raises(TarantoolError, match='"v" is a view, not a table'):
        i1.sql("INSERT INTO v VALUES (1, 'one')")

    # The table is back with the same columns: the views work again.
    i1.sql("CREATE TABLE t (a INT PRIMARY KEY, b TEXT NOT NULL) DISTRIBUTED BY (a)")
    i1.sql("INSERT INTO t VALUES (2, 'two'), (3, 'three')")
    cluster.raft_wait_index(i1.raft_get_index())
    for instance in (i1, i2):
        assert select(instance, "SELECT * FROM v ORDER BY a") == [[2, "two"], [3, "three"]]
        assert select(instance, "SELECT n FROM total") == [[2]]


def test_cached_view_follows_views_it_references(cluster: Cluster):
    i1, i2 = cluster.deploy(instance_count=2, init_replication_factor=2)
    allow_view_ddl(i1, i2)
    create_tables(i1)

    # Only a view changes here, the tables stay the same, so the plans cached
    # for the outer view can notice it only by the version of the inner view.
    i1.sql("CREATE VIEW v1 AS SELECT a FROM t WHERE a = 1")
    i1.sql("CREATE VIEW v2 AS SELECT a FROM v1")
    assert i1.sql("SELECT a FROM v2") == [[1]]
    assert i2.sql("SELECT a FROM v2") == [[1]]

    i1.sql("DROP VIEW v1")
    cluster.raft_wait_index(i1.raft_get_index())
    for instance in (i1, i2):
        with pytest.raises(TarantoolError, match='table with name "v1" not found'):
            instance.sql("SELECT a FROM v2")

    i1.sql("CREATE VIEW v1 AS SELECT a FROM t WHERE a = 2")
    cluster.raft_wait_index(i1.raft_get_index())
    assert i1.sql("SELECT a FROM v2") == [[2]]
    assert i2.sql("SELECT a FROM v2") == [[2]]

    # With v2 cached too, v1 still cannot be made to reference itself through v2.
    i1.sql("DROP VIEW v1")
    with pytest.raises(TarantoolError, match='table with name "v1" not found'):
        i1.sql("CREATE VIEW v1 AS SELECT a FROM v2")


def test_view_privileges(cluster: Cluster):
    i1 = cluster.deploy(instance_count=1)[0]
    allow_view_ddl(i1)
    create_tables(i1)
    i1.sql("CREATE USER alice WITH PASSWORD 'T0psecret' USING chap-sha1", sudo=True)
    i1.sql("CREATE USER bob WITH PASSWORD 'T0psecret' USING chap-sha1", sudo=True)
    alice = "alice"
    bob = "bob"
    password = "T0psecret"

    # Creating a view takes the privilege to read its tables and the
    # privilege to create tables.
    with pytest.raises(TarantoolError, match="Read access to space 't' is denied for user 'alice'"):
        i1.sql("CREATE VIEW v AS SELECT a FROM t", user=alice, password=password)
    i1.sql("GRANT READ ON TABLE t TO alice", sudo=True)
    with pytest.raises(TarantoolError, match="Create access to space 'v' is denied for user 'alice'"):
        i1.sql("CREATE VIEW v AS SELECT a FROM t", user=alice, password=password)
    i1.sql("GRANT CREATE TABLE TO alice", sudo=True)
    assert i1.sql("CREATE VIEW v AS SELECT a FROM t", user=alice, password=password)["row_count"] == 1
    owner = i1.sql("SELECT owner FROM _pico_view WHERE name = 'v'", sudo=True)
    assert owner == i1.sql("SELECT id FROM _pico_user WHERE name = 'alice'", sudo=True)

    # A view reads the tables with the privileges of the user who runs
    # the query, not of the owner of the view.
    assert i1.sql("SELECT count(*) FROM v", user=alice, password=password) == [[3]]
    with pytest.raises(TarantoolError, match="Read access to space 't' is denied for user 'bob'"):
        i1.sql("SELECT count(*) FROM v", user=bob, password=password)
    i1.sql("GRANT READ ON TABLE t TO bob", sudo=True)
    assert i1.sql("SELECT count(*) FROM v", user=bob, password=password) == [[3]]

    # Only the owner, or a user who can drop any table, drops the view.
    with pytest.raises(TarantoolError, match="Drop access to space 'v' is denied for user 'bob'"):
        i1.sql("DROP VIEW v", user=bob, password=password)
    # The privilege to drop a table whose id is the id of the view is not
    # enough either.
    [[table_id]] = i1.sql("SELECT id FROM _pico_table WHERE name = 't'", sudo=True)
    i1.eval(
        """
        local view = box.space._pico_view.index._pico_view_name:get('v')
        box.space._pico_view:delete{view.id}
        box.space._pico_view:insert(view:update{{'=', 'id', ...}})
        """,
        table_id,
    )
    # The writes above bypass the catalog cache: a debug build panics on the
    # next DDL if the cache differs from `_pico_view`.
    i1.restart()
    i1.wait_online()
    i1.sql("GRANT DROP ON TABLE t TO bob", sudo=True)
    with pytest.raises(TarantoolError, match="Drop access to space 'v' is denied for user 'bob'"):
        i1.sql("DROP VIEW v", user=bob, password=password)
    with pytest.raises(TarantoolError, match="owner of views v"):
        i1.sql("DROP USER alice", sudo=True)
    i1.sql("GRANT DROP TABLE TO bob", sudo=True)
    assert i1.sql("DROP VIEW v", user=bob, password=password)["row_count"] == 1
    assert i1.sql("CREATE VIEW v AS SELECT a FROM t", user=alice, password=password)["row_count"] == 1
    assert i1.sql("DROP VIEW v", user=alice, password=password)["row_count"] == 1
    i1.sql("DROP USER alice", sudo=True)


def test_view_in_pgproto(cluster: Cluster):
    i1 = cluster.deploy(instance_count=1)[0]
    allow_view_ddl(i1)
    create_tables(i1)
    i1.sql("CREATE USER postgres WITH PASSWORD 'Passw0rd'", sudo=True)
    i1.sql("GRANT CREATE TABLE TO postgres", sudo=True)
    i1.sql("GRANT READ ON TABLE t TO postgres", sudo=True)
    conn = i1.connect_via_pgproto(user="postgres", password="Passw0rd")

    cursor = conn.execute("CREATE VIEW v (x, y) AS SELECT a, b FROM t WHERE a < 3")
    assert cursor.statusmessage == "CREATE VIEW"
    cursor = conn.execute("SELECT * FROM v ORDER BY x")
    assert [column.name for column in cursor.description] == ["x", "y"]
    assert cursor.fetchall() == [(1, "one"), (2, "two")]
    cursor = conn.execute("DROP VIEW v")
    assert cursor.statusmessage == "DROP VIEW"


def upgrade_catalog(cluster: Cluster, instance: Instance):
    # The catalog upgrade runs the statements of `PicoView::SQL_CREATE`,
    # `PicoView::SQL_RENAME_PRIMARY_INDEX` and
    # `PicoView::SQL_CREATE_NAME_INDEX` as governor operations.
    ops = [
        """
        CREATE TABLE _pico_view (
            id UNSIGNED NOT NULL, name TEXT NOT NULL,
            format ANY[] NOT NULL, query TEXT NOT NULL, operable BOOLEAN NOT NULL,
            schema_version UNSIGNED NOT NULL, owner UNSIGNED NOT NULL,
            PRIMARY KEY (id)
        )
        DISTRIBUTED GLOBALLY
        """,
        'ALTER INDEX "536_pkey" RENAME TO _pico_view_pkey',
        "CREATE UNIQUE INDEX _pico_view_name ON _pico_view (name)",
    ]
    cluster.batch_cas(
        [
            dict(
                table="_pico_governor_queue",
                kind="insert",
                tuple=[id, "batch_id", op, "sql", "pending", "", "custom", "create _pico_view"],
            )
            for id, op in enumerate(ops, start=1)
        ]
    )

    def upgraded():
        statuses = instance.sql("SELECT id, status, status_description FROM _pico_governor_queue ORDER BY id")
        assert statuses == [[1, "done", ""], [2, "done", ""], [3, "done", ""]]

    Retriable().call(upgraded)
    # The indexes are named as in a new cluster.
    indexes = instance.sql("SELECT id, name FROM _pico_index WHERE table_id = 536 ORDER BY id")
    assert indexes == [[0, "_pico_view_pkey"], [1, "_pico_view_name"]]


def test_view_before_catalog_upgrade(cluster: Cluster):
    i1 = cluster.deploy(instance_count=1)[0]
    allow_view_ddl(i1)
    # A cluster bootstrapped before views has no `_pico_view` until the
    # catalog upgrade creates it. Remove the table to get such a cluster.
    i1.eval(
        """
        box.space._pico_view:drop()
        box.space._pico_index:delete{536, 0}
        box.space._pico_index:delete{536, 1}
        box.space._pico_table:delete{536}
        """
    )
    # The writes above bypass the catalog cache, which still knows the
    # table. Restart the instance so the cache loads the edited catalog.
    # A debug build panics on the next DDL otherwise, seeing that the
    # cache differs from `_pico_table`.
    i1.restart()
    i1.wait_online()

    # The statements that look for a view find none.
    i1.sql("CREATE TABLE t (a INT PRIMARY KEY) DISTRIBUTED GLOBALLY")
    with pytest.raises(TarantoolError, match='table with name "v" not found'):
        i1.sql("SELECT * FROM v")
    with pytest.raises(TarantoolError, match="views are not available until the system catalog is upgraded"):
        i1.sql("CREATE VIEW v AS SELECT a FROM t")
    i1.sql("CREATE USER alice WITH PASSWORD 'T0psecret' USING chap-sha1", sudo=True)
    i1.sql("DROP USER alice", sudo=True)

    upgrade_catalog(cluster, i1)
    i1.sql("CREATE VIEW v AS SELECT a FROM t")
    assert i1.sql("SELECT * FROM v") == []


def test_view_before_catalog_upgrade_on_joined_instance(cluster: Cluster):
    i1 = cluster.deploy(instance_count=1)[0]
    allow_view_ddl(i1)
    # An instance which joins a cluster before the catalog upgrade creates
    # `_pico_view` locally on bootstrap, while the cluster has no such table:
    # the instances upgraded in place would panic applying CREATE VIEW.
    i1.eval(
        """
        box.space._pico_index:delete{536, 0}
        box.space._pico_index:delete{536, 1}
        box.space._pico_table:delete{536}
        """
    )
    i1.restart()
    i1.wait_online()

    i1.sql("CREATE TABLE t (a INT PRIMARY KEY) DISTRIBUTED GLOBALLY")
    with pytest.raises(TarantoolError, match='table with name "v" not found'):
        i1.sql("SELECT * FROM v")
    with pytest.raises(TarantoolError, match="views are not available until the system catalog is upgraded"):
        i1.sql("CREATE VIEW v AS SELECT a FROM t")

    # The catalog upgrade uses the table and the indexes that the instance
    # has, with their ids.
    upgrade_catalog(cluster, i1)
    indexes = i1.eval('return box.execute([[SELECT "id", "name" FROM "_index" WHERE "id" = 536]]).rows')
    assert indexes == [[536, "_pico_view_pkey"], [536, "_pico_view_name"]]
    i1.sql("CREATE VIEW v AS SELECT a FROM t")
    assert i1.sql("SELECT * FROM v") == []
    if has_debug_assertions(i1.executable.command):
        i1.eval("pico._catalog_cache_check()")
