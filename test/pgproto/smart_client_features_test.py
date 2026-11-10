import pytest
import pg8000.dbapi as pg  # type: ignore
from pg8000.core import (  # type: ignore
    BIND,
    BIND_COMPLETE,
    COMMAND_COMPLETE,
    EXECUTE,
    FLUSH_MSG,
    NULL_BYTE,
    PORTAL_SUSPENDED,
    READY_FOR_QUERY,
    SYNC_MSG,
    Context,
    H_pack,
    _flush,
    _read,
    _write,
    ci_unpack,
    i_pack,
)
from pg8000.dbapi import Connection
import json
from conftest import Postgres, allow_view_ddl


def check_query_metadata(conn: Connection, query: str, sharding_indexes):
    conn.prepare_statement(query, [])

    # Server will send a notice with metadata before ParseComplete msg
    assert len(conn.notices) == 1

    sharding_key_metadata = json.loads(conn.notices.popleft()[b"M"].decode("UTF-8"))

    assert sharding_key_metadata["query"] == query
    assert sharding_key_metadata["dk_meta"] == sharding_indexes


def test_pico_query_metadata(postgres: Postgres):
    password = "Passw0rd"
    host = postgres.host
    port = postgres.port

    postgres.instance.sql(f"CREATE USER postgres WITH PASSWORD '{password}'")
    postgres.instance.sql("GRANT CREATE TABLE TO postgres", sudo=True)

    conn = pg.connect(
        user="postgres",
        password=password,
        host=host,
        port=port,
        startup_params={
            "pico_query_metadata": "true",
            "options": "pico_query_metadata=false",
        },
    )
    conn.autocommit = True

    cur = conn.cursor()
    cur.execute(
        "CREATE TABLE t (a DECIMAL, b TEXT NULL, c INT, d DOUBLE, e UUID,"
        "f DATETIME, g BOOLEAN, PRIMARY KEY (f, a, g, c));"
    )

    check_query_metadata(
        conn,
        query="insert into t (c, a, g, f) values ($1::integer, $2::decimal, $3::boolean, $4::datetime);",
        sharding_indexes=[[4, 1184], [2, 1700], [3, 16], [1, 20]],
    )

    check_query_metadata(
        conn, query="insert into t (a, g, f, b, c) values ($1::decimal, true, $2, $3::text, $4);", sharding_indexes=[]
    )

    check_query_metadata(
        conn,
        query="insert into t (a, g, f, c) values ($1, $1::boolean, $2, $1::int);",
        sharding_indexes=[],
    )

    check_query_metadata(conn, query="insert into t (a, g, f, c) values ($1, true, $2, $1::int);", sharding_indexes=[])

    check_query_metadata(
        conn,
        query="insert into t (f, a, g, c) values ($1::datetime, $2, $3, $4::int);",
        sharding_indexes=[[1, 1184], [2, 1700], [3, 16], [4, 20]],
    )

    check_query_metadata(
        conn,
        query="insert into t values ($1, $2, $3, $4, $5, $6, $7);",
        sharding_indexes=[[6, 1184], [1, 1700], [7, 16], [3, 20]],
    )

    postgres.instance.sql("DROP TABLE t;")
    postgres.instance.sql(
        "CREATE TABLE t (a DECIMAL, b TEXT, c INT, d DOUBLE, e UUID,f DATETIME, g BOOLEAN, PRIMARY KEY (e, b, d));"
    )

    check_query_metadata(
        conn,
        query="insert into t (b, e, d) values ($1::text, $1::uuid, $1::double);",
        sharding_indexes=[],
    )

    check_query_metadata(
        conn,
        query="insert into t (b, e, d) values ($2::text, $3::uuid, $1::double);",
        sharding_indexes=[[3, 2950], [2, 25], [1, 701]],
    )

    check_query_metadata(
        conn,
        query="insert into t (b, e, d) values ($2::text, '9035910e-8342-4460-8c25-25e5f10d9876'::uuid, $1::double);",
        sharding_indexes=[],
    )

    check_query_metadata(
        conn,
        query="insert into t (e, b, d) values ($1::uuid, $2::text, $3::double), ($4::uuid, $5::text, $6::double);",
        sharding_indexes=[],
    )

    check_query_metadata(
        conn,
        query="insert into t values ($1::decimal, $2::text, $3::int, $4::double, $5::uuid, $6::datetime, $7::boolean);",
        sharding_indexes=[[5, 2950], [2, 25], [4, 701]],
    )

    postgres.instance.sql("DROP TABLE t;")
    postgres.instance.sql("CREATE TABLE t (a INT PRIMARY KEY, b TEXT, c INT) DISTRIBUTED BY (c, b);")

    check_query_metadata(
        conn,
        query="insert into t(a, b) values ($1, $2);",
        sharding_indexes=[],
    )

    check_query_metadata(
        conn,
        query="insert into t(a, b, c) values ($1, $2, $3);",
        sharding_indexes=[[3, 20], [2, 25]],
    )

    check_query_metadata(
        conn,
        query="insert into t(a, b, c) values (1, '', 2), ($1, $2, $3);",
        sharding_indexes=[],
    )

    check_query_metadata(
        conn,
        query="insert into t(a, b, c) select a + 1, b, c from t where b = $1 and c = $2;",
        sharding_indexes=[],
    )

    check_query_metadata(
        conn,
        query="select * from t where b = $1 and c = $2;",
        sharding_indexes=[],
    )

    conn.close()


def test_pico_stmt_invalidation(postgres: Postgres):
    password = "Passw0rd"
    host = postgres.host
    port = postgres.port

    postgres.instance.sql(f"CREATE USER postgres WITH PASSWORD '{password}'")
    postgres.instance.sql("GRANT CREATE TABLE to postgres", sudo=True)
    postgres.instance.sql("GRANT ALTER TABLE to postgres", sudo=True)

    conn = pg.connect(
        user="postgres",
        password=password,
        host=host,
        port=port,
        startup_params={"options": "pico_stmt_invalidation=true"},
    )
    conn.autocommit = True

    cursor = conn.cursor()
    cursor.execute("CREATE TABLE t (a INT PRIMARY KEY, b TEXT)")

    query = "insert into t values ($1::integer, $2::text);"
    ps_name, cols, funcs = conn.prepare_statement(query, [])
    cursor.execute("ALTER TABLE t ADD COLUMN c INT;")

    try:
        conn.execute_named(
            statement_name_bin=ps_name,
            columns=cols,
            input_funcs=funcs,
            params=(
                "1",
                "t",
            ),
            statement="",
        )
    except pg.Error as e:
        assert e.args[0]["C"] == "42999"
        assert e.args[0]["M"] == "prepared statement pg8000_statement_0 has been invalidated"
    finally:
        conn.close()


def test_pico_stmt_invalidation_by_dropped_index(postgres: Postgres):
    password = "Passw0rd"
    postgres.instance.sql(f"CREATE USER postgres WITH PASSWORD '{password}'")
    postgres.instance.sql("GRANT CREATE TABLE to postgres", sudo=True)
    postgres.instance.sql("GRANT ALTER TABLE to postgres", sudo=True)

    conn = pg.connect(
        user="postgres",
        password=password,
        host=postgres.host,
        port=postgres.port,
        startup_params={"options": "pico_stmt_invalidation=true"},
    )
    conn.autocommit = True
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE t (a INT PRIMARY KEY, b INT)")
    cursor.execute("CREATE INDEX i ON t (b)")
    cursor.execute("INSERT INTO t VALUES (1, 10)")
    ps_name, cols, funcs = conn.prepare_statement("SELECT b FROM t INDEXED BY i", [])

    def execute():
        context = conn.execute_named(
            statement_name_bin=ps_name, columns=cols, input_funcs=funcs, params=(), statement=""
        )
        return context.rows

    assert execute() == [[10]]

    # A dropped index only makes the statement stale, like a changed one.
    # The check of the statement must not fail with a lookup error.
    cursor.execute("DROP INDEX i")
    with pytest.raises(pg.Error) as e:
        execute()
    assert e.value.args[0]["C"] == "42999"
    assert e.value.args[0]["M"] == "prepared statement pg8000_statement_0 has been invalidated"
    conn.close()


def test_pico_stmt_invalidation_by_view(postgres: Postgres):
    allow_view_ddl(postgres.instance)
    password = "Passw0rd"
    postgres.instance.sql(f"CREATE USER postgres WITH PASSWORD '{password}'")
    postgres.instance.sql("GRANT CREATE TABLE TO postgres", sudo=True)

    conn = pg.connect(
        user="postgres",
        password=password,
        host=postgres.host,
        port=postgres.port,
        startup_params={"options": "pico_stmt_invalidation=true"},
    )
    conn.autocommit = True
    cursor = conn.cursor()
    cursor.execute("CREATE VIEW v AS SELECT 1 AS a")
    ps_name, cols, funcs = conn.prepare_statement("SELECT a FROM v", [])

    def execute():
        context = conn.execute_named(
            statement_name_bin=ps_name, columns=cols, input_funcs=funcs, params=(), statement=""
        )
        return context.rows

    assert execute() == [[1]]

    # The view has a new query, but there are no tables to notice it.
    cursor.execute("DROP VIEW v")
    cursor.execute("CREATE VIEW v AS SELECT 2 AS a")
    with pytest.raises(pg.Error) as e:
        execute()
    assert e.value.args[0]["C"] == "42999"
    assert e.value.args[0]["M"] == "prepared statement pg8000_statement_0 has been invalidated"
    conn.close()


def test_stmt_invalidation_by_view_without_option(postgres: Postgres):
    allow_view_ddl(postgres.instance)
    password = "Passw0rd"
    postgres.instance.sql(f"CREATE USER postgres WITH PASSWORD '{password}'")
    postgres.instance.sql("GRANT CREATE TABLE TO postgres", sudo=True)

    conn = pg.connect(user="postgres", password=password, host=postgres.host, port=postgres.port)
    conn.autocommit = True
    cursor = conn.cursor()
    cursor.execute("CREATE VIEW v AS SELECT 1 AS a")
    ps_name, cols, funcs = conn.prepare_statement("SELECT * FROM v", [])

    def execute():
        context = conn.execute_named(
            statement_name_bin=ps_name, columns=cols, input_funcs=funcs, params=(), statement=""
        )
        return context.rows

    assert execute() == [[1]]

    # The statement holds the query of the view. A client without the
    # option must not see an error: the server prepares the statement
    # again from its text, and the statement reads the new view.
    cursor.execute("DROP VIEW v")
    cursor.execute("CREATE VIEW v AS SELECT 2 AS a")
    assert execute() == [[2]]

    # A view that changes the columns of the statement cannot be planned
    # again silently: the client keeps the column description that it got
    # for the old statement.
    cursor.execute("DROP VIEW v")
    cursor.execute("CREATE VIEW v AS SELECT 1 AS a, 2 AS b")
    with pytest.raises(pg.Error) as e:
        execute()
    assert e.value.args[0]["C"] == "42999"
    assert e.value.args[0]["M"] == "prepared statement pg8000_statement_0 has been invalidated"
    conn.close()


# A client without `pico_stmt_invalidation`: a Bind of a statement with a
# changed view prepares the statement again on the server.
def connect_without_stmt_invalidation(postgres: Postgres) -> Connection:
    allow_view_ddl(postgres.instance)
    password = "Passw0rd"
    postgres.instance.sql(f"CREATE USER postgres WITH PASSWORD '{password}'")
    postgres.instance.sql("GRANT CREATE TABLE TO postgres", sudo=True)
    conn = pg.connect(user="postgres", password=password, host=postgres.host, port=postgres.port)
    conn.autocommit = True
    return conn


def execute_prepared(conn: Connection, prepared, params=()):
    ps_name, cols, funcs = prepared
    context = conn.execute_named(
        statement_name_bin=ps_name, columns=cols, input_funcs=funcs, params=params, statement=""
    )
    return context.rows


def test_stmt_with_changed_view_columns_stays_invalidated(postgres: Postgres):
    conn = connect_without_stmt_invalidation(postgres)
    cursor = conn.cursor()
    cursor.execute("CREATE VIEW v AS SELECT 1 AS a")
    prepared = conn.prepare_statement("SELECT * FROM v", [])
    assert execute_prepared(conn, prepared) == [[1]]

    cursor.execute("DROP VIEW v")
    cursor.execute("CREATE VIEW v AS SELECT 'x' AS a")

    # The client holds the description of an integer column, so each Bind
    # must fail, not only the first one.
    for _ in range(2):
        with pytest.raises(pg.Error) as e:
            execute_prepared(conn, prepared)
        assert e.value.args[0]["C"] == "42999"

    # The statement works again when the view has the old columns.
    cursor.execute("DROP VIEW v")
    cursor.execute("CREATE VIEW v AS SELECT 2 AS a")
    assert execute_prepared(conn, prepared) == [[2]]
    conn.close()


def test_stmt_with_changed_view_parameter_type_is_invalidated(postgres: Postgres):
    conn = connect_without_stmt_invalidation(postgres)
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE t (a INT PRIMARY KEY, b INT, c TEXT)")
    cursor.execute("INSERT INTO t VALUES (1, 2, '2')")
    cursor.execute("CREATE VIEW v AS SELECT a, b FROM t")
    prepared = conn.prepare_statement("SELECT a FROM v WHERE b = $1", [])
    assert execute_prepared(conn, prepared, ("2",)) == [[1]]

    # The output column stays the same, but `$1` is now text. The client
    # encodes the parameter by the old description.
    cursor.execute("DROP VIEW v")
    cursor.execute("CREATE VIEW v AS SELECT a, c AS b FROM t")
    for _ in range(2):
        with pytest.raises(pg.Error) as e:
            execute_prepared(conn, prepared, ("2",))
        assert e.value.args[0]["C"] == "42999"
    conn.close()


def test_stmt_stays_after_dropped_view(postgres: Postgres):
    conn = connect_without_stmt_invalidation(postgres)
    cursor = conn.cursor()
    cursor.execute("CREATE VIEW v AS SELECT 1 AS a")
    prepared = conn.prepare_statement("SELECT * FROM v", [])
    assert execute_prepared(conn, prepared) == [[1]]

    cursor.execute("DROP VIEW v")
    for _ in range(2):
        with pytest.raises(pg.Error, match='table with name "v" not found'):
            execute_prepared(conn, prepared)

    # As in PostgreSQL, the failed Bind keeps the statement.
    cursor.execute("CREATE VIEW v AS SELECT 3 AS a")
    assert execute_prepared(conn, prepared) == [[3]]
    conn.close()


# pg8000 binds only the unnamed portal and runs it to the end before a Sync,
# and a Sync closes every portal. The helpers below send Bind and Execute of
# a named portal by hand, so that a portal stays open while a view changes.
def bind_portal(conn: Connection, prepared, portal: bytes):
    ps_name, _, _ = prepared
    # No parameters, the default formats of the parameters and the columns.
    data = portal + NULL_BYTE + ps_name + H_pack(0) + H_pack(0) + H_pack(0)
    conn._send_message(BIND, data)


def execute_portal(conn: Connection, portal: bytes, max_rows: int = 0):
    conn._send_message(EXECUTE, portal + NULL_BYTE + i_pack(max_rows))


def read_until(conn: Connection, prepared, last_code: bytes, sync: bool = False) -> Context:
    _, cols, funcs = prepared
    _write(conn._sock, SYNC_MSG if sync else FLUSH_MSG)
    _flush(conn._sock)
    context = Context(statement="", columns=cols, input_funcs=funcs)
    code = None
    while code != last_code:
        code, data_len = ci_unpack(_read(conn._sock, 5))
        conn.message_types[code](_read(conn._sock, data_len - 4), context)
    return context


def test_portal_survives_reprepared_stmt(postgres: Postgres):
    conn = connect_without_stmt_invalidation(postgres)
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE t (a INT PRIMARY KEY)")
    cursor.execute("INSERT INTO t VALUES (1), (2), (3)")
    cursor.execute("CREATE VIEW v AS SELECT a FROM t")
    prepared = conn.prepare_statement("SELECT a FROM v ORDER BY a", [])

    bind_portal(conn, prepared, b"p1")
    execute_portal(conn, b"p1", max_rows=1)
    assert read_until(conn, prepared, PORTAL_SUSPENDED).rows == [[1]]

    # The view gets a new query with the same columns.
    postgres.instance.sql("DROP VIEW v", sudo=True)
    postgres.instance.sql("CREATE VIEW v AS SELECT a FROM t WHERE a = 3", sudo=True)

    # The Bind prepares the statement again and reads the new view.
    bind_portal(conn, prepared, b"p2")
    execute_portal(conn, b"p2")
    assert read_until(conn, prepared, COMMAND_COMPLETE).rows == [[3]]

    # The suspended portal of the old statement returns the rest of its rows.
    execute_portal(conn, b"p1")
    context = read_until(conn, prepared, READY_FOR_QUERY, sync=True)
    assert context.error is None
    assert context.rows == [[2], [3]]
    conn.close()


def test_portal_with_changed_view_is_invalidated(postgres: Postgres):
    conn = connect_without_stmt_invalidation(postgres)
    cursor = conn.cursor()
    cursor.execute("CREATE VIEW v AS SELECT 1 AS a")
    prepared = conn.prepare_statement("SELECT * FROM v", [])

    bind_portal(conn, prepared, b"p1")
    read_until(conn, prepared, BIND_COMPLETE)

    # The view gets a new query after the Bind, over the same (no) tables.
    postgres.instance.sql("DROP VIEW v", sudo=True)
    postgres.instance.sql("CREATE VIEW v AS SELECT 2 AS a", sudo=True)

    # The portal holds the plan of the old query and must not run it.
    execute_portal(conn, b"p1")
    context = read_until(conn, prepared, READY_FOR_QUERY, sync=True)
    assert context.rows == []
    assert context.error is not None
    assert context.error.args[0]["C"] == "42999"
    assert context.error.args[0]["M"] == "prepared statement pg8000_statement_0 has been invalidated"

    # The next Bind prepares the statement again and reads the new view.
    assert execute_prepared(conn, prepared) == [[2]]
    conn.close()
