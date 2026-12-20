"""Test BETWEEN and predicate propagation for SQL-equal values that can
hash to different buckets, including DECIMAL, DOUBLE and DATETIME."""

import decimal

import pytest

from conftest import Cluster, Instance
from framework.sql_oracle import multiset, rows_or_error, sqlite_copy, to_sqlite

D = decimal.Decimal

# decimal key `a`, plain decimal `b`
DP_DDL = "CREATE TABLE dp (k INT PRIMARY KEY, a DECIMAL, b DECIMAL) DISTRIBUTED BY (a)"
DP_ROWS = [
    (1, "1", "1"),
    (2, "1.0", "1.00"),
    (3, "1.00", "1.0"),
    (4, "1.5", "1"),
    (5, "2", "1.0"),
    (6, None, "1"),
    (7, "1", None),
    (8, "3", "3"),
]


# `d` is sharded by DECIMAL `a`, `g` is global, `grp` is INT on both sides:
# the INT join keeps the known decimal colocation bug out of these checks.
BETWEEN_DDL = [
    "CREATE TABLE d (id INT PRIMARY KEY, a DECIMAL, grp INT) DISTRIBUTED BY (a)",
    "CREATE TABLE g (grp INT PRIMARY KEY, lo DECIMAL, hi DECIMAL) DISTRIBUTED GLOBALLY",
]
BETWEEN_DATA = [
    "INSERT INTO g VALUES (7, 1.00, 1.0), (8, 0, 9)",
    # 1 and 2: two forms of 1; 3 below, 4 above, 5 NULL, 6 the key under
    # another grp, 7 a grp without a row in `g`
    "INSERT INTO d VALUES (1, 1.0, 7), (2, 1.00, 7), (3, 0.5, 7), (4, 1.5, 7), (5, NULL, 7), (6, 1, 8), (7, 1, 9)",
]
JOIN_7 = "SELECT d.id FROM d JOIN g ON d.grp = g.grp WHERE g.grp = 7 AND "


def between_cluster(cluster: Cluster):
    i1, _ = cluster.deploy(instance_count=2, init_replication_factor=1)
    for sql in BETWEEN_DDL + BETWEEN_DATA:
        i1.sql(sql)
    # Equal in SQL, but different hashes do not by themselves put the rows on
    # different replicasets: check where they are stored.
    assert i1.sql("SELECT x.a = y.a FROM d x JOIN d y ON true WHERE x.id = 1 AND y.id = 2") == [[True]]
    lua = "local r = {} for _, t in box.space.d:pairs() do table.insert(r, t.id) end return r"
    local = [set(i.eval(lua)) for i in cluster.instances]
    assert {1, 2} - local[0] and {1, 2} - local[1], f"1.0 and 1.00 share a replicaset: {local}"
    return i1


def plan(instance, sql):
    """EXPLAIN without its section rules and blank lines."""
    lines = map(str, instance.sql("EXPLAIN " + sql))
    return [line.rstrip() for line in lines if line.strip() and not line.startswith(("─", " #", "''"))]


def ids(router, sql, *params):
    return sorted(row[0] for row in router.sql(sql, *params))


def test_split_between_keeps_every_decimal_form(cluster: Cluster):
    """BETWEEN split into `>=` and `<=` with one bound from `g`, and a pin of
    `d.grp` derived through the join: no step may route the scan of `d` by
    one DECIMAL form of 1, as `1.0` and `1.00` sit on different replicasets."""
    i1 = between_cluster(cluster)
    sql = JOIN_7 + "d.a BETWEEN g.lo AND CAST(1.00 AS DECIMAL)"

    # The plan has the derived pin and both halves, and reads every bucket.
    # The derived pin of `d.grp` and both halves, on every bucket.
    assert plan(i1, sql) == [
        "projection (d.id::int -> id)",
        "  join on ((ROW(d.grp::int, g.grp::int) = ROW(7::int, 7::int)"
        " and d.a::decimal >= g.lo::decimal and d.a::decimal <= 1.00::decimal))",
        "    scan d",
        "    scan g",
        "buckets <= [1-3000]",
    ]

    cases = [
        (sql, ()),
        (JOIN_7 + "d.a BETWEEN CAST(1.0 AS DECIMAL) AND g.hi", ()),
        (JOIN_7 + "d.a BETWEEN g.lo AND $1", (D("1.0"),)),
        (JOIN_7 + "d.a BETWEEN g.lo AND $1", (D("1.00"),)),
        (JOIN_7 + "d.a BETWEEN $1 AND g.hi", (D("1.0"),)),
        (JOIN_7 + "d.a BETWEEN $1 AND g.hi", (D("1.00"),)),
    ]
    for router in cluster.instances:
        for case, params in cases:
            assert ids(router, case, *params) == [1, 2], f"router={router.pg_port}: {case} {params}"


def test_split_between_keeps_outer_join_rows(cluster: Cluster):
    """The range in ON of a LEFT JOIN keeps every left row; on the right side
    in WHERE it drops the rows the join padded with NULL."""
    between_cluster(cluster)
    on = (
        "SELECT d.id, g.grp FROM d LEFT JOIN g ON d.grp = g.grp AND g.grp = 7 "
        "AND d.a BETWEEN g.lo AND CAST(1.00 AS DECIMAL)"
    )
    where = "SELECT d.id, g.grp FROM d LEFT JOIN g ON d.grp = g.grp WHERE g.lo BETWEEN CAST(1.0 AS DECIMAL) AND d.a"
    padded: list[list[int | None]] = [[i, None] for i in range(3, 8)]
    for router in cluster.instances:
        assert sorted(router.sql(on), key=repr) == sorted([[1, 7], [2, 7], *padded], key=repr)
        assert sorted(router.sql(where), key=repr) == sorted([[1, 7], [2, 7], [4, 7]], key=repr)


def stored_apart(cluster: Cluster, table: str, a: int, b: int):
    """Rows `a` and `b` of `table` are stored on different replicasets."""
    lua = f"local r = {{}} for _, t in box.space.{table}:pairs() do table.insert(r, t.id) end return r"
    local = [set(i.eval(lua)) for i in cluster.instances]
    assert all({a, b} - ids for ids in local), f"{table}: {a} and {b} share a replicaset: {local}"


# `u`: DECIMAL key `a`, plain DECIMAL `b`; `st`: TEXT key read through a CAST
# to INT, '01' and '1' both 1.
EDGE_DDL = [
    "CREATE TABLE u (id INT PRIMARY KEY, a DECIMAL, b DECIMAL) DISTRIBUTED BY (a)",
    "CREATE TABLE st (id INT PRIMARY KEY, s TEXT) DISTRIBUTED BY (s)",
]
EDGE_DATA = [
    "INSERT INTO u VALUES (1, 1.0, 1.00), (2, 1.00, 1.0), (3, 2, 2)",
    "INSERT INTO st VALUES (1, '01'), (2, '1'), (3, '2')",
    # a bound of NULL for grp 9
    "INSERT INTO g VALUES (9, NULL, 2)",
]
EDGE_TABLES = {"d": ["id", "a", "grp"], "g": ["grp", "lo", "hi"], "u": ["id", "a", "b"], "st": ["id", "s"]}
J = "SELECT d.id FROM d JOIN g ON d.grp = g.grp WHERE "
Q = "(SELECT id, CAST(s AS INT) AS k FROM st) q"
EDGE_CASES = [
    # NULL in the value and in either bound, NOT BETWEEN, BETWEEN under OR
    J + "d.a BETWEEN g.lo AND g.hi",
    J + "d.a NOT BETWEEN g.lo AND g.hi",
    J + "d.a BETWEEN NULL AND g.hi",
    J + "d.a NOT BETWEEN g.lo AND NULL",
    J + "g.grp = 7 AND d.a NOT BETWEEN g.lo AND CAST(1.00 AS DECIMAL)",
    J + "g.grp = 7 AND (d.a BETWEEN g.lo AND CAST(1.00 AS DECIMAL) OR d.id = 4)",
    J + "d.a BETWEEN g.lo AND g.hi OR d.a IS NULL",
    # a range over two sharded keys joined on INT keeps its Motion
    "SELECT x.id, y.id FROM d x JOIN d y ON x.grp = y.grp WHERE x.a BETWEEN y.a AND y.a",
    # the earlier conjunct drops the rows with a zero divisor
    J + "d.grp <> 7 AND 2 / (d.grp - 7) BETWEEN 0 AND g.hi",
    # contradictions over a plain DECIMAL column
    "SELECT id FROM u WHERE b = 1.0 AND b = 1.00",
    "SELECT id FROM u WHERE b = 1.0 AND b = 2.00",
    # a pin of the key derived from an unsafe equality
    "SELECT id FROM u WHERE a = b AND b = CAST(1.00 AS DECIMAL)",
    "SELECT id FROM u WHERE a = b AND b BETWEEN CAST(1.00 AS DECIMAL) AND CAST(1.0 AS DECIMAL)",
    "SELECT x.id FROM u x JOIN g ON x.b = g.lo WHERE x.a = x.b AND g.grp = 7",
    # a CAST that changes the type of the key; `q.k = 1` is in
    # test_pin_through_a_cast_of_the_key
    f"SELECT q.id FROM {Q} WHERE q.k BETWEEN 1 AND 1",
    f"SELECT q.id FROM {Q} JOIN g ON q.k + 6 = g.grp WHERE g.grp = 7",
]


def test_between_and_pins_against_sqlite(cluster: Cluster):
    i1 = between_cluster(cluster)
    for sql in EDGE_DDL + EDGE_DATA:
        i1.sql(sql)
    stored_apart(cluster, "u", 1, 2)
    stored_apart(cluster, "st", 1, 2)
    db = sqlite_copy(i1, EDGE_TABLES)
    bad = []
    for router in cluster.instances:
        for sql in EDGE_CASES:
            got = rows_or_error(router, sql)
            exp = multiset(db.execute(to_sqlite(sql, "admin")).fetchall())
            if got != exp:
                bad.append(f"router={router.pg_port}: {sql}:\n  got    {got}\n  oracle {exp}")
    assert not bad, "\n".join(bad)


# Each pair compares equal in SQL but hashes to different buckets.
UNSAFE_FORMS = [
    ("DECIMAL", "1.0", "1.00"),
    # an INT and a DECIMAL literal stored into DOUBLE hash apart
    ("DOUBLE", "1", "1.0"),
    ("DATETIME", "CAST('2024-01-01T12:00:00Z' AS DATETIME)", "CAST('2024-01-01T13:00:00+01:00' AS DATETIME)"),
]


def test_between_keeps_every_form_of_unsafe_types(instance: Instance):
    """No step may route the scan by one form of d.a: BETWEEN over a single
    point of an unsafe type reads every bucket."""
    for sql_type, first, second in UNSAFE_FORMS:
        data = f"data_{sql_type.lower()}"
        bounds = f"bounds_{sql_type.lower()}"
        instance.sql(f"CREATE TABLE {data} (id INT PRIMARY KEY, a {sql_type}, grp INT) DISTRIBUTED BY (a)")
        instance.sql(f"CREATE TABLE {bounds} (grp INT PRIMARY KEY, lo {sql_type}, hi {sql_type}) DISTRIBUTED GLOBALLY")
        instance.sql(f"INSERT INTO {bounds} VALUES (7, {second}, {first})")
        instance.sql(f"INSERT INTO {data} VALUES (1, {first}, 7), (2, {second}, 7)")
        equal = instance.sql(f"SELECT x.a = y.a FROM {data} AS x JOIN {data} AS y ON true WHERE x.id = 1 AND y.id = 2")
        assert equal == [[True]], sql_type

        join = f"SELECT d.id FROM {data} AS d JOIN {bounds} AS g ON d.grp = g.grp WHERE g.grp = 7"
        for query in (
            f"{join} AND d.a BETWEEN g.lo AND CAST({second} AS {sql_type})",
            f"{join} AND d.a BETWEEN CAST({first} AS {sql_type}) AND g.hi",
        ):
            # Routing by one form of d.a would miss the other row if the buckets
            # were on different replicasets. Here both buckets are local, and
            # routing adds no bucket_id filter to the SQL that runs on storage.
            # Check for WHOLE STORAGE because [1, 2] alone cannot detect that mistake.
            raw_plan = "\n".join(instance.sql(f"EXPLAIN (RAW) {query}"))
            assert "Query (WHOLE STORAGE)" in raw_plan, f"{query}\n{raw_plan}"
            assert "FILTERED" not in raw_plan, f"{query}\n{raw_plan}"
            assert ids(instance, query) == [1, 2], query


def known_loss(answers: list, signature: list, want: list, reason: str):
    """Expected failure only for the exact known answer on every router: a fix
    passes, and any other way to lose rows fails."""
    if answers == [want] * len(answers):
        return
    if answers == [signature] * len(answers):
        pytest.xfail(reason)
    assert answers == [want] * len(answers)


def test_pin_through_a_cast_of_the_key(cluster: Cluster):
    i1, _ = cluster.deploy(instance_count=2, init_replication_factor=1)
    i1.sql(EDGE_DDL[1])
    i1.sql(EDGE_DATA[1])
    stored_apart(cluster, "st", 1, 2)
    answers = [ids(router, f"SELECT q.id FROM {Q} WHERE q.k = 1") for router in cluster.instances]
    known_loss(
        answers,
        [1],
        [1, 2],
        "distribution passes the key through CAST(s AS INT), so q.k = 1 routes by the hash of INT 1",
    )


def test_shared_cte_aggregates_and_update_keep_every_form(cluster: Cluster):
    """Pins and BETWEEN halves stay out of a CTE body two consumers share, a
    scalar aggregate over a folded contradiction still returns its row once,
    and an UPDATE over both DECIMAL forms of 1 writes each row exactly once."""
    i1 = between_cluster(cluster)
    for sql in EDGE_DDL[:1] + EDGE_DATA[:1]:
        i1.sql(sql)
    i1.sql("CREATE TABLE h (id INT PRIMARY KEY, a DECIMAL, lo DECIMAL, grp INT, grp2 INT, hits INT) DISTRIBUTED BY (a)")
    # 7 has the key in range but grp <> grp2
    i1.sql(
        "INSERT INTO h VALUES (1, 1.0, 1.00, 7, 7, 0), (2, 1.00, 1.00, 7, 7, 0), (3, 0.5, 1.00, 7, 7, 0), "
        "(4, 1.5, 1.00, 7, 7, 0), (5, NULL, 1.00, 7, 7, 0), (6, 1, 1.00, 8, 8, 0), (7, 1, 1.00, 7, 9, 0)"
    )
    stored_apart(cluster, "h", 1, 2)

    cte = "WITH q AS (SELECT id, a, grp FROM d) "
    b7 = (
        "SELECT 'b7' AS l, q.id FROM q JOIN g ON q.grp = g.grp "
        "WHERE g.grp = 7 AND q.a BETWEEN g.lo AND CAST(1.00 AS DECIMAL)"
    )
    b8 = "SELECT 'b8' AS l, q.id FROM q WHERE q.grp = 8"
    union = cte + b7 + " UNION ALL " + b8
    # Both consumers read one body, the pin and the halves stay in the branch.
    assert plan(i1, union) == [
        "union all",
        "  projection ('b7'::text -> l, q.id::int -> id)",
        "    join on ((ROW(q.grp::int, g.grp::int) = ROW(7::int, 7::int)"
        " and q.a::decimal >= g.lo::decimal and q.a::decimal <= 1.00::decimal))",
        "      scan cte q($0)",
        "      scan g",
        "  projection ('b8'::text -> l, q.id::int -> id)",
        "    selection (q.grp::int = 8::int)",
        "      scan cte q($0)",
        "subquery $0:",
        "  motion [policy: full, program: ReshardIfNeeded]",
        "    projection (d.id::int -> id, d.a::decimal -> a, d.grp::int -> grp)",
        "      scan d",
        "buckets <= [1-3000]",
    ]
    aggregates = (
        "SELECT 'empty' AS l, count(*) FROM u WHERE b = 1.0 AND b = 2.00 "
        "UNION ALL SELECT 'both', count(*) FROM d JOIN g ON d.grp = g.grp "
        "WHERE g.grp = 7 AND d.a BETWEEN g.lo AND CAST(1.00 AS DECIMAL)"
    )
    for router in cluster.instances:
        branches = sorted(map(tuple, router.sql(cte + b7))) + sorted(map(tuple, router.sql(cte + b8)))
        assert branches == [("b7", 1), ("b7", 2), ("b8", 6)], router.pg_port
        assert sorted(map(tuple, router.sql(union))) == branches, router.pg_port
        assert sorted(map(tuple, router.sql(aggregates))) == [("both", 2), ("empty", 0)], router.pg_port

    update = "UPDATE h SET hits = hits + 1 WHERE grp = grp2 AND grp2 = 7 AND a BETWEEN lo AND CAST(1.00 AS DECIMAL)"
    assert plan(i1, update) == [
        "update h (hits = col_0)",
        "  motion [policy: local, program: ReshardIfNeeded]",
        "    projection (h.hits::int + 1::int -> col_0, h.id::int -> col_1)",
        "      selection ((h.grp2::int = 7::int and h.grp::int = 7::int"
        " and h.a::decimal >= h.lo::decimal and h.a::decimal <= 1.00::decimal))",
        "        scan h",
        "buckets <= [1-3000]",
    ]
    i1.sql(update)
    assert sorted(map(tuple, i1.sql("SELECT id, hits FROM h"))) == [(1, 1), (2, 1)] + [(i, 0) for i in range(3, 8)]


def test_join_pinned_by_two_forms_of_one(cluster: Cluster):
    i1, _ = cluster.deploy(instance_count=2, init_replication_factor=1)
    i1.sql(DP_DDL)
    i1.insert_rows("dp", ["k", "a", "b"], DP_ROWS)
    sql = "SELECT x.k, y.k FROM dp x JOIN dp y ON x.a = y.b WHERE x.a = 1.0 AND y.b = 1.00"
    want = sorted([x, y] for x in [1, 2, 3, 7] for y in range(1, 7))
    answers = [sorted(router.sql(sql)) for router in cluster.instances]
    known_loss(
        answers,
        [[2, 3], [2, 5]],
        want,
        "x.a = 1.0 routes the join stage by the hash of one DECIMAL form, and "
        "the Motion of y reshards by the hash of each form of b",
    )


def test_between_tells_close_decimals_apart(cluster: Cluster):
    """Values a float would merge: a range on the middle one keeps both its
    forms and nothing next to it. The sqlite oracle cannot check this."""
    i1, _ = cluster.deploy(instance_count=2, init_replication_factor=1)
    i1.sql("CREATE TABLE dn (id INT PRIMARY KEY, a DECIMAL, grp INT) DISTRIBUTED BY (a)")
    i1.sql("CREATE TABLE gn (grp INT PRIMARY KEY, lo DECIMAL, hi DECIMAL) DISTRIBUTED GLOBALLY")
    mid = "1.0000000000000001"
    i1.sql(f"INSERT INTO gn VALUES (7, {mid}, {mid})")
    i1.sql(
        "INSERT INTO dn VALUES (1, 1.0000000000000000, 7), (2, 1.0000000000000001, 7), "
        "(3, 1.0000000000000002, 7), (4, 1.000000000000000100, 7)"
    )
    stored_apart(cluster, "dn", 2, 4)
    join = "SELECT dn.id FROM dn JOIN gn ON dn.grp = gn.grp WHERE gn.grp = 7 AND "
    for router in cluster.instances:
        for bound in [D(mid), D("1.000000000000000100")]:
            for case in [join + "dn.a BETWEEN gn.lo AND $1", join + "dn.a BETWEEN $1 AND gn.hi"]:
                assert ids(router, case, bound) == [2, 4], f"router={router.pg_port}: {case} {bound}"
