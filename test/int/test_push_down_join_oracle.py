"""Push-down moves conjuncts of a `WHERE` into the `ON` of the join below it
or into a `FROM` subquery, retargeting their column references. Check the
results against a sqlite oracle: the two tables share column names (`v`, `w`)
and hold different data, so a reference moved to the wrong side of the join or
to the wrong position changes the rows.

The rows must match with and without `enrich_restrictions`; only a build with
it (`--features sql-planner/enrich_restrictions`) moves the conjuncts. Without
it the test checks the rows, then skips: the move was not exercised. With it,
a push-down that moves nothing fails the test."""

import sqlite3

import pytest

from conftest import Cluster
from test_facts_bucket_proof import multiset, sql_literal, to_sqlite

TABLES = {
    "pa": ["k", "j", "v", "w"],
    "pb": ["k", "j", "v", "w"],
}
DDL = [
    "CREATE TABLE pa (k INT PRIMARY KEY, j INT, v INT, w INT) DISTRIBUTED BY (k)",
    "CREATE TABLE pb (k INT PRIMARY KEY, j INT, v INT, w INT) DISTRIBUTED BY (k)",
    "CREATE TABLE pc (id INT PRIMARY KEY, a INT, b INT) DISTRIBUTED BY (id)",
]
DATA: dict[str, list[tuple[int | None, ...]]] = {
    # `j = 4` has no match in pb: a LEFT JOIN that loses it shows.
    "pa": [(1, 1, 1, 5), (2, 1, 2, 4), (3, 2, 3, 3), (4, 2, 4, 2), (5, 3, 5, 1), (6, 3, None, 0), (7, 4, 6, 6)],
    "pb": [(1, 1, 5, 1), (2, 1, 4, 2), (3, 2, 3, 3), (4, 2, 2, 4), (5, 3, 1, 5), (6, 3, 0, None)],
}

JOIN = "FROM pa l JOIN pb r ON l.j = r.j"
# Swapped columns: a wrong position reads the other column.
SWAPPED = "SELECT k, j, w AS v, v AS w FROM pa"
SWAPPED_L = f"FROM ({SWAPPED}) l JOIN pb r ON l.j = r.j"
SWAPPED_R = "FROM pa l JOIN (SELECT k, j, w AS v, v AS w FROM pb) r ON l.j = r.j"
SUBQUERY_L = "FROM (SELECT k, j, v, w FROM pa) l JOIN pb r ON l.j = r.j"
THREE = "FROM pa l JOIN pb r ON l.j = r.j JOIN pa x ON x.j = r.j"
LEFT = "FROM pa l LEFT JOIN pb r ON l.j = r.j"
SWAPPED_LEFT = f"FROM ({SWAPPED}) l LEFT JOIN pb r ON l.j = r.j"
# Both reads of one CTE body: a conjunct of one read must not filter both.
CTE_TWICE = f"WITH c AS ({SWAPPED}) SELECT l.k, r.k FROM c l JOIN c r ON l.j = r.j"
COUNTS = "FROM (SELECT j, count(*) AS c, max(v) AS m FROM pa GROUP BY j) s JOIN pb r ON s.j = r.j"

CASES = [
    # IN
    f"SELECT l.k, r.k {JOIN} WHERE l.v IN (1, 2, 5)",
    f"SELECT l.k, r.k {JOIN} WHERE r.v IN (1, 2, 5)",
    f"SELECT l.k, r.k {JOIN} WHERE l.v IN (r.w, 4)",
    f"SELECT l.k, r.k {JOIN} WHERE l.v + l.w IN (6, 7)",
    f"SELECT l.k, r.k {JOIN} WHERE l.v IN (1, 2) AND r.w IN (2, 3)",
    # NOT IN
    f"SELECT l.k, r.k {JOIN} WHERE l.v NOT IN (1, 2)",
    f"SELECT l.k, r.k {JOIN} WHERE r.w NOT IN (1, 5)",
    f"SELECT l.k, r.k {JOIN} WHERE l.v NOT IN (r.v, 3)",
    f"SELECT l.k, r.k {JOIN} WHERE NOT (l.v = 1 OR l.v = 2)",
    # BETWEEN: constant bounds, and bounds reading columns (split)
    f"SELECT l.k, r.k {JOIN} WHERE l.v BETWEEN 2 AND 4",
    f"SELECT l.k, r.k {JOIN} WHERE r.v BETWEEN l.w AND 5",
    f"SELECT l.k, r.k {JOIN} WHERE l.v BETWEEN l.w AND r.w",
    f"SELECT l.k, r.k {JOIN} WHERE l.v NOT BETWEEN 2 AND 4",
    # OR
    f"SELECT l.k, r.k {JOIN} WHERE l.v = 1 OR r.v = 1",
    f"SELECT l.k, r.k {JOIN} WHERE l.v = 1 OR l.w = 2",
    f"SELECT l.k, r.k {JOIN} WHERE (l.v > 3 OR r.w < 2) AND l.w > 0",
    f"SELECT l.k, r.k {JOIN} WHERE (l.v = 1 OR l.v = 3) AND (r.v = 3 OR r.w = 2)",
    # positions differ from the base table
    f"SELECT l.k, r.k {SWAPPED_L} WHERE l.v IN (1, 5) AND r.w NOT IN (2)",
    f"SELECT l.k, r.k {SWAPPED_L} WHERE l.v BETWEEN 2 AND 4 OR l.w = 1",
    f"SELECT l.k, r.k {SWAPPED_R} WHERE r.v BETWEEN 2 AND 4 AND (l.v = 1 OR r.w = 1)",
    f"SELECT l.k, r.k {SWAPPED_R} WHERE r.w IN (l.v, 5)",
    # into a FROM subquery
    f"SELECT l.k, r.k {SUBQUERY_L} WHERE l.w IN (1, 2, 3)",
    f"SELECT l.k, r.k {SUBQUERY_L} WHERE l.v NOT IN (2, 4) AND l.w BETWEEN 1 AND 4",
    # three tables, same names on all sides
    f"SELECT l.k, r.k, x.k {THREE} WHERE x.v IN (1, 3) AND l.w NOT IN (5)",
    f"SELECT l.k, r.k, x.k {THREE} WHERE x.v = l.w OR r.v BETWEEN 1 AND 2",
    # LEFT JOIN: the preserved side may move into its subquery, the
    # null-extended side stays above the join: the row of pa with no match
    # reaches a conjunct of that side, which drops it
    f"SELECT l.k, r.k {LEFT} WHERE l.v IN (1, 2, 5)",
    f"SELECT l.k, r.k {SWAPPED_LEFT} WHERE l.v NOT IN (1, 2)",
    f"SELECT l.k, r.k {LEFT} WHERE r.w IS NULL OR l.w > 3",
    f"SELECT l.k, r.k {SWAPPED_LEFT} WHERE l.v BETWEEN 2 AND 6 AND r.w NOT IN (5)",
    f"SELECT l.k, r.k {LEFT} WHERE r.w NOT IN (5)",
    f"SELECT l.k, r.k, x.k {LEFT} JOIN pa x ON x.j = l.j WHERE x.v IN (1, 3, 6) AND r.w NOT IN (5)",
    # one CTE read twice
    f"{CTE_TWICE} WHERE l.v IN (1, 5) AND r.w BETWEEN 1 AND 3",
    f"{CTE_TWICE} WHERE l.v NOT IN (2, 3) OR r.v = 1",
    # aggregates: a filter of an aggregate stays above it
    f"SELECT l.j, count(*) {JOIN} WHERE l.v IN (1, 2, 3) GROUP BY l.j",
    f"SELECT s.j, s.c, r.k {COUNTS} WHERE s.c > 1 AND r.v IN (1, 2, 3)",
    f"SELECT s.j, s.m, r.k {COUNTS} WHERE s.m NOT IN (2, 4) AND r.w BETWEEN s.c AND 4",
    # constant folding cuts the column of one side from the expansion, while
    # the IN the local SQL renders still reads it: the clause is copied
    f"SELECT l.k, r.k {JOIN} WHERE (l.v > 0 AND false) IN (r.w > 0, r.w < 0)",
    f"SELECT l.k, r.k {JOIN} WHERE (l.v > 0 AND false) NOT IN (r.w > 2)",
    f"SELECT l.k, r.k {JOIN} WHERE (l.v > 0 AND false) IN (r.w > 0, r.w < 0) AND l.w IN (1, 2)",
    # a guard moves with the conjunct it guards and stays before it: the
    # storage checks them in that order, and `10 / 0` fails the statement
    f"SELECT l.k, r.k {JOIN} WHERE l.v <> 2 AND 10 / (l.v - 2) > 0",
    f"SELECT l.k, r.k {JOIN} WHERE l.v NOT IN (2, 0) AND 10 / (l.v - 2) > 0",
    f"SELECT l.k, r.k {SUBQUERY_L} WHERE l.w <> 0 AND 10 / l.w > 2",
]

PARAM_CASES = [
    (f"SELECT l.k, r.k {JOIN} WHERE l.v IN ($1, $2) AND r.w > $3", (1, 2, 1)),
    (f"SELECT l.k, r.k {SWAPPED_L} WHERE l.v BETWEEN $1 AND r.w", (1,)),
    (f"SELECT l.k, r.k {LEFT} WHERE l.w NOT IN ($1, $2)", (5, 0)),
]
# The same statements bound again with other values: the router reads the
# plan it cached, with the conjuncts already moved.
PARAM_CASES += [
    (PARAM_CASES[0][0], (3, 5, 0)),
    (PARAM_CASES[1][0], (3,)),
    (PARAM_CASES[2][0], (1, 2)),
]

# `INSERT INTO pc` of each `SELECT l.k, r.k {body}`, read back from pc.
INSERT_CASES = [
    f"{JOIN} WHERE l.v NOT IN (1, 2) AND r.w BETWEEN l.w AND 5",
    f"{SWAPPED_L} WHERE l.v IN (1, 5) OR r.v = 3",
]

# Enrichment derives `r.j = 1` from `l.j = r.j AND l.j = 1`: it tells a build
# with `enrich_restrictions` from one without, whatever the push-down does.
ENRICHED = f"EXPLAIN SELECT l.k {JOIN} WHERE l.j = 1"
# Push-down moves `l.v > 1` into the `ON`; without it a filter stays.
SENTINEL = f"EXPLAIN SELECT l.k {JOIN} WHERE l.v > 1"


def oracle(i1) -> sqlite3.Connection:
    db = sqlite3.connect(":memory:")
    for table, cols in TABLES.items():
        db.execute(f"CREATE TABLE {table} ({', '.join(cols)})")
        for row in i1.sql(f"SELECT {', '.join(cols)} FROM {table}"):
            db.execute(f"INSERT INTO {table} VALUES ({', '.join('?' * len(row))})", row)
    return db


def run(router, sql, params=()):
    try:
        return multiset(router.sql(sql, *params))
    except Exception as e:
        return f"ERROR {str(e)[:300]}"


def insert_select(router, body):
    try:
        router.sql(f"INSERT INTO pc SELECT l.k * 10 + r.k, l.k, r.k {body}")
        return multiset(router.sql("SELECT a, b FROM pc"))
    except Exception as e:
        return f"ERROR {str(e)[:300]}"
    finally:
        router.sql("DELETE FROM pc")


def test_push_down_join_oracle(cluster: Cluster):
    for _ in range(2):
        cluster.add_instance(wait_online=False, init_replication_factor=1)
    cluster.wait_online()
    cluster.wait_until_buckets_balanced()
    i1 = cluster.instances[0]
    for ddl in DDL:
        i1.sql(ddl)
    for table, rows in DATA.items():
        cols = ", ".join(TABLES[table])
        values = ", ".join("(" + ", ".join(sql_literal(v) for v in row) + ")" for row in rows)
        i1.sql(f"INSERT INTO {table} ({cols}) VALUES {values}")
    db = oracle(i1)
    selects = [(sql, ()) for sql in CASES] + PARAM_CASES
    bad = []
    for router in cluster.instances:
        results = [(sql, params, run(router, sql, params)) for sql, params in selects]
        for body in INSERT_CASES:
            results.append((f"SELECT l.k, r.k {body}", (), insert_select(router, body)))
        for sql, params, got in results:
            exp = multiset(db.execute(to_sqlite(sql, "admin"), params).fetchall())
            if got != exp:
                bad.append(f"router={router.pg_port}: {sql} {params}:\n  got {got}\n  oracle {exp}")
    print(f"\nMISMATCHES {len(bad)}\n" + "\n".join(bad))
    assert not bad
    if not any("r.j::int = 1::int" in line for line in i1.sql(ENRICHED)):
        pytest.skip("rows match, but enrich_restrictions is off: no conjunct moved")
    kept = [line for line in i1.sql(SENTINEL) if line.lstrip().startswith("selection")]
    assert not kept, f"enrich_restrictions is on, but the push-down moved nothing: {kept}"
