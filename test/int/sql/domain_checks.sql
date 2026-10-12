-- TEST-MATRIX: pgproto-1rsX1, pgproto-2rsX1, iproto-2rsX1

-- Derived checks of a query domain (parameter equalities and proven
-- `false`) are repeated on the inputs of its Motions. The join on `u.b`
-- reshards `u`, so its rows go through a Motion before the top query runs.
-- Results must stay the same whether the check passes or fails.

-- TEST: init
-- SQL:
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS u;
CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT);
INSERT INTO t VALUES (0, 0, 1), (1, 10, 1), (2, 20, 1), (3, NULL, 1);
CREATE TABLE u (a INT PRIMARY KEY, b INT);
INSERT INTO u VALUES (10, 1), (20, 2), (30, 3), (40, NULL);

-- TEST: param-check-in-subquery-passes
-- SQL:
SELECT t.a, s.a FROM t JOIN (SELECT a, b FROM u WHERE $1 = 1) s ON t.a = s.b;
-- PARAMS:
1
-- UNORDERED:
1, 10,
2, 20,
3, 30

-- TEST: param-check-in-subquery-fails
-- SQL:
SELECT t.a, s.a FROM t JOIN (SELECT a, b FROM u WHERE $1 = 1) s ON t.a = s.b;
-- PARAMS:
2
-- EXPECTED:


-- TEST: param-check-in-subquery-null
-- SQL:
SELECT t.a, s.a FROM t JOIN (SELECT a, b FROM u WHERE $1 = 1) s ON t.a = s.b;
-- PARAMS:
None
-- EXPECTED:


-- TEST: param-to-param-check-equal
-- SQL:
SELECT t.a, s.a FROM t JOIN (SELECT a, b FROM u WHERE $1 = $2) s ON t.a = s.b;
-- PARAMS:
5, 5
-- UNORDERED:
1, 10,
2, 20,
3, 30

-- TEST: param-to-param-check-different
-- SQL:
SELECT t.a, s.a FROM t JOIN (SELECT a, b FROM u WHERE $1 = $2) s ON t.a = s.b;
-- PARAMS:
5, 6
-- EXPECTED:


-- TEST: outer-param-check-passes
-- SQL:
SELECT t.a, s.a FROM t JOIN (SELECT a, b FROM u) s ON t.a = s.b WHERE $1 = 1;
-- PARAMS:
1
-- UNORDERED:
1, 10,
2, 20,
3, 30

-- TEST: outer-param-check-fails
-- SQL:
SELECT t.a, s.a FROM t JOIN (SELECT a, b FROM u) s ON t.a = s.b WHERE $1 = 1;
-- PARAMS:
2
-- EXPECTED:


-- TEST: duplicate-names-through-a-passing-check
-- SQL:
SELECT * FROM t JOIN (SELECT a AS x, b AS x, b AS k FROM u) s ON t.a = s.k WHERE $1 = 1;
-- PARAMS:
1
-- UNORDERED:
1, 10, 1, 10, 1, 1,
2, 20, 1, 20, 2, 2,
3, None, 1, 30, 3, 3

-- TEST: contradiction-in-where
-- SQL:
SELECT t.a, s.a FROM t JOIN (SELECT a, b FROM u) s ON t.a = s.b WHERE t.c = 1 AND t.c = 2;
-- EXPECTED:


-- TEST: contradiction-across-filters
-- SQL:
SELECT t.a, s.a FROM t JOIN (SELECT a, b FROM u WHERE b = 1) s ON t.a = s.b WHERE s.b = 2;
-- EXPECTED:


-- TEST: explicit-false
-- SQL:
SELECT t.a, s.a FROM t JOIN (SELECT a, b FROM u) s ON t.a = s.b WHERE false;
-- EXPECTED:


-- TEST: count-over-false-input
-- SQL:
SELECT count(*) FROM u WHERE false;
-- EXPECTED:
0

-- TEST: count-over-failed-param-check
-- SQL:
SELECT count(*) FROM u WHERE $1 = 1;
-- PARAMS:
2
-- EXPECTED:
0

-- TEST: count-of-empty-input-joined
-- SQL:
SELECT t.a, s.c FROM t JOIN (SELECT count(*) AS c FROM u WHERE false) s ON t.a = s.c;
-- EXPECTED:
0, 0

-- TEST: count-of-failed-param-check-joined
-- SQL:
SELECT t.a, s.c FROM t JOIN (SELECT count(*) AS c FROM u WHERE $1 = 1) s ON t.a = s.c;
-- PARAMS:
2
-- EXPECTED:
0, 0

-- TEST: not-in-empty-subquery
-- SQL:
SELECT t.b FROM t WHERE t.b NOT IN (SELECT b FROM u WHERE false);
-- UNORDERED:
0,
10,
20,
None

-- TEST: not-in-subquery-emptied-by-param-check
-- SQL:
SELECT t.b FROM t WHERE t.b NOT IN (SELECT b FROM u WHERE $1 = 1);
-- PARAMS:
2
-- UNORDERED:
0,
10,
20,
None

-- TEST: not-in-subquery-with-null
-- SQL:
SELECT t.a FROM t WHERE t.a NOT IN (SELECT b FROM u);
-- EXPECTED:


-- TEST: left-join-empty-nullable-side
-- SQL:
SELECT t.a, s.a FROM t LEFT JOIN (SELECT a, b FROM u WHERE false) s ON t.a = s.b;
-- UNORDERED:
0, None,
1, None,
2, None,
3, None

-- TEST: left-join-nullable-side-emptied-by-param-check
-- SQL:
SELECT t.a, s.a FROM t LEFT JOIN (SELECT a, b FROM u WHERE $1 = 1) s ON t.a = s.b;
-- PARAMS:
2
-- UNORDERED:
0, None,
1, None,
2, None,
3, None

-- TEST: left-join-on-false
-- SQL:
SELECT t.a, s.a FROM t LEFT JOIN (SELECT a, b FROM u) s ON t.a = s.b AND false;
-- UNORDERED:
0, None,
1, None,
2, None,
3, None

-- TEST: shared-cte-keeps-other-consumer
-- SQL:
WITH c AS (SELECT a, b FROM u)
SELECT t.a FROM t JOIN c ON t.a = c.b WHERE t.c = 1 AND t.c = 2
UNION ALL
SELECT b FROM c;
-- UNORDERED:
1,
2,
3,
None
