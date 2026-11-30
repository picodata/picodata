-- TEST-MATRIX: pgproto-2rsX1, iproto-2rsX1

-- A subquery on the left of an IN list is compared with every value of the
-- list: its rows must reach all the replicasets where some value can match.
-- The subquery returns 3: rows 3 (a = 3) and 5 (b - 2 = 3) match.

-- TEST: subquery-in-list-motion-setup
-- SQL:
DROP TABLE IF EXISTS t;
CREATE TABLE t (a INT PRIMARY KEY, b INT) DISTRIBUTED BY (a);
INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8);

-- TEST: subquery-in-list-motion-key-first
-- SQL:
SELECT a FROM t WHERE (SELECT b FROM t WHERE a = 3) IN (a, b - 2) ORDER BY a;
-- EXPECTED:
3, 5

-- TEST: subquery-in-list-motion-key-last
-- SQL:
SELECT a FROM t WHERE (SELECT b FROM t WHERE a = 3) IN (b - 2, a) ORDER BY a;
-- EXPECTED:
3, 5

-- TEST: subquery-in-list-motion-key-only
-- SQL:
SELECT a FROM t WHERE (SELECT b FROM t WHERE a = 3) IN (a) ORDER BY a;
-- EXPECTED:
3

-- TEST: subquery-in-list-motion-join-on
-- SQL:
SELECT t1.a FROM t t1 JOIN t t2
ON t1.a = t2.a AND (SELECT b FROM t WHERE a = 3) IN (t1.b - 2, t1.a)
ORDER BY t1.a;
-- EXPECTED:
3, 5
