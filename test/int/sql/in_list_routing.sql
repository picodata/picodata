-- TEST-MATRIX: pgproto-2rsX1, iproto-2rsX1

-- TEST: in-list-routing-setup
-- SQL:
DROP TABLE IF EXISTS t;
CREATE TABLE t (a INT PRIMARY KEY, b INT) DISTRIBUTED BY (a);
INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7), (8, 8);
DROP TABLE IF EXISTS u;
CREATE TABLE u (a INT PRIMARY KEY, b INT) DISTRIBUTED BY (a);

-- TEST: in-list-routing-lifted-by-folding
-- SQL:
SELECT a FROM t WHERE (a IN (1, 2, 3)) IN (true) ORDER BY a;
-- EXPECTED:
1, 2, 3

-- TEST: in-list-routing-lifted-reordered
-- SQL:
SELECT a FROM t WHERE (a IN (2, 1, 3)) IN (true) ORDER BY a;
-- EXPECTED:
1, 2, 3

-- TEST: in-list-routing-lifted-swapped
-- SQL:
SELECT a FROM t WHERE (5 IN (a, b - 2)) IN (true) ORDER BY a;
-- EXPECTED:
5, 7

-- TEST: in-list-routing-lifted-is-true
-- SQL:
SELECT a FROM t WHERE (a IN (1, (SELECT 2))) IS TRUE ORDER BY a;
-- EXPECTED:
1, 2

-- TEST: in-list-routing-lifted-in-false
-- SQL:
SELECT a FROM t WHERE (a IN (1, 2, 3)) IN (false) ORDER BY a;
-- EXPECTED:
4, 5, 6, 7, 8

-- TEST: in-list-routing-params
-- SQL:
SELECT a FROM t WHERE (a IN ($1, $2, $3)) IN (true) ORDER BY a;
-- PARAMS:
1, 2, 3
-- EXPECTED:
1, 2, 3

-- TEST: in-list-routing-join-on
-- SQL:
SELECT t1.a FROM t t1 JOIN t t2
ON t1.a = t2.a AND (t1.a IN (1, 2, 3)) IN (true)
ORDER BY t1.a;
-- EXPECTED:
1, 2, 3

-- TEST: in-list-routing-scalar-subquery
-- SQL:
SELECT a FROM t WHERE a IN (1, (SELECT 2)) ORDER BY a;
-- EXPECTED:
1, 2

-- TEST: in-list-routing-sharded-subquery
-- SQL:
SELECT a FROM t WHERE a IN (1, (SELECT b FROM t WHERE a = 2)) ORDER BY a;
-- EXPECTED:
1, 2

-- TEST: in-list-routing-two-sharded-subqueries
-- SQL:
SELECT a FROM t
WHERE a IN ((SELECT b FROM t WHERE a = 2), 1, (SELECT b FROM t WHERE a = 3))
ORDER BY a;
-- EXPECTED:
1, 2, 3

-- TEST: in-list-routing-derived-column
-- SQL:
SELECT a FROM (SELECT a, b FROM t) s WHERE a IN (1, b) ORDER BY a;
-- EXPECTED:
1, 2, 3, 4, 5, 6, 7, 8

-- TEST: in-list-routing-derived-swapped
-- SQL:
SELECT a FROM (SELECT a, b FROM t) s WHERE 5 IN (a, b - 2) ORDER BY a;
-- EXPECTED:
5, 7

-- TEST: in-list-routing-block-one-bucket
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT a FROM t WHERE (a IN (1, 1)) IN (true); END $$;
-- EXPECTED:
1

-- TEST: in-list-routing-block-two-buckets
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT a FROM t WHERE (a IN (1, 2)) IN (true); END $$;
-- ERROR:
transaction can only be executed on a single bucket, got \[1410, 1934\]

-- TEST: in-list-routing-insert-select
-- SQL:
INSERT INTO u SELECT a, b FROM t WHERE (a IN (1, 2, 3)) IN (true);

-- TEST: in-list-routing-insert-select-check
-- SQL:
SELECT a FROM u ORDER BY a;
-- EXPECTED:
1, 2, 3

-- TEST: in-list-routing-update
-- SQL:
UPDATE t SET b = 0 WHERE (a IN (1, 2, 3)) IN (true);

-- TEST: in-list-routing-update-check
-- SQL:
SELECT a FROM t WHERE b = 0 ORDER BY a;
-- EXPECTED:
1, 2, 3

-- TEST: in-list-routing-delete
-- SQL:
DELETE FROM t WHERE (a IN (1, 2, 3, 4, 5, 6)) IN (true);

-- TEST: in-list-routing-delete-check
-- SQL:
SELECT a FROM t ORDER BY a;
-- EXPECTED:
7, 8

-- TEST: in-list-routing-update-subquery
-- SQL:
UPDATE u SET b = 0 WHERE a IN (1, (SELECT b - 5 FROM t WHERE a = 7));

-- TEST: in-list-routing-update-subquery-check
-- SQL:
SELECT a FROM u WHERE b = 0 ORDER BY a;
-- EXPECTED:
1, 2

-- TEST: in-list-routing-delete-subquery
-- SQL:
DELETE FROM u WHERE a IN (1, (SELECT b - 5 FROM t WHERE a = 7));

-- TEST: in-list-routing-delete-subquery-check
-- SQL:
SELECT a FROM u ORDER BY a;
-- EXPECTED:
3
