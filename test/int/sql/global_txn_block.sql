-- TEST-MATRIX: pgproto-1rsX1, pgproto-2rsX1, iproto-2rsX1

-- TEST: init
-- SQL:
DROP TABLE IF EXISTS gt;
CREATE TABLE gt (id INT PRIMARY KEY, val INT) DISTRIBUTED GLOBALLY;
DROP TABLE IF EXISTS gt2;
CREATE TABLE gt2 (id INT PRIMARY KEY, val INT) DISTRIBUTED GLOBALLY;
DROP TABLE IF EXISTS sh;
CREATE TABLE sh (id INT PRIMARY KEY, val INT);
INSERT INTO gt VALUES (1, 10), (2, 20);
INSERT INTO sh VALUES (1, 1);

-- TEST: global-block-update
-- SQL:
DO $$
BEGIN
  UPDATE gt SET val = val + 1 WHERE id = 1;
END $$;

-- TEST: global-block-update-check
-- SQL:
SELECT val FROM gt WHERE id = 1;
-- EXPECTED:
11

-- TEST: global-block-insert
-- SQL:
DO $$
BEGIN
  INSERT INTO gt VALUES (3, 30);
END $$;

-- TEST: global-block-insert-check
-- SQL:
SELECT val FROM gt WHERE id = 3;
-- EXPECTED:
30

-- TEST: global-block-delete
-- SQL:
DO $$
BEGIN
  DELETE FROM gt WHERE id = 3;
END $$;

-- TEST: global-block-delete-check
-- SQL:
SELECT count(*) FROM gt WHERE id = 3;
-- EXPECTED:
0

-- TEST: global-block-multi-statement
-- SQL:
DO $$
BEGIN
  INSERT INTO gt VALUES (4, 0);
  UPDATE gt SET val = val + 5 WHERE id = 4;
  UPDATE gt SET val = val * 2 WHERE id = 4;
END $$;

-- TEST: global-block-multi-statement-check
-- SQL:
SELECT val FROM gt WHERE id = 4;
-- EXPECTED:
10

-- TEST: global-block-return-query
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT val FROM gt WHERE id = 1;
  UPDATE gt SET val = val + 1 WHERE id = 1;
END $$;
-- EXPECTED:
11

-- TEST: global-block-return-query-check
-- SQL:
SELECT val FROM gt WHERE id = 1;
-- EXPECTED:
12

-- TEST: global-block-let-if-true
-- SQL:
DO $$
BEGIN
  LET v = (SELECT val FROM gt WHERE id = 1);
  IF v > 10 THEN
    UPDATE gt SET val = 100 WHERE id = 2;
  END IF;
END $$;

-- TEST: global-block-let-if-true-check
-- SQL:
SELECT val FROM gt WHERE id = 2;
-- EXPECTED:
100

-- TEST: global-block-let-if-false
-- SQL:
DO $$
BEGIN
  LET v = (SELECT val FROM gt WHERE id = 1);
  IF v > 1000 THEN
    UPDATE gt SET val = 0 WHERE id = 2;
  END IF;
END $$;

-- TEST: global-block-let-if-false-check
-- SQL:
SELECT val FROM gt WHERE id = 2;
-- EXPECTED:
100

-- TEST: global-block-atomic-rollback
-- SQL:
DO $$
BEGIN
  UPDATE gt SET val = 777 WHERE id = 1;
  INSERT INTO gt VALUES (2, 0);
END $$;
-- ERROR:
Duplicate key exists in unique index .* in space "gt"

-- TEST: global-block-atomic-rollback-check
-- SQL:
SELECT val FROM gt WHERE id = 1;
-- EXPECTED:
12

-- TEST: global-block-two-tables
-- SQL:
DO $$
BEGIN
  UPDATE gt SET val = 1 WHERE id = 1;
  INSERT INTO gt2 VALUES (1, 1);
END $$;

-- TEST: global-block-two-tables-check
-- SQL:
SELECT g1.val, g2.val FROM gt g1 JOIN gt2 g2 ON g1.id = g2.id WHERE g1.id = 1;
-- EXPECTED:
1, 1

-- TEST: global-write-with-sharded-write-rejected
-- SQL:
DO $$
BEGIN
  UPDATE gt SET val = val + 1 WHERE id = 1;
  UPDATE sh SET val = 1 WHERE id = 1;
END $$;
-- ERROR:
cannot access sharded tables

-- TEST: global-write-with-sharded-read-rejected
-- SQL:
DO $$
BEGIN
  LET v = (SELECT val FROM sh WHERE id = 1);
  IF v > 0 THEN
    UPDATE gt SET val = 0 WHERE id = 1;
  END IF;
END $$;
-- ERROR:
cannot access sharded tables

-- TEST: global-block-unfiltered-update-init
-- SQL:
DROP TABLE IF EXISTS gu;
CREATE TABLE gu (a INT PRIMARY KEY, b INT) DISTRIBUTED GLOBALLY;
INSERT INTO gu VALUES (1, 10), (2, 20);

-- TEST: global-block-unfiltered-update
-- SQL:
DO $$
BEGIN
  UPDATE gu SET b = 1;
END $$;

-- TEST: global-block-unfiltered-update-check
-- SQL:
SELECT sum(b), count(*) FROM gu;
-- EXPECTED:
2, 2

-- TEST: global-block-where-false-update
-- SQL:
DO $$
BEGIN
  UPDATE gu SET b = 99 WHERE false;
END $$;

-- TEST: global-block-where-false-delete
-- SQL:
DO $$
BEGIN
  DELETE FROM gu WHERE false;
END $$;

-- TEST: global-block-where-false-check
-- SQL:
SELECT sum(b), count(*) FROM gu;
-- EXPECTED:
2, 2

-- TEST: global-block-unfiltered-delete
-- SQL:
DO $$
BEGIN
  DELETE FROM gu;
END $$;

-- TEST: global-block-unfiltered-delete-check
-- SQL:
SELECT count(*) FROM gu;
-- EXPECTED:
0

-- TEST: gtq-init
-- SQL:
DROP TABLE IF EXISTS qg1;
CREATE TABLE qg1 (a INT PRIMARY KEY, b INT) DISTRIBUTED GLOBALLY;
DROP TABLE IF EXISTS qg2;
CREATE TABLE qg2 (a INT PRIMARY KEY, c INT) DISTRIBUTED GLOBALLY;
DROP TABLE IF EXISTS qs1;
CREATE TABLE qs1 (id INT PRIMARY KEY, v INT);
INSERT INTO qg1 VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO qg2 VALUES (1, 100), (2, 200);
INSERT INTO qs1 VALUES (1, 1), (2, 2);

-- TEST: gtq-filter-cmp
-- SQL:
DO $$ BEGIN UPDATE qg1 SET b = b + 1 WHERE a > 1; END $$;

-- TEST: gtq-filter-cmp-check
-- SQL:
SELECT a, b FROM qg1 ORDER BY a;
-- EXPECTED:
1, 10,
2, 21,
3, 31

-- TEST: gtq-filter-or
-- SQL:
DO $$ BEGIN UPDATE qg1 SET b = 0 WHERE a = 1 OR a = 3; END $$;

-- TEST: gtq-filter-or-check
-- SQL:
SELECT a, b FROM qg1 ORDER BY a;
-- EXPECTED:
1, 0,
2, 21,
3, 0

-- TEST: gtq-filter-in
-- SQL:
DO $$ BEGIN UPDATE qg1 SET b = 5 WHERE a IN (1, 2); END $$;

-- TEST: gtq-filter-in-check
-- SQL:
SELECT a, b FROM qg1 ORDER BY a;
-- EXPECTED:
1, 5,
2, 5,
3, 0

-- TEST: gtq-filter-and-range
-- SQL:
DO $$ BEGIN UPDATE qg1 SET b = b + 100 WHERE a >= 1 AND a <= 2; END $$;

-- TEST: gtq-filter-and-range-check
-- SQL:
SELECT a, b FROM qg1 ORDER BY a;
-- EXPECTED:
1, 105,
2, 105,
3, 0

-- TEST: gtq-filtered-delete
-- SQL:
DO $$ BEGIN DELETE FROM qg1 WHERE b > 100; END $$;

-- TEST: gtq-filtered-delete-check
-- SQL:
SELECT a, b FROM qg1 ORDER BY a;
-- EXPECTED:
3, 0

-- TEST: gtq-reseed
-- SQL:
DELETE FROM qg1;
INSERT INTO qg1 VALUES (1, 10), (2, 20), (3, 30);

-- TEST: gtq-join-two-global-tables
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT qg1.b FROM qg1 JOIN qg2 ON qg1.a = qg2.a WHERE qg1.a = 1; END $$;
-- EXPECTED:
10

-- TEST: gtq-let-subquery-if
-- SQL:
DO $$
BEGIN
  LET cnt = (SELECT count(*) FROM qg2);
  IF cnt > 0 THEN
    UPDATE qg1 SET b = 7 WHERE a = 1;
  END IF;
END $$;

-- TEST: gtq-let-subquery-if-check
-- SQL:
SELECT a, b FROM qg1 ORDER BY a;
-- EXPECTED:
1, 7,
2, 20,
3, 30

-- TEST: gtq-return-subquery-in
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT b FROM qg1 WHERE a IN (SELECT a FROM qg2) ORDER BY b; END $$;
-- EXPECTED:
7,
20

-- TEST: gtq-join-read-and-write
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT qg2.c FROM qg1 JOIN qg2 ON qg1.a = qg2.a WHERE qg1.a = 2;
  UPDATE qg1 SET b = b + 1 WHERE a = 2;
END $$;
-- EXPECTED:
200

-- TEST: gtq-join-read-and-write-check
-- SQL:
SELECT b FROM qg1 WHERE a = 2;
-- EXPECTED:
21

-- TEST: gtq-dml-subquery-rejected
-- SQL:
DO $$ BEGIN UPDATE qg1 SET b = 1 WHERE a IN (SELECT a FROM qg2); END $$;
-- ERROR:
UPDATE in transaction cannot have subqueries

-- TEST: gtq-dml-join-rejected
-- SQL:
DO $$ BEGIN UPDATE qg1 SET b = 1 FROM qg2 WHERE qg1.a = qg2.a; END $$;
-- ERROR:
UPDATE in transaction cannot have joins

-- TEST: gtq-mix-return-query-sharded-rejected
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT v FROM qs1 WHERE id = 1;
  UPDATE qg1 SET b = 1 WHERE a = 1;
END $$;
-- ERROR:
cannot access sharded tables

-- TEST: gtq-mix-let-sharded-rejected
-- SQL:
DO $$
BEGIN
  LET x = (SELECT v FROM qs1 WHERE id = 1);
  IF x > 0 THEN
    UPDATE qg1 SET b = 1 WHERE a = 1;
  END IF;
END $$;
-- ERROR:
cannot access sharded tables

-- TEST: gtq-mix-join-sharded-rejected
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT qg1.b FROM qg1 JOIN qs1 ON qg1.a = qs1.id;
  UPDATE qg1 SET b = 1 WHERE a = 1;
END $$;
-- ERROR:
cannot access sharded tables
