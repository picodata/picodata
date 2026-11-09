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
