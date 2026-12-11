-- TEST-MATRIX: iproto-2rsX1
--
-- `(NULL, 1) = (2, 1)` is TRUE: tarantool compares a ROW element by
-- element, and OP_Eq does not read SQL_KEEPNULL (removed in tarantool
-- 078bcf00), so the NULL of the first element is overwritten. It must be
-- NULL, and each query below must count the row.
--
-- The planner merges `a = b AND c = d` into `(a, c) = (b, d)`: under an OR
-- of a WHERE it does, so `c2 = c0 AND c0 = 0.6239` with a NULL `c2` turns
-- from NULL to TRUE. Predicate propagation may change the conditions the
-- merge sees: the query runs with it on and off. The iproto runner only
-- may ALTER SYSTEM.

-- TEST: row-eq-null
-- SQL:
CREATE TABLE z0 (c0 DECIMAL, c1 BOOL, c2 INT, PRIMARY KEY (c0, c1));
INSERT INTO z0 (c0, c1) VALUES (0.6239, false);

-- TEST: row-eq-null.1
-- SQL:
SELECT count(*) FROM z0 WHERE ((c2, c0) = (c0, 0.6239)) IS NULL;
-- EXPECTED:
0

-- TEST: row-eq-null.2
-- SQL:
SELECT count(*) FROM z0 WHERE (c2 = c0 AND c0 = 0.6239) IS NULL;
-- EXPECTED:
1

-- TEST: row-eq-null.3
-- SQL:
SELECT count(*) FROM z0 WHERE ((c2 = c0 AND c0 = 0.6239) OR c1) IS NULL;
-- EXPECTED:
0

-- TEST: row-eq-null.4
-- SQL:
ALTER SYSTEM SET sql_predicate_propagation = false;

-- TEST: row-eq-null.5
-- SQL:
SELECT count(*) FROM z0 WHERE ((c2 = c0 AND c0 = 0.6239) OR c1) IS NULL;
-- EXPECTED:
0
