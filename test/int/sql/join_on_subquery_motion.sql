-- TEST-MATRIX: pgproto-1rsX1, pgproto-2rsX1, iproto-2rsX1

-- Sharded by id; the join below goes by k, so t2 is copied everywhere,
-- while t1 and the subquery table stay sharded.
--
-- The gathered-* tests join an input gathered on the router (LIMIT, DISTINCT,
-- an aggregate): the join moves it first, and a subquery of the ON reads the
-- rows where the join puts them, whether the query writes it in the WHERE or
-- in the ON.
--
-- The global-* tests join the global jsq_g with jsq by its sharding key: each
-- joined row stays on one node, so subqueries compared with that key run in
-- place, also in different OR chains.

-- TEST: init
-- SQL:
CREATE TABLE jsq (id INT PRIMARY KEY, k INT, v INT, f INT);
INSERT INTO jsq VALUES
    (1, 1, 16, 2), (2, 1, 15, 2), (3, 1, 14, 2), (4, 1, 13, 2),
    (5, 1, 12, 2), (6, 1, 11, 2), (7, 1, 10, 2), (8, 1, 9, 2),
    (9, 1, 8, 2), (10, 1, 7, 2), (11, 1, 6, 2), (12, 1, 5, 2),
    (13, 1, 4, 2), (14, 1, 3, 2), (15, 1, 2, 2), (16, 1, 1, 2);

-- TEST: join-on-subquery-co-sharded-with-moved-inner
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN jsq AS t2
  ON t1.k = t2.k
 AND (t2.id IN (SELECT id FROM jsq AS t3 WHERE t3.f = 2) OR t1.f = 1);
-- EXPECTED:
256

-- TEST: join-on-subquery-resharded-by-moved-inner
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN jsq AS t2
  ON t1.k = t2.k
 AND (t2.id IN (SELECT v FROM jsq AS t3) OR t1.f = 1);
-- EXPECTED:
256

-- TEST: join-on-subquery-reads-outer
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN jsq AS t2
  ON t1.k = t2.k
 AND (t1.id IN (SELECT id FROM jsq AS t3 WHERE t3.f = 2) OR t2.f = 1);
-- EXPECTED:
256

-- TEST: join-on-subquery-matches-new-inner-key
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN jsq AS t2
  ON t1.id = t2.v
 AND (t2.v IN (SELECT id FROM jsq AS t3 WHERE t3.f = 2) OR t1.f = 1);
-- EXPECTED:
16

-- TEST: join-on-subquery-resharded-by-new-inner-key
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN jsq AS t2
  ON t1.id = t2.v
 AND (t2.v IN (SELECT v FROM jsq AS t3) OR t1.f = 1);
-- EXPECTED:
16

-- TEST: join-on-subquery-matches-old-inner-key
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN jsq AS t2
  ON t1.id = t2.v
 AND (t2.id IN (SELECT id FROM jsq AS t3) OR t1.f = 1);
-- EXPECTED:
16

-- TEST: join-on-subquery-without-or
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN jsq AS t2 ON t1.k = t2.k AND t2.id IN (SELECT id FROM jsq AS t3);
-- EXPECTED:
256

-- TEST: left-join-on-subquery-reads-moved-inner
-- SQL:
SELECT count(t2.id) FROM jsq AS t1
LEFT JOIN jsq AS t2 ON t1.k = t2.k AND t2.id IN (SELECT id FROM jsq AS t3);
-- EXPECTED:
256

-- TEST: join-on-subquery-by-bucket-id
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN jsq AS t2
  ON t1.k = t2.k
 AND t2.bucket_id IN (SELECT bucket_id FROM jsq AS t3);
-- EXPECTED:
256

-- TEST: join-on-aggregate-subquery
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN jsq AS t2 ON t1.k = t2.k AND t2.id IN (SELECT max(id) FROM jsq AS t3);
-- EXPECTED:
16

-- TEST: init-gathered
-- SQL:
CREATE TABLE jsq_g (id INT PRIMARY KEY, v INT) DISTRIBUTED GLOBALLY;
INSERT INTO jsq_g VALUES (1, 16), (2, 15), (3, 14);

-- TEST: gathered-join-where-subquery-on-kept-input
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN (SELECT id, v FROM jsq ORDER BY id LIMIT 8) AS t2 ON t1.id = t2.id
WHERE t1.id IN (SELECT id FROM jsq AS t3 WHERE t3.v > 12);
-- EXPECTED:
4

-- TEST: gathered-join-on-subquery-on-kept-input
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN (SELECT id, v FROM jsq ORDER BY id LIMIT 8) AS t2
  ON t1.id = t2.id AND t1.id IN (SELECT id FROM jsq AS t3 WHERE t3.v > 12);
-- EXPECTED:
4

-- TEST: gathered-join-subquery-on-moved-input
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN (SELECT id, v FROM jsq ORDER BY id LIMIT 8) AS t2 ON t1.id = t2.id
WHERE t2.id IN (SELECT id FROM jsq AS t3 WHERE t3.v > 12);
-- EXPECTED:
4

-- TEST: gathered-join-subquery-on-other-column
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN (SELECT DISTINCT id, v FROM jsq) AS t2 ON t1.id = t2.id
WHERE t2.v IN (SELECT id FROM jsq AS t3 WHERE t3.id <= 3);
-- EXPECTED:
3

-- TEST: gathered-join-by-other-column
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN (SELECT k, count(*) AS c FROM jsq GROUP BY k) AS t2 ON t1.k = t2.k
WHERE t1.id IN (SELECT id FROM jsq AS t3 WHERE t3.v > 12);
-- EXPECTED:
4

-- TEST: gathered-join-global-subquery
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN (SELECT id, v FROM jsq ORDER BY id LIMIT 8) AS t2 ON t1.id = t2.id
WHERE t2.v IN (SELECT v FROM jsq_g);
-- EXPECTED:
3

-- TEST: gathered-join-not-in-global-subquery
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN (SELECT id, v FROM jsq ORDER BY id LIMIT 8) AS t2 ON t1.id = t2.id
WHERE t2.v NOT IN (SELECT v FROM jsq_g);
-- EXPECTED:
5

-- TEST: gathered-join-not-in-subquery
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN (SELECT id, v FROM jsq ORDER BY id LIMIT 8) AS t2 ON t1.id = t2.id
WHERE t1.id NOT IN (SELECT id FROM jsq AS t3 WHERE t3.v <= 12);
-- EXPECTED:
4

-- TEST: gathered-join-scalar-subquery
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN (SELECT id, v FROM jsq ORDER BY id LIMIT 8) AS t2 ON t1.id = t2.id
WHERE t2.v = (SELECT max(v) FROM jsq AS t3);
-- EXPECTED:
1

-- TEST: gathered-left-join-on-subquery
-- SQL:
SELECT count(*), count(t2.id) FROM jsq AS t1
LEFT JOIN (SELECT id FROM jsq ORDER BY id LIMIT 8) AS t2
  ON t1.id = t2.id AND t1.id IN (SELECT id FROM jsq AS t3 WHERE t3.v > 12);
-- EXPECTED:
16, 4

-- TEST: gathered-join-of-gathered-inputs
-- SQL:
SELECT count(*) FROM (SELECT id, v FROM jsq ORDER BY id LIMIT 8) AS t1
JOIN (SELECT DISTINCT id FROM jsq) AS t2 ON t1.id = t2.id
WHERE t1.id IN (SELECT id FROM jsq AS t3 WHERE t3.v > 12);
-- EXPECTED:
4

-- TEST: global-join-or-subqueries
-- SQL:
SELECT count(*) FROM jsq_g AS g
JOIN jsq AS t1
  ON g.id = t1.id
 AND (t1.id IN (SELECT id FROM jsq AS t3 WHERE t3.v = 16)
   OR t1.id IN (SELECT id FROM jsq AS t3 WHERE t3.v >= 14));
-- EXPECTED:
3

-- TEST: global-join-or-subqueries-sharded-first
-- SQL:
SELECT count(*) FROM jsq AS t1
JOIN jsq_g AS g
  ON g.id = t1.id
 AND (t1.id IN (SELECT id FROM jsq AS t3 WHERE t3.v = 16)
   OR t1.id IN (SELECT id FROM jsq AS t3 WHERE t3.v = 14));
-- EXPECTED:
2

-- TEST: global-left-join-or-subqueries
-- SQL:
SELECT count(*), count(g.id) FROM jsq AS t1
LEFT JOIN jsq_g AS g
  ON g.id = t1.id
 AND (t1.id IN (SELECT id FROM jsq AS t3 WHERE t3.v = 16)
   OR t1.id IN (SELECT id FROM jsq AS t3 WHERE t3.v = 14));
-- EXPECTED:
16, 2

-- TEST: global-join-or-subqueries-on-both-children
-- SQL:
SELECT count(*) FROM jsq_g AS g
JOIN jsq AS t1
  ON g.id = t1.id
 AND (g.v IN (SELECT v FROM jsq AS t3 WHERE t3.id <= 2)
   OR t1.id IN (SELECT id FROM jsq AS t3 WHERE t3.v = 14));
-- EXPECTED:
3

-- TEST: gathered-join-on-values-subquery
-- SQL:
WITH a AS (SELECT 1 FROM jsq LIMIT 1)
SELECT count(*) FROM jsq JOIN a ON (VALUES (true));
-- EXPECTED:
16
