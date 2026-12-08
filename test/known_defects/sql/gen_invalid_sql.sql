-- TEST-MATRIX: pgproto-1rsX1, pgproto-2rsX1, iproto-2rsX1

-- TEST: init
-- SQL:
CREATE TABLE g (id INT PRIMARY KEY) DISTRIBUTED GLOBALLY;


-- TEST: limit-should-come-after-union
-- SQL:
SELECT max(id) FROM g HAVING true UNION SELECT 1;
-- ERROR:
Failed to compile SQL statement: LIMIT clause should come after UNION not before

-- TEST: explain-limit-should-come-after-union
-- SQL:
EXPLAIN (RAW) SELECT max(id) FROM g HAVING true UNION SELECT 1;
-- EXPECTED:
╭───────────────────╮
│ 1. Query (ROUTER) │
╰───────────────────╯
''
SELECT max ("g"."id"::int) as "col_1" FROM "g" HAVING true::bool UNION SELECT 1::int as "col_1"
''
plan:
Failed to compile SQL statement: LIMIT clause should come after UNION not before

-- TEST: misuse-of-aggregate-max
-- SQL:
SELECT * FROM g WHERE MAX(id) = 5;
-- ERROR:
Failed to compile SQL statement: misuse of aggregate function MAX()

-- TEST: explain-misuse-of-aggregate-max
-- SQL:
EXPLAIN (RAW) SELECT * FROM g WHERE MAX(id) = 5;
-- EXPECTED:
╭───────────────────╮
│ 1. Query (ROUTER) │
╰───────────────────╯
''
SELECT * FROM "g" WHERE max ("g"."id"::int) = 5::int
''
plan:
Failed to compile SQL statement: misuse of aggregate function MAX()
