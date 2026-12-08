-- TEST-MATRIX: pgproto-1rsX1, pgproto-2rsX1, iproto-2rsX1

-- TEST: motion-pk
-- SQL:
DROP TABLE IF EXISTS mo;
DROP TABLE IF EXISTS ml;
DROP TABLE IF EXISTS mx;
CREATE TABLE mo (ok INT PRIMARY KEY, ck INT);
CREATE TABLE ml (ok INT, ln INT, qty INT, PRIMARY KEY (ok, ln));
CREATE TABLE mx (ok INT PRIMARY KEY, ck INT) DISTRIBUTED BY (ck);
INSERT INTO mo VALUES (1, 10), (2, 20), (3, 30);
INSERT INTO ml VALUES (1, 1, 5), (1, 2, 6), (2, 1, 7), (3, 1, 8);
INSERT INTO mx VALUES (1, 10), (2, 20), (3, 30);

-- TEST: motion-pk-is-temp-table-pk
-- SQL:
EXPLAIN (RAW) SELECT ml.ok, mo.ck FROM ml JOIN mo ON ml.ok = mo.ok;
-- EXPECTED:
╭──────────────────────────╮
│ 1. Query (WHOLE STORAGE) │
╰──────────────────────────╯
''
SELECT "mo"."ok", "mo"."bucket_id", "mo"."ck" FROM "mo"
''
plan:
    [0] SCAN TABLE mo (~1048576 rows)
''
╭──────────────────────────╮
│ 2. Query (WHOLE STORAGE) │
╰──────────────────────────╯
''
SELECT "ml"."ok", "mo"."COL_2" as "ck" FROM "ml" INNER JOIN "_tmp_3064070436383663330_0136" as "mo" ON "ml"."ok" = "mo"."COL_0"
''
plan:
    [0] SCAN TABLE ml (~1048576 rows)
        [0] SEARCH TABLE _tmp_3064070436383663330_0136 AS mo USING PRIMARY KEY (COL_0=?) (~1 row)

-- TEST: motion-composite-pk-is-temp-table-pk
-- SQL:
EXPLAIN (RAW) SELECT mo.ok, ml.qty FROM mo JOIN ml ON mo.ck = ml.ok;
-- EXPECTED:
╭──────────────────────────╮
│ 1. Query (WHOLE STORAGE) │
╰──────────────────────────╯
''
SELECT "ml"."ok", "ml"."ln", "ml"."bucket_id", "ml"."qty" FROM "ml"
''
plan:
    [0] SCAN TABLE ml (~1048576 rows)
''
╭──────────────────────────╮
│ 2. Query (WHOLE STORAGE) │
╰──────────────────────────╯
''
SELECT "mo"."ok", "ml"."COL_3" as "qty" FROM "mo" INNER JOIN "_tmp_14769272019367435207_0136" as "ml" ON "mo"."ck" = "ml"."COL_0"
''
plan:
    [0] SCAN TABLE mo (~1048576 rows)
        [0] SEARCH TABLE _tmp_14769272019367435207_0136 AS ml USING PRIMARY KEY (COL_0=?) (~10 rows)

-- TEST: motion-pk-without-sharding-key-is-not-temp-table-pk
-- SQL:
EXPLAIN (RAW) SELECT ml.ok, mx.ck FROM ml JOIN mx ON ml.qty = mx.ok;
-- EXPECTED:
╭──────────────────────────╮
│ 1. Query (WHOLE STORAGE) │
╰──────────────────────────╯
''
SELECT "mx"."ok", "mx"."bucket_id", "mx"."ck" FROM "mx"
''
plan:
    [0] SCAN TABLE mx (~1048576 rows)
''
╭──────────────────────────╮
│ 2. Query (WHOLE STORAGE) │
╰──────────────────────────╯
''
SELECT "ml"."ok", "mx"."COL_2" as "ck" FROM "ml" INNER JOIN "_tmp_14929766467347529609_0136" as "mx" ON "ml"."qty" = "mx"."COL_0"
''
plan:
    [0] SCAN TABLE ml (~1048576 rows)
        [0] SCAN TABLE _tmp_14929766467347529609_0136 AS mx (~1048576 rows)

-- TEST: motion-pk-result
-- SQL:
SELECT ml.ok, ml.ln, mo.ck FROM ml JOIN mo ON ml.ok = mo.ok ORDER BY 1, 2;
-- EXPECTED:
1, 1, 10, 1, 2, 10, 2, 1, 20, 3, 1, 30

-- TEST: motion-pk-same-plan-other-source-setup
-- SQL:
DROP TABLE IF EXISTS mv;
CREATE TABLE mv (id INT PRIMARY KEY, v INT);
INSERT INTO mv VALUES (1, 1), (2, 1), (3, 2);

-- TEST: motion-pk-same-plan-other-source-1
-- SQL:
SELECT ok FROM ml WHERE ln IN (SELECT ok AS x FROM mo) ORDER BY 1;
-- EXPECTED:
1, 1, 2, 3

-- TEST: motion-pk-same-plan-other-source-2
-- SQL:
SELECT ok FROM ml WHERE ln IN (SELECT v AS x FROM mv) ORDER BY 1;
-- EXPECTED:
1, 1, 2, 3
