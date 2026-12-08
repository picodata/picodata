-- TEST-MATRIX: pgproto-1rsX1, pgproto-2rsX1, iproto-2rsX1

-- TEST: union1
-- SQL:
DROP TABLE IF EXISTS testing_space;
DROP TABLE IF EXISTS arithmetic_space;
DROP TABLE IF EXISTS arithmetic_space2;
DROP TABLE IF EXISTS "t";
CREATE TABLE testing_space ("id" int primary key, "name" string, "product_units" int);
CREATE TABLE arithmetic_space (id int primary key, a int, b int, c int, d int, e int, f int, boolean_col bool, string_col string, number_col double);
CREATE TABLE arithmetic_space2 ("id" int primary key, a int, b int, c int, d int, e int, f int, boolean_col bool, string_col string, number_col double);
CREATE TABLE null_t ("na" int primary key, "nb" int, "nc" int);
CREATE TABLE "t" ("a" int primary key, "b" int);
CREATE TABLE "g" ("a" int primary key, "b" int) DISTRIBUTED GLOBALLY;
INSERT INTO "testing_space" ("id", "name", "product_units") VALUES
            (1, '123', 1),
            (2, '1', 1),
            (3, '1', 1),
            (4, '2', 2),
            (5, '123', 2),
            (6, '2', 4);
INSERT INTO "arithmetic_space"
("id", "a", "b", "c", "d", "e", "f", "boolean_col", "string_col", "number_col")
VALUES (1, 1, 1, 1, 1, 2, 2, true, 'a', 3.14),
        (2, 1, 2, 1, 2, 2, 2, true, 'a', 2),
        (3, 2, 3, 1, 2, 2, 2, true, 'c', 3.14),
        (4, 2, 3, 1, 1, 2, 2, true, 'c', 2.14);
INSERT INTO "arithmetic_space2"
("id", "a", "b", "c", "d", "e", "f", "boolean_col", "string_col", "number_col")
VALUES
    (1, 2, 1, 1, 1, 2, 2, true, 'a', 3.1415),
    (2, 2, 2, 1, 3, 2, 2, false, 'a', 3.1415),
    (3, 1, 1, 1, 1, 2, 2, false, 'b', 2.718),
    (4, 1, 1, 1, 1, 2, 2, true, 'b', 2.717);
INSERT INTO "null_t"
("na", "nb", "nc")
VALUES
    (1, null, 1),
    (2, null, null),
    (3, null, 3),
    (4, 1, 2),
    (5, null, 1);

-- TEST: test_union_under_insert1-1
-- SQL:
insert into t
select id, a from arithmetic_space
union
select id, a from arithmetic_space
union
select id, a from arithmetic_space;

-- TEST: test_union_under_insert1-2
-- SQL:
SELECT * FROM t ORDER BY 1;
-- EXPECTED:
1, 1, 2, 1, 3, 2, 4, 2

-- TEST: test_union_under_insert1-3
-- SQL:
DELETE FROM t;

-- TEST: test_union_under_insert2-1
-- SQL:
insert into t
select * from (values (100, 200))
union
select * from (values (100, 200), (200, 100));

-- TEST: test_union_under_insert2-2
-- SQL:
SELECT * FROM t ORDER BY 1;
-- EXPECTED:
100, 200, 200, 100

-- TEST: test_union_under_insert2-3
-- SQL:
DELETE FROM t;

-- TEST: test_union_removes_duplicates-1
-- SQL:
select "name"
from "testing_space"
union all
select null from "testing_space" where false order by 1;
-- EXPECTED:
'1', '1', '123', '123', '2', '2'

-- TEST: test_union_removes_duplicates-2
-- SQL:
select "name"
from "testing_space"
union
select null from "testing_space" where false order by 1;
-- EXPECTED:
'1', '123', '2'

-- TEST: test_union_seg_vs_single
-- SQL:
select "a"
from "arithmetic_space"
union
select sum("a") / 3 from "arithmetic_space" order by 1;
-- EXPECTED:
1, 2

-- TEST: test_union_seg_vs_any
-- SQL:
select "a", "b"
from "arithmetic_space"
union
select "a" + 1 - 1, "b" from "arithmetic_space" order by 1;
-- EXPECTED:
1, 1, 1, 2, 2, 3

-- TEST: test_multi_union
-- SQL:
select * from (
    select "a"
    from "arithmetic_space"
    union
    select "a" from "arithmetic_space"
) union
select "product_units" from "testing_space" order by 1;
-- EXPECTED:
1, 2, 4

-- TEST: test_union_diff_types
-- SQL:
select "a"
from "arithmetic_space"
union
select 'kek' || "name" from "testing_space";
-- ERROR:
Unable to unify inconsistent types: Integer and String

-- TEST: test_union_empty_children
-- SQL:
select "a"
from "arithmetic_space" where false
union
select "id" from "testing_space"
where false;
-- EXPECTED:

-- TEST: test_union_with_window_func
-- SQL:
select row_number() over () from t union select 1;
-- EXPECTED:
1

-- TEST: test_union_with_named_window
-- SQL:
select count(*) over win from t WINDOW win as () union select 1;
-- EXPECTED:
1

-- TEST: test_explain_union_with_window_func
-- SQL:
explain select row_number() over () from t union select 1;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Logical plan                                                       
──────────────────────────────────────────────────────────────────────
''
motion [policy: full, program: RemoveDuplicates]
  union
    projection (row_number() over () -> col_1)
      motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
        projection (t.a::int -> a)
          scan t
    projection (1::int -> col_1)
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets <= [1-3000]

-- TEST: test_explain_union_with_named_window
-- SQL:
explain select count(*) over win from t WINDOW win as () union select 1;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Logical plan                                                       
──────────────────────────────────────────────────────────────────────
''
motion [policy: full, program: RemoveDuplicates]
  union
    projection (count(*) over () -> col_1)
      motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
        projection (t.a::int -> a)
          scan t
    projection (1::int -> col_1)
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets <= [1-3000]

-- TEST: test_union_all_with_window_func
-- SQL:
select row_number() over () from t union all select 1;
-- EXPECTED:
1

-- TEST: test_explain_union_all_with_window_func
-- SQL:
explain select row_number() over () from t union all select 1;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Logical plan                                                       
──────────────────────────────────────────────────────────────────────
''
union all
  projection (row_number() over () -> col_1)
    motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
      projection (t.a::int -> a)
        scan t
  projection (1::int -> col_1)
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets <= [1-3000]

-- TEST: explain-union-global-sharded-1
-- SKIP_FOR: 1rsX1
-- SQL:
EXPLAIN (RAW, BUCKETS)
SELECT * FROM t UNION ALL SELECT * FROM g;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭──────────────────────────────────────────╮
│ 1.1. Query (CONST-FILTERED STORAGE, 1/2) │
╰──────────────────────────────────────────╯
''
SELECT "t"."a", "t"."b" FROM "t" UNION ALL SELECT * FROM ( SELECT * FROM "g" ) WHERE true
''
plan:
    [1] SCAN TABLE t (~1048576 rows)
    [2] SCAN TABLE g (~1048576 rows)
    [0] COMPOUND SUBQUERIES 1 AND 2 (UNION ALL)
''
buckets <= [1-3000]
''
╭──────────────────────────────────────────╮
│ 1.2. Query (CONST-FILTERED STORAGE, 1/2) │
╰──────────────────────────────────────────╯
''
SELECT "t"."a", "t"."b" FROM "t" UNION ALL SELECT * FROM ( SELECT * FROM "g" ) WHERE false
''
plan:
    [1] SCAN TABLE t (~1048576 rows)
    [2] SCAN TABLE g (~1048576 rows)
    [0] COMPOUND SUBQUERIES 1 AND 2 (UNION ALL)
''
buckets <= [1-3000]
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets <= [1-3000]

-- TEST: explain-union-global-sharded-2
-- SKIP_FOR: 1rsX1
-- SQL:
EXPLAIN (RAW, BUCKETS)
SELECT * FROM t WHERE a = 1 UNION ALL SELECT * FROM g;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭────────────────────────────────────────╮
│ 1. Query (CONST-FILTERED STORAGE, 1/2) │
╰────────────────────────────────────────╯
''
SELECT "t"."a", "t"."b" FROM "t" WHERE "t"."a" = 1::int UNION ALL SELECT * FROM ( SELECT * FROM "g" ) WHERE true
''
plan:
    [1] SEARCH TABLE t USING PRIMARY KEY (a=?) (~1 row)
    [2] SCAN TABLE g (~1048576 rows)
    [0] COMPOUND SUBQUERIES 1 AND 2 (UNION ALL)
''
buckets = [1934]
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets = [1934]

-- TEST: explain-union-global-sharded-3
-- SKIP_FOR: 1rsX1
-- SQL:
EXPLAIN (RAW, BUCKETS)
SELECT * FROM t WHERE a = 1 and a = 2 UNION ALL SELECT * FROM g;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭───────────────────╮
│ 1. Query (ROUTER) │
╰───────────────────╯
''
SELECT "t"."a", "t"."b" FROM "t" WHERE "t"."a" = 1::int and "t"."a" = 2::int UNION ALL SELECT * FROM ( SELECT * FROM "g" ) WHERE true
''
plan:
    [1] SEARCH TABLE t USING PRIMARY KEY (a=?) (~1 row)
    [2] SCAN TABLE g (~1048576 rows)
    [0] COMPOUND SUBQUERIES 1 AND 2 (UNION ALL)
''
buckets = any
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets = any

-- TEST: explain-union-global-sharded-4
-- SKIP_FOR: 1rsX1
-- SQL:
EXPLAIN (RAW, BUCKETS, VERBOSE)
SELECT * FROM t WHERE a in (1, 2, 3, 4, 5, 6, 7, 8, 9, 10) UNION ALL SELECT * FROM g;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭──────────────────────────────────────────╮
│ 1.1. Query (CONST-FILTERED STORAGE, 1/2) │
╰──────────────────────────────────────────╯
''
SELECT "t"."a", "t"."b" FROM "t" WHERE "t"."a" in ( 1::int, 2::int, 3::int, 4::int, 5::int, 6::int, 7::int, 8::int, 9::int, 10::int ) UNION ALL SELECT * FROM ( SELECT * FROM "g" ) WHERE true
''
plan:
    [1] SEARCH TABLE t USING PRIMARY KEY (a=?) (~10 rows)
    [1] EXECUTE LIST SUBQUERY 2
    [2] SCAN TABLE g (~1048576 rows)
    [0] COMPOUND SUBQUERIES 1 AND 2 (UNION ALL)
''
buckets <= [1-3000]
''
╭──────────────────────────────────────────╮
│ 1.2. Query (CONST-FILTERED STORAGE, 1/2) │
╰──────────────────────────────────────────╯
''
SELECT "t"."a", "t"."b" FROM "t" WHERE "t"."a" in ( 1::int, 2::int, 3::int, 4::int, 5::int, 6::int, 7::int, 8::int, 9::int, 10::int ) UNION ALL SELECT * FROM ( SELECT * FROM "g" ) WHERE false
''
plan:
    [1] SEARCH TABLE t USING PRIMARY KEY (a=?) (~10 rows)
    [1] EXECUTE LIST SUBQUERY 2
    [2] SCAN TABLE g (~1048576 rows)
    [0] COMPOUND SUBQUERIES 1 AND 2 (UNION ALL)
''
buckets <= [1-3000]
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets = [219, 626, 799, 1410, 1860, 1934, 1958, 2564, 2752, 2852]

-- TEST: explain-union-global-sharded-5
-- SKIP_FOR: 1rsX1
-- SQL:
EXPLAIN (RAW, BUCKETS)
SELECT * FROM t WHERE a IN (SELECT MIN(a) FROM t) UNION ALL SELECT * FROM g;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭──────────────────────────╮
│ 1. Query (WHOLE STORAGE) │
╰──────────────────────────╯
''
SELECT min ("t"."a"::int) as "min_1" FROM "t"
''
plan:
    [0] SCAN TABLE t (~1048576 rows)
''
buckets <= [1-3000]
''
╭───────────────────╮
│ 2. Query (ROUTER) │
╰───────────────────╯
''
SELECT min ("COL_0") as "col_1" FROM "_tmp_3568056541852340519_0136"
''
plan:
    [0] SEARCH TABLE _tmp_3568056541852340519_0136 USING PRIMARY KEY (~1048576 rows)
''
buckets = any
''
╭───────────────────────────────────────────╮
│ 3.1. Query (DYN-FILTERED STORAGE, <= 1/2) │
╰───────────────────────────────────────────╯
''
SELECT "t"."a", "t"."b" FROM "t" WHERE "t"."a" in ( SELECT "COL_0" FROM "_tmp_17053279730006039063_1136" ) UNION ALL SELECT * FROM ( SELECT * FROM "g" ) WHERE true
''
plan:
    [1] SEARCH TABLE t USING PRIMARY KEY (a=?) (~24 rows)
    [1] EXECUTE LIST SUBQUERY 2
    [2] SCAN TABLE _tmp_17053279730006039063_1136 (~1048576 rows)
    [3] SCAN TABLE g (~1048576 rows)
    [0] COMPOUND SUBQUERIES 1 AND 3 (UNION ALL)
''
buckets <= [1-3000]
''
╭──────────────────────────────────────────╮
│ 3.2. Query (CONST-FILTERED STORAGE, 1/2) │
╰──────────────────────────────────────────╯
''
SELECT "t"."a", "t"."b" FROM "t" WHERE "t"."a" in ( SELECT "COL_0" FROM "_tmp_17053279730006039063_1136" ) UNION ALL SELECT * FROM ( SELECT * FROM "g" ) WHERE false
''
plan:
    [1] SEARCH TABLE t USING PRIMARY KEY (a=?) (~24 rows)
    [1] EXECUTE LIST SUBQUERY 2
    [2] SCAN TABLE _tmp_17053279730006039063_1136 (~1048576 rows)
    [3] SCAN TABLE g (~1048576 rows)
    [0] COMPOUND SUBQUERIES 1 AND 3 (UNION ALL)
''
buckets <= [1-3000]
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets <= [1-3000]

-- TEST: explain-union-global-sharded-6
-- SKIP_FOR: 1rsX1
-- SQL:
EXPLAIN (RAW, BUCKETS)
SELECT * FROM t WHERE a = 5 and a IN (SELECT MIN(a) FROM t) UNION ALL SELECT * FROM g;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭──────────────────────────╮
│ 1. Query (WHOLE STORAGE) │
╰──────────────────────────╯
''
SELECT min ("t"."a"::int) as "min_1" FROM "t"
''
plan:
    [0] SCAN TABLE t (~1048576 rows)
''
buckets <= [1-3000]
''
╭───────────────────╮
│ 2. Query (ROUTER) │
╰───────────────────╯
''
SELECT min ("COL_0") as "col_1" FROM "_tmp_3568056541852340519_0136"
''
plan:
    [0] SEARCH TABLE _tmp_3568056541852340519_0136 USING PRIMARY KEY (~1048576 rows)
''
buckets = any
''
╭─────────────────────────────────────────╮
│ 3. Query (DYN-FILTERED STORAGE, <= 1/2) │
╰─────────────────────────────────────────╯
''
SELECT "t"."a", "t"."b" FROM "t" WHERE "t"."a" = 5::int and "t"."a" in ( SELECT "COL_0" FROM "_tmp_6133290239595912336_1136" ) UNION ALL SELECT * FROM ( SELECT * FROM "g" ) WHERE true
''
plan:
    [1] SEARCH TABLE t USING PRIMARY KEY (a=?) (~1 row)
    [1] EXECUTE LIST SUBQUERY 2
    [2] SCAN TABLE _tmp_6133290239595912336_1136 (~1048576 rows)
    [3] SCAN TABLE g (~1048576 rows)
    [0] COMPOUND SUBQUERIES 1 AND 3 (UNION ALL)
''
buckets <= [219]
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets <= [1-3000]

-- TEST: union-global-flag-1
-- SQL:
DROP TABLE IF EXISTS sh;
DROP TABLE IF EXISTS gl;
CREATE TABLE sh (a INT PRIMARY KEY, b INT);
CREATE TABLE gl (a INT PRIMARY KEY, b INT) DISTRIBUTED GLOBALLY;
INSERT INTO sh VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60);
INSERT INTO gl VALUES (1, 1), (2, 1), (3, 2);

-- TEST: union-global-flag-2
-- SQL:
SELECT * FROM (SELECT count(*), 0 FROM gl UNION ALL SELECT a, b FROM sh) AS q ORDER BY 1, 2;
-- EXPECTED:
1, 10, 2, 20, 3, 0, 3, 30, 4, 40, 5, 50, 6, 60

-- TEST: union-global-flag-3
-- SQL:
SELECT * FROM (SELECT b, count(*) FROM gl GROUP BY b UNION ALL SELECT a, b FROM sh) AS q ORDER BY 1, 2;
-- EXPECTED:
1, 2, 1, 10, 2, 1, 2, 20, 3, 30, 4, 40, 5, 50, 6, 60

-- TEST: union-global-flag-4
-- SQL:
WITH c AS (SELECT a, b FROM gl)
SELECT * FROM (
    SELECT sh.a, c.b FROM sh JOIN c ON sh.a = c.a UNION ALL SELECT a, b FROM c
) AS q ORDER BY 1, 2;
-- EXPECTED:
1, 1, 1, 1, 2, 1, 2, 1, 3, 2, 3, 2

-- TEST: union-global-flag-5
-- SQL:
SELECT * FROM (
    SELECT gl.a, g2.b FROM gl LEFT JOIN gl AS g2 ON g2.a = gl.b UNION ALL SELECT a, b FROM sh
) AS q ORDER BY 1, 2;
-- EXPECTED:
1, 1, 1, 10, 2, 1, 2, 20, 3, 1, 3, 30, 4, 40, 5, 50, 6, 60

-- TEST: union-global-flag-6
-- SQL:
SELECT * FROM (
    SELECT sum(1 / q.n) FROM (SELECT count(*) AS n FROM gl) AS q UNION ALL SELECT a FROM sh
) AS r ORDER BY 1;
-- EXPECTED:
0, 1, 2, 3, 4, 5, 6

-- TEST: union-global-flag-7
-- SQL:
DROP TABLE IF EXISTS gla;
CREATE TABLE gla (a INT PRIMARY KEY, arr INT[]) DISTRIBUTED GLOBALLY;
INSERT INTO gla VALUES (1, ARRAY[10, 20]), (3, ARRAY[30]);

-- TEST: union-global-flag-8
-- SQL:
SELECT * FROM (
    SELECT gl.a, u.value FROM gl JOIN gla ON gla.a = gl.a JOIN unnest(gla.arr) u ON true
    UNION ALL SELECT a, b FROM sh
) AS q ORDER BY 1, 2;
-- EXPECTED:
1, 10, 1, 10, 1, 20, 2, 20, 3, 30, 3, 30, 4, 40, 5, 50, 6, 60

-- TEST: union-global-flag-9
-- SKIP_FOR: 1rsX1
-- SQL:
EXPLAIN (RAW)
SELECT gl.a, u.value FROM gl JOIN gla ON gla.a = gl.a JOIN unnest(gla.arr) u ON true
UNION ALL SELECT a, b FROM sh;
-- EXPECTED:
╭──────────────────────────────────────────╮
│ 1.1. Query (CONST-FILTERED STORAGE, 1/2) │
╰──────────────────────────────────────────╯
''
SELECT * FROM ( SELECT "gl"."a", "u"."VALUE"::int as "value" FROM "gl" INNER JOIN "gla" ON "gla"."a" = "gl"."a" INNER JOIN unnest ("gla"."arr") as "u" ON true::bool ) WHERE true UNION ALL SELECT "sh"."a", "sh"."b" FROM "sh"
''
plan:
    [1] SCAN TABLE gl (~1048576 rows)
        [1] SEARCH TABLE gla USING PRIMARY KEY (a=?) (~1 row)
            [1] SCAN TABLE UNNEST AS u (~96 rows)
    [2] SCAN TABLE sh (~1048576 rows)
    [0] COMPOUND SUBQUERIES 1 AND 2 (UNION ALL)
''
╭──────────────────────────────────────────╮
│ 1.2. Query (CONST-FILTERED STORAGE, 1/2) │
╰──────────────────────────────────────────╯
''
SELECT * FROM ( SELECT "gl"."a", "u"."VALUE"::int as "value" FROM "gl" INNER JOIN "gla" ON "gla"."a" = "gl"."a" INNER JOIN unnest ("gla"."arr") as "u" ON true::bool ) WHERE false UNION ALL SELECT "sh"."a", "sh"."b" FROM "sh"
''
plan:
    [1] SCAN TABLE gl (~1048576 rows)
        [1] SEARCH TABLE gla USING PRIMARY KEY (a=?) (~1 row)
            [1] SCAN TABLE UNNEST AS u (~96 rows)
    [2] SCAN TABLE sh (~1048576 rows)
    [0] COMPOUND SUBQUERIES 1 AND 2 (UNION ALL)

-- TEST: union-global-flag-10
-- SQL:
DROP TABLE IF EXISTS sha;
CREATE TABLE sha (a INT PRIMARY KEY, arr INT[]);
INSERT INTO sha VALUES (2, ARRAY[40]);

-- TEST: union-global-flag-11
-- SQL:
SELECT * FROM (SELECT a, arr FROM gla UNION ALL SELECT a, arr FROM sha) AS q ORDER BY 1;
-- EXPECTED:
1, [10, 20], 2, [40], 3, [30]

-- TEST: union-global-flag-12
-- SQL:
SELECT * FROM (
    SELECT sum(1 / q.n)
    FROM (SELECT count(*) AS n FROM gl WHERE a IN (SELECT a FROM sh)) AS q
    UNION ALL SELECT a FROM sh
) AS r ORDER BY 1;
-- EXPECTED:
0, 1, 2, 3, 4, 5, 6

-- TEST: union-global-flag-13
-- SQL:
SELECT * FROM (
    SELECT q.n
    FROM (SELECT count(*) AS n FROM gl WHERE a IN (SELECT a FROM sh)) AS q
    WHERE 3 / q.n > 0
    UNION ALL SELECT a FROM sh
) AS r ORDER BY 1;
-- EXPECTED:
1, 2, 3, 3, 4, 5, 6

-- TEST: union-global-flag-14
-- SQL:
SELECT * FROM (SELECT b FROM gl UNION SELECT a + 10 FROM sh) AS q ORDER BY 1;
-- EXPECTED:
1, 2, 11, 12, 13, 14, 15, 16

-- TEST: union-global-flag-15
-- SQL:
SELECT * FROM (
    SELECT count(*) FROM gl WHERE a IN (SELECT a FROM sh)
    UNION SELECT a + 10 FROM sh
) AS q ORDER BY 1;
-- EXPECTED:
3, 11, 12, 13, 14, 15, 16

-- TEST: union-global-flag-16
-- SQL:
SELECT * FROM (
    SELECT a FROM sh UNION ALL SELECT a FROM gl UNION ALL SELECT b FROM gl
) AS q ORDER BY 1;
-- EXPECTED:
1, 1, 1, 1, 2, 2, 2, 3, 3, 4, 5, 6

-- TEST: union-global-flag-17
-- SQL:
DROP TABLE IF EXISTS shi;
CREATE TABLE shi (a INT PRIMARY KEY);
INSERT INTO shi SELECT a FROM gl UNION ALL SELECT a + 10 FROM sh;

-- TEST: union-global-flag-18
-- SQL:
SELECT a FROM shi ORDER BY 1;
-- EXPECTED:
1, 2, 3, 11, 12, 13, 14, 15, 16

-- TEST: union-global-flag-19
-- SQL:
DELETE FROM shi;
INSERT INTO shi
SELECT count(*) FROM gl WHERE a IN (SELECT a FROM sh) UNION ALL SELECT a + 10 FROM sh;

-- TEST: union-global-flag-20
-- SQL:
SELECT a FROM shi ORDER BY 1;
-- EXPECTED:
3, 11, 12, 13, 14, 15, 16
