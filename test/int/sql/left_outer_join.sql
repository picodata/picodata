-- TEST-MATRIX: pgproto-1rsX1, pgproto-2rsX1, iproto-2rsX1

-- TEST: test_left_outer_join
-- SQL:
DROP TABLE IF EXISTS arithmetic_space;
DROP TABLE IF EXISTS arithmetic_space2;
DROP TABLE IF EXISTS SPACE1;
DROP TABLE IF EXISTS SPACE2;
CREATE TABLE "SPACE1" (
    yearquarter int,
    a_to string,
    b_to string,
    a_from string,
    b_from string,
    c_by_ab decimal,
    d_by_ab decimal,
    d_c_diff decimal,
    field1 string,
    field2 string,
    primary key(yearquarter, a_to, b_to, a_from, b_from)
);
CREATE TABLE "SPACE2" (
    id int,
    yearquarter int,
    a string,
    b string,
    name string,
    field1 int,
    field2 decimal,
    field3 string,
    field4 int,
    field5 string,
    field6 decimal,
    field7 decimal,
    field8 decimal,
    field9 int,
    count_from int,
    count_to int,
    primary key(id, yearquarter)
);
CREATE TABLE arithmetic_space (id int primary key, a int, b int, c int, d int, e int, f int, boolean_col bool, string_col string, number_col double);
CREATE TABLE arithmetic_space2 ("id" int primary key, a int, b int, c int, d int, e int, f int, boolean_col bool, string_col string, number_col double);
CREATE TABLE null_t ("na" int primary key, "nb" int, "nc" int);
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
INSERT INTO "SPACE1" (
    "yearquarter","a_to","b_to","a_from","b_from",
    "c_by_ab","d_by_ab","d_c_diff","field1","field2"
)
VALUES (1, 'a', 'a', 'a', 'a', 1.0, 1.0, 1.0, 'a', 'a'),
(2, 'a', 'a', 'a', 'a', 2.0, 2.0, 2.0, 'a', 'a'),
(3, 'a', 'a', 'a', 'a', 3.0, 3.0, 3.0, 'a', 'a'),
(4, 'a', 'a', 'a', 'a', 4.0, 4.0, 4.0, 'a', 'a'),
(5, 'a', 'a', 'a', 'a', 5.0, 5.0, 5.0, 'a', 'a'),
(6, 'a', 'a', 'a', 'a', 6.0, 6.0, 6.0, 'a', 'a');
INSERT INTO "SPACE2" (
    "id","yearquarter","a","b","name","field1","field2",
    "field3","field4","field5","field6","field7","field8",
    "field9","count_from","count_to"
)
VALUES (4, 4, 'a', 'a', 'a', 4, 4.0, 'a', 4, 'a', 4.0, 4.0, 4.0, 4, 4, 4),
(5, 5, 'a', 'a', 'a', 5, 5.0, 'a', 5, 'a', 5.0, 5.0, 5.0, 5, 5, 5),
(6, 6, 'a', 'a', 'a', 6, 6.0, 'a', 6, 'a', 6.0, 6.0, 6.0, 6, 6, 6),
(7, 7, 'a', 'a', 'a', 7, 7.0, 'a', 7, 'a', 7.0, 7.0, 7.0, 7, 7, 7),
(8, 8, 'a', 'a', 'a', 8, 8.0, 'a', 8, 'a', 8.0, 8.0, 8.0, 8, 8, 8),
(9, 9, 'a', 'a', 'a', 9, 9.0, 'a', 9, 'a', 9.0, 9.0, 9.0, 9, 9, 9),
(10, 10, 'a', 'a', 'a', 10, 10.0, 'a', 10, 'a', 10.0, 10.0, 10.0, 10, 10, 10);

-- TEST: test_left_join_false_condition
-- SQL:
SELECT * from (select "a" as a from "arithmetic_space") as t1
        left join (select sum("f") as b from "arithmetic_space2") as t2
        on t1.a = t2.b;
-- UNORDERED:
1, null, 1, null, 2, null, 2, null

-- TEST: test_left_join_local_execution-1
-- SQL:
select * from (select "id" as "A" from "arithmetic_space") as "T1"
left outer join (select "id" as "B" from "arithmetic_space2") as "T2"
on "T1"."A" = "T2"."B";
-- UNORDERED:
1, 1,
2, 2,
3, 3,
4, 4

-- TEST: test_left_join_local_execution-2
-- SQL:
explain select * from (select "id" as "A" from "arithmetic_space") as "T1"
left outer join (select "id" as "B" from "arithmetic_space2") as "T2"
on "T1"."A" = "T2"."B";
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Logical plan                                                       
──────────────────────────────────────────────────────────────────────
''
projection ("T1"."A"::int -> "A", "T2"."B"::int -> "B")
  left join on ("T1"."A"::int = "T2"."B"::int)
    scan "T1"
      projection (arithmetic_space.id::int -> "A")
        scan arithmetic_space
    scan "T2"
      projection (arithmetic_space2.id::int -> "B")
        scan arithmetic_space2
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets <= [1-3000]

-- TEST: test_inner_segment_motion-1
-- SQL:
select * from (select "id" as "A" from "arithmetic_space") as "T1"
left join (select "a" as "B" from "arithmetic_space2") as "T2"
on "T1"."A" = "T2"."B";
-- UNORDERED:
1, 1,
1, 1,
2, 2,
2, 2,
3, null,
4, null

-- TEST: test_inner_segment_motion-2
-- SQL:
explain select * from (select "id" as "A" from "arithmetic_space") as "T1"
left join (select "a" as "B" from "arithmetic_space2") as "T2"
on "T1"."A" = "T2"."B";
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Logical plan                                                       
──────────────────────────────────────────────────────────────────────
''
projection ("T1"."A"::int -> "A", "T2"."B"::int -> "B")
  left join on ("T1"."A"::int = "T2"."B"::int)
    scan "T1"
      projection (arithmetic_space.id::int -> "A")
        scan arithmetic_space
    motion [policy: segment([ref("B")]), program: ReshardIfNeeded]
      scan "T2"
        projection (arithmetic_space2.a::int -> "B")
          scan arithmetic_space2
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets <= [1-3000]

-- TEST: test_inner_full_motion-1
-- SQL:
select * from (select "id" as "A" from "arithmetic_space") as "T1"
left join (select "a" as "B" from "arithmetic_space2") as "T2"
on "T1"."A" < "T2"."B";
-- UNORDERED:
1, 2,
1, 2,
2, null,
3, null,
4, null

-- TEST: test_inner_full_motion-2
-- SQL:
explain select * from (select "id" as "A" from "arithmetic_space") as "T1"
left join (select "a" as "B" from "arithmetic_space2") as "T2"
on "T1"."A" < "T2"."B";
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Logical plan                                                       
──────────────────────────────────────────────────────────────────────
''
projection ("T1"."A"::int -> "A", "T2"."B"::int -> "B")
  left join on ("T1"."A"::int < "T2"."B"::int)
    scan "T1"
      projection (arithmetic_space.id::int -> "A")
        scan arithmetic_space
    motion [policy: full, program: ReshardIfNeeded]
      scan "T2"
        projection (arithmetic_space2.a::int -> "B")
          scan arithmetic_space2
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets <= [1-3000]

-- TEST: test_outer_segment_motion
-- SQL:
select * from (select sum("a") / 3 as a from "arithmetic_space") as t1
left join (select "id" as b from "arithmetic_space2") as t2
on t1.a = t2.b;
-- EXPECTED:
2, 2

-- TEST: test_single_dist_outer
-- SQL:
select * from (select sum("a") / 3 as a from "arithmetic_space") as t1
left join (select "id" as b from "arithmetic_space2") as t2
on t1.a < t2.b;
-- UNORDERED:
2, 3, 2, 4

-- TEST: test_single_dist_both
-- SQL:
select * from (select "id" as a from "arithmetic_space") as t1
left join (select "id" as b from "arithmetic_space2") as t2
on t1.a in (select "f" from "arithmetic_space2") or t1.a = 1 and t2.b = 4;
-- UNORDERED:
1, 4, 2, 1, 2, 2, 2, 3, 2, 4, 3, None, 4, None

-- TEST: test_sq_with_full_motion-1
-- SQL:
select * from (select "a" as "A" from "arithmetic_space") as "T1"
left join (select "id" as "B" from "arithmetic_space2") as "T2"
on "T1"."A" in (select "a" + 1 from "arithmetic_space");
-- UNORDERED:
1, null,
1, null,
2, 1,
2, 2,
2, 3,
2, 4,
2, 1,
2, 2,
2, 3,
2, 4

-- TEST: test_sq_with_full_motion-2
-- SQL:
explain select * from (select "a" as "A" from "arithmetic_space") as "T1"
left join (select "id" as "B" from "arithmetic_space2") as "T2"
on "T1"."A" in (select "a" + 1 from "arithmetic_space");
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Logical plan                                                       
──────────────────────────────────────────────────────────────────────
''
projection ("T1"."A"::int -> "A", "T2"."B"::int -> "B")
  left join on ("T1"."A"::int in ROW($0))
    scan "T1"
      projection (arithmetic_space.a::int -> "A")
        scan arithmetic_space
    motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
      scan "T2"
        projection (arithmetic_space2.id::int -> "B")
          scan arithmetic_space2
subquery $0:
  motion [policy: full, program: ReshardIfNeeded]
    scan
      projection (arithmetic_space.a::int + 1::int -> col_1)
        scan arithmetic_space
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets <= [1-3000]

-- TEST: test_sq_with_segment_motion-1
-- SQL:
select * from (select "id" as "A" from "arithmetic_space") as t1
left join (select "id" as "B" from "arithmetic_space2") as t2
on t1."A" in (select "c" from "arithmetic_space");
-- UNORDERED:
1, 1,
1, 2,
1, 3,
1, 4,
2, null,
3, null,
4, null

-- TEST: test_sq_with_segment_motion-2
-- SQL:
explain select * from (select "id" as "A" from "arithmetic_space") as t1
left join (select "id" as "B" from "arithmetic_space2") as t2
on t1."A" in (select "c" from "arithmetic_space");
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Logical plan                                                       
──────────────────────────────────────────────────────────────────────
''
projection (t1."A"::int -> "A", t2."B"::int -> "B")
  left join on (t1."A"::int in ROW($0))
    scan t1
      projection (arithmetic_space.id::int -> "A")
        scan arithmetic_space
    motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
      scan t2
        projection (arithmetic_space2.id::int -> "B")
          scan arithmetic_space2
subquery $0:
  motion [policy: segment([ref(c)]), program: ReshardIfNeeded]
    scan
      projection (arithmetic_space.c::int -> c)
        scan arithmetic_space
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets <= [1-3000]

-- TEST: test_table_with_nulls1
-- SQL:
select * from (select "nb" as a from "null_t") as t1
left join (select "nc" as b from "null_t") as t2
on t1.a = t2.b;
-- UNORDERED:
null, null,
null, null,
null, null,
1, 1,
1, 1,
null, null,

-- TEST: test_table_with_nulls2
-- SQL:
select * from (select "nb" as a from "null_t") as t1
left join (select "nc" as b from "null_t") as t2
on t1.a is not null;
-- UNORDERED:
None, None,
None, None,
None, None,
1, None,
1, 1,
1, 1,
1, 2,
1, 3,
None, None,

-- TEST: test_empty_left_table
-- SQL:
select * from (select "nb" as a from "null_t" where false) as t1
left join (select "nc" as b from "null_t") as t2
on true;
-- EXPECTED:


-- TEST: test_empty_right_table
-- SQL:
select * from (select "nb" as a from "null_t") as t1
left join (select "nc" as b from "null_t" where false) as t2
on true;
-- UNORDERED:
None, None, None, None, None, None, 1, None, None, None

-- TEST: test_groupby_after_join
-- SQL:
select a, count(b) from (select "nb" as a from "null_t") as t1
left join (select "nc" as b from "null_t" where false) as t2
on true
group by a;
-- UNORDERED:
null, 0, 1, 0

-- TEST: test_groupby_under_outer_child
-- SQL:
select * from (select "nb" as a from "null_t" group by "nb") as t1
left join (select "nc" as b from "null_t") as t2
on t1.a = t2.b;
-- UNORDERED:
null, null,
1, 1,
1, 1

-- TEST: test_left_join_customer_query
-- SQL:
SELECT
  sp1."yearquarter",
  sp1."a_to" AS "a",
  sp1."b_to" AS "b",
  sp2."total",
  sp2."sp2_id",
  sp2."name"
FROM
  (select "yearquarter", "a_to", "b_to", "d_by_ab", "c_by_ab", "a_from", "b_from"
  from "SPACE1") AS sp1
  LEFT JOIN (
     SELECT
      sp2_1."id" AS "sp2_id",
      sp2_1."yearquarter" AS "sp2_yearquarter",
      sp2_1."a" AS "sp2_a",
      sp2_1."b" AS "sp2_b",
      sp2_1."field7",
      sp2_1."field6",
      0 AS "total",
      sp2_1."field5",
      sp2_1."name",
      sp2_1."field1",
      sp2_1."field2",
      sp2_1."field3",
      sp2_1."field4",
      sp2_1."field8",
      sp2_1."field9",
      sp2_1."count_from",
      sp2_1."count_to"
    FROM
      "SPACE2" AS sp2_1
  ) AS sp2 ON sp1."a_to" = sp2."sp2_a" AND sp1."b_to" = sp2."sp2_b" AND sp1."yearquarter" = sp2."sp2_yearquarter";
-- UNORDERED:
1, 'a', 'a', null, null, null,
2, 'a', 'a', null, null, null,
3, 'a', 'a', null, null, null,
4, 'a', 'a', 0, 4, 'a',
5, 'a', 'a', 0, 5, 'a',
6, 'a', 'a', 0, 6, 'a'

-- TEST: test_left_multi_join
-- SQL:
SELECT "SPACE1"."yearquarter", "SPACE2"."name" FROM "SPACE1"
LEFT JOIN "SPACE2"
ON "SPACE1"."a_to" = "SPACE2"."a" AND "SPACE1"."b_to" = "SPACE2"."b"
AND "SPACE1"."yearquarter" = "SPACE2"."yearquarter"
LEFT JOIN "SPACE2" as space3
ON "SPACE1"."a_to" = space3."a" AND "SPACE1"."b_to" = space3."b"
WHERE "SPACE2"."yearquarter" = 4;
-- UNORDERED:
4, 'a',
4, 'a',
4, 'a',
4, 'a',
4, 'a',
4, 'a',
4, 'a'

-- TEST: left-join-temp-table-under-aggregate-1
-- SQL:
DROP TABLE IF EXISTS lc;
DROP TABLE IF EXISTS lo;
CREATE TABLE lc (ck int primary key, name string);
CREATE TABLE lo (ok int primary key, ck int, comment string);
INSERT INTO lc VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd');
INSERT INTO lo VALUES (10, 1, 'x'), (11, 1, 'y'), (12, 2, 'special'), (13, 3, 'z'), (14, 3, 'z'), (15, 3, 'z');

-- TEST: left-join-temp-table-under-aggregate-2
-- SQL:
SELECT lc.ck, count(lo.ok) FROM lc LEFT JOIN lo ON lc.ck = lo.ck AND lo.comment <> 'special' GROUP BY lc.ck;
-- UNORDERED:
1, 2,
2, 0,
3, 3,
4, 0

-- TEST: left-join-temp-table-under-aggregate-3
-- SQL:
EXPLAIN (RAW) SELECT lc.ck, count(lo.ok) FROM lc LEFT JOIN lo ON lc.ck = lo.ck GROUP BY lc.ck;
-- EXPECTED:
╭──────────────────────────╮
│ 1. Query (WHOLE STORAGE) │
╰──────────────────────────╯
''
SELECT "lo"."ok", "lo"."bucket_id", "lo"."ck", "lo"."comment" FROM "lo"
''
plan:
    [0] SCAN TABLE lo (~1048576 rows)
''
╭─────────────────────────────────╮
│ 2. Query (DYN-FILTERED STORAGE) │
╰─────────────────────────────────╯
''
SELECT "lc"."ck" as "gr_expr_1", count ("lo"."COL_0"::int) as "count_1" FROM "lc" LEFT JOIN "_tmp_14718029838966826921_0136" as "lo" ON "lc"."ck" = "lo"."COL_2" GROUP BY "lc"."ck"
''
plan:
    [0] SCAN TABLE lc (~1048576 rows)
        [0] SCAN TABLE _tmp_14718029838966826921_0136 AS lo (~262144 rows)
''
╭───────────────────╮
│ 3. Query (ROUTER) │
╰───────────────────╯
''
SELECT "COL_0" as "ck", sum ("COL_1"::int)::int as "col_1" FROM "_tmp_8281761076480623172_1136" GROUP BY "COL_0"
''
plan:
    [0] SCAN TABLE _tmp_8281761076480623172_1136 (~1048576 rows)
    [0] USE TEMP B-TREE FOR GROUP BY

-- TEST: join-temp-table-asterisk
-- SQL:
SELECT * FROM lc JOIN lo ON lc.ck = lo.ck WHERE lo.ok < 12;
-- UNORDERED:
1, 'a', 10, 1, 'x',
1, 'a', 11, 1, 'y'

-- TEST: order-by-temp-table-asterisk
-- SQL:
SELECT * FROM lo ORDER BY ok;
-- EXPECTED:
10, 1, 'x',
11, 1, 'y',
12, 2, 'special',
13, 3, 'z',
14, 3, 'z',
15, 3, 'z'

-- TEST: operand-filters-setup
-- SQL:
DROP TABLE IF EXISTS lf_l;
DROP TABLE IF EXISTS lf_r;
DROP TABLE IF EXISTS lf_g;
CREATE TABLE lf_l (id INT PRIMARY KEY, k INT, op INT);
CREATE TABLE lf_r (id INT PRIMARY KEY, k INT, op INT);
CREATE TABLE lf_g (a INT PRIMARY KEY, b INT) DISTRIBUTED GLOBALLY;
INSERT INTO lf_l VALUES (1, 1, 1), (2, 1, 2), (3, 2, NULL), (4, NULL, 1), (5, 3, 1), (6, 3, 2);
INSERT INTO lf_r VALUES (1, 1, 1), (2, 1, NULL), (3, 2, 2), (4, NULL, 1), (5, 3, 1), (6, 2, 1);
INSERT INTO lf_g VALUES (1, 1), (2, 2), (4, 1);

-- TEST: left-on-inner-side-eq
-- SQL:
SELECT l.id, r.id FROM lf_l AS l LEFT JOIN lf_r AS r ON l.k = r.k AND r.op = 1;
-- UNORDERED:
1, 1,
2, 1,
3, 6,
4, null,
5, 5,
6, 5

-- TEST: left-on-inner-side-in
-- SQL:
SELECT l.id, r.id FROM lf_l AS l LEFT JOIN lf_r AS r ON l.k = r.k AND r.op IN (1, 2);
-- UNORDERED:
1, 1,
2, 1,
3, 3,
3, 6,
4, null,
5, 5,
6, 5

-- TEST: left-on-inner-side-sharding-key-in
-- SQL:
SELECT l.id, r.id FROM lf_l AS l LEFT JOIN lf_r AS r ON l.k = r.k AND r.id IN (1, 6);
-- UNORDERED:
1, 1,
2, 1,
3, 6,
4, null,
5, null,
6, null

-- TEST: left-on-inner-side-in-over-columns
-- SQL:
SELECT l.id, r.id FROM lf_l AS l LEFT JOIN lf_r AS r ON l.k = r.k AND 2 IN (r.id, r.op);
-- UNORDERED:
1, 2,
2, 2,
3, 3,
4, null,
5, null,
6, null

-- TEST: left-on-both-sides-constants
-- SQL:
SELECT l.id, r.id FROM lf_l AS l LEFT JOIN lf_r AS r ON l.k = r.id AND l.op = 1 AND r.op = 2;
-- UNORDERED:
1, null,
2, null,
3, null,
4, null,
5, 3,
6, null

-- TEST: left-on-inner-side-or-null
-- SQL:
SELECT l.id, r.id FROM lf_l AS l LEFT JOIN lf_r AS r ON l.k = r.k AND (r.op = 1 OR r.op IS NULL);
-- UNORDERED:
1, 1,
1, 2,
2, 1,
2, 2,
3, 6,
4, null,
5, 5,
6, 5

-- TEST: left-on-inner-side-with-where
-- SQL:
SELECT l.id, r.id FROM lf_l AS l LEFT JOIN lf_r AS r ON l.k = r.k AND r.op <> 1 WHERE l.op IN (1, 2) OR l.op IS NULL;
-- UNORDERED:
1, null,
2, null,
3, 3,
4, null,
5, null,
6, null

-- TEST: inner-on-and-where-operand-filters
-- SQL:
SELECT l.id, r.id FROM lf_l AS l JOIN lf_r AS r ON l.k = r.k AND r.op IN (1, 2) WHERE l.op = 1;
-- UNORDERED:
1, 1,
5, 5

-- TEST: global-left-join-under-inner-join
-- SQL:
SELECT g.a, r.id, l.id FROM lf_g AS g LEFT JOIN lf_r AS r ON g.a = r.k JOIN lf_l AS l ON r.op = 1 AND g.b = l.op;
-- UNORDERED:
1, 1, 1,
1, 1, 4,
1, 1, 5,
2, 6, 2,
2, 6, 6

-- TEST: left-join-over-values-join-keeps-unmatched-rows
-- SQL:
SELECT v0."COLUMN_1", v1."COLUMN_1", r.id FROM (VALUES (FALSE)) AS v0 JOIN (VALUES (2)) AS v1 ON TRUE LEFT JOIN lf_r AS r ON v0."COLUMN_1" WHERE NOT v0."COLUMN_1";
-- EXPECTED:
false, 2, null

-- TEST: left-join-over-global-values-join-keeps-unmatched-rows
-- SQL:
SELECT g.a, v."COLUMN_1", r.id FROM lf_g AS g JOIN (VALUES (7)) AS v ON TRUE LEFT JOIN lf_r AS r ON g.a = 100 WHERE g.b = 2;
-- EXPECTED:
2, 7, null

-- TEST: left-join-over-global-join-keeps-unmatched-rows
-- SQL:
SELECT g.a, g2.a, r.id FROM lf_g AS g JOIN lf_g AS g2 ON g.a = g2.a LEFT JOIN lf_r AS r ON g.a = 100 WHERE g.b = 2;
-- EXPECTED:
2, 2, null

-- TEST: global-left-join-where-on-inner-side
-- SQL:
SELECT g.a, r.id FROM lf_g AS g LEFT JOIN lf_r AS r ON g.a = r.k WHERE r.id IS NULL;
-- EXPECTED:
4, null

-- TEST: global-left-join-under-inner-join-where-on-inner-side
-- SQL:
SELECT g.a, r.id, l.id FROM lf_g AS g LEFT JOIN lf_r AS r ON g.a = r.k JOIN lf_l AS l ON g.b = l.op WHERE r.id IS NULL;
-- UNORDERED:
4, null, 1,
4, null, 4,
4, null, 5

-- TEST: global-left-join-under-group-by
-- SQL:
SELECT r.op, count(*) FROM lf_g AS g LEFT JOIN lf_r AS r ON g.a = r.k GROUP BY r.op;
-- UNORDERED:
1, 2,
2, 1,
null, 2
