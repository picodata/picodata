-- TEST-MATRIX: pgproto-1rsX1, pgproto-2rsX1, iproto-2rsX1

-- TEST: init
-- SQL:
CREATE TABLE t1 (a INT PRIMARY KEY, b INT ARRAY);

-- TEST: invalid-primary-key
-- SQL:
CREATE TABLE t (a INT ARRAY PRIMARY KEY);
-- ERROR:
ARRAY columns are not indexable

-- TEST: insert-base
-- SQL:
INSERT INTO t1 VALUES (1, ARRAY[1, 2, 3]);

-- TEST: insert-empty
-- SQL:
INSERT INTO t1 VALUES (2, ARRAY[]);

-- TEST: insert-null
-- SQL:
INSERT INTO t1 VALUES (3, NULL);

-- TEST: insert-null-array
-- SQL:
INSERT INTO t1 VALUES (4, ARRAY[NULL]);

-- TEST: insert-mixed-text
-- SQL:
INSERT INTO t1 VALUES (5, ARRAY['3', 2, 1]);

-- TEST: insert-mixed-decimal
-- SQL:
INSERT INTO t1 VALUES (6, ARRAY[3., 2, 1]);
-- ERROR:
column at position 2 is of type int[], but expression is of type numeric[]

-- TEST: insert-scalar-decimal
-- SQL:
INSERT INTO t1 VALUES (6., NULL);
-- ERROR:
column at position 1 is of type int, but expression is of type numeric

-- TEST: insert-mixed-double
-- SQL:
INSERT INTO t1 VALUES (7, ARRAY[3::double, 2, 1]);
-- ERROR:
column at position 2 is of type int[], but expression is of type double[]

-- TEST: insert-scalar-double
-- SQL:
INSERT INTO t1 VALUES (7::double, NULL);
-- ERROR:
column at position 1 is of type int, but expression is of type double

-- TEST: insert-mixed
-- SQL:
INSERT INTO t1 VALUES (8, ARRAY[3::numeric, '2', 1::double]);
-- ERROR:
column at position 2 is of type int[], but expression is of type numeric[]

-- TEST: insert-text
-- SQL:
INSERT INTO t1 VALUES (9, ARRAY[1, 2, 'hello']);
-- ERROR:
consider using explicit type casts

-- TEST: insert-text-num
-- SQL:
INSERT INTO t1 VALUES (10, ARRAY['0']);

-- TEST: insert-nested-array-rejected
-- SQL:
INSERT INTO t1 VALUES (11, ARRAY[ARRAY[1]]);
-- ERROR:
nested arrays are not supported

-- TEST: insert-bool-array-into-int
-- SQL:
INSERT INTO t1 VALUES (12, ARRAY[true, false]);
-- ERROR:
column at position 2 is of type int[], but expression is of type bool[]

-- TEST: insert-scalar-int-into-array
-- SQL:
INSERT INTO t1 VALUES (13, 1);
-- ERROR:
column at position 2 is of type int\[\], but expression is of type int

-- TEST: insert-array-with-null-element
-- SQL:
INSERT INTO t1 VALUES (14, ARRAY[1, NULL, 3]);

-- TEST: insert-multi-row
-- SQL:
INSERT INTO t1 VALUES (15, ARRAY[1, 2]), (16, ARRAY['3', '4']);

-- TEST: insert-multi-row-mismatch
-- SQL:
INSERT INTO t1 VALUES (17, ARRAY[1, 2]), (18, ARRAY[1.5, 2.5]);
-- ERROR:
column at position 2 is of type int[], but expression is of type decimal[]

-- TEST: select-index-not-null
-- SQL:
SELECT b[b[1]] FROM t1 WHERE b IS NOT NULL ORDER BY 1;
-- EXPECTED:
None, None, None, None, 1, 1, 1, 1

-- TEST: select-index-expression
-- SQL:
SELECT b[1]+4 FROM t1 WHERE a = 5;
-- EXPECTED:
7

-- TEST: init-dbl
-- SQL:
CREATE TABLE t_dbl (a INT PRIMARY KEY, b DOUBLE ARRAY);

-- TEST: dbl-int-literals-coerced
-- SQL:
INSERT INTO t_dbl VALUES (1, ARRAY[1, 2, 3]);

-- TEST: dbl-numeric-literal-coerced
-- SQL:
INSERT INTO t_dbl VALUES (2, ARRAY[1.5, 2.5]);

-- TEST: dbl-mixed-int-numeric
-- SQL:
INSERT INTO t_dbl VALUES (3, ARRAY[1, 2.5, 3]);

-- TEST: dbl-text-coerced
-- SQL:
INSERT INTO t_dbl VALUES (4, ARRAY['1.5', '2.5']);

-- TEST: dbl-text-unparseable
-- SQL:
INSERT INTO t_dbl VALUES (5, ARRAY['hello']);
-- ERROR:
consider using explicit type casts

-- TEST: dbl-bool-rejected
-- SQL:
INSERT INTO t_dbl VALUES (6, ARRAY[true]);
-- ERROR:
column at position 2 is of type double[], but expression is of type bool[]

-- TEST: init-dec
-- SQL:
CREATE TABLE t_dec (a INT PRIMARY KEY, b DECIMAL ARRAY);

-- TEST: dec-int-literals-coerced
-- SQL:
INSERT INTO t_dec VALUES (1, ARRAY[1, 2, 3]);

-- TEST: dec-mixed-int-numeric
-- SQL:
INSERT INTO t_dec VALUES (2, ARRAY[1, 2.5, 3]);

-- TEST: dec-double-rejected
-- SQL:
INSERT INTO t_dec VALUES (3, ARRAY[1::double, 2::double]);

-- TEST: init-txt
-- SQL:
CREATE TABLE t_txt (a INT PRIMARY KEY, b TEXT ARRAY);

-- TEST: txt-base
-- SQL:
INSERT INTO t_txt VALUES (1, ARRAY['hello', 'world']);

-- TEST: txt-int-rejected
-- SQL:
INSERT INTO t_txt VALUES (2, ARRAY[1, 2, 3]);
-- ERROR:
column at position 2 is of type text[], but expression is of type int[]

-- TEST: txt-mixed-text-int-rejected
-- SQL:
INSERT INTO t_txt VALUES (3, ARRAY['hi', 1]);
-- ERROR:
consider using explicit type casts

-- TEST: init-bool-tbl
-- SQL:
CREATE TABLE t_bool (a INT PRIMARY KEY, b BOOL ARRAY);

-- TEST: bool-base
-- SQL:
INSERT INTO t_bool VALUES (1, ARRAY[true, false, true]);

-- TEST: bool-text-coerced
-- SQL:
INSERT INTO t_bool VALUES (2, ARRAY['true', 'false']);

-- TEST: bool-text-unparseable
-- SQL:
INSERT INTO t_bool VALUES (3, ARRAY['maybe']);
-- ERROR:
consider using explicit type casts

-- TEST: bool-int-rejected
-- SQL:
INSERT INTO t_bool VALUES (4, ARRAY[1, 0]);
-- ERROR:
column at position 2 is of type bool[], but expression is of type int[]

-- TEST: init-dt
-- SQL:
CREATE TABLE t_dt (a INT PRIMARY KEY, b DATETIME ARRAY);

-- TEST: dt-text-coerced
-- SQL:
INSERT INTO t_dt VALUES (1, ARRAY['2025-05-27T00:00:00Z']);

-- TEST: dt-text-unparseable
-- SQL:
INSERT INTO t_dt VALUES (2, ARRAY['not a date']);
-- ERROR:
consider using explicit type casts

-- TEST: dt-int-rejected
-- SQL:
INSERT INTO t_dt VALUES (3, ARRAY[1, 2]);
-- ERROR:
column at position 2 is of type datetime[], but expression is of type int[]

-- TEST: init-uu
-- SQL:
CREATE TABLE t_uu (a INT PRIMARY KEY, b UUID ARRAY);

-- TEST: uu-text-coerced
-- SQL:
INSERT INTO t_uu VALUES (1, ARRAY['11111111-1111-1111-1111-111111111111']);

-- TEST: uu-text-unparseable
-- SQL:
INSERT INTO t_uu VALUES (2, ARRAY['not a uuid']);
-- ERROR:
consider using explicit type casts

-- TEST: uu-int-rejected
-- SQL:
INSERT INTO t_uu VALUES (3, ARRAY[1]);
-- ERROR:
column at position 2 is of type uuid[], but expression is of type int[]

-- TEST: uint-array-rejected
-- SQL:
CREATE TABLE t_uint (a INT PRIMARY KEY, b UNSIGNED[]);
-- ERROR:
unsupported type: unsigned cannot be used as an array element type

-- TEST: empty-into-dbl
-- SQL:
INSERT INTO t_dbl VALUES (90, ARRAY[]);

-- TEST: empty-into-txt
-- SQL:
INSERT INTO t_txt VALUES (90, ARRAY[]);

-- TEST: empty-into-bool
-- SQL:
INSERT INTO t_bool VALUES (90, ARRAY[]);

-- TEST: null-elem-into-bool
-- SQL:
INSERT INTO t_bool VALUES (91, ARRAY[NULL]);

-- TEST: null-elem-into-dt
-- SQL:
INSERT INTO t_dt VALUES (91, ARRAY[NULL]);

-- TEST: index-arith-add
-- SQL:
SELECT b[1]+b[3] FROM t1 WHERE a = 1;
-- EXPECTED:
4

-- TEST: index-arith-sub
-- SQL:
SELECT b[1]-b[2] FROM t1 WHERE a = 5;
-- EXPECTED:
1

-- TEST: index-arith-mul
-- SQL:
SELECT b[2]*b[3] FROM t1 WHERE a = 1;
-- EXPECTED:
6

-- TEST: index-plus-column
-- SQL:
SELECT a+b[1] FROM t1 WHERE a = 16;
-- EXPECTED:
19

-- TEST: index-dynamic-index
-- SQL:
SELECT b[a]+10 FROM t1 WHERE a = 1;
-- EXPECTED:
11

-- TEST: index-null-element
-- SQL:
SELECT b[2]+1 FROM t1 WHERE a = 14;
-- EXPECTED:
None

-- TEST: index-out-of-bounds
-- SQL:
SELECT b[5]+1 FROM t1 WHERE a = 1;
-- EXPECTED:
None

-- TEST: index-literal-empty-arith
-- SQL:
SELECT array[][1] + 100;
-- EXPECTED:
None

-- TEST: index-literal-nonempty-arith
-- SQL:
SELECT array[1, 2][1] + 100;
-- EXPECTED:
101

-- TEST: index-literal-nonempty-arith-2
-- SQL:
SELECT array[1, 2][1] + 100.5;
-- EXPECTED:
101.5

-- TEST: array-literal-text-key-1
-- SQL:
select array[10, 20]['1'] * 5.5;
-- EXPECTED:
55

-- TEST: array-literal-text-key-2
-- SQL:
select array[10, 20]['1'::text] * 5.5;
-- EXPECTED:
55

-- TEST: array-literal-computed-text-key-1
-- SQL:
select array[10, 20][array['1'][1]] * 5.5;
-- EXPECTED:
55

-- TEST: array-literal-computed-int-key-1
-- SQL:
select array[10, 20]['0' + 1] * 5.5;
-- EXPECTED:
55

-- TEST: array-literal-computed-int-key-2
-- SQL:
select array[10, 20][(SELECT '1' * 1)] * 5.5;
-- EXPECTED:
55

-- TEST: index-init-clean
-- SQL:
CREATE TABLE t_idx (a INT PRIMARY KEY, b INT ARRAY);

-- TEST: index-fill-clean
-- SQL:
INSERT INTO t_idx VALUES (1, ARRAY[10, 20, 30]), (2, ARRAY[5, 15]), (3, ARRAY[7, 8, 9]);

-- TEST: index-filter-eq
-- SQL:
SELECT a FROM t_idx WHERE b[1] = 5 ORDER BY a;
-- EXPECTED:
2

-- TEST: index-filter-cmp
-- SQL:
SELECT a FROM t_idx WHERE b[1] > 6 ORDER BY a;
-- EXPECTED:
1, 3

-- TEST: index-order-by
-- SQL:
SELECT a, b[1] FROM t_idx ORDER BY 2;
-- EXPECTED:
2, 5, 3, 7, 1, 10

-- TEST: index-aggregate-sum
-- SQL:
SELECT sum(b[1]) FROM t1 WHERE a IN (1, 15, 16);
-- EXPECTED:
5

-- TEST: index-double-arith
-- SQL:
SELECT b[1]+b[2] FROM t_dbl WHERE a = 2;
-- EXPECTED:
4.0

-- TEST: index-double-mul
-- SQL:
SELECT b[2]*b[2] FROM t_dbl WHERE a = 2;
-- EXPECTED:
6.25

-- TEST: index-decimal-arith
-- SQL:
SELECT b[2]+b[3] FROM t_dec WHERE a = 1;
-- EXPECTED:
5

-- TEST: index-decimal-frac
-- SQL:
SELECT b[1]+b[2] FROM t_dec WHERE a = 2;
-- EXPECTED:
3.5

-- TEST: index-text-projection
-- SQL:
SELECT b[1] FROM t_txt WHERE a = 1;
-- EXPECTED:
hello

-- TEST: index-text-concat
-- SQL:
SELECT b[1] || b[2] FROM t_txt WHERE a = 1;
-- EXPECTED:
helloworld

-- TEST: cast-literal-text-to-int-arith
-- SQL:
SELECT (ARRAY['1', '2']::int[])[1] + 100;
-- EXPECTED:
101

-- TEST: cast-op-spelling-text-to-int
-- SQL:
SELECT (CAST(ARRAY['5', '6'] AS int[]))[2];
-- EXPECTED:
6

-- TEST: cast-literal-int-to-double-arith
-- SQL:
SELECT (ARRAY[1, 2]::double[])[2] + 0.5;
-- EXPECTED:
2.5

-- TEST: cast-decimal-literal-truncates-pos
-- SQL:
SELECT (ARRAY[1.4, 2.5, -1.5]::int[])[2];
-- EXPECTED:
2

-- TEST: cast-decimal-literal-truncates-neg
-- SQL:
SELECT (ARRAY[1.4, 2.5, -1.5]::int[])[3];
-- EXPECTED:
-1

-- TEST: cast-array-on-reference
-- SQL:
SELECT (b::int[])[2] FROM t1 WHERE a = 1;
-- EXPECTED:
2

-- TEST: cast-array-on-reference-no-parens
-- SQL:
SELECT b::int[][2] FROM t1 WHERE a = 1;
-- EXPECTED:
2

-- TEST: cast-then-index-equals-parenthesized
-- SQL:
SELECT (b::int[])[2] = b::int[][2] FROM t1 WHERE a = 1;
-- EXPECTED:
true

-- TEST: cast-then-index-in-arithmetic
-- SQL:
SELECT b::int[][1] + b::int[][3] FROM t1 WHERE a = 1;
-- EXPECTED:
4

-- TEST: cast-then-index-in-predicate
-- SQL:
SELECT count(*) FROM t1 WHERE a = 1 AND b::int[][1] = 1;
-- EXPECTED:
1

-- TEST: cast-literal-then-index
-- SQL:
SELECT ARRAY[10, 20, 30]::int[][2];
-- EXPECTED:
20

-- TEST: cast-literal-decimal-truncates-then-index
-- SQL:
SELECT ARRAY[1.4, 2.5, -1.5]::int[][3];
-- EXPECTED:
-1

-- TEST: cast-literal-text-coerces-then-index
-- SQL:
SELECT ARRAY['10', '20']::int[][1];
-- EXPECTED:
10

-- TEST: cast-double-then-index-arithmetic
-- SQL:
SELECT ARRAY[1, 2]::double[][2] + 0.5;
-- EXPECTED:
2.5

-- TEST: cast-decimal-into-int-col
-- SQL:
INSERT INTO t1 VALUES (103, ARRAY[3.7, 4.2]::int[]);

-- TEST: cast-decimal-into-int-col-readback
-- SQL:
SELECT b[1] + b[2] FROM t1 WHERE a = 103;
-- EXPECTED:
7

-- TEST: cast-empty-into-int-col
-- SQL:
INSERT INTO t1 VALUES (100, ARRAY[]::int[]);

-- TEST: cast-empty-into-int-col-readback
-- SQL:
SELECT b[1] FROM t1 WHERE a = 100;
-- EXPECTED:
None

-- TEST: cast-nonempty-into-int-col
-- SQL:
INSERT INTO t1 VALUES (101, ARRAY['10', '20']::int[]);

-- TEST: cast-nonempty-into-int-col-readback
-- SQL:
SELECT b[1] + b[2] FROM t1 WHERE a = 101;
-- EXPECTED:
30

-- TEST: cast-array-on-scalar-reference-rejected
-- SQL:
SELECT a::int[] FROM t1;
-- ERROR:
Failed to cast

-- TEST: cast-array-on-scalar-const-rejected
-- SQL:
SELECT 5::int[];
-- ERROR:
Failed to cast

-- TEST: cast-null-to-array
-- SQL:
SELECT NULL::int[];
-- EXPECTED:
None

-- TEST: cast-null-into-int-col
-- SQL:
INSERT INTO t1 VALUES (102, NULL::int[]);

-- TEST: cast-null-into-int-col-readback
-- SQL:
SELECT a FROM t1 WHERE a = 102 AND b IS NULL;
-- EXPECTED:
102

-- TEST: index-null-cast-literal
-- SQL:
SELECT (null::int[])[1];
-- EXPECTED:
None

-- TEST: index-null-cast-arith
-- SQL:
SELECT (null::int[])[1] + 100;
-- EXPECTED:
None

-- TEST: index-null-column
-- SQL:
SELECT b[1] FROM t1 WHERE a = 102;
-- EXPECTED:
None

-- TEST: ddl-multi-brackets
-- SQL:
CREATE TABLE tt (a INT PRIMARY KEY, b INT[], c INT[3][3], d INT[][5], e INT ARRAY[5]);

-- TEST: explain-logical-array-cast-literal
-- SQL:
EXPLAIN (LOGICAL) SELECT ARRAY[1.1]::int[];
-- EXPECTED:
projection ("_pico_array_cast"(ARRAY[1.1::decimal], 'int') -> col_1)

-- TEST: explain-logical-array-cast-reference
-- SQL:
EXPLAIN (LOGICAL) SELECT b::double[] FROM t1;
-- EXPECTED:
projection ("_pico_array_cast"(t1.b::int[], 'double') -> col_1)
  scan t1

-- TEST: explain-raw-array-cast-literal
-- SQL:
EXPLAIN (RAW) SELECT ARRAY[1.1]::int[];
-- EXPECTED:
╭───────────────────╮
│ 1. Query (ROUTER) │
╰───────────────────╯
''
SELECT "_pico_array_cast" ([ 1.1::decimal ], 'int') as "col_1"
''
plan:
    [0] TRIVIAL


-- TEST: explain-raw-array-cast-reference
-- SQL:
EXPLAIN (RAW) SELECT b::double[] FROM t1;
-- EXPECTED:
╭──────────────────────────╮
│ 1. Query (WHOLE STORAGE) │
╰──────────────────────────╯
''
SELECT "_pico_array_cast" ("t1"."b", 'double') as "col_1" FROM "t1"
''
plan:
    [0] SCAN TABLE t1 (~1048576 rows)

-- TEST: explain-logical-array-cast-to-text
-- SQL:
EXPLAIN (LOGICAL) SELECT b::text[] FROM t1;
-- EXPECTED:
projection ("_pico_array_cast"(t1.b::int[], 'text') -> col_1)
  scan t1

-- TEST: explain-raw-array-cast-to-text
-- SQL:
EXPLAIN (RAW) SELECT b::text[] FROM t1;
-- EXPECTED:
╭──────────────────────────╮
│ 1. Query (WHOLE STORAGE) │
╰──────────────────────────╯
''
SELECT "_pico_array_cast" ("t1"."b", 'text') as "col_1" FROM "t1"
''
plan:
    [0] SCAN TABLE t1 (~1048576 rows)

-- TEST: explain-raw-array-index-parameter-substition-gl3006
-- SQL:
explain (raw) select distribution['ShardedImplicitly'] from _pico_table;
-- EXPECTED:
╭───────────────────╮
│ 1. Query (ROUTER) │
╰───────────────────╯
''
SELECT "_pico_table"."distribution" [ 'ShardedImplicitly'::text ] as "col_1" FROM "_pico_table"
''
plan:
    [0] SCAN TABLE _pico_table (~1048576 rows)

-- TEST: column-gets-parameter-type-gl-3042
-- SQL:
SELECT "COLUMN_1"[1] FROM (VALUES ($1));
-- PARAMS:
nil
-- ERROR:
cannot index expression of type text

-- TEST: subquery-column-gets-parameter-type-gl-3042
-- SQL:
SELECT a[1] FROM (SELECT $1 AS a);
-- PARAMS:
nil
-- ERROR:
cannot index expression of type text

-- TEST: cte-column-gets-parameter-type-gl-3042
-- SQL:
WITH cte(a) AS (SELECT $1) SELECT a[1] FROM cte;
-- PARAMS:
nil
-- ERROR:
cannot index expression of type text

-- TEST: array-parameter-key
-- SQL:
select array[10, 20][$1];
-- PARAMS:
2
-- EXPECTED:
20

-- TEST: catalog-object-indexing-returns-any-which-should-still-be-indexable-1
-- SQL:
select x['bucket_id_start'] is null
from (select (_pico_bucket('default')[1]) as x);
-- EXPECTED:
false

-- TEST: catalog-object-indexing-returns-any-which-should-still-be-indexable-2
-- SQL:
select x['name'] is null
from (select format[1] as x from _pico_table where name = '_pico_table');
-- EXPECTED:
false

-- TEST: regular-array-indexing-produces-well-typed-scalar-which-is-not-indexable-1
-- SQL:
select x[1] from (select b[1] as x from t1 where a = 1);
-- ERROR:
cannot index expression of type int

-- TEST: regular-array-indexing-produces-well-typed-scalar-which-is-not-indexable-2
-- SQL:
select x[1] from (select b::decimal[][1] as x from t1 where a = 1);
-- ERROR:
cannot index expression of type numeric

-- TEST: regular-array-indexing-produces-well-typed-scalar-which-is-not-indexable-3
-- SQL:
select x[1] from (select b::decimal[][1][2][3][4] as x from t1 where a = 1);
-- ERROR:
cannot index expression of type numeric

-- TEST: regular-array-indexing-produces-well-typed-scalar-which-is-not-indexable-4
-- SQL:
with q(a) as (
    select b[1] as x from t1 where a = 1
)
select x[1] from (select a as x from (select * from q));
-- ERROR:
cannot index expression of type int

-- TEST: multidim-string-key-null-0
-- SQL:
SELECT b['1'] FROM t1 WHERE a = 1;
-- EXPECTED:
1

-- TEST: multidim-string-key-null-1
-- SQL:
SELECT b['1'::text] FROM t1 WHERE a = 1;
-- EXPECTED:
1

-- TEST: multidim-string-key-null-2
-- SQL:
SELECT b['1' + 1] FROM t1 WHERE a = 1;
-- EXPECTED:
2

-- TEST: multidim-string-key-null-3
-- SQL:
SELECT b['bad'] FROM t1 WHERE a = 1;
-- EXPECTED:
null

-- TEST: multidim-string-key-null-4
-- SQL:
SELECT b[1]['bad'] FROM t1 WHERE a = 1;
-- EXPECTED:
null

-- TEST: multidim-string-key-null-5
-- SQL:
SELECT b[1][2]['bad'] FROM t1 WHERE a = 1;
-- EXPECTED:
null

-- TEST: cast-multidim-rejected
-- SQL:
SELECT b::int[][] FROM t1;
-- ERROR:
rule parsing error

-- TEST: cast-multidim-deep-rejected
-- SQL:
SELECT b::int[][][][] FROM t1;
-- ERROR:
rule parsing error

-- TEST: cast-multidim-string-key-null-1
-- SQL:
SELECT b::int[]['bad'] FROM t1 WHERE a = 1;
-- EXPECTED:
null

-- TEST: cast-multidim-string-key-null-2
-- SQL:
SELECT b::int[][1]['bad'] FROM t1 WHERE a = 1;
-- EXPECTED:
null

-- TEST: cast-multidim-string-key-null-3
-- SQL:
SELECT b::int[][1][2]['bad'] FROM t1 WHERE a = 1;
-- EXPECTED:
null

-- TEST: array-left-join-count
-- SQL:
WITH cte(a) AS (VALUES (ARRAY[1, 2, 3]))
SELECT count(*) FROM cte LEFT JOIN cte t2 ON true;
-- EXPECTED:
1

-- TEST: array-left-join-elements
-- SQL:
WITH cte(a) AS (VALUES (ARRAY[1, 2, 3]))
SELECT cte.a[1], cte.a[3], t2.a[1], t2.a[3] FROM cte LEFT JOIN cte t2 ON true;
-- EXPECTED:
1, 3, 1, 3

-- TEST: array-left-join-two-arrays
-- SQL:
WITH a(x) AS (VALUES (ARRAY[1, 2, 3])), b(y) AS (VALUES (ARRAY[4, 5, 6]))
SELECT a.x[1], a.x[3], b.y[1], b.y[3] FROM a LEFT JOIN b ON true;
-- EXPECTED:
1, 3, 4, 6

-- TEST: array-left-join-two-arrays-no-match
-- SQL:
WITH a(x) AS (VALUES (ARRAY[1, 2, 3])), b(y) AS (VALUES (ARRAY[4, 5, 6]))
SELECT a.x[1], a.x[3], b.y[1], b.y[3] FROM a LEFT JOIN b ON false;
-- EXPECTED:
1, 3, null, null

-- TEST: array-left-join-of-table
-- SQL:
SELECT t1.a, t2.b[1] FROM t1 LEFT JOIN t1 t2 ON t1.a = t2.a WHERE t1.a = 1;
-- EXPECTED:
1, 1

-- TEST: select-array-literal
-- SQL:
SELECT ARRAY[1, 2, 3], ARRAY[1, NULL, 3], ARRAY[NULL], ARRAY[]::int[];
-- EXPECTED:
[1, 2, 3], [1, NULL, 3], [NULL], []

-- TEST: select-array-literal-typed
-- SQL:
SELECT ARRAY[1.5::double, 2::double], ARRAY[1.5, 2.5], ARRAY['hello', 'world'], ARRAY[true, false, NULL];
-- EXPECTED:
[1.5, 2.0], [Decimal('1.5'), Decimal('2.5')], ['hello', 'world'], [true, false, NULL]

-- TEST: select-array-literal-text-with-separators
-- SQL:
SELECT ARRAY['a, b', '[c]', ']'], 'd, e';
-- EXPECTED:
['a, b', '[c]', ']'], 'd, e'

-- TEST: select-array-int-column
-- SQL:
SELECT a, b FROM t1 ORDER BY a;
-- EXPECTED:
1, [1, 2, 3],
2, [],
3, NULL,
4, [NULL],
5, [3, 2, 1],
10, [0],
14, [1, NULL, 3],
15, [1, 2],
16, [3, 4],
100, [],
101, [10, 20],
102, NULL,
103, [3, 4]

-- TEST: select-array-double-column
-- SQL:
SELECT a, b FROM t_dbl ORDER BY a;
-- EXPECTED:
1, [1.0, 2.0, 3.0],
2, [1.5, 2.5],
3, [1.0, 2.5, 3.0],
4, [1.5, 2.5],
90, []

-- TEST: select-array-decimal-column
-- SQL:
SELECT a, b FROM t_dec ORDER BY a;
-- EXPECTED:
1, [Decimal('1'), Decimal('2'), Decimal('3')],
2, [Decimal('1'), Decimal('2.5'), Decimal('3')],
3, [Decimal('1'), Decimal('2')]

-- TEST: select-array-text-column
-- SQL:
SELECT a, b FROM t_txt ORDER BY a;
-- EXPECTED:
1, ['hello', 'world'],
90, []

-- TEST: select-array-bool-column
-- SQL:
SELECT a, b FROM t_bool ORDER BY a;
-- EXPECTED:
1, [true, false, true],
2, [true, false],
90, [],
91, [NULL]

-- TEST: select-array-unordered
-- SQL:
SELECT a, b FROM t_idx;
-- UNORDERED:
3, [7, 8, 9],
1, [10, 20, 30],
2, [5, 15]

-- TEST: select-array-union-all-unordered
-- SQL:
SELECT b FROM t_idx UNION ALL SELECT b FROM t_idx;
-- UNORDERED:
[5, 15], [5, 15], [7, 8, 9], [7, 8, 9], [10, 20, 30], [10, 20, 30]

-- TEST: select-array-left-join
-- SQL:
WITH cte(a) AS (VALUES (ARRAY[1, 2, 3]))
SELECT * FROM cte LEFT JOIN cte t2 ON true;
-- EXPECTED:
[1, 2, 3], [1, 2, 3]

-- TEST: select-array-left-join-no-match
-- SQL:
WITH a(x) AS (VALUES (ARRAY[1, 2, 3])), b(y) AS (VALUES (ARRAY[4, 5, 6]))
SELECT * FROM a LEFT JOIN b ON false;
-- EXPECTED:
[1, 2, 3], NULL

-- TEST: select-array-join-tables
-- SQL:
SELECT t1.a, t1.b, t_idx.b FROM t1 JOIN t_idx ON t1.a = t_idx.a ORDER BY 1;
-- EXPECTED:
1, [1, 2, 3], [10, 20, 30],
2, [], [5, 15],
3, NULL, [7, 8, 9]

-- TEST: select-array-param-int
-- SQL:
SELECT $1::int[];
-- PARAMS:
[1, NULL, 3]
-- EXPECTED:
[1, NULL, 3]

-- TEST: select-array-param-text
-- SQL:
SELECT $1::text[];
-- PARAMS:
['a, b', '[c]']
-- EXPECTED:
['a, b', '[c]']

-- TEST: insert-array-param
-- SQL:
INSERT INTO t_idx VALUES (4, $1::int[]);
-- PARAMS:
[40, NULL]

-- TEST: insert-array-param-readback
-- SQL:
SELECT b FROM t_idx WHERE a = 4;
-- EXPECTED:
[40, NULL]

-- TEST: init-nested
-- SQL:
CREATE TABLE t_nested (a INT, b TEXT, PRIMARY KEY (a, b)) DISTRIBUTED BY (b, a);

-- TEST: select-array-nested-index-parts
-- SQL:
SELECT parts FROM _pico_index
WHERE table_id = (SELECT id FROM _pico_table WHERE name = 't_nested') AND id = 0;
-- EXPECTED:
[['a', 'integer', NULL, false, NULL], ['b', 'string', NULL, false, NULL]]

-- TEST: select-array-nested-sharding-key
-- SQL:
SELECT distribution['ShardedImplicitly'] FROM _pico_table WHERE name = 't_nested';
-- EXPECTED:
[['b', 'a'], 'murmur3', 'default']

-- TEST: slice-literal-basic-first
-- SQL:
SELECT (ARRAY[10, 20, 30, 40][2:3])[1];
-- EXPECTED:
20

-- TEST: slice-literal-basic-second
-- SQL:
SELECT (ARRAY[10, 20, 30, 40][2:3])[2];
-- EXPECTED:
30

-- TEST: slice-literal-omit-lower
-- SQL:
SELECT (ARRAY[10, 20, 30, 40][:2])[2];
-- EXPECTED:
20

-- TEST: slice-literal-omit-upper
-- SQL:
SELECT (ARRAY[10, 20, 30, 40][3:])[1];
-- EXPECTED:
30

-- TEST: slice-literal-omit-both
-- SQL:
SELECT (ARRAY[10, 20, 30, 40][:])[4];
-- EXPECTED:
40

-- TEST: slice-literal-clamp-upper
-- SQL:
SELECT (ARRAY[10, 20, 30][2:100])[2];
-- EXPECTED:
30

-- TEST: slice-literal-out-of-range-empty
-- SQL:
SELECT (ARRAY[10, 20, 30][5:9])[1];
-- EXPECTED:
None

-- TEST: slice-literal-empty-range
-- SQL:
SELECT (ARRAY[10, 20, 30][3:1])[1];
-- EXPECTED:
None

-- TEST: slice-reference-scalar
-- SQL:
SELECT (b[2:3])[1] FROM t1 WHERE a = 1;
-- EXPECTED:
2

-- TEST: slice-null-array
-- SQL:
SELECT b[1:2] FROM t1 WHERE a = 3;
-- EXPECTED:
None

-- TEST: slice-null-lower-bound
-- SQL:
SELECT ARRAY[10, 20, 30][NULL:2];
-- EXPECTED:
None

-- TEST: slice-null-upper-bound
-- SQL:
SELECT ARRAY[10, 20, 30][1:NULL];
-- EXPECTED:
None

-- TEST: slice-null-bound-beats-omitted
-- SQL:
SELECT ARRAY[10, 20, 30][NULL:];
-- EXPECTED:
None

-- TEST: slice-omitted-bound-beats-null
-- SQL:
SELECT ARRAY[10, 20, 30][:NULL];
-- EXPECTED:
None

-- TEST: slice-both-bounds-null
-- SQL:
SELECT ARRAY[10, 20, 30][NULL:NULL];
-- EXPECTED:
None

-- TEST: slice-null-array-omit-both
-- SQL:
SELECT b[:] FROM t1 WHERE a = 3;
-- EXPECTED:
None

-- TEST: slice-keeps-null-element
-- SQL:
SELECT (ARRAY[1, NULL, 3][1:2])[2];
-- EXPECTED:
None

-- TEST: slice-clamp-lower
-- SQL:
SELECT (ARRAY[10, 20, 30][0:2])[1];
-- EXPECTED:
10

-- TEST: slice-chain
-- SQL:
SELECT ARRAY[10, 20, 30, 40, 200, 300][0:4][1:5][2:3][2:2][1];
-- EXPECTED:
30

-- TEST: slice-chain-with-null
-- SQL:
SELECT ARRAY[10, 20, 30, 40, 200, 300][0:4][1:][NULL:3][2:2][1];
-- EXPECTED:
None

-- TEST: slice-non-array-source
-- SQL:
SELECT a[1:2] FROM t1;
-- ERROR:
could not resolve operator overload for \[:\]\(int, int, int\)

-- TEST: slice-bare-null-source
-- SQL:
SELECT NULL[1:2];
-- ERROR:
could not resolve operator overload for \[:\]\(unknown, int, int\)

-- TEST: slice-parameter-source
-- SQL:
SELECT $1[1:2];
-- PARAMS:
nil
-- ERROR:
could not resolve operator overload for \[:\]\(unknown, int, int\)

-- TEST: slice-cast-null-source
-- SQL:
SELECT (NULL::int[])[1:2];
-- EXPECTED:
None

-- TEST: slice-coalesce-with-null
-- SQL:
SELECT COALESCE(NULL[:], NULL)::INT[];
-- EXPECTED:
None

-- TEST: slice-insert-adopts-column-type
-- SQL:
INSERT INTO t1 VALUES (200, ARRAY['1', '2'][1:2]);

-- TEST: slice-insert-adopts-column-type-check
-- SQL:
SELECT b[1] FROM t1 WHERE a = 200;
-- EXPECTED:
1

-- TEST: slice-explain-logical
-- SQL:
EXPLAIN (LOGICAL) SELECT b[2:3] FROM t1;
-- EXPECTED:
projection (t1.b::int[][2::int:3::int] -> col_1)
  scan t1

-- TEST: slice-bound-column-lower
-- SQL:
SELECT (b[a:a+1])[2] FROM t1 WHERE a = 1;
-- EXPECTED:
2

-- TEST: slice-bound-column-upper
-- SQL:
SELECT (b[:a+1])[2] FROM t1 WHERE a = 1;
-- EXPECTED:
2

-- TEST: slice-bound-column-lower-upper-omitted
-- SQL:
SELECT (b[a+1:])[1] FROM t1 WHERE a = 1;
-- EXPECTED:
2

-- TEST: slice-bound-array-element
-- SQL:
SELECT (b[b[1]:b[3]])[3] FROM t1 WHERE a = 1;
-- EXPECTED:
3

-- TEST: slice-bound-arithmetic
-- SQL:
SELECT (ARRAY[10, 20, 30, 40][1 + 1:2 * 2])[1];
-- EXPECTED:
20

-- TEST: slice-bound-cast
-- SQL:
SELECT (ARRAY[10, 20, 30, 40]['2'::int:3])[1];
-- EXPECTED:
20

-- TEST: slice-bound-case
-- SQL:
SELECT (ARRAY[10, 20, 30, 40][CASE WHEN true THEN 2 ELSE 1 END:3])[1];
-- EXPECTED:
20

-- TEST: slice-bound-parameter
-- SQL:
SELECT (ARRAY[10, 20, 30, 40][$1:$2])[1];
-- PARAMS:
2, 3
-- EXPECTED:
20

-- TEST: slice-bound-parameter-null
-- SQL:
SELECT ARRAY[10, 20, 30][$1:2];
-- PARAMS:
nil
-- EXPECTED:
None

-- TEST: slice-bound-null-at-runtime-lower
-- SQL:
SELECT b[b[9]:2] FROM t1 WHERE a = 1;
-- EXPECTED:
None

-- TEST: slice-bound-null-at-runtime-upper
-- SQL:
SELECT b[1:b[9]] FROM t1 WHERE a = 1;
-- EXPECTED:
None

-- TEST: slice-bound-non-integer
-- SQL:
SELECT ARRAY[10, 20, 30][1.5:2];
-- ERROR:
could not resolve operator overload for \[:\]\(int\[\], numeric, int\)

-- TEST: slice-bound-text
-- SQL:
SELECT ARRAY[10, 20, 30]['x':2];
-- ERROR:
failed to parse \'x\' as a value of type int, consider using explicit type casts

-- TEST: slice-explain-column-bounds
-- SQL:
EXPLAIN (LOGICAL) SELECT b[a:a] FROM t1;
-- EXPECTED:
projection (t1.b::int[][t1.a::int:t1.a::int] -> col_1)
  scan t1

-- TEST: slice-init-ta
-- SQL:
CREATE TABLE ta (a INT PRIMARY KEY, b INT[]);
INSERT INTO ta VALUES (1, ARRAY[10, 20, 30, 40]);

-- TEST: slice-ta-both-bounds
-- SQL:
SELECT b[2:3] FROM ta;
-- EXPECTED:
[20, 30]

-- TEST: slice-ta-omitted-lower
-- SQL:
SELECT b[:2] FROM ta;
-- EXPECTED:
[10, 20]

-- TEST: slice-ta-omitted-upper
-- SQL:
SELECT b[3:] FROM ta;
-- EXPECTED:
[30, 40]

-- TEST: slice-ta-omitted-both
-- SQL:
SELECT b[:] FROM ta;
-- EXPECTED:
[10, 20, 30, 40]

-- TEST: slice-ta-lower-out-of-array
-- SQL:
SELECT b[0:2] FROM ta;
-- EXPECTED:
[10, 20]

-- TEST: slice-ta-upper-out-of-array
-- SQL:
SELECT b[3:100] FROM ta;
-- EXPECTED:
[30, 40]

-- TEST: slice-ta-negative-lower
-- SQL:
SELECT b[-5:2] FROM ta;
-- EXPECTED:
[10, 20]

-- TEST: slice-ta-negative-both
-- SQL:
SELECT b[-5:-1] FROM ta;
-- EXPECTED:
[]

-- TEST: slice-ta-extreme-lower
-- SQL:
SELECT b[$1:] FROM ta;
-- PARAMS:
-9223372036854775808
-- EXPECTED:
[10, 20, 30, 40]

-- TEST: slice-ta-extreme-both
-- SQL:
SELECT b[$1:$2] FROM ta;
-- PARAMS:
-9223372036854775808, 9223372036854775807
-- EXPECTED:
[10, 20, 30, 40]

-- TEST: slice-ta-empty-reversed
-- SQL:
SELECT b[3:1] FROM ta;
-- EXPECTED:
[]

-- TEST: slice-ta-empty-past-end
-- SQL:
SELECT b[5:9] FROM ta;
-- EXPECTED:
[]

-- TEST: slice-ta-explicit-null-lower
-- SQL:
SELECT b[NULL:2] FROM ta;
-- EXPECTED:
None

-- TEST: slice-ta-explicit-null-upper
-- SQL:
SELECT b[1:NULL] FROM ta;
-- EXPECTED:
None

-- TEST: slice-ta-bound-expressions
-- SQL:
SELECT b[a:a+1] FROM ta;
-- EXPECTED:
[10, 20]

-- TEST: slice-ta-bound-parameters
-- SQL:
SELECT b[$1:$2] FROM ta;
-- PARAMS:
2, 3
-- EXPECTED:
[20, 30]

-- TEST: slice-ta-element-out-of-slice
-- SQL:
SELECT b[1:2][3] FROM ta;
-- EXPECTED:
None

-- TEST: slice-ta-element-counted-from-slice
-- SQL:
SELECT b[2:3][1] FROM ta;
-- EXPECTED:
20

-- TEST: slice-ta-parentheses-keep-result
-- SQL:
SELECT (b[2:3])[1] FROM ta;
-- EXPECTED:
20

-- TEST: slice-ta-slice-of-slice
-- SQL:
SELECT b[1:3][2:3][1] FROM ta;
-- EXPECTED:
20

-- TEST: slice-ta-keeps-null-element
-- SQL:
SELECT ARRAY[1, NULL, 3][1:2];
-- EXPECTED:
[1, NULL]

-- TEST: slice-ta-bound-not-integer
-- SQL:
SELECT b[true:2] FROM ta;
-- ERROR:
could not resolve operator overload for \[:\]

-- TEST: slice-ta-of-element-of-typed-array
-- SQL:
SELECT b[1][1:2] FROM ta;
-- ERROR:
could not resolve operator overload for \[:\]\(int, int, int\)

-- TEST: slice-ta-insert-adopts-column-type
-- SQL:
INSERT INTO ta VALUES (2, ARRAY['1', '2'][1:2]);

-- TEST: slice-ta-insert-adopts-column-type-check
-- SQL:
SELECT b FROM ta WHERE a = 2;
-- EXPECTED:
[1, 2]

-- TEST: slice-ta-explain-both-bounds
-- SQL:
EXPLAIN (LOGICAL) SELECT b[2:3] FROM ta;
-- EXPECTED:
projection (ta.b::int[][2::int:3::int] -> col_1)
  scan ta

-- TEST: slice-ta-explain-omitted-lower
-- SQL:
EXPLAIN (LOGICAL) SELECT b[:2] FROM ta;
-- EXPECTED:
projection (ta.b::int[][:2::int] -> col_1)
  scan ta

-- TEST: slice-ta-explain-omitted-upper
-- SQL:
EXPLAIN (LOGICAL) SELECT b[2:] FROM ta;
-- EXPECTED:
projection (ta.b::int[][2::int:] -> col_1)
  scan ta

-- TEST: slice-ta-explain-omitted-both
-- SQL:
EXPLAIN (LOGICAL) SELECT b[:] FROM ta;
-- EXPECTED:
projection (ta.b::int[][:] -> col_1)
  scan ta

-- TEST: slice-ta-explain-chain
-- SQL:
EXPLAIN (LOGICAL) SELECT b[1:2][3] FROM ta;
-- EXPECTED:
projection (ta.b::int[][1::int:2::int][3::int] -> col_1)
  scan ta

-- TEST: slice-ta-explain-raw
-- SQL:
EXPLAIN (RAW) SELECT b[2:3] FROM ta;
-- EXPECTED:
╭──────────────────────────╮
│ 1. Query (WHOLE STORAGE) │
╰──────────────────────────╯
''
SELECT "ta"."b" [ 2::int: 3::int ] as "col_1" FROM "ta"
''
plan:
    [0] SCAN TABLE ta (~1048576 rows)

-- TEST: slice-after-element-of-system-table
-- SQL:
SELECT distribution['ShardedImplicitly'][1:2]
FROM _pico_table WHERE name = 't_nested';
-- EXPECTED:
[['b', 'a'], 'murmur3']

-- TEST: slice-element-inside-slice-of-system-table
-- SQL:
SELECT distribution['ShardedImplicitly'][1:2][1][2]
FROM _pico_table WHERE name = 't_nested';
-- EXPECTED:
'a'

-- TEST: slice-of-any-array
-- SQL:
SELECT distribution['ShardedImplicitly'][2:3]
FROM _pico_table WHERE name = 't_nested';
-- EXPECTED:
['murmur3', 'default']

-- TEST: slice-of-any-not-array
-- SQL:
SELECT distribution['ShardedImplicitly'][2][1:2]
FROM _pico_table WHERE name = 't_nested';
-- EXPECTED:
None

-- TEST: slice-of-parenthesized-any-scalar
-- SQL:
SELECT (distribution['ShardedImplicitly'][2])[1:2]
FROM _pico_table WHERE name = 't_nested';
-- EXPECTED:
None

-- TEST: slice-of-any-scalar-from-subquery
-- SQL:
SELECT v[1:2]
FROM (
    SELECT distribution['ShardedImplicitly'][2] AS v
    FROM _pico_table WHERE name = 't_nested'
) AS s;
-- ERROR:
can not convert any\('murmur3'\) to map, array or json

-- TEST: slice-of-any-scalar-from-cte
-- SQL:
WITH c AS (
    SELECT distribution['ShardedImplicitly'][2] AS v
    FROM _pico_table WHERE name = 't_nested'
)
SELECT v[1:2] FROM c;
-- ERROR:
can not convert any\('murmur3'\) to map, array or json

-- TEST: slice-of-any-map
-- SQL:
SELECT format[1][1:2], format[1][1:2][1]
FROM _pico_table WHERE name = 't_nested';
-- EXPECTED:
None, None

-- TEST: slice-of-any-column-not-array
-- SQL:
SELECT value[1:2] FROM _pico_property WHERE key = 'global_schema_version';
-- ERROR:
can not convert any\(\d+\) to map, array or json

-- TEST: slice-of-array-of-maps
-- SQL:
SELECT format[1:1][1]['name'], format[1]['name']
FROM _pico_table WHERE name = 't_nested';
-- EXPECTED:
'a', 'a'

-- TEST: slice-after-element-of-map-in-array
-- SQL:
SELECT ARRAY[distribution][1]['ShardedImplicitly'][1:1]
FROM _pico_table WHERE name = 't_nested';
-- EXPECTED:
[['b', 'a']]

-- TEST: slice-init-ts
-- SQL:
CREATE TABLE ts (a INT PRIMARY KEY, b INT[]);
INSERT INTO ts VALUES
    (1, ARRAY[10, 20, 30, 40]), (2, ARRAY[10, 50]), (3, ARRAY[60, 20, 70]), (4, NULL);

-- TEST: slice-where
-- SQL:
SELECT a FROM ts WHERE b[2:][1] = 20 ORDER BY a;
-- EXPECTED:
1, 3

-- TEST: slice-where-element-of-empty-slice
-- SQL:
SELECT a FROM ts WHERE b[3:][1] IS NULL ORDER BY a;
-- EXPECTED:
2, 4

-- TEST: slice-group-by
-- SQL:
SELECT b[1:2][1], count(*) FROM ts WHERE a < 4 GROUP BY b[1:2][1] ORDER BY 1;
-- EXPECTED:
10, 2, 60, 1

-- TEST: slice-group-by-other-bounds
-- SQL:
SELECT b[2:][1] FROM ts GROUP BY b[:2][1];
-- ERROR:
column "b" is not found in grouping expressions!

-- TEST: slice-after-motion
-- SQL:
SELECT x.a, y.b[2:3] FROM ts x JOIN ts y ON x.a = y.a + 1 ORDER BY x.a;
-- EXPECTED:
2, [20, 30], 3, [50], 4, [20, 70]

-- TEST: slice-before-motion
-- SQL:
SELECT x.a, y.s
FROM ts x JOIN (SELECT a, b[2:3] AS s FROM ts) y ON x.a = y.a + 1
ORDER BY x.a;
-- EXPECTED:
2, [20, 30], 3, [50], 4, [20, 70]

-- TEST: slice-of-cte-slice
-- SQL:
WITH c AS (SELECT a, b[2:] AS s FROM ts) SELECT a, s[2:2] FROM c WHERE a < 4 ORDER BY a;
-- EXPECTED:
1, [30], 2, [], 3, [70]

-- TEST: slice-update
-- SQL:
UPDATE ts SET b = b[2:] WHERE a = 1;

-- TEST: slice-update-check
-- SQL:
SELECT b FROM ts WHERE a = 1;
-- EXPECTED:
[20, 30, 40]

-- TEST: slice-update-all
-- SQL:
UPDATE ts SET b = b[:1];

-- TEST: slice-update-all-check
-- SQL:
SELECT a, b FROM ts WHERE a < 4 ORDER BY a;
-- EXPECTED:
1, [20], 2, [10], 3, [60]

-- TEST: slice-delete
-- SQL:
DELETE FROM ts WHERE b[1:1][1] = 10;

-- TEST: slice-delete-check
-- SQL:
SELECT a FROM ts ORDER BY a;
-- EXPECTED:
1, 3, 4

-- TEST: slice-insert-untyped-source
-- SQL:
INSERT INTO ts VALUES (5, $1[1:2]), (6, NULL[1:2]), (7, NULL);
-- PARAMS:
nil

-- TEST: slice-insert-untyped-source-check
-- SQL:
SELECT a, b FROM ts WHERE a > 4 ORDER BY a;
-- EXPECTED:
5, None, 6, None, 7, None
