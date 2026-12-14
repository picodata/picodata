-- TEST-MATRIX: pgproto-1rsX1, pgproto-2rsX1, iproto-2rsX1

-- TEST: init
-- SQL:
DROP TABLE IF EXISTS t;
CREATE TABLE t (pk INT PRIMARY KEY, a INT, b INT);
CREATE INDEX ta ON t(a);
INSERT INTO t VALUES (1,1,1), (2,2,2), (3,3,3), (4,4,4);
DROP TABLE IF EXISTS g;
CREATE TABLE g (pk INT PRIMARY KEY, a INT, b INT) DISTRIBUTED GLOBALLY;
INSERT INTO g VALUES (1,1,1);
DROP TABLE IF EXISTS iocdu;
CREATE TABLE iocdu (pk INT PRIMARY KEY, a INT, b INT);
INSERT INTO iocdu VALUES (1,10,100), (433,1,1), (1618,2,2);
DROP TABLE IF EXISTS iocdu_u;
CREATE TABLE iocdu_u (sk INT, id INT, val INT, note INT, PRIMARY KEY (sk, id)) DISTRIBUTED BY (sk);
CREATE UNIQUE INDEX iocdu_u_value ON iocdu_u USING TREE (sk, val);
CREATE UNIQUE INDEX iocdu_u_note ON iocdu_u USING TREE (sk, note);
INSERT INTO iocdu_u VALUES (1,1,10,7), (1,2,20,8);
DROP TABLE IF EXISTS iocdu_masked_unique;
CREATE TABLE iocdu_masked_unique (sk INT, id INT, u INT, c INT, PRIMARY KEY (sk, id)) DISTRIBUTED BY (sk);
CREATE UNIQUE INDEX iocdu_masked_unique_u ON iocdu_masked_unique USING TREE (sk, u);
INSERT INTO iocdu_masked_unique VALUES (1,1,10,0), (1,2,20,0);
DROP TABLE IF EXISTS iocdu_let;
CREATE TABLE iocdu_let (pk INT PRIMARY KEY, b INT);
INSERT INTO iocdu_let VALUES (1,5);
DROP TABLE IF EXISTS iocdu_param;
CREATE TABLE iocdu_param (pk INT PRIMARY KEY, b INT);
INSERT INTO iocdu_param VALUES (1,5);
DROP TABLE IF EXISTS iocdu_let_u;
CREATE TABLE iocdu_let_u (sk INT, id INT, val INT, note INT, PRIMARY KEY (sk, id)) DISTRIBUTED BY (sk);
CREATE UNIQUE INDEX iocdu_let_u_value ON iocdu_let_u USING TREE (sk, val);
INSERT INTO iocdu_let_u VALUES (1,1,10,5), (1,2,20,7);
DROP TABLE IF EXISTS iocdu_let_null;
CREATE TABLE iocdu_let_null (pk INT PRIMARY KEY, b INT);
DROP TABLE IF EXISTS iocdu_decimal_let;
CREATE TABLE iocdu_decimal_let (pk INT PRIMARY KEY, amount DECIMAL);
INSERT INTO iocdu_decimal_let VALUES (1, 1.50::decimal);
DROP TABLE IF EXISTS iocdu_double_let;
CREATE TABLE iocdu_double_let (pk INT PRIMARY KEY, amount DOUBLE);
INSERT INTO iocdu_double_let VALUES (1, 1.5);
DROP TABLE IF EXISTS iocdu_nullable_target;
CREATE TABLE iocdu_nullable_target (a INT PRIMARY KEY, b INT);
CREATE UNIQUE INDEX b_field ON iocdu_nullable_target (a, b);
INSERT INTO iocdu_nullable_target (a) VALUES (1);
DROP TABLE IF EXISTS iocdu_integer_overflow;
CREATE TABLE iocdu_integer_overflow (pk INT PRIMARY KEY, b INT);
INSERT INTO iocdu_integer_overflow VALUES (1, 9223372036854775807), (3, 9223372036854775807);
DROP TABLE IF EXISTS iocdu_dup_empty;
CREATE TABLE iocdu_dup_empty (pk INT PRIMARY KEY, amount INT);
DROP TABLE IF EXISTS iocdu_dup_existing;
CREATE TABLE iocdu_dup_existing (pk INT PRIMARY KEY, amount INT);
INSERT INTO iocdu_dup_existing VALUES (1, 10);
DROP TABLE IF EXISTS iocdu_dup_separate;
CREATE TABLE iocdu_dup_separate (pk INT PRIMARY KEY, amount INT);
INSERT INTO iocdu_dup_separate VALUES (1, 10);
DROP TABLE IF EXISTS iocdu_dup_cached;
CREATE TABLE iocdu_dup_cached (pk INT PRIMARY KEY, amount INT);
INSERT INTO iocdu_dup_cached VALUES (1, 0);
DROP TABLE IF EXISTS iocdu_dup_nullable;
CREATE TABLE iocdu_dup_nullable (sk INT, id INT, u INT, note INT, PRIMARY KEY (sk, id)) DISTRIBUTED BY (sk);
CREATE UNIQUE INDEX iocdu_dup_nullable_u ON iocdu_dup_nullable USING TREE (sk, u);
DROP TABLE IF EXISTS iocdu_dup_vinyl;
CREATE TABLE iocdu_dup_vinyl (sk INT, id INT, amount INT, PRIMARY KEY (sk, id)) USING vinyl DISTRIBUTED BY (sk);

-- TEST: return query-1
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT a FROM t WHERE a = 1;
END $$;
-- ERROR:
transaction cannot be executed on all buckets

-- TEST: return query-2
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT a + 1 FROM t WHERE pk = 1;
  RETURN QUERY SELECT b + 2 FROM t WHERE pk = 1;
END $$;
-- UNORDERED:
2,
3,

-- TEST: return query-3
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT 1,2 UNION ALL SELECT 1,2;
END $$;
-- UNORDERED:
1,2,
1,2,

-- TEST: return query-4
-- SQL:
DO $$
BEGIN
  RETURN QUERY VALUES (1,2), (2,3);
  RETURN QUERY SELECT 3,4;
END $$;
-- UNORDERED:
1,2,
2,3,
3,4,

-- TEST: return query-5
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT 2;
  RETURN QUERY SELECT b + 2 FROM t WHERE pk = 1;
  RETURN QUERY SELECT 4;
END $$;
-- UNORDERED:
2,
3,
4,

-- TEST: return query-6
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT 1 LIMIT 0;
END $$;
-- EXPECTED:

-- TEST: return query-different-buckets
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT a FROM t WHERE pk = 1;
  RETURN QUERY SELECT b FROM t WHERE pk = 2;
END $$;
-- ERROR:
statement 1 \(RETURN QUERY\) and statement 2 \(RETURN QUERY\): different buckets: \[1934\] and \[1410\]

-- TEST: updates-1
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT * FROM t WHERE pk = 1;
  UPDATE t SET a = a + 1 WHERE pk = 1;
  UPDATE t SET a = a + 1 WHERE pk = 1;
END $$;
-- EXPECTED:
1, 1, 1

-- TEST: updates-1-ensure-updated
-- SQL:
SELECT * FROM t WHERE pk = 1;
-- EXPECTED:
1, 3, 1

-- TEST: updates-2
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT * FROM t WHERE pk = 2;
  UPDATE t SET a = a + 1 WHERE pk = 2;
  UPDATE t SET a = a * 2 WHERE pk = 2;
END $$;
-- EXPECTED:
2, 2, 2

-- TEST: updates-2-ensure-updated
-- SQL:
SELECT * FROM t WHERE pk = 2;
-- EXPECTED:
2, 6, 2

-- TEST: updates-no-return-query
-- SQL:
DO $$
BEGIN
  UPDATE t SET a = a + 1 WHERE pk = 3;
  UPDATE t SET a = a * 2 WHERE pk = 3;
END $$;
-- EXPECTED:

-- TEST: updates-no-return-query-check
-- SQL:
SELECT * FROM t WHERE pk = 3;
-- EXPECTED:
3, 8, 3

-- TEST: update-2-columns
-- SQL:
DO $$
BEGIN
  UPDATE t SET a = coalesce(42, 42), b = (2 + 2)::int WHERE pk = 3;
END $$;
-- EXPECTED:

-- TEST: update-2-columns-check
-- SQL:
SELECT * FROM t WHERE pk = 3;
-- EXPECTED:
3, 42, 4

-- TEST: update-indexed-by
-- SQL:
DO $$
BEGIN
  UPDATE t INDEXED BY ta SET b = 3::int + 3::int, a = coalesce(42 + 1, null) WHERE pk = 3;
END $$;
-- EXPECTED:

-- TEST: update-indexed-by-check
-- SQL:
SELECT * FROM t WHERE pk = 3;
-- EXPECTED:
3, 43, 6

-- TEST: update-index-not-found
-- SQL:
DO $$
BEGIN
  UPDATE t INDEXED BY ahahhahha SET b = 3::int + 3::int, a = coalesce(42 + 1, null) WHERE pk = 3;
END $$;
-- ERROR:
index ahahhahha not found

-- TEST: trigger-block-rollback
-- SQL:
DO $$
BEGIN
  UPDATE t SET a = 42 WHERE pk = 4;
  UPDATE t SET a = a / 0 WHERE pk = 4;
END $$;
-- ERROR:
division by zero

-- TEST: ensure-block-rollbacked
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT a FROM t WHERE pk = 4;
END $$;
-- EXPECTED:
4

-- TEST: localtimestamp-substitution-works
-- SQL:
do $$ begin return query select localtimestamp = localtimestamp from t where pk = 1; end $$;
-- EXPECTED:
true

-- TEST: const-folding-init
-- SQL:
DROP TABLE IF EXISTS t2;
CREATE TABLE t2 (pk BOOL PRIMARY KEY, a INT, b INT);
INSERT INTO t2 VALUES (false, 0, 0), (true, 1, 1);

-- TEST: const-folding-works
-- SQL:
do $$ begin return query select * from t2 where pk = (1 = 1); end $$;
-- EXPECTED:
true, 1, 1

-- TEST: return-query-types-cannot-be-matched-1
-- SQL:
DO $$ BEGIN
  RETURN QUERY SELECT 1;
  RETURN QUERY SELECT '1';
END $$;
-- ERROR:
RETURN QUERY types cannot be matched \(\[int\] and \[text\]\)

-- TEST: return-query-types-cannot-be-matched-2
-- SQL:
DO $$ BEGIN
  RETURN QUERY SELECT 1;
  RETURN QUERY SELECT '1', null;
END $$;
-- ERROR:
RETURN QUERY types cannot be matched \(\[int\] and \[text\, unknown]\)

-- TEST: can-read-system-table
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT name FROM _pico_table where name = 't';
END $$;
-- EXPECTED:
't'

-- TEST: cannot-modify-system-table
-- SQL:
DO $$
BEGIN
  UPDATE _pico_table SET name = 'lame';
END $$;
-- ERROR:
cannot modify system table _pico_table within transaction

-- TEST: can-read-global-table-1
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT * FROM g;
END $$;
-- EXPECTED:
1,1,1

-- TEST: can-read-global-table-2
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT * FROM g ORDER BY 1 LIMIT 1;
END $$;
-- EXPECTED:
1,1,1

-- TEST: can-read-global-and-sharded-table
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT * FROM g ORDER BY 1 LIMIT 1;
  RETURN QUERY SELECT * FROM t WHERE pk = 4;
END $$;
-- EXPECTED:
1,1,1,
4,4,4,

-- TEST: update-global-table
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT * FROM g ORDER BY 1 LIMIT 1;
  UPDATE g SET b = a WHERE b = 1;
END $$;
-- EXPECTED:
1, 1, 1

-- TEST: update-global-table-check
-- SQL:
SELECT * FROM g WHERE pk = 1;
-- EXPECTED:
1, 1, 1

-- TEST: delete-from-global-table
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT * FROM g ORDER BY 1 LIMIT 1;
  DELETE FROM g WHERE b = 1;
  INSERT INTO g VALUES (1, 1, 1);
END $$;
-- EXPECTED:
1, 1, 1

-- TEST: delete-from-global-table-check
-- SQL:
SELECT * FROM g WHERE pk = 1;
-- EXPECTED:
1, 1, 1

-- TEST: block-query-stmt-must-be-dml-error
-- SQL:
DO $$
BEGIN
  SELECT * FROM _pico_table;
END $$;
-- ERROR:
bare DQL is not allowed, use LET or RETURN QUERY

-- TEST: let-and-return-query-stmts-must-come-before-dml
-- SQL:
DO $$
BEGIN
  UPDATE t SET a = a + 1 WHERE pk = 2;
  RETURN QUERY SELECT * FROM _pico_table;
END $$;
-- ERROR:
LET and RETURN QUERY statements must precede all DML statements

-- TEST: insert-single-row
-- SQL:
DO $$
BEGIN
  INSERT INTO t VALUES (10, 100, 100);
END $$;
-- EXPECTED:

-- TEST: insert-single-row-check
-- SQL:
SELECT * FROM t WHERE pk = 10;
-- EXPECTED:
10, 100, 100

-- TEST: insert-with-explicit-columns
-- SQL:
DO $$
BEGIN
  INSERT INTO t (pk, a, b) VALUES (11, 101, 111);
END $$;
-- EXPECTED:

-- TEST: insert-with-explicit-columns-check
-- SQL:
SELECT * FROM t WHERE pk = 11;
-- EXPECTED:
11, 101, 111

-- TEST: insert-multi-row-same-bucket
-- SQL:
DO $$
BEGIN
  INSERT INTO t VALUES (12, 1, 1), (12, 2, 2) ON CONFLICT DO REPLACE;
END $$;
-- EXPECTED:

-- TEST: insert-multi-row-same-bucket-check
-- SQL:
SELECT * FROM t WHERE pk = 12;
-- EXPECTED:
12, 2, 2

-- TEST: insert-with-arithmetic-non-key
-- SQL:
DO $$
BEGIN
  INSERT INTO t VALUES (13, 1 + 2, 4 * 5);
END $$;
-- EXPECTED:

-- TEST: insert-with-arithmetic-non-key-check
-- SQL:
SELECT * FROM t WHERE pk = 13;
-- EXPECTED:
13, 3, 20

-- TEST: insert-with-update-same-bucket
-- SQL:
DO $$
BEGIN
  INSERT INTO t VALUES (14, 1, 1);
  UPDATE t SET a = 99 WHERE pk = 14;
END $$;
-- EXPECTED:

-- TEST: insert-with-update-same-bucket-check
-- SQL:
SELECT * FROM t WHERE pk = 14;
-- EXPECTED:
14, 99, 1

-- TEST: insert-on-conflict-do-replace
-- SQL:
DO $$
BEGIN
  INSERT INTO t VALUES (15, 1, 1);
  INSERT INTO t VALUES (15, 2, 2) ON CONFLICT DO REPLACE;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-replace-check
-- SQL:
SELECT * FROM t WHERE pk = 15;
-- EXPECTED:
15, 2, 2

-- TEST: insert-on-conflict-do-nothing
-- SQL:
DO $$
BEGIN
  INSERT INTO t VALUES (16, 1, 1);
  INSERT INTO t VALUES (16, 2, 2) ON CONFLICT DO NOTHING;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-nothing-check
-- SQL:
SELECT * FROM t WHERE pk = 16;
-- EXPECTED:
16, 1, 1

-- TEST: insert-on-conflict-do-update-no-conflict
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu VALUES (17, 170, 170) ON CONFLICT (pk) DO UPDATE SET a = a + 1;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-no-conflict-check
-- SQL:
SELECT * FROM iocdu WHERE pk = 17;
-- EXPECTED:
17, 170, 170

-- TEST: explain-insert-on-conflict-do-update
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw)
DO $$
BEGIN
  INSERT INTO iocdu VALUES (1, 0, 0) ON CONFLICT (pk) DO UPDATE SET a = a + 1;
END $$;
-- EXPECTED:
╭────────────────────────────────────────╮
│ 1. Query (CONST-FILTERED STORAGE, 1/1) │
╰────────────────────────────────────────╯
''
INSERT INTO "iocdu" ("pk", "a", "b", "bucket_id") VALUES (1::int, 0::int, 0::int, 1934::int)
''
plan:
    [0] picodata: ON CONFLICT ("pk") UPDATE "a" += 1


-- TEST: explain-insert-on-conflict-do-update-with-param
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw)
DO $$
BEGIN
  INSERT INTO iocdu VALUES (1, 0, 0) ON CONFLICT (pk) DO UPDATE SET a = a + $1;
  INSERT INTO iocdu VALUES (1, 0, 0) ON CONFLICT (pk) DO UPDATE SET a = $1 + a;
END $$;
-- PARAMS:
1
-- EXPECTED:
╭────────────────────────────────────────╮
│ 1. Query (CONST-FILTERED STORAGE, 1/1) │
╰────────────────────────────────────────╯
''
INSERT INTO "iocdu" ("pk", "a", "b", "bucket_id") VALUES (1::int, 0::int, 0::int, 1934::int)
''
plan:
    [0] picodata: ON CONFLICT ("pk") UPDATE "a" += 1
''
╭────────────────────────────────────────╮
│ 2. Query (CONST-FILTERED STORAGE, 1/1) │
╰────────────────────────────────────────╯
''
INSERT INTO "iocdu" ("pk", "a", "b", "bucket_id") VALUES (1::int, 0::int, 0::int, 1934::int)
''
plan:
    [0] picodata: ON CONFLICT ("pk") UPDATE "a" += 1


-- TEST: insert-on-conflict-do-update-primary-key
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu VALUES (1, 0, 0)
    ON CONFLICT (pk) DO UPDATE SET a = a + 1, b = b + 10;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-primary-key-check
-- SQL:
SELECT * FROM iocdu WHERE pk = 1;
-- EXPECTED:
1, 11, 110

-- TEST: insert-on-conflict-do-update-secondary-index
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_u VALUES (1, 3, 20, 0)
    ON CONFLICT (sk, val) DO UPDATE SET note = note + 1;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-secondary-index-check
-- SQL:
SELECT * FROM iocdu_u WHERE sk = 1 AND id = 2;
-- EXPECTED:
1, 2, 20, 9

-- TEST: insert-on-conflict-do-update-target-conflict-masks-secondary-unique
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_masked_unique VALUES (1, 1, 20, 0)
    ON CONFLICT (sk, id) DO UPDATE SET c = c + 1;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-target-conflict-masks-secondary-unique-check
-- SQL:
SELECT * FROM iocdu_masked_unique WHERE sk = 1 ORDER BY id;
-- EXPECTED:
1, 1, 10, 1,
1, 2, 20, 0

-- TEST: insert-on-conflict-do-update-multi-row-same-bucket
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu VALUES (433, 0, 0), (1618, 0, 0) ON CONFLICT (pk) DO UPDATE SET a = a + 10;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-multi-row-same-bucket-check
-- SQL:
SELECT * FROM iocdu WHERE pk = 433 OR pk = 1618;
-- UNORDERED:
433, 11, 1,
1618, 12, 2

-- TEST: insert-on-conflict-do-update-duplicate-empty-error
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_dup_empty VALUES (1, 10), (1, 20)
    ON CONFLICT (pk) DO UPDATE SET amount = amount + 1;
END $$;
-- ERROR:
ON CONFLICT DO UPDATE command cannot affect row a second time

-- TEST: insert-on-conflict-do-update-duplicate-empty-check
-- SQL:
SELECT COUNT(*) FROM iocdu_dup_empty;
-- EXPECTED:
0,

-- TEST: insert-on-conflict-do-update-duplicate-existing-error
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_dup_existing VALUES (1, 1), (1, 2)
    ON CONFLICT (pk) DO UPDATE SET amount = amount + 1;
END $$;
-- ERROR:
ON CONFLICT DO UPDATE command cannot affect row a second time

-- TEST: insert-on-conflict-do-update-duplicate-existing-check
-- SQL:
SELECT * FROM iocdu_dup_existing;
-- EXPECTED:
1, 10

-- TEST: insert-on-conflict-do-update-separate-statements
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_dup_separate VALUES (1, 1)
    ON CONFLICT (pk) DO UPDATE SET amount = amount + 1;
  INSERT INTO iocdu_dup_separate VALUES (1, 2)
    ON CONFLICT (pk) DO UPDATE SET amount = amount + 1;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-separate-statements-check
-- SQL:
SELECT * FROM iocdu_dup_separate;
-- EXPECTED:
1, 12

-- TEST: insert-on-conflict-do-update-seen-keys-reset-1
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_dup_cached VALUES (1, 1)
    ON CONFLICT (pk) DO UPDATE SET amount = amount + 1;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-seen-keys-reset-2
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_dup_cached VALUES (1, 1)
    ON CONFLICT (pk) DO UPDATE SET amount = amount + 1;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-seen-keys-reset-check
-- SQL:
SELECT * FROM iocdu_dup_cached;
-- EXPECTED:
1, 2

-- TEST: insert-on-conflict-do-update-duplicate-null-target
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_dup_nullable VALUES (1, 1, NULL, 0), (1, 2, NULL, 0)
    ON CONFLICT (sk, u) DO UPDATE SET note = note + 1;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-duplicate-null-target-check
-- SQL:
SELECT * FROM iocdu_dup_nullable ORDER BY id;
-- EXPECTED:
1, 1, null, 0,
1, 2, null, 0

-- TEST: insert-on-conflict-do-update-duplicate-vinyl-error
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_dup_vinyl VALUES (1, 1, 10), (1, 1, 20)
    ON CONFLICT (sk, id) DO UPDATE SET amount = amount + 1;
END $$;
-- ERROR:
ON CONFLICT DO UPDATE command cannot affect row a second time

-- TEST: insert-on-conflict-do-update-duplicate-vinyl-check
-- SQL:
SELECT COUNT(*) FROM iocdu_dup_vinyl;
-- EXPECTED:
0,

-- TEST: insert-on-conflict-do-update-if-body
-- SQL:
DO $$
BEGIN
  IF true THEN
    INSERT INTO iocdu VALUES (1, 0, 0) ON CONFLICT (pk) DO UPDATE SET b = b + 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-if-body-check
-- SQL:
SELECT * FROM iocdu WHERE pk = 1;
-- EXPECTED:
1, 11, 111

-- TEST: insert-on-conflict-do-update-let-primary-key
-- SQL:
DO $$
BEGIN
  LET m = (SELECT b FROM iocdu_let WHERE pk = 1);
  IF m > 0 THEN
    INSERT INTO iocdu_let VALUES (1, 1) ON CONFLICT (pk) DO UPDATE SET b = b + m;
  END IF;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-let-primary-key-check
-- SQL:
SELECT * FROM iocdu_let WHERE pk = 1;
-- EXPECTED:
1, 10

-- TEST: insert-on-conflict-do-update-param-rhs
-- SQL:
DO $$
BEGIN
  LET extra = (SELECT $2);
  INSERT INTO iocdu_param VALUES (1, 1)
    ON CONFLICT (pk) DO UPDATE SET b = b + $1;
END $$;
-- PARAMS:
7,
0
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-param-rhs-check
-- SQL:
SELECT * FROM iocdu_param WHERE pk = 1;
-- EXPECTED:
1, 12

-- TEST: insert-on-conflict-do-update-param-let
-- SQL:
DO $$
BEGIN
  LET m = (SELECT $1 + $2);
  INSERT INTO iocdu_param VALUES (1, 1)
  ON CONFLICT (pk) DO UPDATE SET b = b + m;
END $$;
-- PARAMS:
7,
0

-- TEST: insert-on-conflict-do-update-param-let-check
-- SQL:
SELECT * FROM iocdu_param WHERE pk = 1;
-- EXPECTED:
1, 19

-- TEST: insert-on-conflict-do-update-let-secondary-index
-- SQL:
DO $$
BEGIN
  LET m = (SELECT note FROM iocdu_let_u WHERE sk = 1 AND id = 1);
  IF m > 0 THEN
    INSERT INTO iocdu_let_u VALUES (1, 3, 20, 0)
      ON CONFLICT (sk, val) DO UPDATE SET note = note + m;
  END IF;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-let-secondary-index-check
-- SQL:
SELECT * FROM iocdu_let_u WHERE sk = 1 AND id = 2;
-- EXPECTED:
1, 2, 20, 12

-- TEST: insert-on-conflict-do-update-let-null-no-conflict
-- SQL:
DO $$
BEGIN
  LET m = (SELECT NULL);
  INSERT INTO iocdu_let_null VALUES (1, 5)
    ON CONFLICT (pk) DO UPDATE SET b = b + m;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-let-null-no-conflict-check
-- SQL:
SELECT * FROM iocdu_let_null;
-- EXPECTED:
1, 5

-- TEST: insert-on-conflict-do-update-let-null-conflict
-- SQL:
DO $$
BEGIN
  LET m = (SELECT NULL);
  INSERT INTO iocdu_let_null VALUES (1, 99)
    ON CONFLICT (pk) DO UPDATE SET b = b + m;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-let-null-conflict-check
-- SQL:
SELECT * FROM iocdu_let_null;
-- EXPECTED:
1, null

-- TEST: insert-on-conflict-do-update-decimal-let
-- SQL:
DO $$
BEGIN
  LET d = (SELECT 1.25::decimal);
  INSERT INTO iocdu_decimal_let VALUES (1, 0::decimal)
    ON CONFLICT (pk) DO UPDATE SET amount = amount + d;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-decimal-let-check
-- SQL:
SELECT amount FROM iocdu_decimal_let;
-- EXPECTED:
Decimal('2.75')

-- TEST: insert-on-conflict-do-update-double-let-cast
-- SQL:
DO $$
BEGIN
  LET d = (SELECT 1);
  INSERT INTO iocdu_double_let VALUES (1, 0)
    ON CONFLICT (pk) DO UPDATE SET amount = amount + d;
END $$;
-- EXPECTED:

-- TEST: insert-on-conflict-do-update-double-let-cast-check
-- SQL:
SELECT amount FROM iocdu_double_let;
-- EXPECTED:
2.5

-- TEST: insert-on-conflict-do-update-nullable-target-miss
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_nullable_target (a) VALUES (1)
    ON CONFLICT (b, a) DO UPDATE SET b = b + 1;
END $$;
-- ERROR:
duplicate key exists in table "iocdu_nullable_target"

-- TEST: insert-on-conflict-do-update-qualified-target-error
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_nullable_target (a) VALUES (1)
    ON CONFLICT (b, a) DO UPDATE SET iocdu_nullable_target.b = iocdu_nullable_target.b + 1;
END $$;
-- ERROR:
ON CONFLICT DO UPDATE SET target column must not be table-qualified

-- TEST: insert-on-conflict-do-update-rollback-on-unique-error
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_u VALUES (1, 4, 10, 0)
    ON CONFLICT (sk, val) DO UPDATE SET note = note + 2;
END $$;
-- ERROR:
duplicate key exists in table "iocdu_u"

-- TEST: insert-on-conflict-do-update-rollback-on-unique-error-check
-- SQL:
SELECT * FROM iocdu_u WHERE sk = 1 AND id = 1;
-- EXPECTED:
1, 1, 10, 7

-- TEST: insert-on-conflict-do-update-integer-overflow-1
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_integer_overflow VALUES (1, 2)
    ON CONFLICT (pk) DO UPDATE SET b = b + 1;
END $$;
-- ERROR:
Integer overflow

-- TEST: insert-on-conflict-do-update-integer-overflow-2
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_integer_overflow VALUES (3, 2)
    ON CONFLICT (pk) DO UPDATE SET b = b + 9223372036854775807;
END $$;
-- ERROR:
Integer overflow

-- TEST: insert-on-conflict-do-update-integer-overflow-3
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_integer_overflow VALUES (3, 2)
    ON CONFLICT (pk) DO UPDATE SET b = b + 9223372036854775807;
END $$;
-- ERROR:
Integer overflow

-- TEST: insert-on-conflict-do-update-integer-overflow-check
-- SQL:
SELECT * FROM iocdu_integer_overflow ORDER BY pk;
-- EXPECTED:
1, 9223372036854775807,
3, 9223372036854775807

-- TEST: insert-different-buckets-error
-- SQL:
DO $$
BEGIN
  INSERT INTO t VALUES (1, 1, 1), (2, 2, 2) ON CONFLICT DO REPLACE;
END $$;
-- ERROR:
transaction can only be executed on a single bucket

-- TEST: insert-and-query-different-buckets-error
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT * FROM t WHERE pk = 1;
  INSERT INTO t VALUES (2, 1, 1) ON CONFLICT DO REPLACE;
END $$;
-- ERROR:
statement 1 \(RETURN QUERY\) and statement 2 \(DML\): different buckets: \[1934\] and \[1410\]

-- TEST: insert-non-constant-sharding-key-error
-- SQL:
DO $$
BEGIN
  INSERT INTO t VALUES (1 + 1, 1, 1);
END $$;
-- ERROR:
INSERT in transaction requires constant or parameter values for sharding-key columns

-- TEST: insert-on-conflict-do-update-sign-init
-- SQL:
DROP TABLE IF EXISTS iocdu_sign;
CREATE TABLE iocdu_sign (pk INT PRIMARY KEY, a INT, b INT, c INT, d DECIMAL);
INSERT INTO iocdu_sign VALUES (1, 100, 100, 100, 100);

-- TEST: insert-on-conflict-do-update-sign
-- SQL:
DO $$
BEGIN
  LET x = (SELECT a / 25 FROM iocdu_sign WHERE pk = 1);
  INSERT INTO iocdu_sign VALUES (1, 0, 0, 0, 0)
    ON CONFLICT (pk) DO UPDATE SET a = a + - 1, b = b - -(2), c = c + -x, d = - 1.5 + d;
END $$;

-- TEST: insert-on-conflict-do-update-sign-check
-- SQL:
SELECT * FROM iocdu_sign;
-- EXPECTED:
1, 99, 102, 96, Decimal('98.5')

-- TEST: insert-on-conflict-do-update-sign-param
-- SQL:
DO $$
BEGIN
  INSERT INTO iocdu_sign VALUES (1, 0, 0, 0, 0)
    ON CONFLICT (pk) DO UPDATE SET a = a + -$1, b = b - -$1;
END $$;
-- PARAMS:
9

-- TEST: insert-on-conflict-do-update-sign-param-check
-- SQL:
SELECT a, b FROM iocdu_sign;
-- EXPECTED:
90, 111

-- TEST: signed-sharding-key-insert
-- SQL:
DO $$
BEGIN
  INSERT INTO t VALUES (-(70), - 7, -(-7));
END $$;

-- TEST: signed-sharding-key-query
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT pk, a, b FROM t WHERE pk = -(70);
  UPDATE t SET a = -(8) WHERE pk = - 70;
END $$;
-- EXPECTED:
-70, -7, 7

-- TEST: signed-sharding-key-query-check
-- SQL:
SELECT pk, a, b FROM t WHERE pk = -70;
-- EXPECTED:
-70, -8, 7

-- TEST: signed-sharding-key-param
-- SQL:
DO $$
BEGIN
  DELETE FROM t WHERE pk = -$1;
END $$;
-- PARAMS:
70

-- TEST: signed-sharding-key-check
-- SQL:
SELECT pk FROM t WHERE pk = -70;
-- EXPECTED:

-- TEST: insert-into-global-table
-- SQL:
DO $$
BEGIN
  INSERT INTO g VALUES (5, 5, 5);
END $$;

-- TEST: insert-into-global-table-check
-- SQL:
SELECT * FROM g WHERE pk = 5;
-- EXPECTED:
5, 5, 5

-- TEST: insert-into-global-table-cleanup
-- SQL:
DO $$
BEGIN
  DELETE FROM g WHERE pk = 5;
END $$;

-- TEST: insert-on-conflict-do-update-global-table
-- SQL:
DO $$
BEGIN
  INSERT INTO g VALUES (1, 0, 0) ON CONFLICT (pk) DO UPDATE SET a = a + 1;
END $$;

-- TEST: insert-on-conflict-do-update-global-table-check
-- SQL:
SELECT * FROM g WHERE pk = 1;
-- EXPECTED:
1, 2, 1

-- TEST: insert-on-conflict-do-update-global-table-restore
-- SQL:
DO $$
BEGIN
  UPDATE g SET a = 1 WHERE pk = 1;
END $$;

-- TEST: insert-different-pks-same-bucket
-- SQL:
DO $$
BEGIN
  INSERT INTO t VALUES (433, 1, 1), (1618, 2, 2);
END $$;
-- EXPECTED:

-- TEST: insert-different-pks-same-bucket-check
-- SQL:
SELECT * FROM t WHERE pk = 433 OR pk = 1618;
-- UNORDERED:
433, 1, 1,
1618, 2, 2

-- TEST: insert-with-function-call-non-key
-- SQL:
DO $$
BEGIN
  INSERT INTO t VALUES (300, COALESCE(NULL, 99), ABS(-7));
END $$;
-- EXPECTED:

-- TEST: insert-with-function-call-non-key-check
-- SQL:
SELECT * FROM t WHERE pk = 300;
-- EXPECTED:
300, 99, 7

-- TEST: insert-cast-constant-from-dk
-- SQL:
DO $$
BEGIN
  INSERT INTO t VALUES (400::int, 99, 7);
END $$;
-- EXPECTED:

-- TEST: insert-cast-constant-from-dk-check
-- SQL:
SELECT * FROM t WHERE pk = 400;
-- EXPECTED:
400, 99, 7

-- TEST: explain-insert
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw)
DO $$
BEGIN
  INSERT INTO t VALUES (400, 99 + 1, 1 + 1);
END $$;
-- EXPECTED:
╭────────────────────────────────────────╮
│ 1. Query (CONST-FILTERED STORAGE, 1/1) │
╰────────────────────────────────────────╯
''
INSERT INTO "t" ("pk", "a", "b", "bucket_id") VALUES ( 400::int, 99::int + 1::int, 1::int + 1::int, 590::int )
''
plan:
    [0] TRIVIAL

-- TEST: insert-with-subquery-in-values-error
-- SQL:
DO $$
BEGIN
  INSERT INTO t VALUES (400, (SELECT 1), 1);
END $$;
-- ERROR:
INSERT in transaction does not support subqueries in VALUES

-- TEST: insert-from-select-error
-- SQL:
DO $$
BEGIN
  INSERT INTO t SELECT pk + 100, a, b FROM t WHERE pk = 1;
END $$;
-- ERROR:
statement 1 \(DML\): cannot run in a transactional block because it requires cross-shard data movement; restrict by the sharding key, or move it outside the block

-- TEST: dollar-in-string-literals-is-not-replaced-with-colon
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT '$1'; END $$;
-- EXPECTED:
$1,

-- TEST: dollar-in-identifiers-is-not-replaced-with-colon
-- SQL:
DO $$ BEGIN RETURN QUERY WITH t("$1", ":1") AS (SELECT 1, 2) SELECT "$1", ":1" FROM t; END $$;
-- EXPECTED:
1,2,

-- TEST: block-with-motions
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT * FROM t WHERE pk = 1 LIMIT 1; END $$;
-- EXPECTED:
1,3,1

-- TEST: block-with-subquery
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT pk FROM (SELECT * FROM t WHERE pk = 1) s ORDER BY pk LIMIT 1; END $$;
-- EXPECTED:
1

-- TEST: block-with-cte
-- SQL:
DO $$ BEGIN RETURN QUERY WITH cte AS (SELECT * FROM t WHERE pk = 1) SELECT pk FROM cte ORDER BY pk LIMIT 1; END $$;
-- EXPECTED:
1

-- TEST: multibucket-block-1
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT * FROM t WHERE pk = 1 AND pk = 2; END $$;
-- ERROR:
transaction can only be executed on a single bucket, got \[\]

-- TEST: multibucket-block-2
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT * FROM t WHERE pk = 1 OR pk = 2; END $$;
-- ERROR:
transaction can only be executed on a single bucket, got \[1410, 1934\]

-- TEST: block-cross-filter-contradiction
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT pk FROM (SELECT pk, a FROM t WHERE pk = 1 AND a = 1) q WHERE a = 2; END $$;
-- ERROR:
transaction can only be executed on a single bucket, got \[\]

-- TEST: block-contradictory-join-count
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT count(*) FROM (SELECT pk FROM t WHERE pk = 1) l JOIN (SELECT pk FROM t WHERE pk = 2) r ON l.pk = r.pk; END $$;
-- EXPECTED:
0

-- TEST: block-global-where-false
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT pk FROM g WHERE false; END $$;
-- EXPECTED:

-- TEST: block-global-contradiction
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT pk FROM g WHERE pk = 1 AND 1 = 2; END $$;
-- EXPECTED:

-- TEST: block-global-join-on-false
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT x.pk FROM g x JOIN g y ON false; END $$;
-- EXPECTED:

-- TEST: block-global-let-where-false
-- SQL:
DO $$ BEGIN LET v = (SELECT a FROM g WHERE false); RETURN QUERY SELECT v; END $$;
-- EXPECTED:
null

-- TEST: block-global-where-false-with-sharded
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT pk FROM g WHERE false;
  RETURN QUERY SELECT pk FROM t WHERE pk = 1;
END $$;
-- EXPECTED:
1

-- TEST: explain-buckets-per-query
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw, buckets)
DO $$ BEGIN
  LET v = (SELECT 1);
  IF v = 1 THEN
    DELETE FROM t WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭─────────────────────╮
│ 1. Let "v" (ROUTER) │
╰─────────────────────╯
''
SELECT 1::int as "col_1"
''
plan:
    [0] TRIVIAL
''
buckets = any
''
╭───────────────────────╮
│ 2.1. If cond (ROUTER) │
╰───────────────────────╯
''
SELECT :v::int = 1::int as "cond"
''
plan:
    [0] TRIVIAL
''
buckets = any
''
╭───────────────────────────────────────────────────╮
│ 2.2. If body: Query (CONST-FILTERED STORAGE, 1/1) │
╰───────────────────────────────────────────────────╯
''
DELETE FROM "t" WHERE "t"."pk" = 1::int
''
plan:
    [0] SEARCH TABLE t USING PRIMARY KEY (pk=?) (~1 row)
''
buckets = [1934]
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets = [1934]

-- TEST: explain-multibucket-block-is-accepted
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw, buckets)
DO $$ BEGIN RETURN QUERY SELECT * FROM t WHERE pk = 1 OR pk = 2; END $$;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭───────────────────────────────────────────────╮
│ 1. Return query (CONST-FILTERED STORAGE, 1/1) │
╰───────────────────────────────────────────────╯
''
SELECT "t"."pk", "t"."a", "t"."b" FROM "t" WHERE "t"."pk" = 1::int or "t"."pk" = 2::int
''
plan:
    [0] SEARCH TABLE t USING PRIMARY KEY (pk=?) (~2 rows)
    [0] EXECUTE LIST SUBQUERY 1
''
buckets = [1410, 1934]
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets = [1410, 1934]

-- TEST: explain-empty-bucket-block-is-accepted
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw, buckets)
DO $$ BEGIN RETURN QUERY SELECT * FROM t WHERE pk = 1 AND pk = 2; END $$;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭──────────────────────────╮
│ 1. Return query (ROUTER) │
╰──────────────────────────╯
''
SELECT "t"."pk", "t"."a", "t"."b" FROM "t" WHERE false::bool
''
plan:
    [0] SCAN TABLE t (~1048576 rows)
''
buckets = []
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets = []

-- TEST: explain-all-buckets-block-is-accepted
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw, buckets)
DO $$ BEGIN DELETE FROM t; END $$;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭──────────────────────────╮
│ 1. Query (WHOLE STORAGE) │
╰──────────────────────────╯
''
DELETE FROM "t"
''
plan:
    [0] TRIVIAL
''
buckets <= [1-3000]
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets <= [1-3000]

-- TEST: explain-disagreeing-buckets-block-is-accepted
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw, buckets)
DO $$ BEGIN
  RETURN QUERY SELECT * FROM t WHERE pk = 1;
  DELETE FROM t WHERE pk = 2;
END $$;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭───────────────────────────────────────────────╮
│ 1. Return query (CONST-FILTERED STORAGE, 1/1) │
╰───────────────────────────────────────────────╯
''
SELECT "t"."pk", "t"."a", "t"."b" FROM "t" WHERE "t"."pk" = 1::int
''
plan:
    [0] SEARCH TABLE t USING PRIMARY KEY (pk=?) (~1 row)
''
buckets = [1934]
''
╭────────────────────────────────────────╮
│ 2. Query (CONST-FILTERED STORAGE, 1/1) │
╰────────────────────────────────────────╯
''
DELETE FROM "t" WHERE "t"."pk" = 2::int
''
plan:
    [0] SEARCH TABLE t USING PRIMARY KEY (pk=?) (~1 row)
''
buckets = [1410]
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets = [1410, 1934]

-- TEST: explain-logical-disagreeing-buckets-block
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (logical)
DO $$ BEGIN
  RETURN QUERY SELECT * FROM t WHERE pk = 1;
  DELETE FROM t WHERE pk = 2;
END $$;
-- EXPECTED:
╭───────────────────────────────────────────────╮
│ 1. Return query (CONST-FILTERED STORAGE, 1/1) │
╰───────────────────────────────────────────────╯
''
SELECT "t"."pk", "t"."a", "t"."b" FROM "t" WHERE "t"."pk" = 1::int
''
projection (t.pk::int -> pk, t.a::int -> a, t.b::int -> b)
  selection (t.pk::int = 1::int)
    scan t
''
╭────────────────────────────────────────╮
│ 2. Query (CONST-FILTERED STORAGE, 1/1) │
╰────────────────────────────────────────╯
''
DELETE FROM "t" WHERE "t"."pk" = 2::int
''
delete from t
  projection (t.pk::int -> pk_col_0)
    selection (t.pk::int = 2::int)
      scan t

-- TEST: explain-insert-keeps-its-own-bucket
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw, buckets)
DO $$ BEGIN
  RETURN QUERY SELECT * FROM t WHERE pk = 1;
  INSERT INTO t VALUES (2, 2, 2) ON CONFLICT DO REPLACE;
END $$;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭───────────────────────────────────────────────╮
│ 1. Return query (CONST-FILTERED STORAGE, 1/1) │
╰───────────────────────────────────────────────╯
''
SELECT "t"."pk", "t"."a", "t"."b" FROM "t" WHERE "t"."pk" = 1::int
''
plan:
    [0] SEARCH TABLE t USING PRIMARY KEY (pk=?) (~1 row)
''
buckets = [1934]
''
╭────────────────────────────────────────╮
│ 2. Query (CONST-FILTERED STORAGE, 1/1) │
╰────────────────────────────────────────╯
''
INSERT OR REPLACE INTO "t" ("pk", "a", "b", "bucket_id") VALUES (2::int, 2::int, 2::int, 1410::int)
''
plan:
    [0] TRIVIAL
''
buckets = [1410]
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets = [1410, 1934]

-- TEST: explain-multibucket-insert-gets-per-row-buckets
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (logical, raw, buckets)
DO $$ BEGIN
  INSERT INTO t VALUES (1, 1, 1), (2, 2, 2), (1, 3, 3) ON CONFLICT DO REPLACE;
END $$;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Logical plan                                                       
──────────────────────────────────────────────────────────────────────
''
╭────────────────────────────────────────╮
│ 1. Query (CONST-FILTERED STORAGE, 1/1) │
╰────────────────────────────────────────╯
''
INSERT OR REPLACE INTO "t" ("pk", "a", "b", "bucket_id") VALUES (1::int, 1::int, 1::int, 1934::int), (2::int, 2::int, 2::int, 1410::int), (1::int, 3::int, 3::int, 1934::int)
''
insert into t on conflict: replace
  values
    value ROW(1::int, 1::int, 1::int, 1934::int)
    value ROW(2::int, 2::int, 2::int, 1410::int)
    value ROW(1::int, 3::int, 3::int, 1934::int)
''
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭────────────────────────────────────────╮
│ 1. Query (CONST-FILTERED STORAGE, 1/1) │
╰────────────────────────────────────────╯
''
INSERT OR REPLACE INTO "t" ("pk", "a", "b", "bucket_id") VALUES (1::int, 1::int, 1::int, 1934::int), (2::int, 2::int, 2::int, 1410::int), (1::int, 3::int, 3::int, 1934::int)
''
plan:
    [0] TRIVIAL
''
buckets = [1410, 1934]
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets = [1410, 1934]

-- TEST: explain-motion-block-reports-error
-- SQL:
EXPLAIN (logical, raw)
DO $$ BEGIN RETURN QUERY SELECT * FROM t ORDER BY pk; END $$;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Logical plan                                                       
──────────────────────────────────────────────────────────────────────
''
╭─────────────────────────────────╮
│ 1. Return query (WHOLE STORAGE) │
╰─────────────────────────────────╯
''
**Error**: cannot generate SQL: the query requires cross-shard data movement
''
projection (pk::int, a::int, b::int)
  order by (pk::int)
    motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
      scan
        projection (t.pk::int -> pk, t.a::int -> a, t.b::int -> b)
          scan t
''
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭─────────────────────────────────╮
│ 1. Return query (WHOLE STORAGE) │
╰─────────────────────────────────╯
''
**Error**: cannot generate SQL: the query requires cross-shard data movement

-- TEST: explain-motion-block-buckets-are-upper-bound
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw, buckets)
DO $$ BEGIN
  INSERT INTO t VALUES (2, 2, (SELECT 1));
END $$;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭─────────────────────────────────────────╮
│ 1. Query (DYN-FILTERED STORAGE, <= 1/1) │
╰─────────────────────────────────────────╯
''
**Error**: cannot generate SQL: INSERT in transaction does not support subqueries in VALUES
''
buckets <= [1410]
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets = [1410]

-- TEST: multibucket-block-still-rejected-without-explain
-- SQL:
DO $$ BEGIN
  RETURN QUERY SELECT * FROM t WHERE pk = 1;
  DELETE FROM t WHERE pk = 2;
END $$;
-- ERROR:
statement 1 \(RETURN QUERY\) and statement 2 \(DML\): different buckets: \[1934\] and \[1410\]

-- TEST: block-with-sql_vdbe_opcode_max-0
-- SQL:
do $$ BEGIN RETURN QUERY select * from t where pk = 1; END $$ option (sql_vdbe_opcode_max = 0);
-- EXPECTED:
1, 3, 1

-- TEST: block-with-sql_vdbe_opcode_max-1
-- SQL:
do $$ BEGIN RETURN QUERY select * from t where pk = 1; END $$ option (sql_vdbe_opcode_max = 1);
-- ERROR:
Reached a limit on max executed vdbe opcodes. Limit: 1

-- TEST: block-delete-1
-- SQL:
do $$ BEGIN DELETE FROM t WHERE pk = 1; END $$;
-- EXPECTED:

-- TEST: block-delete-1-check
-- SQL:
SELECT * FROM t WHERE pk = 1;
-- EXPECTED:

-- TEST: block-delete-2
-- SQL:
do $$ BEGIN DELETE FROM t; END $$;
-- ERROR:
transaction cannot be executed on all buckets

-- TEST: block-delete-with-return-query
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT * FROM t WHERE pk = 2;
  DELETE FROM t WHERE pk = 2;
END $$;
-- EXPECTED:
2, 6, 2

-- TEST: block-delete-with-return-query-check
-- SQL:
SELECT * FROM t WHERE pk = 2;
-- EXPECTED:

-- TEST: explain-block-delete-with-return-query
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw)
DO $$ BEGIN
  RETURN QUERY SELECT * FROM t WHERE pk = 2;
  DELETE FROM t WHERE pk = 2;
END $$;
-- EXPECTED:
╭───────────────────────────────────────────────╮
│ 1. Return query (CONST-FILTERED STORAGE, 1/1) │
╰───────────────────────────────────────────────╯
''
SELECT "t"."pk", "t"."a", "t"."b" FROM "t" WHERE "t"."pk" = 2::int
''
plan:
    [0] SEARCH TABLE t USING PRIMARY KEY (pk=?) (~1 row)
''
╭────────────────────────────────────────╮
│ 2. Query (CONST-FILTERED STORAGE, 1/1) │
╰────────────────────────────────────────╯
''
DELETE FROM "t" WHERE "t"."pk" = 2::int
''
plan:
    [0] SEARCH TABLE t USING PRIMARY KEY (pk=?) (~1 row)


-- TEST: block-delete-with-return-query-check
-- SQL:
SELECT * FROM t WHERE pk = 2;
-- EXPECTED:

-- TEST: explain-block-multistmt-with-constants
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw)
DO $$ BEGIN
  RETURN QUERY SELECT * FROM t WHERE pk = 1;
  RETURN QUERY SELECT * FROM t WHERE pk = 1;
END $$;
-- EXPECTED:
╭───────────────────────────────────────────────╮
│ 1. Return query (CONST-FILTERED STORAGE, 1/1) │
╰───────────────────────────────────────────────╯
''
SELECT "t"."pk", "t"."a", "t"."b" FROM "t" WHERE "t"."pk" = 1::int
''
plan:
    [0] SEARCH TABLE t USING PRIMARY KEY (pk=?) (~1 row)
''
╭───────────────────────────────────────────────╮
│ 2. Return query (CONST-FILTERED STORAGE, 1/1) │
╰───────────────────────────────────────────────╯
''
SELECT "t"."pk", "t"."a", "t"."b" FROM "t" WHERE "t"."pk" = 1::int
''
plan:
    [0] SEARCH TABLE t USING PRIMARY KEY (pk=?) (~1 row)

-- TEST: explain-block-mixed-stmts-with-constants
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw)
DO $$ BEGIN
  RETURN QUERY SELECT * FROM t WHERE pk = 1;
  DELETE FROM t WHERE pk = 1;
END $$;
-- EXPECTED:
╭───────────────────────────────────────────────╮
│ 1. Return query (CONST-FILTERED STORAGE, 1/1) │
╰───────────────────────────────────────────────╯
''
SELECT "t"."pk", "t"."a", "t"."b" FROM "t" WHERE "t"."pk" = 1::int
''
plan:
    [0] SEARCH TABLE t USING PRIMARY KEY (pk=?) (~1 row)
''
╭────────────────────────────────────────╮
│ 2. Query (CONST-FILTERED STORAGE, 1/1) │
╰────────────────────────────────────────╯
''
DELETE FROM "t" WHERE "t"."pk" = 1::int
''
plan:
    [0] SEARCH TABLE t USING PRIMARY KEY (pk=?) (~1 row)

-- TEST: block-delete-with-subquery-1
-- SQL:
do $$ BEGIN DELETE FROM t WHERE pk = (SELECT 1); END $$;
-- ERROR:
DELETE in transaction cannot have subqueries

-- TEST: update-with-subquery-1
-- SQL:
do $$ BEGIN UPDATE t SET b = (SELECT 1) WHERE pk = 1; END $$;
-- ERROR:
UPDATE in transaction cannot have subqueries

-- TEST: update-with-subquery-2
-- SQL:
do $$ BEGIN UPDATE t SET b = 1 WHERE pk = 1 AND a = (SELECT 1); END $$;
-- ERROR:
UPDATE in transaction cannot have subqueries

-- TEST: update-with-subquery-3
-- SQL:
do $$ BEGIN UPDATE t SET b = 1 FROM (SELECT 1) WHERE pk = 1; END $$;
-- ERROR:
UPDATE in transaction cannot have subqueries

-- TEST: let-init
-- SQL:
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (pk INT PRIMARY KEY, a INT, b INT);
INSERT INTO t1 VALUES (1,1,1), (2,2,2), (3,3,3), (4,4,4);
DROP TABLE IF EXISTS t2;
CREATE TABLE t2 (pk INT PRIMARY KEY, a INT, b INT);
INSERT INTO t2 VALUES (1,-1,-1), (2,-2,-2), (3,-3,-3), (4,-4,-4);

-- TEST: let-basic
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t1 WHERE pk = 1);
  RETURN QUERY SELECT a + v FROM t2 WHERE pk = 1;
END $$;
-- EXPECTED:
0,

-- TEST: let-no-rows-1
-- SQL:
DO $$
BEGIN
  LET v = (SELECT 1 LIMIT 0);
  RETURN QUERY SELECT v;
END $$;
-- EXPECTED:
NULL

-- TEST: let-no-rows-2
-- SQL:
DO $$
BEGIN
  LET v = (SELECT '' LIMIT 0);
  RETURN QUERY SELECT v || 'foo';
END $$;
-- EXPECTED:
NULL

-- TEST: let-feeds-update
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t1 WHERE pk = 1);
  UPDATE t2 SET b = v + 100 WHERE pk = 1;
END $$;
-- EXPECTED:

-- TEST: let-feeds-update-check
-- SQL:
SELECT * FROM t2 WHERE pk = 1;
-- EXPECTED:
1, -1, 101

-- TEST: let-reused
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t1 WHERE pk = 2);
  RETURN QUERY SELECT v;
  RETURN QUERY SELECT v + v;
END $$;
-- UNORDERED:
2,
4,

-- TEST: let-from-prior-let
-- SQL:
DO $$
BEGIN
  LET x = (SELECT a FROM t1 WHERE pk = 2);
  LET y = (SELECT x + 1);
  RETURN QUERY SELECT x;
  RETURN QUERY SELECT y;
END $$;
-- UNORDERED:
2,
3,

-- TEST: let-redeclared-same-type
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t1 WHERE pk = 2);
  LET v = (SELECT v + 100);
  RETURN QUERY SELECT v;
END $$;
-- EXPECTED:
102,

-- TEST: let-null-when-rhs-empty
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t1 WHERE pk = 999);
  RETURN QUERY SELECT v IS NULL;
END $$;
-- EXPECTED:
True,

-- TEST: let-on-shard-key-rejects
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t1 WHERE pk = 2);
  RETURN QUERY SELECT a FROM t1 WHERE pk = v;
END $$;
-- ERROR:
transaction cannot be executed on all buckets

-- TEST: let-rhs-must-be-single-column
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a, b FROM t1 WHERE pk = 1);
  RETURN QUERY SELECT v;
END $$;
-- ERROR:
LET RHS must be a single-column query

-- TEST: let-unused-accepted
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t1 WHERE pk = 1);
  RETURN QUERY SELECT 1;
END $$;
-- EXPECTED:
1

-- TEST: let-unused-redefined-accepted
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t1 WHERE pk = 1);
  LET v = (SELECT a FROM t2 WHERE pk = 1);
  RETURN QUERY SELECT 1;
END $$;
-- EXPECTED:
1

-- TEST: let-redeclared-different-type-rejected-1
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t2 WHERE pk = 1);
  LET v = (SELECT 'x');
  RETURN QUERY SELECT v;
END $$;
-- ERROR:
LET variable "v" cannot be redeclared with a different type

-- TEST: let-redeclared-different-type-rejected-2
-- SQL:
DO $$
BEGIN
  LET a = (SELECT 1);
  RETURN QUERY SELECT a::text;
  LET a = (SELECT 'kek');
  RETURN QUERY SELECT a;
END $$;
-- ERROR:
LET variable "a" cannot be redeclared with a different type

-- TEST: let-redeclared-returns-new-value
-- SQL:
DO $$
BEGIN
  LET a = (SELECT 1);
  RETURN QUERY SELECT a;
  LET a = (SELECT 2);
  RETURN QUERY SELECT a;
END $$;
-- UNORDERED:
1,
2

-- TEST: let-ambiguous-with-column
-- SQL:
DO $$
BEGIN
  LET a = (SELECT 1);
  RETURN QUERY SELECT a FROM t1 WHERE pk = 1;
END $$;
-- ERROR:
column reference "a" is ambiguous: it could refer to either a LET variable or a table column

-- TEST: if-init
-- SQL:
DROP TABLE IF EXISTS t2;
CREATE TABLE t2 (pk INT PRIMARY KEY, a INT, b INT);
INSERT INTO t2 VALUES (1,10,10), (2,20,20), (3,30,30), (4,40,40);
DROP TABLE IF EXISTS t3;
CREATE TABLE t3 (pk INT PRIMARY KEY, a INT, b INT);
INSERT INTO t3 VALUES (1,100,100), (2,200,200), (3,300,300), (4,400,400);
DROP TABLE IF EXISTS g2;
CREATE TABLE g2 (pk INT PRIMARY KEY, a INT) DISTRIBUTED GLOBALLY;
INSERT INTO g2 VALUES (1, 1);

-- TEST: if-true-fires
-- SQL:
DO $$
BEGIN
  IF true THEN
    UPDATE t2 SET b = 99 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: if-true-fires-check
-- SQL:
SELECT b FROM t2 WHERE pk = 1;
-- EXPECTED:
99,

-- TEST: if-false-skipped
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT b FROM t2 WHERE pk = 2;
  IF false THEN
    UPDATE t2 SET b = -1 WHERE pk = 2;
  END IF;
END $$;
-- EXPECTED:
20

-- TEST: if-false-skipped-check
-- SQL:
SELECT b FROM t2 WHERE pk = 2;
-- EXPECTED:
20,

-- TEST: if-null-skipped
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT b FROM t2 WHERE pk = 3;
  IF NULL THEN
    UPDATE t2 SET b = -1 WHERE pk = 3;
  END IF;
END $$;
-- EXPECTED:
30

-- TEST: if-null-skipped-check
-- SQL:
SELECT b FROM t2 WHERE pk = 3;
-- EXPECTED:
30,

-- TEST: if-let-feeds-cond
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t2 WHERE pk = 1);
  IF v > 0 THEN
    UPDATE t2 SET b = 111 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: if-let-feeds-cond-check
-- SQL:
SELECT b FROM t2 WHERE pk = 1;
-- EXPECTED:
111,

-- TEST: if-let-feeds-body
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t2 WHERE pk = 1);
  IF v + 1 = v + 1 THEN
    UPDATE t2 SET b = v + 500 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: if-let-feeds-body-check
-- SQL:
SELECT b FROM t2 WHERE pk = 1;
-- EXPECTED:
510,

-- TEST: if-multiple-body-stmts
-- SQL:
DO $$
BEGIN
  IF null is null THEN
    UPDATE t2 SET a = 777 WHERE pk = 4;
    UPDATE t2 SET b = 888 WHERE pk = 4;
  END IF;
END $$;
-- EXPECTED:

-- TEST: if-multiple-body-stmts-check
-- SQL:
SELECT a, b FROM t2 WHERE pk = 4;
-- EXPECTED:
777, 888

-- TEST: updates-after-if
-- SQL:
DO $$
BEGIN
  IF true THEN
    UPDATE t2 SET a = 0 WHERE pk = 4;
    UPDATE t2 SET b = 0 WHERE pk = 4;
  END IF;
  UPDATE t2 SET a = a + 123 WHERE pk = 4;
  UPDATE t2 SET b = b + 456 WHERE pk = 4;
END $$;
-- EXPECTED:

-- TEST: updates-after-if-check
-- SQL:
SELECT a, b FROM t2 WHERE pk = 4;
-- EXPECTED:
123, 456

-- TEST: updates-with-let-var-after-if
-- SQL:
DO $$
BEGIN
  LET v = (SELECT 10);
  IF v = v OR v <> v THEN
    UPDATE t2 SET a = 0 WHERE pk = 4;
    UPDATE t2 SET b = 0 WHERE pk = 4;
  END IF;
  UPDATE t2 SET a = a + v WHERE pk = 4;
  UPDATE t2 SET b = b + v * 2 WHERE pk = 4;
END $$;
-- EXPECTED:

-- TEST: updates-with-let-var-after-check
-- SQL:
SELECT a, b FROM t2 WHERE pk = 4;
-- EXPECTED:
10, 20

-- TEST: multiple-ifs
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t2 WHERE pk = 4);

  RETURN QUERY SELECT a FROM t2 WHERE pk = 4;
  RETURN QUERY SELECT b FROM t2 WHERE pk = 4;

  IF v = 10 THEN
    UPDATE t2 SET a = 0 WHERE pk = 4;
  END IF;

  IF v <> 10 THEN
    UPDATE t2 SET b = 0 WHERE pk = 4;
  END IF;

  IF v = v OR v <> v THEN
    UPDATE t2 SET a = a + v WHERE pk = 4;
    UPDATE t2 SET b = b + v * 2 WHERE pk = 4;
  END IF;
END $$;
-- UNORDERED:
10, 20

-- TEST: multiple-ifs-check
-- SQL:
SELECT a, b FROM t2 WHERE pk = 4;
-- EXPECTED:
10, 40

-- TEST: if-body-must-be-dml
-- SQL:
DO $$
BEGIN
  IF true THEN
    SELECT 1;
  END IF;
END $$;
-- ERROR:
bare DQL is not allowed, use LET or RETURN QUERY

-- TEST: if-body-let-init
-- SQL:
DROP TABLE IF EXISTS t5;
CREATE TABLE t5 (pk INT PRIMARY KEY, a INT);
INSERT INTO t5 VALUES (1, 10);

-- TEST: if-body-let-feeds-body-dml
-- SQL:
DO $$
BEGIN
  IF true THEN
    LET v = (SELECT a FROM t5 WHERE pk = 1);
    UPDATE t5 SET a = v * 2 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: if-body-let-feeds-body-dml-check
-- SQL:
SELECT a FROM t5 WHERE pk = 1;
-- EXPECTED:
20,

-- TEST: if-body-let-seeded-from-outer-let
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t5 WHERE pk = 1);
  IF v > 0 THEN
    LET w = (SELECT v + 5);
    RETURN QUERY SELECT w;
    UPDATE t5 SET a = w WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:
25

-- TEST: if-body-let-seeded-from-outer-let-check
-- SQL:
SELECT a FROM t5 WHERE pk = 1;
-- EXPECTED:
25,

-- TEST: if-body-let-out-of-scope-after-end-if
-- SQL:
DO $$
BEGIN
  LET g = (SELECT a FROM t5 WHERE pk = 1);
  IF g > 0 THEN
    LET v = (SELECT g * 2);
  END IF;
  RETURN QUERY SELECT v;
END $$;
-- ERROR:
LET variable "v" is out of scope

-- TEST: if-body-let-cannot-shadow-an-outer-one
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t5 WHERE pk = 1);
  IF v > 0 THEN
    LET v = (SELECT 1);
  END IF;
END $$;
-- ERROR:
LET variable "v" is already declared outside IF body

-- TEST: sibling-if-bodies-bind-the-name-independently
-- SQL:
DO $$
BEGIN
  IF true THEN
    LET v = (SELECT a FROM t5 WHERE pk = 1);
    RETURN QUERY SELECT v;
  END IF;
  IF true THEN
    LET v = (SELECT a * 3 FROM t5 WHERE pk = 1);
    RETURN QUERY SELECT v;
  END IF;
END $$;
-- UNORDERED:
25, 75

-- TEST: sibling-if-bodies-may-bind-unrelated-types
-- SQL:
DO $$
BEGIN
  IF true THEN LET v = (SELECT 1); END IF;
  IF true THEN LET v = (SELECT 'x'); END IF;
END $$;
-- EXPECTED:

-- TEST: if-body-let-after-body-dml
-- SQL:
DO $$
BEGIN
  IF true THEN
    UPDATE t5 SET a = 1 WHERE pk = 1;
    LET v = (SELECT a FROM t5 WHERE pk = 1);
  END IF;
END $$;
-- ERROR:
LET and RETURN QUERY statements must precede all DML statements

-- TEST: if-body-let-must-be-single-column
-- SQL:
DO $$
BEGIN
  IF true THEN
    LET v = (SELECT pk, a FROM t5 WHERE pk = 1);
  END IF;
END $$;
-- ERROR:
LET RHS must be a single-column query

-- TEST: if-body-return-query-init
-- SQL:
DROP TABLE IF EXISTS t4;
CREATE TABLE t4 (pk INT PRIMARY KEY, a INT);
INSERT INTO t4 VALUES (1, 10);

-- TEST: if-body-return-query-without-tables
-- SQL:
DO $$
BEGIN
  LET x = (SELECT 1);
  IF x >= 0 THEN
    RETURN QUERY SELECT x;
  END IF;
END $$;
-- EXPECTED:
1

-- TEST: if-body-return-query-fires
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t4 WHERE pk = 1);
  IF v >= 0 THEN
    RETURN QUERY SELECT v;
  END IF;
END $$;
-- EXPECTED:
10

-- TEST: if-body-return-query-skipped
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t4 WHERE pk = 1);
  IF v < 0 THEN
    RETURN QUERY SELECT v;
  END IF;
END $$;
-- EXPECTED:

-- TEST: if-body-return-query-multi-column
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t4 WHERE pk = 1);
  IF v >= 0 THEN
    RETURN QUERY SELECT v, v * 2;
  END IF;
END $$;
-- EXPECTED:
10, 20

-- TEST: if-body-return-query-then-dml
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t4 WHERE pk = 1);
  IF v >= 0 THEN
    RETURN QUERY SELECT v;
    UPDATE t4 SET a = a + 1 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:
10

-- TEST: if-body-return-query-then-dml-check
-- SQL:
SELECT a FROM t4 WHERE pk = 1;
-- EXPECTED:
11,

-- TEST: if-body-return-query-joins-top-level-one
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t4 WHERE pk = 1);
  RETURN QUERY SELECT v;
  IF v >= 0 THEN
    RETURN QUERY SELECT v * 10;
  END IF;
END $$;
-- UNORDERED:
11, 110

-- TEST: read-only-if-may-precede-reads
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t4 WHERE pk = 1);
  IF v >= 0 THEN
    RETURN QUERY SELECT v;
  END IF;
  RETURN QUERY SELECT v * 100;
  UPDATE t4 SET a = a WHERE pk = 1;
END $$;
-- UNORDERED:
11, 1100

-- TEST: empty-if-body-is-a-no-op
-- SQL:
DO $$ BEGIN IF true THEN END IF; END $$;
-- EXPECTED:

-- TEST: explain-empty-if-body-is-a-no-op
-- SQL:
explain (raw, logical)
DO $$ BEGIN IF true THEN END IF; END $$;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Logical plan                                                       
──────────────────────────────────────────────────────────────────────
''
╭───────────────────────╮
│ 1.1. If cond (ROUTER) │
╰───────────────────────╯
''
SELECT true::bool as "cond"
''
projection (true::bool -> cond)
''
──────────────────────────────────────────────────────────────────────
 # Raw plan                                                           
──────────────────────────────────────────────────────────────────────
''
╭───────────────────────╮
│ 1.1. If cond (ROUTER) │
╰───────────────────────╯
''
SELECT true::bool as "cond"
''
plan:
    [0] TRIVIAL

-- TEST: empty-if-body-with-a-false-condition
-- SQL:
DO $$ BEGIN IF false THEN END IF; END $$;
-- EXPECTED:

-- TEST: empty-if-body-alongside-real-work
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t4 WHERE pk = 1);
  IF v > 0 THEN
  END IF;
  RETURN QUERY SELECT v;
  UPDATE t4 SET a = v WHERE pk = 1;
END $$;
-- EXPECTED:
11

-- TEST: empty-if-body-alongside-real-work-check
-- SQL:
SELECT a FROM t4 WHERE pk = 1;
-- EXPECTED:
11,

-- TEST: empty-nested-if-body
-- SQL:
DO $$
BEGIN
  IF true THEN
    IF true THEN
    END IF;
    UPDATE t4 SET a = 42 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: empty-nested-if-body-check
-- SQL:
SELECT a FROM t4 WHERE pk = 1;
-- EXPECTED:
42,

-- TEST: explain-stage-numbering
-- SQL:
EXPLAIN (raw)
DO $$ BEGIN
    LET a = (SELECT 'hello');
    IF true THEN
        LET x = (SELECT 1);
        LET y = (SELECT 1);
    END IF;
END $$;
-- EXPECTED:
╭────────────────────────────────╮
│ 1. **Unused** let "a" (ROUTER) │
╰────────────────────────────────╯
''
SELECT 'hello'::text as "col_1"
''
plan:
    [0] TRIVIAL
''
╭───────────────────────╮
│ 2.1. If cond (ROUTER) │
╰───────────────────────╯
''
SELECT true::bool as "cond"
''
plan:
    [0] TRIVIAL
''
╭───────────────────────────────────────────╮
│ 2.2. If body: **Unused** let "x" (ROUTER) │
╰───────────────────────────────────────────╯
''
SELECT 1::int as "col_1"
''
plan:
    [0] TRIVIAL
''
╭───────────────────────────────────────────╮
│ 2.3. If body: **Unused** let "y" (ROUTER) │
╰───────────────────────────────────────────╯
''
SELECT 1::int as "col_1"
''
plan:
    [0] TRIVIAL

-- TEST: explain-stage-numbering-matches-the-logical-plan
-- SQL:
EXPLAIN
DO $$ BEGIN
    LET a = (SELECT 'hello');
    IF true THEN
        LET x = (SELECT 1);
        LET y = (SELECT 1);
    END IF;
END $$;
-- EXPECTED:
──────────────────────────────────────────────────────────────────────
 # Logical plan                                                       
──────────────────────────────────────────────────────────────────────
''
╭────────────────────────────────╮
│ 1. **Unused** let "a" (ROUTER) │
╰────────────────────────────────╯
''
SELECT 'hello'::text as "col_1"
''
projection ('hello'::text -> col_1)
''
╭───────────────────────╮
│ 2.1. If cond (ROUTER) │
╰───────────────────────╯
''
SELECT true::bool as "cond"
''
projection (true::bool -> cond)
''
╭───────────────────────────────────────────╮
│ 2.2. If body: **Unused** let "x" (ROUTER) │
╰───────────────────────────────────────────╯
''
SELECT 1::int as "col_1"
''
projection (1::int -> col_1)
''
╭───────────────────────────────────────────╮
│ 2.3. If body: **Unused** let "y" (ROUTER) │
╰───────────────────────────────────────────╯
''
SELECT 1::int as "col_1"
''
projection (1::int -> col_1)
''
──────────────────────────────────────────────────────────────────────
 # Buckets                                                            
──────────────────────────────────────────────────────────────────────
''
buckets = any

-- TEST: explain-nested-if-stage-numbering
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw)
DO $$
BEGIN
  LET v = (SELECT a FROM t4 WHERE pk = 1);
  IF v > 0 THEN
    RETURN QUERY SELECT v;
    IF v > 1 THEN
      UPDATE t4 SET a = v + 1 WHERE pk = 1;
    END IF;
    UPDATE t4 SET a = v + 2 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:
╭──────────────────────────────────────────╮
│ 1. Let "v" (CONST-FILTERED STORAGE, 1/1) │
╰──────────────────────────────────────────╯
''
SELECT "t4"."a" FROM "t4" WHERE "t4"."pk" = 1::int
''
plan:
    [0] SEARCH TABLE t4 USING PRIMARY KEY (pk=?) (~1 row)
''
╭───────────────────────╮
│ 2.1. If cond (ROUTER) │
╰───────────────────────╯
''
SELECT :v::int > 0::int as "cond"
''
plan:
    [0] TRIVIAL
''
╭─────────────────────────────────────╮
│ 2.2. If body: Return query (ROUTER) │
╰─────────────────────────────────────╯
''
SELECT :v::int as "col_1"
''
plan:
    [0] TRIVIAL
''
╭──────────────────────────────────╮
│ 2.3.1. If body: If cond (ROUTER) │
╰──────────────────────────────────╯
''
SELECT :v::int > 1::int as "cond"
''
plan:
    [0] TRIVIAL
''
╭──────────────────────────────────────────────────────────────╮
│ 2.3.2. If body: If body: Query (CONST-FILTERED STORAGE, 1/1) │
╰──────────────────────────────────────────────────────────────╯
''
UPDATE "t4" SET "a" = :v::int + 1::int WHERE "t4"."pk" = 1::int
''
plan:
    [0] SEARCH TABLE t4 USING PRIMARY KEY (pk=?) (~1 row)
''
╭───────────────────────────────────────────────────╮
│ 2.4. If body: Query (CONST-FILTERED STORAGE, 1/1) │
╰───────────────────────────────────────────────────╯
''
UPDATE "t4" SET "a" = :v::int + 2::int WHERE "t4"."pk" = 1::int
''
plan:
    [0] SEARCH TABLE t4 USING PRIMARY KEY (pk=?) (~1 row)

-- TEST: explain-if-body-return-query
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw)
DO $$
BEGIN
  IF true THEN
    RETURN QUERY SELECT 1;
    UPDATE t4 SET a = a WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:
╭───────────────────────╮
│ 1.1. If cond (ROUTER) │
╰───────────────────────╯
''
SELECT true::bool as "cond"
''
plan:
    [0] TRIVIAL
''
╭─────────────────────────────────────╮
│ 1.2. If body: Return query (ROUTER) │
╰─────────────────────────────────────╯
''
SELECT 1::int as "col_1"
''
plan:
    [0] TRIVIAL
''
╭───────────────────────────────────────────────────╮
│ 1.3. If body: Query (CONST-FILTERED STORAGE, 1/1) │
╰───────────────────────────────────────────────────╯
''
UPDATE "t4" SET "a" = "t4"."a" WHERE "t4"."pk" = 1::int
''
plan:
    [0] SEARCH TABLE t4 USING PRIMARY KEY (pk=?) (~1 row)

-- TEST: if-body-return-query-after-body-dml
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t4 WHERE pk = 1);
  IF v >= 0 THEN
    UPDATE t4 SET a = a + 1 WHERE pk = 1;
    RETURN QUERY SELECT v;
  END IF;
END $$;
-- ERROR:
LET and RETURN QUERY statements must precede all DML statements

-- TEST: if-body-return-query-after-top-level-dml
-- SQL:
DO $$
BEGIN
  UPDATE t4 SET a = a + 1 WHERE pk = 1;
  IF true THEN
    RETURN QUERY SELECT 1;
  END IF;
END $$;
-- ERROR:
LET and RETURN QUERY statements must precede all DML statements

-- TEST: if-body-return-query-type-mismatch
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT 1;
  IF true THEN
    RETURN QUERY SELECT 'x';
  END IF;
END $$;
-- ERROR:
RETURN QUERY types cannot be matched

-- TEST: nested-if-init
-- SQL:
DROP TABLE IF EXISTS t6;
CREATE TABLE t6 (pk INT PRIMARY KEY, a INT);
INSERT INTO t6 VALUES (1, 0);

-- TEST: nested-if-both-true-fires
-- SQL:
DO $$
BEGIN
  IF true THEN
    IF true THEN
      UPDATE t6 SET a = a + 1 WHERE pk = 1;
    END IF;
  END IF;
END $$;
-- EXPECTED:

-- TEST: nested-if-both-true-fires-check
-- SQL:
SELECT a FROM t6 WHERE pk = 1;
-- EXPECTED:
1,

-- TEST: nested-if-inner-false-skips-only-inner
-- SQL:
DO $$
BEGIN
  IF true THEN
    IF false THEN
      UPDATE t6 SET a = a + 10 WHERE pk = 1;
    END IF;
    UPDATE t6 SET a = a + 100 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: nested-if-inner-false-skips-only-inner-check
-- SQL:
SELECT a FROM t6 WHERE pk = 1;
-- EXPECTED:
101,

-- TEST: nested-if-outer-false-skips-the-whole-subtree
-- SQL:
DO $$
BEGIN
  IF false THEN
    UPDATE t6 SET a = a + 1000 WHERE pk = 1;
    IF true THEN
      UPDATE t6 SET a = a + 10000 WHERE pk = 1;
    END IF;
    UPDATE t6 SET a = a + 100000 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: nested-if-outer-false-skips-the-whole-subtree-check
-- SQL:
SELECT a FROM t6 WHERE pk = 1;
-- EXPECTED:
101,

-- TEST: nested-if-three-levels-deep
-- SQL:
DO $$
BEGIN
  IF true THEN
    IF true THEN
      IF true THEN
        UPDATE t6 SET a = 7 WHERE pk = 1;
      END IF;
    END IF;
  END IF;
END $$;
-- EXPECTED:

-- TEST: nested-if-three-levels-deep-check
-- SQL:
SELECT a FROM t6 WHERE pk = 1;
-- EXPECTED:
7,

-- TEST: nested-if-return-query-and-let
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t6 WHERE pk = 1);
  IF v > 0 THEN
    LET w = (SELECT v * 2);
    IF w > 0 THEN
      RETURN QUERY SELECT v, w;
      UPDATE t6 SET a = w WHERE pk = 1;
    END IF;
  END IF;
END $$;
-- EXPECTED:
7, 14

-- TEST: nested-if-return-query-and-let-check
-- SQL:
SELECT a FROM t6 WHERE pk = 1;
-- EXPECTED:
14,

-- TEST: nested-if-let-is-out-of-scope-in-the-enclosing-body
-- SQL:
DO $$
BEGIN
  IF true THEN
    IF true THEN
      LET v = (SELECT 1);
    END IF;
    UPDATE t6 SET a = v WHERE pk = 1;
  END IF;
END $$;
-- ERROR:
LET variable "v" is out of scope

-- TEST: nested-if-ordering-spans-levels
-- SQL:
DO $$
BEGIN
  IF true THEN
    IF true THEN
      UPDATE t6 SET a = 1 WHERE pk = 1;
    END IF;
    RETURN QUERY SELECT 1;
  END IF;
END $$;
-- ERROR:
LET and RETURN QUERY statements must precede all DML statements

-- TEST: else-init
-- SQL:
DROP TABLE IF EXISTS t7;
CREATE TABLE t7 (pk INT PRIMARY KEY, a INT, b INT);
INSERT INTO t7 VALUES (1, 0, 0);

-- TEST: else-skipped-when-cond-is-true
-- SQL:
DO $$
BEGIN
  IF true THEN
    UPDATE t7 SET a = 1 WHERE pk = 1;
  ELSE
    UPDATE t7 SET b = 1 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: else-skipped-when-cond-is-true-check
-- SQL:
SELECT a, b FROM t7 WHERE pk = 1;
-- EXPECTED:
1, 0

-- TEST: else-fires-when-cond-is-false
-- SQL:
DO $$
BEGIN
  IF false THEN
    UPDATE t7 SET a = 100 WHERE pk = 1;
  ELSE
    UPDATE t7 SET b = 2 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: else-fires-when-cond-is-false-check
-- SQL:
SELECT a, b FROM t7 WHERE pk = 1;
-- EXPECTED:
1, 2

-- TEST: else-fires-when-cond-is-null
-- SQL:
DO $$
BEGIN
  IF NULL THEN
    UPDATE t7 SET a = 100 WHERE pk = 1;
  ELSE
    UPDATE t7 SET b = 3 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: else-fires-when-cond-is-null-check
-- SQL:
SELECT a, b FROM t7 WHERE pk = 1;
-- EXPECTED:
1, 3

-- TEST: else-runs-every-statement-of-its-branch
-- SQL:
DO $$
BEGIN
  IF false THEN
    UPDATE t7 SET a = 100 WHERE pk = 1;
    UPDATE t7 SET b = 100 WHERE pk = 1;
  ELSE
    UPDATE t7 SET a = 4 WHERE pk = 1;
    UPDATE t7 SET b = 5 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: else-runs-every-statement-of-its-branch-check
-- SQL:
SELECT a, b FROM t7 WHERE pk = 1;
-- EXPECTED:
4, 5

-- TEST: statements-after-an-if-else-run-either-way
-- SQL:
DO $$
BEGIN
  IF false THEN
    UPDATE t7 SET a = 100 WHERE pk = 1;
  ELSE
    UPDATE t7 SET a = 6 WHERE pk = 1;
  END IF;
  UPDATE t7 SET b = b + 10 WHERE pk = 1;
END $$;
-- EXPECTED:

-- TEST: statements-after-an-if-else-run-either-way-check
-- SQL:
SELECT a, b FROM t7 WHERE pk = 1;
-- EXPECTED:
6, 15

-- TEST: else-branch-return-query
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t7 WHERE pk = 1);
  IF v < 0 THEN
    RETURN QUERY SELECT v;
  ELSE
    RETURN QUERY SELECT v * 10;
  END IF;
END $$;
-- EXPECTED:
60

-- TEST: empty-else-branch-is-a-no-op
-- SQL:
DO $$ BEGIN IF false THEN UPDATE t7 SET a = 100 WHERE pk = 1; ELSE END IF; END $$;
-- EXPECTED:

-- TEST: empty-else-branch-is-a-no-op-check
-- SQL:
SELECT a, b FROM t7 WHERE pk = 1;
-- EXPECTED:
6, 15

-- TEST: else-nests-an-if-of-its-own
-- SQL:
DO $$
BEGIN
  IF false THEN
    UPDATE t7 SET a = 100 WHERE pk = 1;
  ELSE
    IF false THEN
      UPDATE t7 SET a = 200 WHERE pk = 1;
    ELSE
      UPDATE t7 SET a = 7 WHERE pk = 1;
    END IF;
  END IF;
END $$;
-- EXPECTED:

-- TEST: else-nests-an-if-of-its-own-check
-- SQL:
SELECT a, b FROM t7 WHERE pk = 1;
-- EXPECTED:
7, 15

-- TEST: else-branch-let-feeds-its-own-dml
-- SQL:
DO $$
BEGIN
  IF false THEN
    RETURN QUERY SELECT 0;
  ELSE
    LET v = (SELECT a FROM t7 WHERE pk = 1);
    UPDATE t7 SET a = v * 3 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: else-branch-let-feeds-its-own-dml-check
-- SQL:
SELECT a, b FROM t7 WHERE pk = 1;
-- EXPECTED:
21, 15

-- TEST: else-branch-let-seeded-from-an-outer-one
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t7 WHERE pk = 1);
  IF v < 0 THEN
    RETURN QUERY SELECT v;
  ELSE
    LET w = (SELECT v + 1);
    RETURN QUERY SELECT w;
  END IF;
END $$;
-- EXPECTED:
22

-- TEST: branches-bind-the-name-independently
-- SQL:
DO $$
BEGIN
  IF false THEN
    LET v = (SELECT 1);
    RETURN QUERY SELECT v;
  ELSE
    LET v = (SELECT 2);
    RETURN QUERY SELECT v;
  END IF;
END $$;
-- EXPECTED:
2

-- TEST: branches-may-bind-unrelated-types
-- SQL:
DO $$
BEGIN
  IF true THEN
    LET v = (SELECT 1);
    RETURN QUERY SELECT v;
  ELSE
    LET v = (SELECT 'x');
    RETURN QUERY SELECT 2;
  END IF;
END $$;
-- EXPECTED:
1

-- TEST: else-branch-let-is-out-of-scope-after-end-if
-- SQL:
DO $$
BEGIN
  IF true THEN
    RETURN QUERY SELECT 1;
  ELSE
    LET v = (SELECT 1);
    RETURN QUERY SELECT v;
  END IF;
  RETURN QUERY SELECT v;
END $$;
-- ERROR:
LET variable "v" is out of scope

-- TEST: else-branch-let-cannot-shadow-an-outer-one
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM t7 WHERE pk = 1);
  IF v > 0 THEN
    RETURN QUERY SELECT v;
  ELSE
    LET v = (SELECT 1);
    RETURN QUERY SELECT v;
  END IF;
END $$;
-- ERROR:
LET variable "v" is already declared outside IF body

-- TEST: else-branch-let-cannot-see-the-then-branch-one
-- SQL:
DO $$
BEGIN
  IF true THEN
    LET v = (SELECT 1);
    RETURN QUERY SELECT v;
  ELSE
    LET w = (SELECT v + 1);
    RETURN QUERY SELECT w;
  END IF;
END $$;
-- ERROR:
LET variable "v" is out of scope

-- TEST: else-branch-read-after-a-then-branch-write
-- SQL:
DO $$
BEGIN
  IF true THEN
    UPDATE t7 SET a = 1 WHERE pk = 1;
  ELSE
    LET v = (SELECT a FROM t7 WHERE pk = 1);
    UPDATE t7 SET a = v WHERE pk = 1;
  END IF;
END $$;
-- ERROR:
LET and RETURN QUERY statements must precede all DML statements

-- TEST: explain-else-body-stage-numbering
-- SQL:
EXPLAIN (raw)
DO $$ BEGIN
    IF true THEN
        LET x = (SELECT 1);
    ELSE
        LET y = (SELECT 2);
    END IF;
END $$;
-- EXPECTED:
╭───────────────────────╮
│ 1.1. If cond (ROUTER) │
╰───────────────────────╯
''
SELECT true::bool as "cond"
''
plan:
    [0] TRIVIAL
''
╭───────────────────────────────────────────╮
│ 1.2. If body: **Unused** let "x" (ROUTER) │
╰───────────────────────────────────────────╯
''
SELECT 1::int as "col_1"
''
plan:
    [0] TRIVIAL
''
╭─────────────────────────────────────────────╮
│ 1.3. Else body: **Unused** let "y" (ROUTER) │
╰─────────────────────────────────────────────╯
''
SELECT 2::int as "col_1"
''
plan:
    [0] TRIVIAL

-- TEST: else-branch-return-query-type-mismatch
-- SQL:
DO $$
BEGIN
  IF true THEN
    RETURN QUERY SELECT 1;
  ELSE
    RETURN QUERY SELECT 1, 2;
  END IF;
END $$;
-- ERROR:
RETURN QUERY types cannot be matched

-- TEST: if-cross-sharded-tables
-- SQL:
DO $$
BEGIN
  IF true THEN
    UPDATE t2 SET b = 1234 WHERE pk = 1;
    UPDATE t3 SET b = 5678 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: if-cross-sharded-tables-check
-- SQL:
SELECT b FROM t2 WHERE pk = 1
UNION ALL
SELECT b FROM t3 WHERE pk = 1
ORDER BY 1;
-- EXPECTED:
1234,
5678,

-- TEST: explail-if-cross-sharded-tables
-- SKIP_FOR: 2rsX1
-- SQL:
EXPLAIN (raw)
DO $$
BEGIN
  IF true THEN
    UPDATE t2 SET b = 1234 WHERE pk = 1;
    UPDATE t3 SET b = 5678 WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:
╭───────────────────────╮
│ 1.1. If cond (ROUTER) │
╰───────────────────────╯
''
SELECT true::bool as "cond"
''
plan:
    [0] TRIVIAL
''
╭───────────────────────────────────────────────────╮
│ 1.2. If body: Query (CONST-FILTERED STORAGE, 1/1) │
╰───────────────────────────────────────────────────╯
''
UPDATE "t2" SET "b" = 1234::int WHERE "t2"."pk" = 1::int
''
plan:
    [0] SEARCH TABLE t2 USING PRIMARY KEY (pk=?) (~1 row)
''
╭───────────────────────────────────────────────────╮
│ 1.3. If body: Query (CONST-FILTERED STORAGE, 1/1) │
╰───────────────────────────────────────────────────╯
''
UPDATE "t3" SET "b" = 5678::int WHERE "t3"."pk" = 1::int
''
plan:
    [0] SEARCH TABLE t3 USING PRIMARY KEY (pk=?) (~1 row)

-- TEST: if-cond-rejects-volatile-functions
-- SQL:
DO $$ BEGIN IF pico_instance_uuid() <> '' THEN UPDATE t SET b = a WHERE a = 1; END IF ; END $$;
-- ERROR:
volatile function is not allowed in filter clause not implemented

-- TEST: if-body-global-update
-- SQL:
DO $$
BEGIN
  IF true THEN
    UPDATE g2 SET a = 99 WHERE pk = 1;
  END IF;
END $$;

-- TEST: if-body-global-update-check
-- SQL:
SELECT a FROM g2 WHERE pk = 1;
-- EXPECTED:
99

-- TEST: if-cross-bucket-rejected
-- SQL:
DO $$
BEGIN
  IF true THEN
    UPDATE t2 SET b = 0 WHERE pk = 1;
    UPDATE t3 SET b = 0 WHERE pk = 2;
  END IF;
END $$;
-- ERROR:
statement 1.2 \(DML\) and statement 1.3 \(DML\): different buckets: \[1934\] and \[1410\]

-- TEST: error-with-let-location
-- SQL:
DO $$ BEGIN
  LET a = (SELECT a FROM t);
END $$;
-- ERROR:
statement 1 \(LET "a"\): transaction cannot be executed on all buckets

-- TEST: cache-init
-- SQL:
DROP TABLE IF EXISTS tc;
CREATE TABLE tc (pk INT PRIMARY KEY, a INT);
INSERT INTO tc VALUES (1, 10), (2, 20);

-- TEST: cache-dql-first
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT a FROM tc WHERE pk = 1; END $$;
-- EXPECTED:
10,

-- TEST: cache-dql-second
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT a FROM tc WHERE pk = 1; END $$;
-- EXPECTED:
10,

-- TEST: cache-dml-first
-- SQL:
DO $$ BEGIN UPDATE tc SET a = a + 1 WHERE pk = 2; END $$;
-- EXPECTED:

-- TEST: cache-dml-second
-- SQL:
DO $$ BEGIN UPDATE tc SET a = a + 1 WHERE pk = 2; END $$;
-- EXPECTED:

-- TEST: cache-dml-check
-- SQL:
SELECT a FROM tc WHERE pk = 2;
-- EXPECTED:
22,

-- TEST: cache-let-and-if-first
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM tc WHERE pk = 1);
  IF v > 0 THEN
    UPDATE tc SET a = a + v WHERE pk = 1;
  END IF;
END $$;

-- TEST: cache-let-and-if-second
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM tc WHERE pk = 1);
  IF v > 0 THEN
    UPDATE tc SET a = a + v WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: cache-let-and-if-check
-- SQL:
SELECT a FROM tc WHERE pk = 1;
-- EXPECTED:
40,

-- TEST: let-var-names-affect-cache-keys-init-gl3001
-- SQL:
DROP TABLE IF EXISTS dql_let_cache;
CREATE TABLE dql_let_cache (pk INT PRIMARY KEY, marker INT);
INSERT INTO dql_let_cache VALUES (1, 0);

-- TEST: cache-ab-block-gl3001
-- SQL:
DO $$ BEGIN
  LET a = (SELECT 10 FROM dql_let_cache WHERE pk = 1);
  LET b = (SELECT 20 FROM dql_let_cache WHERE pk = 1);
  RETURN QUERY SELECT a FROM dql_let_cache WHERE pk = 1;
END $$;
-- EXPECTED:
10,

-- TEST: ensure-ba-block-does-not-collide-with-ab-block-gl3001
-- SQL:
DO $$ BEGIN
  LET b = (SELECT 10 FROM dql_let_cache WHERE pk = 1);
  LET a = (SELECT 20 FROM dql_let_cache WHERE pk = 1);
  RETURN QUERY SELECT a FROM dql_let_cache WHERE pk = 1;
END $$;
-- EXPECTED:
20,


-- TEST: schema-change-init
-- SQL:
DROP TABLE IF EXISTS sc;
CREATE TABLE sc (pk INT PRIMARY KEY, a INT);
INSERT INTO sc VALUES (1, 10);

-- TEST: schema-change-dql-warmup
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT a FROM sc WHERE pk = 1; END $$;
-- EXPECTED:
10,

-- TEST: schema-change-dql-bump-version
-- SQL:
DROP TABLE IF EXISTS sc_unrelated_dql;
CREATE TABLE sc_unrelated_dql (pk INT PRIMARY KEY, a INT);

-- TEST: schema-change-dql-after-bump
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT a FROM sc WHERE pk = 1; END $$;
-- EXPECTED:
10,

-- TEST: schema-change-dql-after-bump-again
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT a FROM sc WHERE pk = 1; END $$;
-- EXPECTED:
10,

-- TEST: schema-change-dml-warmup
-- SQL:
DO $$ BEGIN UPDATE sc SET a = a + 1 WHERE pk = 1; END $$;
-- EXPECTED:

-- TEST: schema-change-dml-bump-version
-- SQL:
DROP TABLE IF EXISTS sc_unrelated_dml;
CREATE TABLE sc_unrelated_dml (pk INT PRIMARY KEY, a INT);

-- TEST: schema-change-dml-after-bump
-- SQL:
DO $$ BEGIN UPDATE sc SET a = a + 1 WHERE pk = 1; END $$;
-- EXPECTED:

-- TEST: schema-change-dml-check
-- SQL:
SELECT a FROM sc WHERE pk = 1;
-- EXPECTED:
12,

-- TEST: schema-change-let-if-warmup
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM sc WHERE pk = 1);
  IF v > 0 THEN
    UPDATE sc SET a = a + v WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: schema-change-let-if-bump-version
-- SQL:
DROP TABLE IF EXISTS sc_unrelated_let_if;
CREATE TABLE sc_unrelated_let_if (pk INT PRIMARY KEY, a INT);

-- TEST: schema-change-let-if-after-bump
-- SQL:
DO $$
BEGIN
  LET v = (SELECT a FROM sc WHERE pk = 1);
  IF v > 0 THEN
    UPDATE sc SET a = a + v WHERE pk = 1;
  END IF;
END $$;
-- EXPECTED:

-- TEST: schema-change-let-if-check
-- SQL:
SELECT a FROM sc WHERE pk = 1;
-- EXPECTED:
48,

-- TEST: schema-change-index-bump-version
-- SQL:
CREATE INDEX sc_unrelated_idx ON sc_unrelated_dql(a);

-- TEST: schema-change-after-index-bump
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT a FROM sc WHERE pk = 1; END $$;
-- EXPECTED:
48,

-- TEST: schema-change-drop-unrelated
-- SQL:
DROP TABLE sc_unrelated_dml;

-- TEST: schema-change-after-drop-unrelated
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT a FROM sc WHERE pk = 1; END $$;
-- EXPECTED:
48,

-- TEST: schema-change-alter-own-table
-- SQL:
ALTER TABLE sc ADD COLUMN d INT;

-- TEST: schema-change-after-alter-own-table-dql
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT a FROM sc WHERE pk = 1; END $$;
-- EXPECTED:
48,

-- TEST: schema-change-after-alter-own-table-dml
-- SQL:
DO $$ BEGIN UPDATE sc SET a = a + 1 WHERE pk = 1; END $$;
-- EXPECTED:

-- TEST: schema-change-after-alter-own-table-check
-- SQL:
SELECT a FROM sc WHERE pk = 1;
-- EXPECTED:
49,

-- TEST: multiple-rows-in-let-subquery-1
-- SQL:
DO $$
BEGIN
    let x = (values (1), (2));
END $$;
-- ERROR:
Expression subquery returned more than 1 row

-- TEST: multiple-rows-in-if-subquery-2
-- SQL:
DO $$
BEGIN
    let x = (select id from _pico_table);
END $$;
-- ERROR:
Expression subquery returned more than 1 row

-- TEST: multiple-rows-in-if-subquery-1
-- SQL:
DO $$
BEGIN
    if (select 1 union all select 2) > 0 then
        UPDATE t SET a = a + 1 WHERE pk = 1;
    end if;
END $$;
-- ERROR:
Expression subquery returned more than 1 row

-- TEST: multiple-rows-in-if-subquery-2
-- SQL:
DO $$
BEGIN
    if (select id from _pico_table) > 0 then
        UPDATE t SET a = a + 1 WHERE pk = 1;
    end if;
END $$;
-- ERROR:
Expression subquery returned more than 1 row

-- TEST: prepared-params-init
-- SQL:
DROP TABLE IF EXISTS tp;
CREATE TABLE tp (id INT PRIMARY KEY, v INT);
INSERT INTO tp VALUES (1, 5), (2, 50);

-- TEST: prepared-params-fold-dml-first
-- SQL:
DO $$ BEGIN UPDATE tp SET v = v + 1 WHERE id = $1 AND ($2 OR v = 0); END $$;
-- PARAMS:
1, false
-- EXPECTED:

-- TEST: prepared-params-fold-dml-second
-- SQL:
DO $$ BEGIN UPDATE tp SET v = v + 1 WHERE id = $1 AND ($2 OR v = 0); END $$;
-- PARAMS:
1, true
-- EXPECTED:

-- TEST: prepared-params-fold-dml-check
-- SQL:
SELECT v FROM tp WHERE id = 1;
-- EXPECTED:
6,

-- TEST: prepared-params-fold-dql-first
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT v FROM tp WHERE id = $1 AND ($2 OR v = 0); END $$;
-- PARAMS:
1, false
-- EXPECTED:

-- TEST: prepared-params-fold-dql-second
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT v FROM tp WHERE id = $1 AND ($2 OR v = 0); END $$;
-- PARAMS:
1, true
-- EXPECTED:
6,

-- TEST: prepared-params-bare-bool-first
-- SQL:
DO $$ BEGIN UPDATE tp SET v = v + 1 WHERE id = $1 AND $2; END $$;
-- PARAMS:
1, true
-- EXPECTED:

-- TEST: prepared-params-bare-bool-second
-- SQL:
DO $$ BEGIN UPDATE tp SET v = v + 1 WHERE id = $1 AND $2; END $$;
-- PARAMS:
1, false
-- EXPECTED:

-- TEST: prepared-params-bare-bool-check
-- SQL:
SELECT v FROM tp WHERE id = 1;
-- EXPECTED:
7,

-- TEST: prepared-params-cast-first
-- SQL:
DO $$ BEGIN UPDATE tp SET v = v + 1 WHERE id = $1::int; END $$;
-- PARAMS:
1
-- EXPECTED:

-- TEST: prepared-params-cast-second
-- SQL:
DO $$ BEGIN UPDATE tp SET v = v + 1 WHERE id = $1::int; END $$;
-- PARAMS:
2
-- EXPECTED:

-- TEST: prepared-params-cast-check
-- SQL:
SELECT id, v FROM tp ORDER BY id;
-- EXPECTED:
1, 8,
2, 51

-- TEST: cached-block-schema-change-init
-- SQL:
DROP TABLE IF EXISTS tc;
CREATE TABLE tc (pk INT PRIMARY KEY, a INT);
INSERT INTO tc VALUES (1, 10);

-- TEST: cached-block-schema-change-before
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT * FROM tc WHERE pk = 1; END $$;
-- EXPECTED:
1, 10

-- TEST: cached-block-schema-change-alter
-- SQL:
ALTER TABLE tc ADD COLUMN b INT;
UPDATE tc SET b = 100 WHERE pk = 1;

-- TEST: cached-block-schema-change-after
-- SQL:
DO $$ BEGIN RETURN QUERY SELECT * FROM tc WHERE pk = 1; END $$;
-- EXPECTED:
1, 10, 100

-- TEST: single-bucket-init
-- SQL:
DROP TABLE IF EXISTS sbb1;
DROP TABLE IF EXISTS sbb2;
DROP TABLE IF EXISTS sbbg;
CREATE TABLE sbb1 (pk INT PRIMARY KEY, v INT);
CREATE TABLE sbb2 (pk INT PRIMARY KEY, v INT);
CREATE TABLE sbbg (pk INT PRIMARY KEY, v INT) DISTRIBUTED GLOBALLY;
INSERT INTO sbb1 VALUES (1, 10), (2, 20);
INSERT INTO sbb2 VALUES (1, 100), (2, 200);
INSERT INTO sbbg VALUES (1, 1000);

-- TEST: single-bucket-if-two-subqueries
-- SQL:
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM sbb1 WHERE pk = $1) AND (SELECT v FROM sbb2 WHERE pk = $1) > 0 THEN
    UPDATE sbb1 SET v = v + 1 WHERE pk = $1;
  END IF;
END $$;
-- PARAMS:
1

-- TEST: single-bucket-if-two-subqueries-check
-- SQL:
SELECT v FROM sbb1 WHERE pk = 1;
-- EXPECTED:
11

-- TEST: single-bucket-if-count
-- SQL:
DO $$ BEGIN
  IF (SELECT count(*) FROM sbb1 WHERE pk = $1) > 0 THEN
    UPDATE sbb2 SET v = v + 1 WHERE pk = $1;
  END IF;
END $$;
-- PARAMS:
2

-- TEST: single-bucket-if-count-check
-- SQL:
SELECT v FROM sbb2 WHERE pk = 2;
-- EXPECTED:
201

-- TEST: single-bucket-if-count-absent-key
-- SQL:
DO $$ BEGIN
  IF (SELECT count(*) FROM sbb1 WHERE pk = $1) > 0 THEN
    INSERT INTO sbb2 VALUES ($1, 0);
  END IF;
END $$;
-- PARAMS:
3

-- TEST: single-bucket-if-count-absent-key-check
-- SQL:
SELECT count(*) FROM sbb2 WHERE pk = 3;
-- EXPECTED:
0

-- TEST: single-bucket-return-query-subquery
-- SQL:
DO $$ BEGIN
  RETURN QUERY SELECT pk, v FROM sbb1 WHERE pk = $1 AND v < (SELECT v FROM sbb2 WHERE pk = $1);
END $$;
-- PARAMS:
1
-- EXPECTED:
1, 11

-- TEST: single-bucket-return-query-derived-table
-- SQL:
DO $$ BEGIN
  RETURN QUERY SELECT c FROM (SELECT (SELECT v FROM sbb1 WHERE pk = $1) AS c) WHERE c > 0 ORDER BY c;
END $$;
-- PARAMS:
1
-- EXPECTED:
11

-- TEST: single-bucket-return-query-window
-- SQL:
DO $$ BEGIN
  RETURN QUERY SELECT v, row_number() OVER (ORDER BY v) FROM sbb1 WHERE pk = $1;
END $$;
-- PARAMS:
1
-- EXPECTED:
11, 1

-- TEST: single-bucket-return-query-union
-- SQL:
DO $$ BEGIN
  RETURN QUERY SELECT v FROM sbb1 WHERE pk = $1 UNION SELECT v FROM sbb2 WHERE pk = $1;
END $$;
-- PARAMS:
1
-- UNORDERED:
11, 100

-- TEST: single-bucket-return-query-union-all-of-counts
-- SQL:
DO $$ BEGIN
  RETURN QUERY SELECT count(*) FROM sbb1 WHERE pk = $1 UNION ALL SELECT count(*) FROM sbb2 WHERE pk = $1;
END $$;
-- PARAMS:
1
-- EXPECTED:
1, 1

-- TEST: single-bucket-let-global-and-sharded
-- SQL:
DO $$ BEGIN
  LET x = (SELECT (SELECT v FROM sbbg WHERE pk = 1) + (SELECT count(*) FROM sbb1 WHERE pk = $1));
  RETURN QUERY SELECT x;
END $$;
-- PARAMS:
1
-- EXPECTED:
1001

-- TEST: single-bucket-condition-and-dml-on-different-buckets
-- SQL:
DO $$ BEGIN
  IF (SELECT count(*) FROM sbb1 WHERE pk = $1) > 0 THEN
    UPDATE sbb2 SET v = 0 WHERE pk = $2;
  END IF;
END $$;
-- PARAMS:
1, 2
-- ERROR:
statement 1.1 \(IF condition\) and statement 1.2 \(DML\): different buckets: \[1934\] and \[1410\]

-- TEST: single-bucket-different-parameters
-- SQL:
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM sbb1 WHERE pk = $1) AND (SELECT v FROM sbb2 WHERE pk = $2) > 0 THEN
    RETURN QUERY SELECT 1;
  END IF;
END $$;
-- PARAMS:
1, 1
-- ERROR:
statement 1.1 \(IF condition\): cannot run in a transactional block because it requires cross-shard data movement; restrict by the sharding key, or move it outside the block

-- TEST: single-bucket-motion-inside-subquery
-- SQL:
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM sbb1 WHERE pk = $1 AND v IN (SELECT v FROM sbb2)) THEN
    RETURN QUERY SELECT 1;
  END IF;
END $$;
-- PARAMS:
1
-- ERROR:
statement 1.1 \(IF condition\): cannot run in a transactional block because it requires cross-shard data movement; restrict by the sharding key, or move it outside the block

-- TEST: single-bucket-having-subquery-on-another-bucket
-- SQL:
DO $$ BEGIN
  RETURN QUERY SELECT v FROM sbb1 WHERE pk = $1 GROUP BY v
    HAVING v IN (SELECT v FROM sbb2 WHERE pk = $2 UNION SELECT v FROM sbb2 WHERE pk = $2);
END $$;
-- PARAMS:
1, 2
-- ERROR:
statement 1 \(RETURN QUERY\): cannot run in a transactional block because it requires cross-shard data movement; restrict by the sharding key, or move it outside the block

-- TEST: single-bucket-join-condition-subquery-on-another-bucket
-- SQL:
DO $$ BEGIN
  RETURN QUERY SELECT sbb1.v FROM sbb1 JOIN sbb2 ON sbb1.pk = sbb2.pk
    AND sbb1.v < (SELECT (SELECT v FROM sbb2 WHERE pk = $2)) + 0 WHERE sbb1.pk = $1;
END $$;
-- PARAMS:
1, 2
-- ERROR:
statement 1 \(RETURN QUERY\): cannot run in a transactional block because it requires cross-shard data movement; restrict by the sharding key, or move it outside the block

-- TEST: single-bucket-dml-with-subquery
-- SQL:
DO $$ BEGIN UPDATE sbb1 SET v = (SELECT v FROM sbb2 WHERE pk = $1) WHERE pk = $1; END $$;
-- PARAMS:
1
-- ERROR:
UPDATE in transaction cannot have subqueries

-- TEST: single-bucket-dml-with-let
-- SQL:
DO $$ BEGIN
  LET w = (SELECT v FROM sbb2 WHERE pk = $1);
  UPDATE sbb1 SET v = w WHERE pk = $1;
END $$;
-- PARAMS:
1

-- TEST: single-bucket-dml-with-let-check
-- SQL:
SELECT v FROM sbb1 WHERE pk = 1;
-- EXPECTED:
100

-- TEST: slice-init
-- SQL:
CREATE TABLE t_slice (a INT PRIMARY KEY, b INT[]);
INSERT INTO t_slice VALUES (1, ARRAY[10, 20, 30, 40]);

-- TEST: slice-bounds-from-literals
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT b[2:3] FROM t_slice WHERE a = 1;
END $$;
-- EXPECTED:
[20, 30]

-- TEST: slice-bounds-from-parameters
-- SQL:
DO $$
BEGIN
  RETURN QUERY SELECT b[$1:$2] FROM t_slice WHERE a = 1;
END $$;
-- PARAMS:
2, 3
-- EXPECTED:
[20, 30]

-- TEST: slice-bounds-from-let
-- SQL:
DO $$
BEGIN
  LET lo = (SELECT 2);
  LET hi = (SELECT 3);
  RETURN QUERY SELECT b[lo:hi] FROM t_slice WHERE a = 1;
END $$;
-- EXPECTED:
[20, 30]

-- TEST: slice-omitted-lower-bound-and-let
-- SQL:
DO $$
BEGIN
  LET hi = (SELECT 2);
  RETURN QUERY SELECT b[:hi][2] FROM t_slice WHERE a = 1;
END $$;
-- EXPECTED:
20
