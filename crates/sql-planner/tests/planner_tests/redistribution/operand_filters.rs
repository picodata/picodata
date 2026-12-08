//! Join conjuncts that read only a moved operand are taken below its Motion,
//! so the operand is filtered before it is sent. The gaps below keep a
//! conjunct over the Motion: still correct, but the rows go out unfiltered.
//!
//! `test_space` is sharded by `id`, so a join on `sysFrom` moves one side.

use sql::explain::explain_logical;
use sql::helpers::sql_to_optimized_ir;

fn plan(query: &str) -> String {
    explain_logical(&sql_to_optimized_ir(
        &format!("explain (logical) {query}"),
        vec![],
    ))
    .unwrap()
}

/// Covered: a conjunct of the `WHERE` right above an INNER join moves to the
/// operand it reads.
#[test]
fn where_over_inner_join_moves_below_motion() {
    let plan = plan(
        r#"SELECT t1."id" FROM "test_space" AS t1
        JOIN "test_space" AS t2 ON t1."sysFrom" = t2."sysFrom"
        WHERE t2."sys_op" = 1"#,
    );
    insta::assert_snapshot!(plan, @r#"
    projection (t1.id::int -> id)
      join on (t1."sysFrom"::int = t2."sysFrom"::int)
        scan test_space -> t1
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          projection (t2.id::int -> id, t2."sysFrom"::int -> "sysFrom", t2."FIRST_NAME"::text -> "FIRST_NAME", t2.sys_op::int -> sys_op, t2.bucket_id::int -> bucket_id)
            selection (t2.sys_op::int = 1::int)
              scan test_space -> t2
    "#);
}

/// Covered: the halves of a `BETWEEN` over both operands part, and the half
/// about the moved operand goes below its Motion.
#[test]
fn between_halves_part_at_motion() {
    let plan = plan("SELECT t5.a FROM t5 JOIN t3_2 ON true WHERE 5 BETWEEN t5.a AND t3_2.b");
    insta::assert_snapshot!(plan, @r"
    projection (t5.a::int -> a)
      join on (5::int >= t5.a::int)
        scan t5
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(1)]]
          projection (t3_2.bucket_id::int -> bucket_id, t3_2.a::int -> a, t3_2.b::int -> b)
            selection (5::int <= t3_2.b::int)
              scan t3_2
    ");
}

/// Gap: a LEFT join's `ON` conjunct about its moved inner side stays in the
/// `ON`, over the Motion, until DNF and MergeTuples are removed.
#[test]
fn left_join_on_stays_over_motion() {
    let plan = plan(
        r#"SELECT t1."id" FROM "test_space" AS t1
        LEFT JOIN "test_space" AS t2 ON t1."sysFrom" = t2."sysFrom" AND t2."sys_op" = 1"#,
    );
    insta::assert_snapshot!(plan, @r#"
    projection (t1.id::int -> id)
      left join on ((t1."sysFrom"::int = t2."sysFrom"::int and t2.sys_op::int = 1::int))
        scan test_space -> t1
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          projection (t2.id::int -> id, t2."sysFrom"::int -> "sysFrom", t2."FIRST_NAME"::text -> "FIRST_NAME", t2.sys_op::int -> sys_op, t2.bucket_id::int -> bucket_id)
            scan test_space -> t2
    "#);
}

/// Kept: a Motion that adds back the rows a LEFT join with a global outer
/// side lacks takes no conjunct, or the added rows would skip it.
#[test]
fn missing_left_join_rows_keep_conjunct_over_motion() {
    let plan = plan(
        r#"SELECT * FROM global_t g LEFT JOIN t5 ON g.a = t5.a
        JOIN "t" ON t5.b = 5 AND g.b = "t"."b""#,
    );
    insta::assert_snapshot!(plan, @r"
    projection (unnamed_join.a::int -> a, unnamed_join.b::int -> b, unnamed_join.a::int -> a, unnamed_join.b::int -> b, t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      join on ((unnamed_join.b::int = t.b::int and unnamed_join.b::int = 5::int))
        motion [policy: full, program: AddMissingRowsForLeftJoin]
          projection (g.a::int -> a, g.b::int -> b, t5.bucket_id::int -> bucket_id, t5.a::int -> a, t5.b::int -> b)
            join on (g.a::int = t5.a::int)
              motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
                projection (g.a::int -> a, g.b::int -> b)
                  scan global_t -> g
              scan t5
        scan t
    ");
}

/// Gap: over a LEFT join only conjuncts about the preserved side move; one
/// about the inner side rejects its NULL rows and could move too.
#[test]
fn where_over_left_join_inner_side_stays_over_motion() {
    let plan = plan(
        r#"SELECT t1."id" FROM "test_space" AS t1
        LEFT JOIN "test_space" AS t2 ON t1."sysFrom" = t2."sysFrom"
        WHERE t2."sys_op" = 1"#,
    );
    insta::assert_snapshot!(plan, @r#"
    projection (t1.id::int -> id)
      selection (t2.sys_op::int = 1::int)
        left join on (t1."sysFrom"::int = t2."sysFrom"::int)
          scan test_space -> t1
          motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
            projection (t2.id::int -> id, t2."sysFrom"::int -> "sysFrom", t2."FIRST_NAME"::text -> "FIRST_NAME", t2.sys_op::int -> sys_op, t2.bucket_id::int -> bucket_id)
              scan test_space -> t2
    "#);
}

/// Gap: an owner with a subquery conjunct keeps its other conjuncts too,
/// so the moved ones are copies and also run over the Motion. The subquery
/// conjunct reads both operands, so it stays in the `ON` with the others.
#[test]
fn owner_with_subquery_keeps_copies_over_motion() {
    let plan = plan(
        r#"SELECT t1."id" FROM "test_space" AS t1
        JOIN "test_space" AS t2 ON t1."sysFrom" = t2."sysFrom" AND t2."sys_op" = 1
            AND t1."id" + t2."id" IN (SELECT "a" FROM "t5")"#,
    );
    insta::assert_snapshot!(plan, @r#"
    projection (t1.id::int -> id)
      join on ((t1."sysFrom"::int = t2."sysFrom"::int and t2.sys_op::int = 1::int and t1.id::int + t2.id::int in ROW($0)))
        scan test_space -> t1
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          projection (t2.id::int -> id, t2."sysFrom"::int -> "sysFrom", t2."FIRST_NAME"::text -> "FIRST_NAME", t2.sys_op::int -> sys_op, t2.bucket_id::int -> bucket_id)
            selection (t2.sys_op::int = 1::int)
              scan test_space -> t2
    subquery $0:
      motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
        scan
          projection (t5.a::int -> a)
            scan t5
    "#);
}

/// Gap: a subquery conjunct about one operand moves into the `ON` but stays
/// over the Motion: the transfer below a Motion takes no subquery yet.
#[test]
fn subquery_conjunct_stays_over_motion() {
    let plan = plan(
        r#"SELECT t1."id" FROM "test_space" AS t1
        JOIN "test_space" AS t2 ON t1."sysFrom" = t2."sysFrom"
        WHERE t2."sys_op" IN (SELECT "a" FROM "t5")"#,
    );
    insta::assert_snapshot!(plan, @r#"
    projection (t1.id::int -> id)
      join on ((t1."sysFrom"::int = t2."sysFrom"::int and t2.sys_op::int in ROW($0)))
        scan test_space -> t1
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          projection (t2.id::int -> id, t2."sysFrom"::int -> "sysFrom", t2."FIRST_NAME"::text -> "FIRST_NAME", t2.sys_op::int -> sys_op, t2.bucket_id::int -> bucket_id)
            scan test_space -> t2
    subquery $0:
      motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
        scan
          projection (t5.a::int -> a)
            scan t5
    "#);
}

/// Covered: only a `WHERE` right above the join is searched, but push-down
/// first brings a `WHERE` over a subquery down to the join.
#[test]
fn where_over_join_subquery_goes_below_motion() {
    let plan = plan(
        r#"SELECT q."id" FROM (SELECT t1."id", t2."sys_op" AS s FROM "test_space" AS t1
        JOIN "test_space" AS t2 ON t1."sysFrom" = t2."sysFrom") AS q
        WHERE q.s = 1"#,
    );
    insta::assert_snapshot!(plan, @r#"
    projection (q.id::int -> id)
      scan q
        projection (t1.id::int -> id, t2.sys_op::int -> s)
          join on (t1."sysFrom"::int = t2."sysFrom"::int)
            scan test_space -> t1
            motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
              projection (t2.id::int -> id, t2."sysFrom"::int -> "sysFrom", t2."FIRST_NAME"::text -> "FIRST_NAME", t2.sys_op::int -> sys_op, t2.bucket_id::int -> bucket_id)
                selection (t2.sys_op::int = 1::int)
                  scan test_space -> t2
    "#);
}

/// Covered: the owner's condition is rebuilt from its restriction before
/// DNF and MergeTuples, and the kept `OR` comes out as it does when
/// nothing is taken.
#[test]
fn kept_or_of_tuples_is_rebuilt_once() {
    let plan = plan(
        r#"SELECT t1."id" FROM "test_space" AS t1
        JOIN "test_space" AS t2 ON t1."sysFrom" = t2."sysFrom" AND t2."sys_op" = 1
            AND ((t1."id" = t2."id" AND t1."FIRST_NAME" = 'a') OR t1."id" = 3)"#,
    );
    insta::assert_snapshot!(plan, @r#"
    projection (t1.id::int -> id)
      join on ((ROW(t1."sysFrom"::int, t1.id::int) = ROW(t2."sysFrom"::int, t2.id::int) and t1."FIRST_NAME"::text = 'a'::text) or (t1."sysFrom"::int = t2."sysFrom"::int and t1.id::int = 3::int))
        scan test_space -> t1
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          projection (t2.id::int -> id, t2."sysFrom"::int -> "sysFrom", t2."FIRST_NAME"::text -> "FIRST_NAME", t2.sys_op::int -> sys_op, t2.bucket_id::int -> bucket_id)
            selection (t2.sys_op::int = 1::int)
              scan test_space -> t2
    "#);
}

/// Covered: a LEFT join with a Single outer side and no key to reshard the
/// inner one by reshards the outer side, and the preserved side's `WHERE`
/// conjunct moves below that Motion.
#[test]
fn where_over_left_join_single_outer_without_key_moves_below_motion() {
    let plan = plan(
        r#"SELECT q.s FROM (SELECT sum("id") AS s FROM "test_space") AS q
        LEFT JOIN "test_space" AS t2 ON q.s < t2."id" WHERE q.s = 1"#,
    );
    insta::assert_snapshot!(plan, @r#"
    projection (q.s::decimal -> s)
      selection (true::bool)
        left join on (q.s::decimal < t2.id::int)
          motion [policy: segment([ref(s)]), program: ReshardIfNeeded]
            projection (q.s::decimal -> s)
              selection (q.s::decimal = 1::int)
                scan q
                  projection (sum(sum_1::decimal::decimal)::decimal -> s)
                    motion [policy: full, program: ReshardIfNeeded]
                      projection (sum(test_space.id::int::int)::decimal -> sum_1)
                        scan test_space
          motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
            projection (t2.id::int -> id, t2."sysFrom"::int -> "sysFrom", t2."FIRST_NAME"::text -> "FIRST_NAME", t2.sys_op::int -> sys_op, t2.bucket_id::int -> bucket_id)
              scan test_space -> t2
    "#);
}

/// Covered: the same for a Single outer side joined to an Any inner one.
#[test]
fn where_over_left_join_single_outer_any_inner_moves_below_motion() {
    let plan = plan(
        r#"SELECT q.s FROM (SELECT sum("id") AS s FROM "test_space") AS q
        LEFT JOIN (SELECT "sysFrom" AS f FROM "test_space") AS t2 ON q.s = t2.f
        WHERE q.s = 1"#,
    );
    insta::assert_snapshot!(plan, @r#"
    projection (q.s::decimal -> s)
      selection (true::bool)
        left join on (q.s::decimal = t2.f::int)
          motion [policy: segment([ref(s)]), program: ReshardIfNeeded]
            projection (q.s::decimal -> s)
              selection (q.s::decimal = 1::int)
                scan q
                  projection (sum(sum_1::decimal::decimal)::decimal -> s)
                    motion [policy: full, program: ReshardIfNeeded]
                      projection (sum(test_space.id::int::int)::decimal -> sum_1)
                        scan test_space
          motion [policy: full, program: ReshardIfNeeded]
            scan t2
              projection (test_space."sysFrom"::int -> f)
                scan test_space
    "#);
}

/// Gap: a LEFT join with a global outer side turns INNER over a Full Motion
/// of the outer side, built without operand conjuncts, and a Motion above
/// adds back the missing rows. The preserved side's `WHERE` conjunct stays
/// over both, though below the outer Motion it would filter the rows the
/// missing ones are taken from as well.
#[test]
fn where_over_left_join_global_outer_stays_over_motion() {
    let plan = plan(r#"SELECT g.a FROM global_t g LEFT JOIN t5 ON g.a = t5.a WHERE g.b = 1"#);
    insta::assert_snapshot!(plan, @r"
    projection (unnamed_join.a::int -> a)
      selection (unnamed_join.b::int = 1::int)
        motion [policy: full, program: AddMissingRowsForLeftJoin]
          projection (g.a::int -> a, g.b::int -> b, t5.bucket_id::int -> bucket_id, t5.a::int -> a, t5.b::int -> b)
            join on (g.a::int = t5.a::int)
              motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
                projection (g.a::int -> a, g.b::int -> b)
                  scan global_t -> g
              scan t5
    ");
}

/// Kept: the same for a conjunct of the `WHERE` right above the parent
/// join. Below the Motion `IS NULL` would see only matched rows, and the
/// Motion would add back the rows it rejects.
#[test]
fn where_over_parent_join_stays_over_missing_rows_motion() {
    let plan = plan(
        r#"SELECT g.a FROM global_t g LEFT JOIN t5 ON g.a = t5.a
        JOIN "t" ON g.b = "t"."b" WHERE t5.b IS NULL"#,
    );
    insta::assert_snapshot!(plan, @r"
    projection (unnamed_join.a::int -> a)
      join on ((unnamed_join.b::int = t.b::int and unnamed_join.b::int is null))
        motion [policy: full, program: AddMissingRowsForLeftJoin]
          projection (g.a::int -> a, g.b::int -> b, t5.bucket_id::int -> bucket_id, t5.a::int -> a, t5.b::int -> b)
            join on (g.a::int = t5.a::int)
              motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
                projection (g.a::int -> a, g.b::int -> b)
                  scan global_t -> g
              scan t5
        scan t
    ");
}
