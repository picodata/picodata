use crate::errors::SbroadError;
use crate::frontend::sql::ast::{ParseTree, ParsingPairsMap};
use crate::frontend::sql::transform_into_plan;
use crate::ir::node::relational::Relational;
use crate::ir::node::{NodeId, ReferenceTarget};
use crate::ir::options::Options;
use crate::ir::transformation::Stage;
use crate::ir::tree::traversal::{NodeIter, PostOrder};
use crate::ir::types::{DerivedType, UnrestrictedType as Type};
use crate::ir::value::Value;
use crate::ir::PlanKind;
use crate::ir::{Plan, Positions};
use itertools::Itertools;
use pest::Parser;
use pretty_assertions::assert_eq;
use sql_executor::executor::engine::mock::RouterConfigurationMock;
use sql_executor::test_helpers::{
    expect_sql_to_ir_error, sql_to_ir_without_bind, sql_to_optimized_ir,
};
use sql_explain::explain::explain_logical;
use std::collections::HashMap;

fn sql_to_optimized_ir_add_motions_err(query: &str) -> SbroadError {
    let metadata = &RouterConfigurationMock::new();
    let mut plan = transform_into_plan(query, &[], metadata).unwrap();
    let top_id = plan.get_top().unwrap();
    // Everything up to motion planning succeeds; the error we assert on is
    // produced by `add_motions` itself.
    let mut state = plan.optimize_before(top_id, Stage::AddMotions).unwrap();
    plan.add_motions(&mut state).unwrap_err()
}

#[test]
fn front_sql1() {
    let input = r#"explain (logical) SELECT "identification_number", "product_code" FROM "hash_testing"
        WHERE "identification_number" = 1"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (hash_testing.identification_number::int -> identification_number, hash_testing.product_code::text -> product_code)
      selection (hash_testing.identification_number::int = 1::int)
        scan hash_testing
    ");
}

#[test]
fn front_sql2() {
    let input = r#"explain (logical) SELECT "identification_number", "product_code"
        FROM "hash_testing"
        WHERE "identification_number" = 1 AND "product_code" = '1'
        OR "identification_number" = 2 AND "product_code" = '2'"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (hash_testing.identification_number::int -> identification_number, hash_testing.product_code::text -> product_code)
      selection ((hash_testing.identification_number::int = 1::int and hash_testing.product_code::text = '1'::text) or (hash_testing.identification_number::int = 2::int and hash_testing.product_code::text = '2'::text))
        scan hash_testing
    ");
}

#[test]
fn front_sql3() {
    let input = r#"explain (logical) SELECT *
        FROM
            (SELECT "identification_number", "product_code"
            FROM "hash_testing"
            WHERE "sys_op" = 1
            UNION ALL
            SELECT "identification_number", "product_code"
            FROM "hash_testing_hist"
            WHERE "sys_op" > 1) AS "t3"
        WHERE "identification_number" = 1"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t3.identification_number::int -> identification_number, t3.product_code::text -> product_code)
      selection (t3.identification_number::int = 1::int)
        scan t3
          union all
            projection (hash_testing.identification_number::int -> identification_number, hash_testing.product_code::text -> product_code)
              selection (hash_testing.sys_op::int = 1::int)
                scan hash_testing
            projection (hash_testing_hist.identification_number::int -> identification_number, hash_testing_hist.product_code::text -> product_code)
              selection (hash_testing_hist.sys_op::int > 1::int)
                scan hash_testing_hist
    ");
}

#[test]
fn front_sql4() {
    let input = r#"explain (logical) SELECT *
        FROM
            (SELECT "identification_number", "product_code"
            FROM "hash_testing"
            WHERE "sys_op" = 1
            UNION ALL
            SELECT "identification_number", "product_code"
            FROM "hash_testing_hist"
            WHERE "sys_op" > 1) AS "t3"
        WHERE ("identification_number" = 1
            OR ("identification_number" = 2
            OR "identification_number" = 3))
            AND ("product_code" = '1'
            OR "product_code" = '2')"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t3.identification_number::int -> identification_number, t3.product_code::text -> product_code)
      selection (((t3.identification_number::int = 1::int or t3.identification_number::int = 2::int or t3.identification_number::int = 3::int) and (t3.product_code::text = '1'::text or t3.product_code::text = '2'::text)))
        scan t3
          union all
            projection (hash_testing.identification_number::int -> identification_number, hash_testing.product_code::text -> product_code)
              selection (hash_testing.sys_op::int = 1::int)
                scan hash_testing
            projection (hash_testing_hist.identification_number::int -> identification_number, hash_testing_hist.product_code::text -> product_code)
              selection (hash_testing_hist.sys_op::int > 1::int)
                scan hash_testing_hist
    ");
}

#[test]
fn front_sql5() {
    let input = r#"explain (logical) SELECT "identification_number", "product_code" FROM "hash_testing"
        WHERE "identification_number" in (
        SELECT "identification_number" FROM "hash_testing_hist" WHERE "product_code" = 'a')"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (hash_testing.identification_number::int -> identification_number, hash_testing.product_code::text -> product_code)
      selection (hash_testing.identification_number::int in ROW($0))
        scan hash_testing
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (hash_testing_hist.identification_number::int -> identification_number)
            selection (hash_testing_hist.product_code::text = 'a'::text)
              scan hash_testing_hist
    ");
}

#[test]
fn front_sql6() {
    let input = r#"explain (logical) SELECT "id", "product_units" FROM "hash_testing"
        INNER JOIN (SELECT "id" FROM "test_space") as t
        ON "hash_testing"."identification_number" = t."id"
        WHERE "hash_testing"."identification_number" = 5 and "hash_testing"."product_code" = '123'"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.id::int -> id, hash_testing.product_units::bool -> product_units)
      join on (ROW(hash_testing.identification_number::int, hash_testing.product_code::text) = ROW(5::int, '123'::text))
        scan hash_testing
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          scan t
            projection (test_space.id::int -> id)
              selection (test_space.id::int = 5::int)
                scan test_space
    ");
}

#[test]
fn front_sql8() {
    let input = r#"explain (logical) SELECT t."identification_number", "product_code" FROM "hash_testing" as t
        WHERE t."identification_number" = 1"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.identification_number::int -> identification_number, t.product_code::text -> product_code)
      selection (t.identification_number::int = 1::int)
        scan hash_testing -> t
    ");
}

#[test]
fn front_sql9() {
    let input = r#"explain (logical) SELECT *
        FROM
            (SELECT "id", "FIRST_NAME"
            FROM "test_space"
            WHERE "sys_op" < 0
                    AND "sysFrom" >= 0
            UNION ALL
            SELECT "id", "FIRST_NAME"
            FROM "test_space_hist"
            WHERE "sysFrom" <= 0) AS "t3"
        INNER JOIN
            (SELECT "identification_number", "product_code"
            FROM "hash_testing_hist"
            WHERE "sys_op" > 0
            UNION ALL
            SELECT "identification_number", "product_code"
            FROM "hash_single_testing_hist"
            WHERE "sys_op" <= 0) AS "t8"
            ON "t3"."id" = "t8"."identification_number"
        WHERE "id" = 1 AND "t8"."identification_number" = 1 AND "product_code" = '123'"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (t3.id::int -> id, t3."FIRST_NAME"::text -> "FIRST_NAME", t8.identification_number::int -> identification_number, t8.product_code::text -> product_code)
      join on (t3.id::int = 1::int)
        scan t3
          union all
            projection (test_space.id::int -> id, test_space."FIRST_NAME"::text -> "FIRST_NAME")
              selection ((test_space.sys_op::int < 0::int and test_space."sysFrom"::int >= 0::int))
                scan test_space
            projection (test_space_hist.id::int -> id, test_space_hist."FIRST_NAME"::text -> "FIRST_NAME")
              selection (test_space_hist."sysFrom"::int <= 0::int)
                scan test_space_hist
        motion [policy: segment([ref(identification_number)]), program: ReshardIfNeeded]
          projection (t8.identification_number::int -> identification_number, t8.product_code::text -> product_code)
            selection ((t8.identification_number::int = 1::int and t8.product_code::text = '123'::text))
              scan t8
                union all
                  projection (hash_testing_hist.identification_number::int -> identification_number, hash_testing_hist.product_code::text -> product_code)
                    selection (hash_testing_hist.sys_op::int > 0::int)
                      scan hash_testing_hist
                  projection (hash_single_testing_hist.identification_number::int -> identification_number, hash_single_testing_hist.product_code::text -> product_code)
                    selection (hash_single_testing_hist.sys_op::int <= 0::int)
                      scan hash_single_testing_hist
    "#);
}

#[test]
fn front_sql10() {
    let input = r#"explain (logical) INSERT INTO "t" VALUES(1, 2, 3, 4)"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    insert into t on conflict: fail
      motion [policy: segment([ref("COLUMN_1"), ref("COLUMN_2")]), program: ReshardIfNeeded]
        values
          value ROW(1::int, 2::int, 3::int, 4::int)
    "#);
}

#[test]
fn front_sql11() {
    let input = r#"explain (logical) INSERT INTO "t" ("b", "d") VALUES(1, 2)"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    insert into t on conflict: fail
      motion [policy: segment([value(NULL), ref("COLUMN_1")]), program: ReshardIfNeeded]
        values
          value ROW(1::int, 2::int)
    "#);
}

#[test]
fn front_sql14() {
    let input = r#"explain (logical) INSERT INTO "t" ("b", "c") SELECT "b", "d" FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    insert into t on conflict: fail
      motion [policy: segment([value(NULL), ref(b)]), program: ReshardIfNeeded]
        projection (t.b::int -> b, t.d::int -> d)
          scan t
    ");
}

// check cyrillic strings support
#[test]
fn front_sql16() {
    let input = r#"explain (logical) SELECT "identification_number", "product_code" FROM "hash_testing"
        WHERE "product_code" = 'кириллица'"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (hash_testing.identification_number::int -> identification_number, hash_testing.product_code::text -> product_code)
      selection (hash_testing.product_code::text = 'кириллица'::text)
        scan hash_testing
    ");
}

#[test]
fn front_sql17() {
    let input = r#"explain (logical) SELECT "identification_number" FROM "hash_testing"
        WHERE "product_code" IS NULL"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (hash_testing.identification_number::int -> identification_number)
      selection (hash_testing.product_code::text is null)
        scan hash_testing
    ");
}

#[test]
fn front_sql18() {
    let input = r#"explain (logical) SELECT "product_code" FROM "hash_testing"
        WHERE "product_code" BETWEEN '1' AND '2'"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (hash_testing.product_code::text -> product_code)
      selection (hash_testing.product_code::text between '1'::text and '2'::text)
        scan hash_testing
    ");
}

#[test]
fn front_sql19() {
    let input = r#"explain (logical) SELECT "identification_number" FROM "hash_testing"
        WHERE "product_code" IS NOT NULL"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (hash_testing.identification_number::int -> identification_number)
      selection (not hash_testing.product_code::text is null)
        scan hash_testing
    ");
}

#[test]
fn front_sql_is_true() {
    let input = r#"explain (logical) select true is true"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"projection (true::bool is true -> col_1)");

    let input = r#"explain (logical) select true is not true"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"projection (not true::bool is true -> col_1)");
}

#[test]
fn front_sql_is_false() {
    let input = r#"explain (logical) select true is false"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"projection (true::bool is false -> col_1)");

    let input = r#"explain (logical) select true is not false"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"projection (not true::bool is false -> col_1)");
}

#[test]
fn front_sql_is_null_unknown() {
    let input = r#"explain (logical) select true is null"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"projection (true::bool is null -> col_1)");

    let input = r#"explain (logical) select true is unknown"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"projection (true::bool is null -> col_1)");

    let input = r#"explain (logical) select true is not null"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"projection (not true::bool is null -> col_1)");

    let input = r#"explain (logical) select true is not unknown"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"projection (not true::bool is null -> col_1)");
}

#[test]
fn front_sql_between_with_additional_and_from_left() {
    // Was previously misinterpreted as
    //                  SELECT "id" FROM "test_space" as "t" WHERE ("t"."id" > 1 AND "t"."id") BETWEEN "t"."id" AND "t"."id" + 10
    let input = r#"explain (logical) SELECT "id" FROM "test_space" as "t" WHERE "t"."id" > 1 AND "t"."id" BETWEEN "t"."id" AND "t"."id" + 10"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.id::int -> id)
      selection ((t.id::int > 1::int and t.id::int between t.id::int and t.id::int + 10::int))
        scan test_space -> t
    ");
}

#[test]
fn front_sql_between_with_additional_not_from_left() {
    // Was previously misinterpreted as
    //                  SELECT "id" FROM "test_space" as "t" WHERE (not "t"."id") BETWEEN "t"."id" AND "t"."id" + 10 and true
    let input = r#"explain (logical) SELECT "id" FROM "test_space" as "t" WHERE not "t"."id" BETWEEN "t"."id" AND "t"."id" + 10 and true"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.id::int -> id)
      selection (not t.id::int between t.id::int and t.id::int + 10::int)
        scan test_space -> t
    ");
}

#[test]
fn front_sql_between_with_additional_and_from_left_and_right() {
    // Was previously misinterpreted as
    //                  SELECT "id" FROM "test_space" as "t" WHERE ("t"."id" > 1 AND "t"."id") BETWEEN "t"."id" AND "t"."id" + 10 AND true
    let input = r#"explain (logical) SELECT "id" FROM "test_space" as "t" WHERE "t"."id" > 1 AND "t"."id" BETWEEN "t"."id" AND "t"."id" + 10 AND true"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.id::int -> id)
      selection ((t.id::int > 1::int and t.id::int between t.id::int and t.id::int + 10::int))
        scan test_space -> t
    ");
}

#[test]
fn front_sql_between_with_nested_not_from_the_left() {
    // `not not false between false and true` should be interpreted as
    // `not (not (false between false and true))`
    let input = r#"explain (logical) SELECT "id" FROM "test_space" as "t" WHERE not not false between false and true"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.id::int -> id)
      selection (true::bool)
        scan test_space -> t
    ");
}

/// A false half is enough to fold `BETWEEN` of a constant: `0 >= 1` is false.
#[test]
fn front_sql_between_with_a_false_constant_half() {
    for input in [
        r#"explain (logical) SELECT "id" FROM "test_space" WHERE 0 BETWEEN 1 AND "id""#,
        r#"explain (logical) SELECT "id" FROM "test_space" WHERE 2 BETWEEN "id" AND 1"#,
    ] {
        let plan = sql_to_optimized_ir(input, vec![]);
        let explain = explain_logical(&plan).unwrap();
        assert!(explain.contains("selection (false::bool)"), "{explain}");
    }
}

/// A true half leaves the comparison of the other, which NOT negates, as it
/// did when `BETWEEN` was two comparisons. A NULL half stays.
#[test]
fn front_sql_between_with_a_true_constant_half() {
    for (condition, selection) in [
        ("10 BETWEEN 1 AND id", "(10::int <= test_space.id::int)"),
        ("10 NOT BETWEEN 1 AND id", "(10::int > test_space.id::int)"),
        ("1 NOT BETWEEN id AND 10", "(1::int < test_space.id::int)"),
        (
            "10 BETWEEN NULL AND id",
            "(10::int between NULL::unknown and test_space.id::int)",
        ),
    ] {
        let input = format!("explain (logical) SELECT id FROM test_space WHERE {condition}");
        let plan = sql_to_optimized_ir(&input, vec![]);
        let explain = explain_logical(&plan).unwrap();
        assert!(
            explain.contains(&format!("selection {selection}")),
            "{explain}"
        );
    }
}

#[test]
fn front_sql_between_with_nested_and_from_the_left() {
    // `false and true and false between false and true` should be interpreted as
    // `(false and true) and (false between false and true)`
    let input = r#"explain (logical) SELECT "id" FROM "test_space" as "t" WHERE false and true and false between false and true"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.id::int -> id)
      selection (false::bool)
        scan test_space -> t
    ");
}

#[test]
fn front_sql_between_invalid() {
    let invalid_between_expressions = vec![
        r#"SELECT * FROM "test_space" WHERE 1 BETWEEN 2"#,
        r#"SELECT * FROM "test_space" WHERE 1 BETWEEN 2 OR 3"#,
    ];

    for invalid_expr in invalid_between_expressions {
        let metadata = &RouterConfigurationMock::new();
        let plan = transform_into_plan(invalid_expr, &[], metadata);
        let err = plan.unwrap_err();

        assert_eq!(
            true,
            err.to_string().contains(
                "BETWEEN operator should have a view of `expr_1 BETWEEN expr_2 AND expr_3`."
            )
        );
    }
}

#[test]
fn front_sql_parse_inner_join() {
    let input = r#"SELECT * FROM "hash_testing"
        left join "hash_testing" as h2 on true inner join "hash_testing" as h3 on true"#;

    // Check there are no panics
    let _ = sql_to_optimized_ir(input, vec![]);
    assert_eq!(true, true)
}

#[test]
fn front_sql_check_arbitrary_utf_in_single_quote_strings() {
    let input = r#"explain (logical) SELECT "identification_number" FROM "hash_testing"
        WHERE "product_code" = '«123»§#*&%@/// / // \\ ƵǖḘỺʥ ͑ ͑  ͕ΆΨѮښ ۞ܤ'"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (hash_testing.identification_number::int -> identification_number)
      selection (hash_testing.product_code::text = '«123»§#*&%@/// / // \\ ƵǖḘỺʥ ͑ ͑  ͕ΆΨѮښ ۞ܤ'::text)
        scan hash_testing
    ");
}

#[test]
fn front_sql_check_single_quotes_are_escaped() {
    let input = "explain (logical) select '', '''', 'left''right', '''center'''";
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"projection (''::text -> col_1, '''::text -> col_2, 'left'right'::text -> col_3, ''center''::text -> col_4)");
}

#[test]
fn front_sql_check_arbitraty_utf_in_identifiers() {
    let input = r#"explain (logical) SELECT "id" "from", "id" as "select", "id"
                               "123»&%ښ۞@Ƶǖselect.""''\\"
                                , "id" aц1&@$Ƶǖ^&«»§&ښ۞@Ƶǖ FROM "test_space" &ښ۞@Ƶǖ"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection ("&ښ۞@ƶǖ".id::int -> from, "&ښ۞@ƶǖ".id::int -> select, "&ښ۞@ƶǖ".id::int -> "123»&%ښ۞@Ƶǖselect.""''\\", "&ښ۞@ƶǖ".id::int -> "aц1&@$ƶǖ^&«»§&ښ۞@ƶǖ")
      scan test_space -> "&ښ۞@ƶǖ"
    "#);
}

#[test]
fn front_sql_check_inapplicatable_symbols() {
    let input = r#"
    explain (logical) SELECT "A"*"A", "B"+"B", "A"-"A"
    FROM "TBL"
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection ("TBL"."A"::int * "TBL"."A"::int -> col_1, "TBL"."B"::int + "TBL"."B"::int -> col_2, "TBL"."A"::int - "TBL"."A"::int -> col_3)
      scan "TBL"
    "#);
}

#[test]
fn front_projection_with_scan_specification_under_scan() {
    let input = r#"explain (logical) SELECT "hash_testing".* FROM "hash_testing""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (hash_testing.identification_number::int -> identification_number, hash_testing.product_code::text -> product_code, hash_testing.product_units::bool -> product_units, hash_testing.sys_op::int -> sys_op)
      scan hash_testing
    ");
}

#[test]
fn front_projection_with_scan_specification_under_join() {
    let input = r#"explain (logical) SELECT "hash_testing".* FROM "hash_testing" join "test_space" on true"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (hash_testing.identification_number::int -> identification_number, hash_testing.product_code::text -> product_code, hash_testing.product_units::bool -> product_units, hash_testing.sys_op::int -> sys_op)
      join on (true::bool)
        scan hash_testing
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          projection (test_space.id::int -> id, test_space."sysFrom"::int -> "sysFrom", test_space."FIRST_NAME"::text -> "FIRST_NAME", test_space.sys_op::int -> sys_op, test_space.bucket_id::int -> bucket_id)
            scan test_space
    "#);
}

#[test]
fn front_projection_with_scan_specification_under_join_of_subqueries() {
    let input = r#"explain (logical) SELECT "ts_sq".*, "hs".* FROM "hash_testing" as "hs"
                                join (select "ts".* from "test_space" as "ts") as "ts_sq" on true"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (ts_sq.id::int -> id, ts_sq."sysFrom"::int -> "sysFrom", ts_sq."FIRST_NAME"::text -> "FIRST_NAME", ts_sq.sys_op::int -> sys_op, hs.identification_number::int -> identification_number, hs.product_code::text -> product_code, hs.product_units::bool -> product_units, hs.sys_op::int -> sys_op)
      join on (true::bool)
        scan hash_testing -> hs
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          scan ts_sq
            projection (ts.id::int -> id, ts."sysFrom"::int -> "sysFrom", ts."FIRST_NAME"::text -> "FIRST_NAME", ts.sys_op::int -> sys_op)
              scan test_space -> ts
    "#);
}

#[test]
fn front_order_by_with_simple_select() {
    let input = r#"explain (logical) select * from "test_space" order by "id""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (id::int, "sysFrom"::int, "FIRST_NAME"::text, sys_op::int)
      order by (id::int)
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          scan
            projection (test_space.id::int -> id, test_space."sysFrom"::int -> "sysFrom", test_space."FIRST_NAME"::text -> "FIRST_NAME", test_space.sys_op::int -> sys_op)
              scan test_space
    "#);
}

#[test]
fn front_order_by_with_param() {
    let input = r#"select * from "test_space" order by ?"#;

    let metadata = &RouterConfigurationMock::new();
    let params_types = [DerivedType::new(Type::Integer)];
    let plan = transform_into_plan(input, &params_types, metadata);
    let err = plan.unwrap_err();

    assert_eq!(
        true,
        err.to_string().contains(
            "Using parameter as a standalone ORDER BY expression doesn't influence sorting"
        )
    );
}

#[test]
fn front_order_by_without_position_and_reference() {
    let input = r#"select * from "test_space" order by 1 + 8 asc, true and 'value'"#;

    let metadata = &RouterConfigurationMock::new();
    let plan = transform_into_plan(input, &[], metadata);
    let err = plan.unwrap_err();

    assert_eq!(
        true,
        err.to_string()
            .contains("ORDER BY element that is not position and doesn't contain reference doesn't influence ordering")
    );
}

#[test]
fn front_order_by_with_order_type_specification() {
    let input = r#"explain (logical) select * from "test_space" order by "id" desc, "sysFrom" asc"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (id::int, "sysFrom"::int, "FIRST_NAME"::text, sys_op::int)
      order by (id::int desc, "sysFrom"::int asc)
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          scan
            projection (test_space.id::int -> id, test_space."sysFrom"::int -> "sysFrom", test_space."FIRST_NAME"::text -> "FIRST_NAME", test_space.sys_op::int -> sys_op)
              scan test_space
    "#);
}

#[test]
fn front_order_by_with_indices() {
    let input = r#"explain (logical) select * from "test_space" order by 2, 1 desc"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (id::int, "sysFrom"::int, "FIRST_NAME"::text, sys_op::int)
      order by (2, 1 desc)
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          scan
            projection (test_space.id::int -> id, test_space."sysFrom"::int -> "sysFrom", test_space."FIRST_NAME"::text -> "FIRST_NAME", test_space.sys_op::int -> sys_op)
              scan test_space
    "#);
}

#[test]
fn front_order_by_ordering_by_expressions_from_projection() {
    let input = r#"explain (logical) select "id" as "my_col", "id" from "test_space" order by "my_col", "id", 1 desc, 2 asc"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (my_col::int, id::int)
      order by (my_col::int, id::int, 1 desc, 2 asc)
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          scan
            projection (test_space.id::int -> my_col, test_space.id::int -> id)
              scan test_space
    ");
}

#[test]
fn front_order_by_with_indices_bigger_than_projection_output_length() {
    let input = r#"explain (logical) select "id" from "test_space" order by 1 asc, 2 desc, 3"#;

    let metadata = &RouterConfigurationMock::new();
    let plan = transform_into_plan(input, &[], metadata);
    let err = plan.unwrap_err();

    assert_eq!(
        true,
        err.to_string()
            .contains("Ordering index (2) is bigger than child projection output length (1).")
    );
}

#[test]
fn front_order_by_over_single_distribution_must_not_add_motion() {
    let input = r#"explain (logical) select "id_count" from
                        (select count("id") as "id_count" from "test_space")
                        order by "id_count""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (id_count::int)
      order by (id_count::int)
        scan
          projection (unnamed_subquery.id_count::int -> id_count)
            scan unnamed_subquery
              projection (sum(count_1::int::int)::int::int -> id_count)
                motion [policy: full, program: ReshardIfNeeded]
                  projection (count(test_space.id::int::int)::int -> count_1)
                    scan test_space
    ");
}

#[test]
fn front_join_with_identical_columns() {
    let input = r#"explain (logical) select * from (select "sysFrom" from "test_space") join (select "sysFrom" from "test_space") on true"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (unnamed_subquery."sysFrom"::int -> "sysFrom", unnamed_subquery_1."sysFrom"::int -> "sysFrom")
      join on (true::bool)
        scan unnamed_subquery
          projection (test_space."sysFrom"::int -> "sysFrom")
            scan test_space
        motion [policy: full, program: ReshardIfNeeded]
          scan unnamed_subquery_1
            projection (test_space."sysFrom"::int -> "sysFrom")
              scan test_space
    "#);
}

#[test]
fn front_join_with_vtable_ambiguous_column_name() {
    let input = r#"explain (logical) select * from "test_space"
                        join (
                            select * from (select "id" from "test_space") t1
                            join (select "id" from "test_space") t2
                            on true
                        )
                        on true"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (test_space.id::int -> id, test_space."sysFrom"::int -> "sysFrom", test_space."FIRST_NAME"::text -> "FIRST_NAME", test_space.sys_op::int -> sys_op, unnamed_subquery.id::int -> id, unnamed_subquery.id::int -> id)
      join on (true::bool)
        scan test_space
        motion [policy: full, program: ReshardIfNeeded]
          scan unnamed_subquery
            projection (t1.id::int -> id, t2.id::int -> id)
              join on (true::bool)
                scan t1
                  projection (test_space.id::int -> id)
                    scan test_space
                motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
                  scan t2
                    projection (test_space.id::int -> id)
                      scan test_space
    "#);
}

#[test]
fn front_case_search() {
    let input = r#"explain (logical) select
                            case "id" when 1 then true end
                        from
                        "test_space""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (case test_space.id::int when 1::int then true::bool end -> col_1)
      scan test_space
    ");
}

#[test]
fn front_case_simple() {
    let input = r#"explain (logical) select
                            case
                                when true = true then 'Moscow'
                                when 1 != 2 and 4 < 5 then '42'
                                else 'false'
                            end as "case_result"
                        from
                        "test_space""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (case when true::bool = true::bool then 'Moscow'::text when (1::int <> 2::int and 4::int < 5::int) then '42'::text else 'false'::text end -> case_result)
      scan test_space
    ");
}

#[test]
fn front_case_nested() {
    let input = r#"explain (logical) select
                            case "id"
                                when 1 then
                                    case "sysFrom"
                                        when 69 then true
                                        when 42 then false
                                    end
                                when 2 then 42 = 42
                                else false
                            end as "case_result"
                        from
                        "test_space""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (case test_space.id::int when 1::int then case test_space."sysFrom"::int when 69::int then true::bool when 42::int then false::bool end when 2::int then 42::int = 42::int else false::bool end -> case_result)
      scan test_space
    "#);
}

#[test]
fn front_sql_subquery_column_duplicates() {
    let input = r#"explain (logical) SELECT "id" FROM "test_space" WHERE ("id", "id")
        IN (SELECT "id", "id" from "test_space")"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (test_space.id::int -> id)
      selection (ROW(test_space.id::int, test_space.id::int) in ROW($0, $0))
        scan test_space
    subquery $0:
      scan
        projection (test_space.id::int -> id, test_space.id::int -> id)
          scan test_space
    ");
}

fn get_positions(plan: &Plan, node_id: NodeId) -> Option<Positions> {
    plan.shard_column_positions(node_id).unwrap()
}

#[test]
fn track_shard_col_pos() {
    let input = r#"
    select "e", "bucket_id", "f"
    from "t2"
    where "e" + "f" = 3
    "#;
    let plan = sql_to_optimized_ir(input, vec![]);
    let top = plan.get_top().unwrap();
    let dfs = PostOrder::new(&plan.nodes, |x| plan.nodes.rel_iter(x), top);
    for (node_id, node) in dfs.relational() {
        match node {
            Relational::ScanRelation(_) | Relational::Selection(_) => {
                assert_eq!(
                    [Some(4_usize), None],
                    get_positions(&plan, node_id).unwrap()
                )
            }
            Relational::Projection(_) => {
                assert_eq!(
                    [Some(1_usize), None],
                    get_positions(&plan, node_id).unwrap()
                )
            }
            _ => {}
        }
    }

    let input = r#"select t_mv."bucket_id", "t2"."bucket_id" from "t2" join (
        select "bucket_id" from "test_space" where "id" = 1
    ) as t_mv
    on t_mv."bucket_id" = "t2"."bucket_id";
    "#;
    let plan = sql_to_optimized_ir(input, vec![]);
    let top = plan.get_top().unwrap();
    let dfs = PostOrder::new(&plan.nodes, |x| plan.nodes.rel_iter(x), top);
    for (node_id, node) in dfs.relational() {
        if let Relational::Join(_) = node {
            assert_eq!(
                [Some(4_usize), Some(5_usize)],
                get_positions(&plan, node_id).unwrap()
            );
        }
    }
    assert_eq!(
        [Some(0_usize), Some(1_usize)],
        get_positions(&plan, top).unwrap()
    );

    let input = r#"select t_mv."bucket_id", "t2"."bucket_id" from "t2" join (
        select "bucket_id" from "test_space" where "id" = 1
    ) as t_mv
    on t_mv."bucket_id" < "t2"."bucket_id";
    "#;
    let plan = sql_to_optimized_ir(input, vec![]);
    let top = plan.get_top().unwrap();
    let dfs = PostOrder::new(&plan.nodes, |x| plan.nodes.rel_iter(x), top);
    for (node_id, node) in dfs.relational() {
        if let Relational::Join(_) = node {
            assert_eq!(
                [Some(4_usize), None],
                get_positions(&plan, node_id).unwrap()
            );
        }
    }
    assert_eq!([Some(1_usize), None], get_positions(&plan, top).unwrap());

    let input = r#"
    select "bucket_id", "e" from "t2"
    union all
    select "id", "bucket_id" from "test_space"
    "#;
    let plan = sql_to_optimized_ir(input, vec![]);
    let top = plan.get_top().unwrap();
    assert_eq!(None, get_positions(&plan, top));

    let input = r#"
    select "bucket_id", "e" from "t2"
    union all
    select "bucket_id", "id" from "test_space"
    "#;
    let plan = sql_to_optimized_ir(input, vec![]);
    let top = plan.get_top().unwrap();
    assert_eq!([Some(0_usize), None], get_positions(&plan, top).unwrap());

    let input = r#"
    select "e" from (select "bucket_id" as "e" from "t2")
    "#;
    let plan = sql_to_optimized_ir(input, vec![]);
    let top = plan.get_top().unwrap();
    assert_eq!([Some(0_usize), None], get_positions(&plan, top).unwrap());

    let input = r#"
    select "e" as "bucket_id" from "t2"
    "#;
    let plan = sql_to_optimized_ir(input, vec![]);
    let top = plan.get_top().unwrap();
    assert_eq!(None, get_positions(&plan, top));
}

#[test]
fn track_shard_col_pos_dropped_above_motion() {
    // The outer subquery projects no `bucket_id`, so after the inner is covered
    // with a motion neither join child carries shard positions any more.
    let input = r#"
    select * from (select "id" from "test_space") as o
    join "t2" on o."id" = "t2"."f"
    "#;
    let plan = sql_to_optimized_ir(input, vec![]);
    let top = plan.get_top().unwrap();

    let joins: Vec<NodeId> = PostOrder::new(&plan.nodes, |x| plan.nodes.rel_iter(x), top)
        .relational()
        .filter(|(_, rel)| matches!(rel, Relational::Join(_)))
        .map(|(id, _)| id)
        .collect();
    assert!(!joins.is_empty(), "expected a join in the optimized plan");
    for join_id in joins {
        assert_eq!(get_positions(&plan, join_id), None);
    }
    assert_eq!(get_positions(&plan, top), None);

    let input = r#"
    select * from (select "bucket_id", "e" from "t2" limit 1)
    union all
    select "bucket_id", "id" from "test_space"
    "#;
    let plan = sql_to_optimized_ir(input, vec![]);
    let top = plan.get_top().unwrap();

    let unions: Vec<NodeId> = PostOrder::new(&plan.nodes, |x| plan.nodes.rel_iter(x), top)
        .relational()
        .filter(|(_, rel)| matches!(rel, Relational::UnionAll(_)))
        .map(|(id, _)| id)
        .collect();
    assert!(
        !unions.is_empty(),
        "expected a union all in the optimized plan"
    );
    for union_id in unions {
        assert_eq!(get_positions(&plan, union_id), None);
    }
    assert_eq!(get_positions(&plan, top), None);
}

#[test]
fn front_sql_join_on_bucket_id1() {
    let input = r#"explain (logical) select * from "t2" join (
        select "bucket_id" from "test_space" where "id" = 1
    ) as t_mv
    on t_mv."bucket_id" = "t2"."bucket_id";
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h, t_mv.bucket_id::int -> bucket_id)
      join on (t_mv.bucket_id::int = t2.bucket_id::int)
        scan t2
        scan t_mv
          projection (test_space.bucket_id::int -> bucket_id)
            selection (test_space.id::int = 1::int)
              scan test_space
    ");
}

#[test]
fn front_sql_join_on_bucket_id2() {
    let input = r#"explain (logical) select * from "t2" join (
        select "bucket_id" from "test_space" where "id" = 1
    ) as t_mv
    on t_mv."bucket_id" = "t2"."bucket_id" or "t2"."e" = "t2"."f";
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h, t_mv.bucket_id::int -> bucket_id)
      join on (t_mv.bucket_id::int = t2.bucket_id::int or t2.e::int = t2.f::int)
        scan t2
        motion [policy: full, program: ReshardIfNeeded]
          scan t_mv
            projection (test_space.bucket_id::int -> bucket_id)
              selection (test_space.id::int = 1::int)
                scan test_space
    ");
}

#[test]
fn front_sql_groupby_on_bucket_id() {
    let input = r#"
    explain (logical) select b, count(*) from (select "bucket_id" as b from "t2") as t
    group by b
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (t.b::int -> b, count(*)::int -> col_1)
      group by (t.b::int)
        scan t
          projection (t2.bucket_id::int -> b)
            scan t2
    ");
}

#[test]
fn front_sql_sq_on_bucket_id() {
    let input = r#"
    explain (logical) select b, e from (select "bucket_id" as b, "e" as e from "t2") as t
    where (b, e) in (select "bucket_id", "id" from "test_space")
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.b::int -> b, t.e::int -> e)
      scan t
        projection (t2.bucket_id::int -> b, t2.e::int -> e)
          selection (ROW(t2.bucket_id::int, t2.e::int) in ROW($0, $0))
            scan t2
    subquery $0:
      scan
        projection (test_space.bucket_id::int -> bucket_id, test_space.id::int -> id)
          scan test_space
    ");
}

#[test]
fn front_sql_except_on_bucket_id() {
    let input = r#"
    explain (logical) select "e", "bucket_id" from "t2"
    except
    select "id", "bucket_id" from "test_space"
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    except
      projection (t2.e::int -> e, t2.bucket_id::int -> bucket_id)
        scan t2
      projection (test_space.id::int -> id, test_space.bucket_id::int -> bucket_id)
        scan test_space
    ");
}

#[test]
fn front_sql_exists_subquery_select_from_table() {
    let input = r#"explain (logical) SELECT "id" FROM "test_space" WHERE EXISTS (SELECT 0 FROM "hash_testing")"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (test_space.id::int -> id)
      selection (exists ROW($0))
        scan test_space
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (0::int -> col_1)
            scan hash_testing
    ");
}

#[test]
fn front_sql_not_exists_subquery_select_from_table() {
    let input = r#"explain (logical) SELECT "id" FROM "test_space" WHERE NOT EXISTS (SELECT 0 FROM "hash_testing")"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (test_space.id::int -> id)
      selection (not exists ROW($0))
        scan test_space
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (0::int -> col_1)
            scan hash_testing
    ");
}

#[test]
fn front_sql_exists_subquery_select_from_table_with_condition() {
    let input = r#"explain (logical) SELECT "id" FROM "test_space" WHERE EXISTS (SELECT 0 FROM "hash_testing" WHERE "identification_number" != 42)"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (test_space.id::int -> id)
      selection (exists ROW($0))
        scan test_space
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (0::int -> col_1)
            selection (hash_testing.identification_number::int <> 42::int)
              scan hash_testing
    ");
}

#[test]
fn front_sql_groupby() {
    let input = r#"explain (logical) SELECT "identification_number", "product_code" FROM "hash_testing" group by "identification_number", "product_code""#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> identification_number, gr_expr_2::text -> product_code)
      group by (gr_expr_1::int, gr_expr_2::text)
        motion [policy: full, program: ReshardIfNeeded]
          projection (hash_testing.identification_number::int -> gr_expr_1, hash_testing.product_code::text -> gr_expr_2)
            group by (hash_testing.identification_number::int, hash_testing.product_code::text)
              scan hash_testing
    ");
}

#[test]
fn front_sql_groupby_less_cols_in_proj() {
    // check case when we specify less columns than in groupby clause
    let input = r#"explain (logical) SELECT "identification_number" FROM "hash_testing"
        GROUP BY "identification_number", "product_units"
        "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> identification_number)
      group by (gr_expr_1::int, gr_expr_2::bool)
        motion [policy: full, program: ReshardIfNeeded]
          projection (hash_testing.identification_number::int -> gr_expr_1, hash_testing.product_units::bool -> gr_expr_2)
            group by (hash_testing.identification_number::int, hash_testing.product_units::bool)
              scan hash_testing
    ");
}

#[test]
fn front_sql_groupby_union_1() {
    let input = r#"explain (logical) SELECT "identification_number" FROM "hash_testing"
        GROUP BY "identification_number"
        UNION ALL
        SELECT "identification_number" FROM "hash_testing""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    union all
      motion [policy: segment([ref(identification_number)]), program: ReshardIfNeeded]
        projection (gr_expr_1::int -> identification_number)
          group by (gr_expr_1::int)
            motion [policy: full, program: ReshardIfNeeded]
              projection (hash_testing.identification_number::int -> gr_expr_1)
                group by (hash_testing.identification_number::int)
                  scan hash_testing
      projection (hash_testing.identification_number::int -> identification_number)
        scan hash_testing
    ");
}

#[test]
fn front_sql_groupby_union_2() {
    let input = r#"explain (logical) SELECT "identification_number" FROM "hash_testing" UNION ALL
        SELECT * FROM (SELECT "identification_number" FROM "hash_testing"
        GROUP BY "identification_number"
        UNION ALL
        SELECT "identification_number" FROM "hash_testing")"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    union all
      projection (hash_testing.identification_number::int -> identification_number)
        scan hash_testing
      projection (unnamed_subquery.identification_number::int -> identification_number)
        scan unnamed_subquery
          union all
            motion [policy: segment([ref(identification_number)]), program: ReshardIfNeeded]
              projection (gr_expr_1::int -> identification_number)
                group by (gr_expr_1::int)
                  motion [policy: full, program: ReshardIfNeeded]
                    projection (hash_testing.identification_number::int -> gr_expr_1)
                      group by (hash_testing.identification_number::int)
                        scan hash_testing
            projection (hash_testing.identification_number::int -> identification_number)
              scan hash_testing
    ");
}

#[test]
fn front_sql_groupby_join_1() {
    // inner select is a kostyl because tables have the col sys_op
    let input = r#"explain (logical) SELECT "product_code", "product_units" FROM (SELECT "product_units", "product_code", "identification_number" FROM "hash_testing") as t2
        INNER JOIN (SELECT "id" from "test_space") as t
        ON t2."identification_number" = t."id"
        group by t2."product_code", t2."product_units"
        "#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::text -> product_code, gr_expr_2::bool -> product_units)
      group by (gr_expr_1::text, gr_expr_2::bool)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t2.product_code::text -> gr_expr_1, t2.product_units::bool -> gr_expr_2)
            group by (t2.product_code::text, t2.product_units::bool)
              join on (t2.identification_number::int = t.id::int)
                scan t2
                  projection (hash_testing.product_units::bool -> product_units, hash_testing.product_code::text -> product_code, hash_testing.identification_number::int -> identification_number)
                    scan hash_testing
                motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
                  scan t
                    projection (test_space.id::int -> id)
                      scan test_space
    ");
}

#[test]
fn front_sql_groupby_bucket_id() {
    let input = r#"explain (logical) SELECT * FROM t GROUP BY a, b, c, d, bucket_id"#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      group by (t.a::int, t.b::int, t.c::int, t.d::int, t.bucket_id::int)
        scan t
    ");
}

#[test]
fn front_sql_join() {
    // test we can have not null and bool kind of condition in join
    let input = r#"explain (logical) SELECT "product_code", "product_units" FROM (SELECT "product_units", "product_code", "identification_number" FROM "hash_testing") as t2
        INNER JOIN (SELECT "id" from "test_space") as t
        ON t2."identification_number" = t."id" and t."id" is not null
        "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t2.product_code::text -> product_code, t2.product_units::bool -> product_units)
      join on (t2.identification_number::int = t.id::int)
        scan t2
          projection (hash_testing.product_units::bool -> product_units, hash_testing.product_code::text -> product_code, hash_testing.identification_number::int -> identification_number)
            scan hash_testing
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          scan t
            projection (test_space.id::int -> id)
              selection (not test_space.id::int is null)
                scan test_space
    ");

    // here hash_single_testing is sharded by "identification_number", so it is a local join
    let input = r#"explain (logical) SELECT "product_code", "product_units"
        FROM (SELECT "product_units", "product_code", "identification_number" FROM "hash_single_testing") as t1
        INNER JOIN (SELECT "id" from "test_space") as t2
        ON t1."identification_number" = t2."id" and not t2."id" is null
        "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t1.product_code::text -> product_code, t1.product_units::bool -> product_units)
      join on (t1.identification_number::int = t2.id::int)
        scan t1
          projection (hash_single_testing.product_units::bool -> product_units, hash_single_testing.product_code::text -> product_code, hash_single_testing.identification_number::int -> identification_number)
            scan hash_single_testing
        scan t2
          projection (test_space.id::int -> id)
            selection (not test_space.id::int is null)
              scan test_space
    ");

    // check we have no error, in case one of the join children has Distribution::Single
    let input = r#"explain (logical) SELECT "product_code", "product_units"
        FROM (SELECT "product_units", "product_code", "identification_number" FROM
        "hash_single_testing") as t1 INNER JOIN (SELECT sum("id") as "id" from "test_space")
        as t2 ON t1."identification_number" = t2."id" and t2."id" is not null
        "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t1.product_code::text -> product_code, t1.product_units::bool -> product_units)
      join on (t1.identification_number::int = t2.id::decimal)
        scan t1
          projection (hash_single_testing.product_units::bool -> product_units, hash_single_testing.product_code::text -> product_code, hash_single_testing.identification_number::int -> identification_number)
            scan hash_single_testing
        motion [policy: full, program: ReshardIfNeeded]
          projection (t2.id::decimal -> id)
            selection (not t2.id::decimal is null)
              scan t2
                projection (sum(sum_1::decimal::decimal)::decimal -> id)
                  motion [policy: full, program: ReshardIfNeeded]
                    projection (sum(test_space.id::int::int)::decimal -> sum_1)
                      scan test_space
    ");
}

#[test]
fn front_sql_groupby_insert() {
    let input = r#"explain (logical) INSERT INTO "t" ("c", "b")
    SELECT "b", "d" FROM "t" group by "b", "d" ON CONFLICT DO FAIL"#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    insert into t on conflict: fail
      motion [policy: segment([value(NULL), ref(d)]), program: ReshardIfNeeded]
        projection (gr_expr_1::int -> b, gr_expr_2::int -> d)
          group by (gr_expr_1::int, gr_expr_2::int)
            motion [policy: full, program: ReshardIfNeeded]
              projection (t.b::int -> gr_expr_1, t.d::int -> gr_expr_2)
                group by (t.b::int, t.d::int)
                  scan t
    ");
}

#[test]
fn front_sql_groupby_invalid() {
    let input = r#"select "b", "a" from "t" group by "b""#;

    let metadata = &RouterConfigurationMock::new();
    let mut plan = transform_into_plan(input, &[], metadata).unwrap();
    let res = plan.optimize();

    assert_eq!(true, res.is_err());
}

// A grouping key of a sharded table is moved between instances, so it must
// have a scalar type.
#[test]
fn front_sql_groupby_not_scalar() {
    let metadata = &RouterConfigurationMock::new();
    for (input, params, err) in [
        (
            r#"select distinct "b" from "arr_t""#,
            vec![],
            "invalid type: GROUP BY and DISTINCT cannot use a value of type int[]",
        ),
        (
            r#"select "a" from "arr_t" group by "a", $1"#,
            vec![DerivedType::new(Type::Any)],
            "invalid type: GROUP BY and DISTINCT cannot use a value of type any, \
             cast it to the actual type",
        ),
    ] {
        let mut plan = transform_into_plan(input, &params, metadata).unwrap();
        assert_eq!(plan.optimize().unwrap_err().to_string(), err, "{input}");
    }
}

#[test]
fn front_sql_distinct_invalid() {
    let input = r#"select "b", bucket_id(distinct cast("a" as string)) from "t" group by "b", bucket_id(distinct cast("a" as string))"#;

    let metadata = &RouterConfigurationMock::new();
    let plan = transform_into_plan(input, &[], metadata);
    let err = plan.unwrap_err();

    assert_eq!(
        true,
        err.to_string()
            .contains("DISTINCT modifier is allowed only for aggregate functions")
    );
}

#[test]
fn front_sql_aggregates() {
    let input = r#"explain (logical) SELECT "b", count("a") + count("b") FROM "t"
        group by "b""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (gr_expr_1::int -> b, sum(count_1::int::int)::int::int + sum(count_2::int::int)::int::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.b::int -> gr_expr_1, count(t.a::int::int)::int -> count_1, count(t.b::int::int)::int -> count_2)
            group by (t.b::int)
              scan t
    ");
}

#[test]
fn front_sql_distinct_asterisk() {
    let input = r#"explain (logical) select distinct * from (select "id" from "test_space_hist")
        join (select "id" from "test_space") on true"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> id, gr_expr_2::int -> id)
      group by (gr_expr_1::int, gr_expr_2::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (unnamed_subquery.id::int -> gr_expr_1, unnamed_subquery_1.id::int -> gr_expr_2)
            group by (unnamed_subquery.id::int, unnamed_subquery_1.id::int)
              join on (true::bool)
                scan unnamed_subquery
                  projection (test_space_hist.id::int -> id)
                    scan test_space_hist
                motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
                  scan unnamed_subquery_1
                    projection (test_space.id::int -> id)
                      scan test_space
    ");
}

#[test]
fn front_sql_avg_aggregate() {
    let input =
        r#"explain (logical) SELECT avg("b"), avg(distinct "b"), avg("b") * avg("b") FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (sum(avg_1::decimal::decimal)::decimal / sum(avg_2::int::int)::int::int -> col_1, avg(distinct gr_expr_1::decimal::decimal)::decimal -> col_2, sum(avg_1::decimal::decimal)::decimal / sum(avg_2::int::int)::int::int * sum(avg_1::decimal::decimal)::decimal / sum(avg_2::int::int)::int::int -> col_3)
      motion [policy: full, program: ReshardIfNeeded]
        projection (t.b::int::int -> gr_expr_1, sum(t.b::int::int)::decimal -> avg_1, count(t.b::int::int)::int -> avg_2)
          group by (t.b::int::int)
            scan t
    ");
}

#[test]
fn front_sql_total_aggregate() {
    let input = r#"explain (logical) SELECT total("b"), total(distinct "b") FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (total(total_1::double)::double -> col_1, total(distinct gr_expr_1::double)::double -> col_2)
      motion [policy: full, program: ReshardIfNeeded]
        projection (t.b::int::int -> gr_expr_1, total(t.b::int::int)::double -> total_1)
          group by (t.b::int::int)
            scan t
    ");
}

#[test]
fn front_sql_min_aggregate() {
    let input = r#"explain (logical) SELECT min("b"), min(distinct "b") FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (min(min_1::int)::int -> col_1, min(distinct gr_expr_1::int)::int -> col_2)
      motion [policy: full, program: ReshardIfNeeded]
        projection (t.b::int::int -> gr_expr_1, min(t.b::int::int)::int -> min_1)
          group by (t.b::int::int)
            scan t
    ");
}

#[test]
fn front_sql_max_aggregate() {
    let input = r#"explain (logical) SELECT max("b"), max(distinct "b") FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (max(max_1::int)::int -> col_1, max(distinct gr_expr_1::int)::int -> col_2)
      motion [policy: full, program: ReshardIfNeeded]
        projection (t.b::int::int -> gr_expr_1, max(t.b::int::int)::int -> max_1)
          group by (t.b::int::int)
            scan t
    ");
}

#[test]
fn front_sql_group_concat_aggregate() {
    let input = r#"explain (logical) SELECT group_concat("FIRST_NAME"), group_concat(distinct "FIRST_NAME") FROM "test_space""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (group_concat(group_concat_1::text)::text -> col_1, group_concat(distinct gr_expr_1::text)::text -> col_2)
      motion [policy: full, program: ReshardIfNeeded]
        projection (test_space."FIRST_NAME"::text::text -> gr_expr_1, group_concat(test_space."FIRST_NAME"::text::text)::text -> group_concat_1)
          group by (test_space."FIRST_NAME"::text::text)
            scan test_space
    "#);
}

#[test]
fn front_sql_group_concat_aggregate2() {
    let input = r#"explain (logical) SELECT group_concat("FIRST_NAME", ' '), group_concat(distinct "FIRST_NAME") FROM "test_space""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (group_concat(group_concat_1::text, ' '::text)::text -> col_1, group_concat(distinct gr_expr_1::text)::text -> col_2)
      motion [policy: full, program: ReshardIfNeeded]
        projection (test_space."FIRST_NAME"::text::text -> gr_expr_1, group_concat(test_space."FIRST_NAME"::text::text, ' '::text)::text -> group_concat_1)
          group by (test_space."FIRST_NAME"::text::text)
            scan test_space
    "#);
}

#[test]
fn front_sql_string_agg_alias_to_group_concat() {
    // Test 1
    let input = r#"explain (logical) SELECT string_agg("FIRST_NAME", ',') FROM "test_space""#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (group_concat(group_concat_1::text, ','::text)::text -> col_1)
      motion [policy: full, program: ReshardIfNeeded]
        projection (group_concat(test_space."FIRST_NAME"::text::text, ','::text)::text -> group_concat_1)
          scan test_space
    "#);

    // Test 2
    let input = r#"explain (logical) SELECT "id", string_agg("FIRST_NAME", ',') FROM "test_space" GROUP BY "id""#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (gr_expr_1::int -> id, group_concat(group_concat_1::text, ','::text)::text -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (test_space.id::int -> gr_expr_1, group_concat(test_space."FIRST_NAME"::text::text, ','::text)::text -> group_concat_1)
            group by (test_space.id::int)
              scan test_space
    "#);
}

#[test]
fn front_sql_count_asterisk1() {
    let input = r#"explain (logical) SELECT count(*), count(*) FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (sum(count_1::int::int)::int::int -> col_1, sum(count_1::int::int)::int::int -> col_2)
      motion [policy: full, program: ReshardIfNeeded]
        projection (count(*)::int -> count_1)
          scan t
    ");
}

#[test]
fn front_sql_count_asterisk2() {
    let input = r#"explain (logical) SELECT cOuNt(*), "b" FROM "t" group by "b""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (sum(count_1::int::int)::int::int -> col_1, gr_expr_1::int -> b)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.b::int -> gr_expr_1, count(*)::int -> count_1)
            group by (t.b::int)
              scan t
    ");
}

#[test]
fn front_sql_invalid_count_asterisk1() {
    let input = r#"explain (logical) SELECT sum(*) FROM "t" group by "b""#;

    let metadata = &RouterConfigurationMock::new();
    let plan = transform_into_plan(input, &[], metadata);
    let err = plan.unwrap_err();

    assert_eq!(
        true,
        err.to_string()
            .contains("\"*\" is allowed only inside \"count\" aggregate function.")
    );
}

#[test]
fn front_sql_aggregates_with_subexpressions() {
    let input = r#"explain (logical) SELECT "b", count("a" * "b" + 1), count(trim("a"::text)) FROM "t"
        group by "b""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (gr_expr_1::int -> b, sum(count_1::int::int)::int::int -> col_1, sum(count_2::int::int)::int::int -> col_2)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.b::int -> gr_expr_1, count(TRIM(t.a::int::text)::text)::int -> count_2, count((t.a::int * t.b::int + 1::int)::int)::int -> count_1)
            group by (t.b::int)
              scan t
    ");
}

#[test]
fn front_sql_aggregates_with_distinct1() {
    let input = r#"explain (logical) SELECT "b", count(distinct "a"), count(distinct "b") FROM "t"
        group by "b""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (gr_expr_1::int -> b, count(distinct gr_expr_2::int)::int -> col_1, count(distinct gr_expr_3::int)::int -> col_2)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.b::int -> gr_expr_1, t.a::int::int -> gr_expr_2, t.b::int::int -> gr_expr_3)
            group by (t.b::int, t.a::int::int, t.b::int::int)
              scan t
    ");
}

#[test]
fn front_sql_aggregates_with_distinct2() {
    let input = r#"explain (logical) SELECT "b", sum(distinct "a" + "b" + 3) FROM "t"
        group by "b""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (gr_expr_1::int -> b, sum(distinct gr_expr_2::decimal::decimal)::decimal -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.b::int -> gr_expr_1, (t.a::int + t.b::int + 3::int)::int -> gr_expr_2)
            group by (t.b::int, (t.a::int + t.b::int + 3::int)::int)
              scan t
    ");
}

#[test]
fn front_sql_aggregates_with_distinct3() {
    let input = r#"explain (logical) SELECT sum(distinct "a" + "b" + 3) FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (sum(distinct gr_expr_1::decimal::decimal)::decimal -> col_1)
      motion [policy: full, program: ReshardIfNeeded]
        projection ((t.a::int + t.b::int + 3::int)::int -> gr_expr_1)
          group by ((t.a::int + t.b::int + 3::int)::int)
            scan t
    ");
}

#[test]
fn front_sql_aggregate_inside_aggregate() {
    let input = r#"select "b", count(sum("a")) from "t" group by "b""#;

    let metadata = &RouterConfigurationMock::new();
    let err = transform_into_plan(input, &[], metadata)
        .unwrap()
        .optimize()
        .unwrap_err();

    assert_eq!(
        "invalid query: aggregate functions inside aggregate function are not allowed.",
        err.to_string()
    );
}

#[test]
fn front_sql_column_outside_aggregate_no_groupby() {
    let input = r#"select "b", count("a") from "t""#;

    let metadata = &RouterConfigurationMock::new();
    let err = transform_into_plan(input, &[], metadata)
        .unwrap()
        .optimize()
        .unwrap_err();

    assert_eq!(
        "invalid query: found column reference (\"b\") outside aggregate function",
        err.to_string()
    );
}

#[test]
fn front_sql_option_basic() {
    let input = r#"explain (logical) select * from "t" option(sql_vdbe_opcode_max = 1000, sql_motion_row_max = 10)"#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      scan t
    ");
}

#[test]
fn front_sql_option_with_param() {
    let input = r#"explain (logical) select * from "t" option(sql_vdbe_opcode_max = ?, sql_motion_row_max = ?)"#;

    let plan = sql_to_optimized_ir(input, vec![Value::Integer(1000), Value::Integer(10)]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      scan t
    ");
}

#[test]
fn front_sql_pg_style_params1() {
    let input = r#"explain (logical) select $1, $2, $1 from "t""#;

    let plan = sql_to_optimized_ir(
        input,
        vec![Value::Integer(1000), Value::String("hi".into())],
    );
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (1000::int -> col_1, 'hi'::text -> col_2, 1000::int -> col_3)
      scan t
    ");
}

#[test]
fn front_sql_pg_style_params2() {
    let input = r#"explain (logical) select $1, $2, $1 from "t" option(sql_vdbe_opcode_max = $1, sql_motion_row_max = $1)"#;

    let plan = sql_to_optimized_ir(
        input,
        vec![Value::Integer(1000), Value::String("hi".into())],
    );
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (1000::int -> col_1, 'hi'::text -> col_2, 1000::int -> col_3)
      scan t
    ");
}

#[test]
fn front_sql_pg_style_params3() {
    let input = r#"explain (logical) select "a" + $1 from "t"
        where "a" = $1
        group by "a" + $1
        having count("b") > $1
        option(sql_vdbe_opcode_max = $1, sql_motion_row_max = $1)"#;

    let plan = sql_to_optimized_ir(input, vec![Value::Integer(42)]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (gr_expr_1::int -> col_1)
      having (sum(count_1::int::int)::int::int > 42::int)
        group by (gr_expr_1::int)
          motion [policy: full, program: ReshardIfNeeded]
            projection (t.a::int + 42::int -> gr_expr_1, count(t.b::int::int)::int -> count_1)
              group by (t.a::int + 42::int)
                selection (t.a::int = 42::int)
                  scan t
    ");
}

#[test]
fn front_sql_pg_style_params4() {
    let input = r#"select $1, ? from "t""#;

    let metadata = &RouterConfigurationMock::new();
    let params = [DerivedType::new(Type::Integer)];
    let err = transform_into_plan(input, &params, metadata).unwrap_err();

    assert_eq!(
        "invalid parameters usage. Got $n and ? parameters in one query!",
        err.to_string()
    );
}

#[test]
fn front_sql_pg_style_params5() {
    let input = r#"select $0 from "t""#;

    let metadata = &RouterConfigurationMock::new();
    let err = transform_into_plan(input, &[], metadata).unwrap_err();

    assert_eq!(
        "invalid query: $n parameters are indexed from 1!",
        err.to_string()
    );
}

#[test]
fn front_sql_pg_style_params6() {
    // https://git.picodata.io/core/picodata/-/issues/1220
    let input = r#"select $1 + $1"#;
    let metadata = &RouterConfigurationMock::new();
    let mut plan = transform_into_plan(input, &[], metadata).unwrap();
    let err = plan.bind_params(vec![], Options::default()).unwrap_err();
    assert_eq!(
        "invalid query: expected 1 values for parameters, got 0",
        err.to_string()
    );
}

#[test]
fn front_sql_pg_style_params7() {
    // https://git.picodata.io/core/picodata/-/issues/1220
    let input = r#"select ((values ((select ((values ($1)))))))"#;
    let metadata = &RouterConfigurationMock::new();
    let params = [DerivedType::new(Type::Integer)];
    let mut plan = transform_into_plan(input, &params, metadata).unwrap();
    let err = plan.bind_params(vec![], Options::default()).unwrap_err();
    assert_eq!(
        "invalid query: expected 1 values for parameters, got 0",
        err.to_string()
    );
}

#[test]
fn front_sql_pg_style_params8() {
    // https://git.picodata.io/core/picodata/-/issues/1220
    let input = r#"select $1 + $1 = $2"#;
    let metadata = &RouterConfigurationMock::new();
    let mut plan = transform_into_plan(input, &[], metadata).unwrap();
    let err = plan
        .bind_params(vec![Value::Integer(1)], Options::default())
        .unwrap_err();
    assert_eq!(
        "invalid query: expected 2 values for parameters, got 1",
        err.to_string()
    );
}

#[test]
fn front_sql_pg_style_params9() {
    // https://git.picodata.io/core/picodata/-/issues/1663
    let input = "explain (logical) select $1, $2, $3 from (select $4) where $5 = (select $6) or exists (select $7)";

    let params = (1..=7).into_iter().map(|x| Value::Integer(x)).collect();
    let plan = sql_to_optimized_ir(input, params);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (1::int -> col_1, 2::int -> col_2, 3::int -> col_3)
      selection (5::int = ROW($1) or exists ROW($0))
        scan unnamed_subquery
          projection (4::int -> col_1)
    subquery $0:
      scan
        projection (7::int -> col_1)
    subquery $1:
      scan
        projection (6::int -> col_1)
    ");
}

#[test]
fn front_sql_tnt_style_params1() {
    // https://git.picodata.io/core/picodata/-/issues/1663
    let input = "explain (logical) select ?, ?, ? from (select ?) where ? = (select ?) or exists (select ?)";

    let params = (1..=7).into_iter().map(|x| Value::Integer(x)).collect();
    let plan = sql_to_optimized_ir(input, params);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (1::int -> col_1, 2::int -> col_2, 3::int -> col_3)
      selection (5::int = ROW($1) or exists ROW($0))
        scan unnamed_subquery
          projection (4::int -> col_1)
    subquery $0:
      scan
        projection (7::int -> col_1)
    subquery $1:
      scan
        projection (6::int -> col_1)
    ");
}

#[test]
fn front_sql_tnt_style_params2() {
    // https://git.picodata.io/core/picodata/-/issues/1460
    let input = "explain (logical) select ? between 1 and 2";

    let plan = sql_to_optimized_ir(input, vec![Value::Integer(1)]);

    insta::assert_snapshot!(
        explain_logical(&plan).unwrap(),
        @"projection (1::int between 1::int and 2::int -> col_1)"
    );
}

#[test]
fn front_sql_option_defaults() {
    let input = r#"explain (logical) select * from "t" where "a" = ? and "b" = ?"#;

    let plan = sql_to_optimized_ir(input, vec![Value::Integer(1000), Value::Integer(10)]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection ((t.a::int = 1000::int and t.b::int = 10::int))
        scan t
    ");
}

#[test]
fn front_sql_column_outside_aggregate() {
    let input = r#"select "b", "a", count("a") from "t" group by "b""#;

    let metadata = &RouterConfigurationMock::new();
    let err = transform_into_plan(input, &[], metadata)
        .unwrap()
        .optimize()
        .unwrap_err();

    assert_eq!(
        "invalid query: column \"a\" is not found in grouping expressions!",
        err.to_string()
    );
}

#[test]
fn front_sql_aggregate_without_groupby() {
    let input = r#"explain (logical) SELECT sum("a" * "b" + 1) FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (sum(sum_1::decimal::decimal)::decimal -> col_1)
      motion [policy: full, program: ReshardIfNeeded]
        projection (sum((t.a::int * t.b::int + 1::int)::int)::decimal -> sum_1)
          scan t
    ");
}

#[test]
fn front_sql_aggregate_without_groupby2() {
    let input = r#"explain (logical) SELECT * FROM (SELECT count("id") FROM "test_space") as "t1""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (t1.col_1::int -> col_1)
      scan t1
        projection (sum(count_1::int::int)::int::int -> col_1)
          motion [policy: full, program: ReshardIfNeeded]
            projection (count(test_space.id::int::int)::int -> count_1)
              scan test_space
    ");
}

#[test]
fn front_sql_aggregate_on_aggregate() {
    let input = r#"explain (logical) SELECT max(c) FROM (SELECT count("id") as c FROM "test_space") as "t1""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (max(t1.c::int::int)::int -> col_1)
      scan t1
        projection (sum(count_1::int::int)::int::int -> c)
          motion [policy: full, program: ReshardIfNeeded]
            projection (count(test_space.id::int::int)::int -> count_1)
              scan test_space
    ");
}

#[test]
fn front_sql_union_single_left() {
    let input = r#"
        explain (logical) SELECT "a" FROM "t"
        UNION ALL
        SELECT sum("a") FROM "t"
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    union all
      projection (t.a::int -> a)
        scan t
      motion [policy: segment([ref(col_1)]), program: ReshardIfNeeded]
        projection (sum(sum_1::decimal::decimal)::decimal -> col_1)
          motion [policy: full, program: ReshardIfNeeded]
            projection (sum(t.a::int::int)::decimal -> sum_1)
              scan t
    ");
}

#[test]
fn front_sql_union_single_right() {
    let input = r#"
        explain (logical) SELECT sum("a") FROM "t"
        UNION ALL
        SELECT "a" FROM "t"
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    union all
      motion [policy: segment([ref(col_1)]), program: ReshardIfNeeded]
        projection (sum(sum_1::decimal::decimal)::decimal -> col_1)
          motion [policy: full, program: ReshardIfNeeded]
            projection (sum(t.a::int::int)::decimal -> sum_1)
              scan t
      projection (t.a::int -> a)
        scan t
    ");
}

#[test]
fn front_sql_union_single_both() {
    let input = r#"
        explain (logical) SELECT sum("a") FROM "t"
        UNION ALL
        SELECT sum("a") FROM "t"
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    union all
      projection (sum(sum_1::decimal::decimal)::decimal -> col_1)
        motion [policy: full, program: ReshardIfNeeded]
          projection (sum(t.a::int::int)::decimal -> sum_1)
            scan t
      projection (sum(sum_1::decimal::decimal)::decimal -> col_1)
        motion [policy: full, program: ReshardIfNeeded]
          projection (sum(t.a::int::int)::decimal -> sum_1)
            scan t
    ");
}

#[test]
fn front_sql_insert_single() {
    let input =
        r#"explain (logical) INSERT INTO "t" ("c", "b") SELECT sum("b"), count("d") FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    insert into t on conflict: fail
      motion [policy: segment([value(NULL), ref(col_2)]), program: ReshardIfNeeded]
        projection (sum(sum_1::decimal::decimal)::decimal -> col_1, sum(count_2::int::int)::int::int -> col_2)
          motion [policy: full, program: ReshardIfNeeded]
            projection (count(t.d::int::int)::int -> count_2, sum(t.b::int::int)::decimal -> sum_1)
              scan t
    ");
}

#[test]
fn front_sql_except_single_right() {
    let input = r#"explain (logical) SELECT "a", "b" from "t"
        EXCEPT
        SELECT sum("a"), count("b") from "t"
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    except
      projection (t.a::int -> a, t.b::int -> b)
        scan t
      motion [policy: segment([ref(col_1), ref(col_2)]), program: ReshardIfNeeded]
        projection (sum(sum_1::decimal::decimal)::decimal -> col_1, sum(count_2::int::int)::int::int -> col_2)
          motion [policy: full, program: ReshardIfNeeded]
            projection (sum(t.a::int::int)::decimal -> sum_1, count(t.b::int::int)::int -> count_2)
              scan t
    ");

    let input = r#"explain (logical) SELECT "b", "a" from "t"
        EXCEPT
        SELECT sum("a"), count("b") from "t"
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    except
      projection (t.b::int -> b, t.a::int -> a)
        scan t
      motion [policy: segment([ref(col_2), ref(col_1)]), program: ReshardIfNeeded]
        projection (sum(sum_1::decimal::decimal)::decimal -> col_1, sum(count_2::int::int)::int::int -> col_2)
          motion [policy: full, program: ReshardIfNeeded]
            projection (sum(t.a::int::int)::decimal -> sum_1, count(t.b::int::int)::int -> count_2)
              scan t
    ");
}

#[test]
fn front_sql_except_single_left() {
    let input = r#"explain (logical) SELECT sum("a"), count("b") from "t"
        EXCEPT
        SELECT "a", "b" from "t"
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    except
      motion [policy: segment([ref(col_1), ref(col_2)]), program: ReshardIfNeeded]
        projection (sum(sum_1::decimal::decimal)::decimal -> col_1, sum(count_2::int::int)::int::int -> col_2)
          motion [policy: full, program: ReshardIfNeeded]
            projection (sum(t.a::int::int)::decimal -> sum_1, count(t.b::int::int)::int -> count_2)
              scan t
      projection (t.a::int -> a, t.b::int -> b)
        scan t
    ");
}

#[test]
fn front_sql_except_single_both() {
    let input = r#"explain (logical) SELECT sum("a"), count("b") from "t"
        EXCEPT
        SELECT sum("a"), sum("b") from "t"
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    except
      motion [policy: segment([ref(col_1)]), program: ReshardIfNeeded]
        projection (sum(sum_1::decimal::decimal)::decimal -> col_1, sum(count_2::int::int)::int::int -> col_2)
          motion [policy: full, program: ReshardIfNeeded]
            projection (sum(t.a::int::int)::decimal -> sum_1, count(t.b::int::int)::int -> count_2)
              scan t
      motion [policy: segment([ref(col_1)]), program: ReshardIfNeeded]
        projection (sum(sum_1::decimal::decimal)::decimal -> col_1, sum(sum_2::decimal::decimal)::decimal -> col_2)
          motion [policy: full, program: ReshardIfNeeded]
            projection (sum(t.a::int::int)::decimal -> sum_1, sum(t.b::int::int)::decimal -> sum_2)
              scan t
    ");
}

#[test]
fn front_sql_groupby_expression() {
    let input = r#"explain (logical) SELECT "a"+"b" FROM "t"
        group by "a"+"b""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + t.b::int -> gr_expr_1)
            group by (t.a::int + t.b::int)
              scan t
    ");
}

#[test]
fn front_sql_groupby_expression2() {
    let input = r#"explain (logical) SELECT ("a"+"b") + count("a") FROM "t"
        group by ("a"+"b")"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (gr_expr_1::int + sum(count_1::int::int)::int::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + t.b::int -> gr_expr_1, count(t.a::int::int)::int -> count_1)
            group by (t.a::int + t.b::int)
              scan t
    ");
}

#[test]
fn front_sql_groupby_expression3() {
    let input = r#"explain (logical) SELECT "a"+"b", ("c"*"d")*sum("c"*"d")/count("a"*"b") FROM "t"
        group by "a"+"b", "a"+"b", ("c"*"d")"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (gr_expr_1::int -> col_1, (gr_expr_2::int * sum(sum_1::decimal::decimal)::decimal) / sum(count_2::int::int)::int::int -> col_2)
      group by (gr_expr_1::int, gr_expr_2::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + t.b::int -> gr_expr_1, t.c::int * t.d::int -> gr_expr_2, count((t.a::int * t.b::int)::int)::int -> count_2, sum((t.c::int * t.d::int)::int)::decimal -> sum_1)
            group by (t.a::int + t.b::int, t.c::int * t.d::int)
              scan t
    ");
}

#[test]
fn front_sql_groupby_expression4() {
    let input = r#"explain (logical) SELECT "a"+"b", "a" FROM "t"
        group by "a"+"b", "a""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1, gr_expr_2::int -> a)
      group by (gr_expr_1::int, gr_expr_2::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + t.b::int -> gr_expr_1, t.a::int -> gr_expr_2)
            group by (t.a::int + t.b::int, t.a::int)
              scan t
    ");
}

#[test]
fn front_sql_groupby_expression_with_sq() {
    let input = r#"explain (logical) SELECT "a" + (select 1) FROM "t"
        group by "a" + (select 1)"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1)
            group by (t.a::int + ROW($0))
              scan t
    subquery $0:
      scan
        projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_groupby_expression_with_different_sq() {
    let input = r#"SELECT "a" + (select 1) FROM "t" group by "a" + (select 2)"#;

    let metadata = &RouterConfigurationMock::new();
    let err = transform_into_plan(input, &[], metadata)
        .unwrap()
        .optimize()
        .unwrap_err();

    assert_eq!(
        "invalid query: column \"a\" is not found in grouping expressions!",
        err.to_string()
    );
}

#[test]
fn front_sql_groupby_expression_with_sq_as_subexpression() {
    let input = r#"explain (logical) SELECT "a" + (select 2) + (select 1) FROM "t"
        group by "a" + (select 2)"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int + ROW($1) -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1)
            group by (t.a::int + ROW($0))
              scan t
    subquery $0:
      scan
        projection (2::int -> col_1)
    subquery $1:
      scan
        projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_groupby_expression_with_sq_wrong_operand_order() {
    let input = r#"SELECT "a" + (select 1) + (select 2) FROM "t" group by "a" + (select 2)"#;

    let metadata = &RouterConfigurationMock::new();
    let err = transform_into_plan(input, &[], metadata)
        .unwrap()
        .optimize()
        .unwrap_err();

    assert_eq!(
        "invalid query: column \"a\" is not found in grouping expressions!",
        err.to_string()
    );
}

#[test]
fn front_sql_groupby_expression_with_sq_commuted() {
    let input = r#"SELECT "a" + (select 1) FROM "t" group by (select 1) + "a""#;

    let metadata = &RouterConfigurationMock::new();
    let err = transform_into_plan(input, &[], metadata)
        .unwrap()
        .optimize()
        .unwrap_err();

    assert_eq!(
        "invalid query: column \"a\" is not found in grouping expressions!",
        err.to_string()
    );
}

#[test]
fn front_sql_groupby_expression_with_table_sq() {
    let input = r#"explain (logical) SELECT "a" + (select "e" from "t2") FROM "t"
        group by "a" + (select "e" from "t2")"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1)
            group by (t.a::int + ROW($0))
              scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t2.e::int -> e)
            scan t2
    ");
}

#[test]
fn front_sql_groupby_expression_with_table_sq_different_column() {
    let input = r#"SELECT "a" + (select "e" from "t2") FROM "t"
        group by "a" + (select "f" from "t2")"#;

    let metadata = &RouterConfigurationMock::new();
    let err = transform_into_plan(input, &[], metadata)
        .unwrap()
        .optimize()
        .unwrap_err();

    assert_eq!(
        "invalid query: column \"a\" is not found in grouping expressions!",
        err.to_string()
    );
}

#[test]
fn front_sql_groupby_expression_with_nested_sq() {
    let input = r#"explain (logical) SELECT "a" + (select (select 1)) FROM "t"
        group by "a" + (select (select 1))"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($1) -> gr_expr_1)
            group by (t.a::int + ROW($1))
              scan t
    subquery $0:
      scan
        projection (1::int -> col_1)
    subquery $1:
      scan
        projection (ROW($0) -> col_1)
    ");
}

#[test]
fn front_sql_groupby_sq_only() {
    let input = r#"explain (logical) SELECT (select 1) FROM "t" group by (select 1)"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (ROW($0) -> gr_expr_1)
            group by (ROW($0))
              scan t
    subquery $0:
      scan
        projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_groupby_expression_with_duplicate_sq() {
    let input = r#"explain (logical) SELECT "a" + (select 1) FROM "t"
        group by "a" + (select 1), "a" + (select 1)"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1)
            group by (t.a::int + ROW($0))
              scan t
    subquery $0:
      scan
        projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_groupby_expression_with_sq_and_column() {
    let input = r#"explain (logical) SELECT "a" + (select 1) FROM "t"
        group by "a" + (select 1), "b""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1)
      group by (gr_expr_1::int, gr_expr_2::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1, t.b::int -> gr_expr_2)
            group by (t.a::int + ROW($0), t.b::int)
              scan t
    subquery $0:
      scan
        projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_groupby_expression_with_sq_and_aggregate() {
    let input = r#"explain (logical) SELECT "a" + (select 1), count(*) FROM "t"
        group by "a" + (select 1)"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (gr_expr_1::int -> col_1, sum(count_1::int::int)::int::int -> col_2)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1, count(*)::int -> count_1)
            group by (t.a::int + ROW($0))
              scan t
    subquery $0:
      scan
        projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_groupby_expression_with_sq_in_having() {
    let input = r#"explain (logical) SELECT "a" + (select 1) FROM "t"
        group by "a" + (select 1) having "a" + (select 1) > 0"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1)
      having (gr_expr_1::int > 0::int)
        group by (gr_expr_1::int)
          motion [policy: full, program: ReshardIfNeeded]
            projection (t.a::int + ROW($0) -> gr_expr_1)
              group by (t.a::int + ROW($0))
                scan t
    subquery $0:
      scan
        projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_select_distinct_expression_with_sq() {
    let input = r#"explain (logical) SELECT distinct "a" + (select 1) FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1)
            group by (t.a::int + ROW($0))
              scan t
    subquery $0:
      scan
        projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_select_distinct_duplicated_sq() {
    let input = r#"explain (logical) SELECT distinct (select 1), (select 1) FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1, gr_expr_1::int -> col_2)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (ROW($0) -> gr_expr_1)
            group by (ROW($0))
              scan t
    subquery $0:
      scan
        projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_distinct_aggregate_sq_next_to_grouping_expr_sq() {
    let input = r#"explain (logical) SELECT count(distinct "a" + (select 1)) FROM "t"
        group by "a" + (select 1)"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (count(distinct gr_expr_2::int)::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($1) -> gr_expr_1, (t.a::int + ROW($0))::int -> gr_expr_2)
            group by (t.a::int + ROW($1), (t.a::int + ROW($0))::int)
              scan t
    subquery $0:
      scan
        projection (1::int -> col_1)
    subquery $1:
      scan
        projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_groupby_sq_with_join_on_swapped_sides() {
    let input = r#"SELECT "a" + (SELECT sum("x"."c") FROM "t" AS "x" JOIN "t" AS "y" ON "x"."a" = "y"."b") FROM "t"
        GROUP BY "a" + (SELECT sum("x"."c") FROM "t" AS "x" JOIN "t" AS "y" ON "y"."a" = "x"."b")"#;
    let err = sql_to_optimized_ir_add_motions_err(input);
    assert_eq!(
        err.to_string(),
        r#"invalid query: column "a" is not found in grouping expressions!"#
    );
}

#[test]
fn front_sql_groupby_sq_with_join() {
    let input = r#"explain (logical) SELECT "a" + (SELECT sum("x"."c") FROM "t" AS "x" JOIN "t" AS "y" ON "x"."a" = "y"."b") FROM "t"
        GROUP BY "a" + (SELECT sum("x"."c") FROM "t" AS "x" JOIN "t" AS "y" ON "x"."a" = "y"."b")"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (gr_expr_1::decimal -> col_1)
      group by (gr_expr_1::decimal)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1)
            group by (t.a::int + ROW($0))
              scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (sum(sum_1::decimal::decimal)::decimal -> col_1)
            motion [policy: full, program: ReshardIfNeeded]
              projection (sum(x.c::int::int)::decimal -> sum_1)
                join on (x.a::int = y.b::int)
                  scan t -> x
                  motion [policy: full, program: ReshardIfNeeded]
                    projection (y.a::int -> a, y.b::int -> b, y.c::int -> c, y.d::int -> d, y.bucket_id::int -> bucket_id)
                      scan t -> y
    ")
}

#[test]
fn front_sql_groupby_expression_with_sq_over_unnamed_derived_table() {
    let input = r#"explain (logical) SELECT "a" + (SELECT "b" FROM (SELECT "b" FROM "t" LIMIT 1)) FROM "t"
        GROUP BY "a" + (SELECT "b" FROM (SELECT "b" FROM "t" LIMIT 1))"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1)
            group by (t.a::int + ROW($0))
              scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (unnamed_subquery.b::int -> b)
            scan unnamed_subquery
              limit 1
                motion [policy: full, program: ReshardIfNeeded]
                  limit 1
                    projection (t.b::int -> b)
                      scan t
    ");
}

#[test]
fn front_sql_groupby_expression_with_sq_over_differently_aliased_derived_table() {
    let input = r#"explain (logical) SELECT "a" + (SELECT "b" FROM (SELECT "b" FROM "t" LIMIT 1) AS "q1") FROM "t"
        GROUP BY "a" + (SELECT "b" FROM (SELECT "b" FROM "t" LIMIT 1) AS "q2")"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1)
            group by (t.a::int + ROW($0))
              scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (q2.b::int -> b)
            scan q2
              limit 1
                motion [policy: full, program: ReshardIfNeeded]
                  limit 1
                    projection (t.b::int -> b)
                      scan t
    ");
}

#[test]
fn front_sql_groupby_expression_with_sq_over_differently_aliased_scan() {
    let input = r#"explain (logical) SELECT "a" + (SELECT sum("x"."b") FROM "t" AS "x") FROM "t"
        GROUP BY "a" + (SELECT sum("y"."b") FROM "t" AS "y")"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (gr_expr_1::decimal -> col_1)
      group by (gr_expr_1::decimal)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1)
            group by (t.a::int + ROW($0))
              scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (sum(sum_1::decimal::decimal)::decimal -> col_1)
            motion [policy: full, program: ReshardIfNeeded]
              projection (sum(y.b::int::int)::decimal -> sum_1)
                scan t -> y
    ");
}

#[test]
fn front_sql_groupby_sq_with_join_over_unnamed_derived_table() {
    // The motion over the derived table inherits its generated scan alias.
    let input = r#"explain (logical) SELECT "a" + (SELECT sum("e") FROM "t2" JOIN (SELECT "a" FROM "t") ON "e" = "a") FROM "t"
        GROUP BY "a" + (SELECT sum("e") FROM "t2" JOIN (SELECT "a" FROM "t") ON "e" = "a")"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (gr_expr_1::decimal -> col_1)
      group by (gr_expr_1::decimal)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1)
            group by (t.a::int + ROW($0))
              scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (sum(sum_1::decimal::decimal)::decimal -> col_1)
            motion [policy: full, program: ReshardIfNeeded]
              projection (sum(t2.e::int::int)::decimal -> sum_1)
                join on (t2.e::int = unnamed_subquery.a::int)
                  scan t2
                  motion [policy: full, program: ReshardIfNeeded]
                    scan unnamed_subquery
                      projection (t.a::int -> a)
                        scan t
    ");
}

#[test]
fn front_sql_groupby_sq_with_left_join_over_global_table() {
    // The motion reducing the left join carries the id of the motion that materializes
    // its outer child, and the two subqueries get different ones.
    let input = r#"explain (logical) SELECT "a" + (SELECT sum("e") FROM "global_t" LEFT JOIN "t2" ON true) FROM "t"
        GROUP BY "a" + (SELECT sum("e") FROM "global_t" LEFT JOIN "t2" ON true)"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::decimal -> col_1)
      group by (gr_expr_1::decimal)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1)
            group by (t.a::int + ROW($0))
              scan t
    subquery $0:
      scan
        projection (sum(unnamed_join.e::int::int)::decimal -> col_1)
          motion [policy: full, program: AddMissingRowsForLeftJoin]
            projection (global_t.a::int -> a, global_t.b::int -> b, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h, t2.bucket_id::int -> bucket_id)
              join on (true::bool)
                motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
                  projection (global_t.a::int -> a, global_t.b::int -> b)
                    scan global_t
                scan t2
    ");
}

#[test]
fn front_sql_groupby_sq_with_different_left_joins_over_global_table() {
    let input = r#"SELECT "a" + (SELECT sum("e") FROM "global_t" LEFT JOIN "t2" ON true) FROM "t"
        GROUP BY "a" + (SELECT sum("e") FROM "global_t" LEFT JOIN "t2" ON "a" = "e")"#;
    let err = sql_to_optimized_ir_add_motions_err(input);
    assert_eq!(
        err.to_string(),
        r#"invalid query: column "a" is not found in grouping expressions!"#
    );
}

#[test]
fn front_sql_groupby_expression_with_different_derived_tables() {
    let input = r#"SELECT "a" + (SELECT "b" FROM (SELECT "b" FROM "t" LIMIT 1)) FROM "t"
        GROUP BY "a" + (SELECT "b" FROM (SELECT "b" FROM "t" LIMIT 2))"#;
    let err = sql_to_optimized_ir_add_motions_err(input);
    assert_eq!(
        err.to_string(),
        r#"invalid query: column "a" is not found in grouping expressions!"#
    );
}

#[test]
fn front_sql_groupby_expression_with_deeply_nested_sq() {
    // Keep the depth modest: parsing nested subqueries is itself exponential, so a
    // deeper query spends minutes in the frontend before the planner is even reached.
    let depth = 12;
    let sq = format!("{}1{}", "(select ".repeat(depth), ")".repeat(depth));
    let input = format!(r#"explain (logical) SELECT "a" + {sq} FROM "t" group by "a" + {sq}"#);

    let plan = sql_to_optimized_ir(&input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($11) -> gr_expr_1)
            group by (t.a::int + ROW($11))
              scan t
    subquery $0:
      scan
        projection (1::int -> col_1)
    subquery $1:
      scan
        projection (ROW($0) -> col_1)
    subquery $2:
      scan
        projection (ROW($1) -> col_1)
    subquery $3:
      scan
        projection (ROW($2) -> col_1)
    subquery $4:
      scan
        projection (ROW($3) -> col_1)
    subquery $5:
      scan
        projection (ROW($4) -> col_1)
    subquery $6:
      scan
        projection (ROW($5) -> col_1)
    subquery $7:
      scan
        projection (ROW($6) -> col_1)
    subquery $8:
      scan
        projection (ROW($7) -> col_1)
    subquery $9:
      scan
        projection (ROW($8) -> col_1)
    subquery $10:
      scan
        projection (ROW($9) -> col_1)
    subquery $11:
      scan
        projection (ROW($10) -> col_1)
    ")
}

#[test]
fn front_sql_groupby_expression_with_window_sq() {
    let input = r#"explain (logical) SELECT "a" + (select count(*) over () from "t") FROM "t"
        group by "a" + (select count(*) over () from "t")"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int + ROW($0) -> gr_expr_1)
            group by (t.a::int + ROW($0))
              scan t
    subquery $0:
      scan
        projection (count(*) over () -> col_1)
          motion [policy: full, program: ReshardIfNeeded]
            projection (t.a::int -> a)
              scan t
    ");
}

#[test]
fn front_sql_groupby_expression_with_different_window_sq() {
    let input = r#"SELECT "a" + (select count(*) over (partition by "b") from "t") FROM "t"
        group by "a" + (select count(*) over (partition by "c") from "t")"#;
    let err = sql_to_optimized_ir_add_motions_err(input);
    assert_eq!(
        err.to_string(),
        r#"invalid query: column "a" is not found in grouping expressions!"#
    );
}

#[test]
fn front_sql_groupby_expression_with_different_window_func_sq() {
    let input = r#"SELECT "a" + (select count(*) over () from "t") FROM "t"
        group by "a" + (select sum("b") over () from "t")"#;
    let err = sql_to_optimized_ir_add_motions_err(input);
    assert_eq!(
        err.to_string(),
        r#"invalid query: column "a" is not found in grouping expressions!"#
    );
}

#[test]
fn front_sql_groupby_expression_with_different_func_arity() {
    let input = r#"SELECT substr(cast("d" as text), 1) FROM "t"
        group by substr(cast("d" as text), 1, 2)"#;
    let err = sql_to_optimized_ir_add_motions_err(input);
    assert_eq!(
        err.to_string(),
        r#"invalid query: column "d" is not found in grouping expressions!"#
    );
}

#[test]
fn front_sql_groupby_expression_with_different_case_arm_count() {
    let input = r#"SELECT case when "d" = 1 then 10 end FROM "t"
        group by case when "d" = 1 then 10 when "d" = 2 then 20 end"#;
    let err = sql_to_optimized_ir_add_motions_err(input);
    assert_eq!(
        err.to_string(),
        r#"invalid query: column "d" is not found in grouping expressions!"#
    );
}

#[test]
fn front_sql_groupby_column_with_unrelated_sq_in_projection() {
    let input = r#"explain (logical) SELECT (select 1) FROM "t" group by "b""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (ROW($0) -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.b::int -> gr_expr_1)
            group by (t.b::int)
              scan t
    subquery $0:
      scan
        projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_groupby_having_exists_sq() {
    let input = r#"explain (logical) SELECT "a" FROM "t" group by "a"
        having exists (select 1 from "t2")"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> a)
      having (exists ROW($0))
        group by (gr_expr_1::int)
          motion [policy: full, program: ReshardIfNeeded]
            projection (t.a::int -> gr_expr_1)
              group by (t.a::int)
                scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (1::int -> col_1)
            scan t2
    ");
}

#[test]
fn front_sql_groupby_having_in_sq() {
    let input = r#"explain (logical) SELECT "a" FROM "t" group by "a"
        having "a" in (select "e" from "t2")"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> a)
      having (gr_expr_1::int in ROW($0))
        group by (gr_expr_1::int)
          motion [policy: full, program: ReshardIfNeeded]
            projection (t.a::int -> gr_expr_1)
              group by (t.a::int)
                scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t2.e::int -> e)
            scan t2
    ");
}

#[test]
fn front_sql_groupby_repeated_alias() {
    let input = r#"explain (logical) SELECT 1 c1 FROM "t1" GROUP BY c1, c1"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> c1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (1::int -> gr_expr_1)
            group by (1::int)
              scan t1
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_with_aggregate() {
    let input = r#"explain (logical) SELECT "b" x, count(*) FROM "t5" GROUP BY x, x, x"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> x, sum(count_1::int::int)::int::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t5.b::int -> gr_expr_1, count(*)::int -> count_1)
            group by (t5.b::int)
              scan t5
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_in_parentheses() {
    let input = r#"explain (logical) SELECT "b" x FROM "t5" GROUP BY x, (x)"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> x)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t5.b::int -> gr_expr_1)
            group by (t5.b::int)
              scan t5
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_with_ordinals() {
    let input = r#"explain (logical) SELECT "b" x FROM "t5" GROUP BY 1, x, 1, x"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> x)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t5.b::int -> gr_expr_1)
            group by (t5.b::int)
              scan t5
    ");
}

#[test]
fn front_sql_groupby_two_repeated_aliases() {
    let input = r#"explain (logical) SELECT "b" x, "a" y FROM "t5" GROUP BY y, x, y, x"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_2::int -> x, gr_expr_1::int -> y)
      group by (gr_expr_1::int, gr_expr_2::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t5.a::int -> gr_expr_1, t5.b::int -> gr_expr_2)
            group by (t5.a::int, t5.b::int)
              scan t5
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_inside_expression() {
    let input = r#"explain (logical) SELECT 1 c2 FROM "t1" GROUP BY c2 + c2"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (1::int -> c2)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (1::int + 1::int -> gr_expr_1)
            group by (1::int + 1::int)
              scan t1
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_inside_expression_without_motion() {
    let input = r#"explain (logical) SELECT 1 c2 FROM (SELECT 1) GROUP BY c2 + c2"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (1::int -> c2)
      group by (1::int + 1::int)
        scan unnamed_subquery
          projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_groupby_alias_in_between() {
    // `BETWEEN` copies its left operand, so the alias occurs twice.
    let input = r#"explain (logical) SELECT 1 x FROM "t1" GROUP BY x BETWEEN 0 AND 2"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (1::int -> x)
      group by (gr_expr_1::bool)
        motion [policy: full, program: ReshardIfNeeded]
          projection (1::int between 0::int and 2::int -> gr_expr_1)
            group by (1::int between 0::int and 2::int)
              scan t1
    ");
}

#[test]
fn front_sql_groupby_alias_and_alias_in_between() {
    let input = r#"explain (logical) SELECT "b" x FROM "t5" GROUP BY x, x BETWEEN 0 AND 2"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> x)
      group by (gr_expr_1::int, gr_expr_2::bool)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t5.b::int -> gr_expr_1, t5.b::int between 0::int and 2::int -> gr_expr_2)
            group by (t5.b::int, t5.b::int between 0::int and 2::int)
              scan t5
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_over_cte() {
    let input = r#"explain (logical) WITH cte(a) AS (VALUES (1))
        SELECT DISTINCT a AS b FROM cte GROUP BY a, b, b, a"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (cte.a::int -> b)
      group by (cte.a::int, cte.a::int, cte.a::int, cte.a::int)
        scan cte cte($0)
    subquery $0:
      projection (cte."COLUMN_1"::int -> a)
        scan cte
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(1::int)
    "#);
}

#[test]
fn front_sql_groupby_repeated_alias_in_in_subquery() {
    let input = r#"explain (logical) SELECT "a" FROM "t5"
        WHERE "a" IN (SELECT "b" x FROM "t5" GROUP BY x, x)"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t5.a::int -> a)
      selection (t5.a::int in ROW($0))
        scan t5
    subquery $0:
      motion [policy: segment([ref(x)]), program: ReshardIfNeeded]
        scan
          projection (gr_expr_1::int -> x)
            group by (gr_expr_1::int)
              motion [policy: full, program: ReshardIfNeeded]
                projection (t5.b::int -> gr_expr_1)
                  group by (t5.b::int)
                    scan t5
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_in_scalar_subquery() {
    let input =
        r#"explain (logical) SELECT "a", (SELECT 1 x FROM "t1" GROUP BY x, x, x) FROM "t5""#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t5.a::int -> a, ROW($0) -> col_1)
      scan t5
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (gr_expr_1::int -> x)
            group by (gr_expr_1::int)
              motion [policy: full, program: ReshardIfNeeded]
                projection (1::int -> gr_expr_1)
                  group by (1::int)
                    scan t1
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_in_cte() {
    let input = r#"explain (logical) WITH c AS (SELECT "b" x FROM "t5" GROUP BY x, x)
        SELECT x FROM c"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (c.x::int -> x)
      scan cte c($0)
    subquery $0:
      projection (gr_expr_1::int -> x)
        group by (gr_expr_1::int)
          motion [policy: full, program: ReshardIfNeeded]
            projection (t5.b::int -> gr_expr_1)
              group by (t5.b::int)
                scan t5
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_in_derived_table() {
    let input = r#"explain (logical) SELECT x FROM (SELECT "b" x FROM "t5" GROUP BY x, x)"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (unnamed_subquery.x::int -> x)
      scan unnamed_subquery
        projection (gr_expr_1::int -> x)
          group by (gr_expr_1::int)
            motion [policy: full, program: ReshardIfNeeded]
              projection (t5.b::int -> gr_expr_1)
                group by (t5.b::int)
                  scan t5
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_in_union_all() {
    let input = r#"explain (logical) SELECT "b" x FROM "t5" GROUP BY x, x
        UNION ALL SELECT "a" FROM "t5""#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    union all
      motion [policy: segment([ref(x)]), program: ReshardIfNeeded]
        projection (gr_expr_1::int -> x)
          group by (gr_expr_1::int)
            motion [policy: full, program: ReshardIfNeeded]
              projection (t5.b::int -> gr_expr_1)
                group by (t5.b::int)
                  scan t5
      projection (t5.a::int -> a)
        scan t5
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_in_insert() {
    let input = r#"explain (logical) INSERT INTO "t5" ("a", "b")
        SELECT "a", "b" x FROM "t5" GROUP BY "a", x, x"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    insert into t5 on conflict: fail
      motion [policy: segment([ref(a)]), program: ReshardIfNeeded]
        projection (gr_expr_1::int -> a, gr_expr_2::int -> x)
          group by (gr_expr_1::int, gr_expr_2::int)
            motion [policy: full, program: ReshardIfNeeded]
              projection (t5.a::int -> gr_expr_1, t5.b::int -> gr_expr_2)
                group by (t5.a::int, t5.b::int)
                  scan t5
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_over_join() {
    let input = r#"explain (logical) SELECT "t5"."b" x FROM "t5"
        JOIN "t1" ON "t5"."b" = "t1"."b" GROUP BY x, x"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> x)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t5.b::int -> gr_expr_1)
            group by (t5.b::int)
              join on (t5.b::int = t1.b::int)
                scan t5
                motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0, 2)]]
                  projection (t1.a::text -> a, t1.bucket_id::int -> bucket_id, t1.b::int -> b)
                    scan t1
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_with_having_and_order_by() {
    let input = r#"explain (logical) SELECT "b" x, count(*) FROM "t5" GROUP BY x, x
        HAVING count(*) > 1 ORDER BY x"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (x::int, col_1::int)
      order by (x::int)
        scan
          projection (gr_expr_1::int -> x, sum(count_1::int::int)::int::int -> col_1)
            having (sum(count_1::int::int)::int::int > 1::int)
              group by (gr_expr_1::int)
                motion [policy: full, program: ReshardIfNeeded]
                  projection (t5.b::int -> gr_expr_1, count(*)::int -> count_1)
                    group by (t5.b::int)
                      scan t5
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_with_distinct() {
    let input = r#"explain (logical) SELECT DISTINCT "b" x FROM "t5" GROUP BY x, x"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> x)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t5.b::int -> gr_expr_1)
            group by (t5.b::int)
              scan t5
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_inside_expression_over_ungrouped_column() {
    // Each query fails like its single-alias form `GROUP BY x + 1`.
    for input in [
        r#"SELECT "b" x FROM "t5" GROUP BY x + x"#,
        r#"SELECT "b" x FROM "t5" GROUP BY x + 1, x + 2"#,
        r#"SELECT "b" x FROM "t5" GROUP BY abs(x), abs(x)"#,
    ] {
        let err = sql_to_optimized_ir_add_motions_err(input);
        assert_eq!(
            err.to_string(),
            r#"invalid query: column "b" is not found in grouping expressions!"#,
            "{input}"
        );
    }
}

#[test]
fn front_sql_groupby_single_alias_inside_expression() {
    let input = r#"explain (logical) SELECT "b" x FROM "t5" GROUP BY x, x + 1"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> x)
      group by (gr_expr_1::int, gr_expr_2::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t5.b::int -> gr_expr_1, t5.b::int + 1::int -> gr_expr_2)
            group by (t5.b::int, t5.b::int + 1::int)
              scan t5
    ");

    let input = r#"explain (logical) SELECT 1 c2 FROM "t1" GROUP BY c2 + 1"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (1::int -> c2)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (1::int + 1::int -> gr_expr_1)
            group by (1::int + 1::int)
              scan t1
    ");
}

#[test]
fn front_sql_groupby_unresolved_alias_fails_the_statement() {
    let mut plan = sql_to_ir_without_bind(r#"SELECT "b" x FROM "t1" GROUP BY x"#, &[]);
    let top = plan.get_top().unwrap();
    let group_by_ids: Vec<NodeId> = PostOrder::new(&plan.nodes, |x| plan.nodes.rel_iter(x), top)
        .relational()
        .filter(|(_, rel)| matches!(rel, Relational::GroupBy(_)))
        .map(|(id, _)| id)
        .collect();
    let [group_by_id] = group_by_ids[..] else {
        panic!("expected one GroupBy");
    };

    // Simulate a placeholder that an earlier pass left without its `Alias`.
    let leaf_id = plan.nodes.add_ref(
        ReferenceTarget::Leaf,
        0,
        DerivedType::new(Type::Integer),
        None,
        false,
    );
    let mut gr_exprs = plan.get_grouping_exprs(group_by_id).unwrap().to_vec();
    gr_exprs.push(leaf_id);
    plan.set_grouping_exprs(group_by_id, gr_exprs).unwrap();

    let err = plan.fix_groupby_aliases().unwrap_err();
    assert_eq!(
        err.to_string(),
        "invalid expression: unresolved alias in GROUP BY"
    );
}

#[test]
fn front_sql_groupby_alias_of_subquery() {
    let input = r#"explain (logical) SELECT (SELECT 1) AS s FROM "t5" GROUP BY s"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> s)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (ROW($0) -> gr_expr_1)
            group by (ROW($0))
              scan t5
    subquery $0:
      scan
        projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_groupby_alias_of_in_subquery() {
    let input =
        r#"explain (logical) SELECT "b" IN (SELECT "a" FROM "t5") AS s FROM "t5" GROUP BY s"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::bool -> s)
      group by (gr_expr_1::bool)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t5.b::int in ROW($0) -> gr_expr_1)
            group by (t5.b::int in ROW($0))
              scan t5
    subquery $0:
      motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
        scan
          projection (t5.a::int -> a)
            scan t5
    ");
}

#[test]
fn front_sql_groupby_nested_alias_of_subquery() {
    let input = r#"explain (logical) SELECT "b" IN (SELECT "a" FROM "t5") AS s, count(*) FROM "t5"
        GROUP BY s, NOT s"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::bool -> s, sum(count_1::int::int)::int::int -> col_1)
      group by (gr_expr_1::bool, gr_expr_2::bool)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t5.b::int in ROW($0) -> gr_expr_1, not t5.b::int in ROW($0) -> gr_expr_2, count(*)::int -> count_1)
            group by (t5.b::int in ROW($0), not t5.b::int in ROW($0))
              scan t5
    subquery $0:
      motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
        scan
          projection (t5.a::int -> a)
            scan t5
    ");
}

#[test]
fn front_sql_groupby_nested_alias_of_colocated_subquery() {
    // `a IN` needs no motion over the subquery, while `NOT s` does.
    let input = r#"explain (logical) SELECT "a" IN (SELECT "a" FROM "t5") AS s, count(*) FROM "t5"
        GROUP BY s, NOT s"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::bool -> s, sum(count_1::int::int)::int::int -> col_1)
      group by (gr_expr_1::bool, gr_expr_2::bool)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t5.a::int in ROW($0) -> gr_expr_1, not t5.a::int in ROW($0) -> gr_expr_2, count(*)::int -> count_1)
            group by (t5.a::int in ROW($0), not t5.a::int in ROW($0))
              scan t5
    subquery $0:
      motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
        scan
          projection (t5.a::int -> a)
            scan t5
    ");
}

#[test]
fn front_sql_groupby_repeated_alias_of_subquery_with_window() {
    let input = r#"explain (logical) SELECT "b" IN (SELECT "a" FROM "t5") AS s, count(*) OVER ()
        FROM "t5" GROUP BY s, s"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t5.b::int in ROW($0) -> s, count(*) over () -> col_1)
      group by (t5.b::int in ROW($0), t5.b::int in ROW($0))
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(1)]]
          projection (t5.bucket_id::int -> bucket_id, t5.a::int -> a, t5.b::int -> b)
            scan t5
    subquery $0:
      motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
        scan
          projection (t5.a::int -> a)
            scan t5
    ");
}

#[test]
fn front_sql_groupby_alias_of_subquery_global() {
    let input = r#"explain (logical) SELECT "a" IN (SELECT "a" FROM "t5") AS s FROM "global_t"
        GROUP BY s"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (global_t.a::int in ROW($0) -> s)
      group by (global_t.a::int in ROW($0))
        scan global_t
    subquery $0:
      motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
        scan
          projection (t5.a::int -> a)
            scan t5
    ");
}

#[test]
fn front_sql_groupby_alias_of_nested_subquery_single_shard() {
    let input = r#"explain (logical) SELECT "b" IN (
            SELECT "a" FROM "t5" WHERE "b" IN (SELECT "a" FROM "t5")
        ) AS s FROM "t5" WHERE "a" = 1 GROUP BY s"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t5.b::int in ROW($1) -> s)
      group by (t5.b::int in ROW($1))
        selection (t5.a::int = 1::int)
          scan t5
    subquery $0:
      motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
        scan
          projection (t5.a::int -> a)
            scan t5
    subquery $1:
      motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
        scan
          projection (t5.a::int -> a)
            selection (t5.b::int in ROW($0))
              scan t5
    ");
}

#[test]
fn front_sql_groupby_with_aggregates() {
    let input = r#"
        explain (logical) select * from (select "a", "b", sum("c") as "c" from "t" group by "a", "b") as t1
        join (select "g", "e", sum("f") as "f" from "t2" group by "g", "e") as t2
        on (t1."a", t2."g") = (t2."e", t1."b")"#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (t1.a::int -> a, t1.b::int -> b, t1.c::decimal -> c, t2.g::int -> g, t2.e::int -> e, t2.f::decimal -> f)
      join on (ROW(t1.a::int, t1.b::int) = ROW(t2.e::int, t2.g::int))
        scan t1
          projection (gr_expr_1::int -> a, gr_expr_2::int -> b, sum(sum_1::decimal::decimal)::decimal -> c)
            group by (gr_expr_1::int, gr_expr_2::int)
              motion [policy: full, program: ReshardIfNeeded]
                projection (t.a::int -> gr_expr_1, t.b::int -> gr_expr_2, sum(t.c::int::int)::decimal -> sum_1)
                  group by (t.a::int, t.b::int)
                    scan t
        scan t2
          projection (gr_expr_1::int -> g, gr_expr_2::int -> e, sum(sum_1::decimal::decimal)::decimal -> f)
            group by (gr_expr_1::int, gr_expr_2::int)
              motion [policy: full, program: ReshardIfNeeded]
                projection (t2.g::int -> gr_expr_1, t2.e::int -> gr_expr_2, sum(t2.f::int::int)::decimal -> sum_1)
                  group by (t2.g::int, t2.e::int)
                    scan t2
    ");
}

#[test]
fn front_sql_left_join() {
    let input = r#"explain (logical) SELECT * from (select "a" as a from "t") as o
        left outer join (select "b" as c, "d" as d from "t") as i
        on o.a = i.c
        "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (o.a::int -> a, i.c::int -> c, i.d::int -> d)
      left join on (o.a::int = i.c::int)
        scan o
          projection (t.a::int -> a)
            scan t
        motion [policy: full, program: ReshardIfNeeded]
          scan i
            projection (t.b::int -> c, t.d::int -> d)
              scan t
    ");
}

#[test]
fn front_sql_left_join_single_left() {
    let input = r#"
        explain (logical) select * from (select sum("id") / 3 as a from "test_space") as t1
        left outer join (select "id" as b from "test_space") as t2
        on t1.a = t2.b
        "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t1.a::decimal -> a, t2.b::int -> b)
      left join on (t1.a::decimal = t2.b::int)
        motion [policy: segment([ref(a)]), program: ReshardIfNeeded]
          scan t1
            projection (sum(sum_1::decimal::decimal)::decimal / 3::int -> a)
              motion [policy: full, program: ReshardIfNeeded]
                projection (sum(test_space.id::int::int)::decimal -> sum_1)
                  scan test_space
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          scan t2
            projection (test_space.id::int -> b)
              scan test_space
    ");
}

#[test]
fn front_sql_left_join_single_left2() {
    let input = r#"
        explain (logical) select * from (select sum("id") / 3 as a from "test_space") as t1
        left join (select "id" as b from "test_space") as t2
        on t1.a + 3 != t2.b
        "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    // full motion should be under outer child
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t1.a::decimal -> a, t2.b::int -> b)
      left join on (t1.a::decimal + 3::int <> t2.b::int)
        motion [policy: segment([ref(a)]), program: ReshardIfNeeded]
          scan t1
            projection (sum(sum_1::decimal::decimal)::decimal / 3::int -> a)
              motion [policy: full, program: ReshardIfNeeded]
                projection (sum(test_space.id::int::int)::decimal -> sum_1)
                  scan test_space
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
          scan t2
            projection (test_space.id::int -> b)
              scan test_space
    ");
}

#[test]
fn front_sql_left_join_single_both() {
    let input = r#"
        explain (logical) select * from (select sum("id") / 3 as a from "test_space") as t1
        left join (select count("id") as b from "test_space") as t2
        on t1.a != t2.b
        "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    // full motion should be under outer child
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (t1.a::decimal -> a, t2.b::int -> b)
      left join on (t1.a::decimal <> t2.b::int)
        scan t1
          projection (sum(sum_1::decimal::decimal)::decimal / 3::int -> a)
            motion [policy: full, program: ReshardIfNeeded]
              projection (sum(test_space.id::int::int)::decimal -> sum_1)
                scan test_space
        scan t2
          projection (sum(count_1::int::int)::int::int -> b)
            motion [policy: full, program: ReshardIfNeeded]
              projection (count(test_space.id::int::int)::int -> count_1)
                scan test_space
    ");
}

#[test]
fn front_sql_nested_subqueries() {
    let input = r#"explain (logical) SELECT "a" FROM "t"
        WHERE "a" in (SELECT "a"::int FROM "t1" WHERE "a" in (SELECT "b"::text FROM "t1"))"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.a::int -> a)
      selection (t.a::int in ROW($1))
        scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t1.b::int::text -> col_1)
            scan t1
    subquery $1:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t1.a::text::int -> col_1)
            selection (t1.a::text in ROW($0))
              scan t1
    ");
}

#[test]
fn front_sql_having1() {
    let input = r#"explain (logical) SELECT "a", sum("b") FROM "t"
        group by "a"
        having "a" > 1 and sum(distinct "b") > 1
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    println!("Formatted arena: {}", plan.formatted_arena().unwrap());

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (gr_expr_1::int -> a, sum(sum_1::decimal::decimal)::decimal -> col_1)
      having ((gr_expr_1::int > 1::int and sum(distinct gr_expr_2::decimal::decimal)::decimal > 1::int))
        group by (gr_expr_1::int)
          motion [policy: full, program: ReshardIfNeeded]
            projection (t.a::int -> gr_expr_1, t.b::int::int -> gr_expr_2, sum(t.b::int::int)::decimal -> sum_1)
              group by (t.a::int, t.b::int::int)
                scan t
    ");
}

#[test]
fn front_sql_having2() {
    let input = r#"explain (logical) SELECT sum("a") * count(distinct "b"), sum("a") FROM "t"
        having sum(distinct "b") > 1 and sum("a") > 1
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (sum(sum_1::decimal::decimal)::decimal * count(distinct gr_expr_1::int)::int -> col_1, sum(sum_1::decimal::decimal)::decimal -> col_2)
      having ((sum(distinct gr_expr_1::decimal::decimal)::decimal > 1::int and sum(sum_1::decimal::decimal)::decimal > 1::int))
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.b::int::int -> gr_expr_1, sum(t.a::int::int)::decimal -> sum_1)
            group by (t.b::int::int)
              scan t
    ");
}

#[test]
fn front_sql_having3() {
    let input = r#"explain (logical) SELECT sum("a") FROM "t"
        having sum("a") > 1
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (sum(sum_1::decimal::decimal)::decimal -> col_1)
      having (sum(sum_1::decimal::decimal)::decimal > 1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (sum(t.a::int::int)::decimal -> sum_1)
            scan t
    ");
}

#[test]
fn front_sql_having4() {
    let input = r#"explain (logical) SELECT sum("a") FROM "t"
        having sum("a") > 1 and "b" > 1
    "#;

    let err = sql_to_optimized_ir_add_motions_err(input);

    assert_eq!(
        true,
        err.to_string()
            .contains("HAVING argument must appear in the GROUP BY clause or be used in an aggregate function")
    );
}

#[test]
fn front_sql_having_with_sq() {
    let input = r#"
        explain (logical) SELECT "sysFrom", sum(distinct "id") as "sum", count(distinct "id") as "count" from "test_space"
        group by "sysFrom"
        having (select "sysFrom" from "test_space" where "sysFrom" = 2) > count(distinct "id")
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (gr_expr_1::int -> "sysFrom", sum(distinct gr_expr_2::decimal::decimal)::decimal -> sum, count(distinct gr_expr_2::int)::int -> count)
      having (ROW($0) > count(distinct gr_expr_2::int)::int)
        group by (gr_expr_1::int)
          motion [policy: full, program: ReshardIfNeeded]
            projection (test_space."sysFrom"::int -> gr_expr_1, test_space.id::int::int -> gr_expr_2)
              group by (test_space."sysFrom"::int, test_space.id::int::int)
                scan test_space
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (test_space."sysFrom"::int -> "sysFrom")
            selection (test_space."sysFrom"::int = 2::int)
              scan test_space
    "#);
}

#[test]
fn front_sql_unmatched_column_in_having() {
    let input = r#"explain (logical) SELECT sum("a"), "a" FROM "t"
        group by "a"
        having sum("a") > 1 and "a" > 1 or "c" = 1
    "#;

    let err = sql_to_optimized_ir_add_motions_err(input);

    assert_eq!(
        true,
        err.to_string()
            .contains("column \"c\" is not found in grouping expressions!")
    );
}

#[test]
fn front_sql_having_with_sq_segment_motion() {
    // check subquery has Full Motion on groupby columns
    let input = r#"
        explain (logical) SELECT "sysFrom", "sys_op", sum(distinct "id") as "sum", count(distinct "id") as "count" from "test_space"
        group by "sysFrom", "sys_op"
        having ("sysFrom", "sys_op") in (select "a", "d" from "t")
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (gr_expr_1::int -> "sysFrom", gr_expr_2::int -> sys_op, sum(distinct gr_expr_3::decimal::decimal)::decimal -> sum, count(distinct gr_expr_3::int)::int -> count)
      having (ROW(gr_expr_1::int, gr_expr_2::int) in ROW($0, $0))
        group by (gr_expr_1::int, gr_expr_2::int)
          motion [policy: full, program: ReshardIfNeeded]
            projection (test_space."sysFrom"::int -> gr_expr_1, test_space.sys_op::int -> gr_expr_2, test_space.id::int::int -> gr_expr_3)
              group by (test_space."sysFrom"::int, test_space.sys_op::int, test_space.id::int::int)
                scan test_space
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t.a::int -> a, t.d::int -> d)
            scan t
    "#);
}

#[test]
fn front_sql_having_with_sq_segment_local_motion() {
    // Check subquery has Motion::Full
    let input = r#"
        explain (logical) SELECT "sysFrom", "sys_op", sum(distinct "id") as "sum", count(distinct "id") as "count" from "test_space"
        group by "sysFrom", "sys_op"
        having ("sysFrom", "sys_op") in (select "a", "b" from "t")
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (gr_expr_1::int -> "sysFrom", gr_expr_2::int -> sys_op, sum(distinct gr_expr_3::decimal::decimal)::decimal -> sum, count(distinct gr_expr_3::int)::int -> count)
      having (ROW(gr_expr_1::int, gr_expr_2::int) in ROW($0, $0))
        group by (gr_expr_1::int, gr_expr_2::int)
          motion [policy: full, program: ReshardIfNeeded]
            projection (test_space."sysFrom"::int -> gr_expr_1, test_space.sys_op::int -> gr_expr_2, test_space.id::int::int -> gr_expr_3)
              group by (test_space."sysFrom"::int, test_space.sys_op::int, test_space.id::int::int)
                scan test_space
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t.a::int -> a, t.b::int -> b)
            scan t
    "#);
}

#[test]
fn front_sql_unique_local_aggregates() {
    // make sure we don't compute extra aggregates at local stage
    let input = r#"explain (logical) SELECT sum("a"), count("a"), sum("a") + count("a") FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    // here we must compute only two aggregates at local stage: sum(a), count(a)
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (sum(sum_1::decimal::decimal)::decimal -> col_1, sum(count_2::int::int)::int::int -> col_2, sum(sum_1::decimal::decimal)::decimal + sum(count_2::int::int)::int::int -> col_3)
      motion [policy: full, program: ReshardIfNeeded]
        projection (sum(t.a::int::int)::decimal -> sum_1, count(t.a::int::int)::int -> count_2)
          scan t
    ");
}

#[test]
fn front_sql_unique_local_groupings() {
    // make sure we don't compute extra group by columns at local stage
    let input = r#"explain (logical) SELECT sum(distinct "a"), count(distinct "a"), count(distinct "b") FROM "t"
        group by "b"
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    // here we must compute only two groupby columns at local stage: a, b
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (sum(distinct gr_expr_2::decimal::decimal)::decimal -> col_1, count(distinct gr_expr_2::int)::int -> col_2, count(distinct gr_expr_3::int)::int -> col_3)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.b::int -> gr_expr_1, t.a::int::int -> gr_expr_2, t.b::int::int -> gr_expr_3)
            group by (t.b::int, t.a::int::int, t.b::int::int)
              scan t
    ");
}

#[test]
fn front_sql_join_table_with_bucket_id_as_first_col() {
    // here we are joining t3 who has bucket_id as its first column,
    // check that we correctly handle references in join condition,
    // after inserting SQ with Projection under outer child
    let input = r#"
explain (logical) SELECT * FROM
    "t5" "t3"
INNER JOIN
    (SELECT * FROM "hash_single_testing" INNER JOIN (SELECT "id" FROM "test_space") as "ts"
     ON "hash_single_testing"."identification_number" = "ts"."id") as "ij"
ON "t3"."a" = "ij"."id"
"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t3.a::int -> a, t3.b::int -> b, ij.identification_number::int -> identification_number, ij.product_code::text -> product_code, ij.product_units::bool -> product_units, ij.sys_op::int -> sys_op, ij.id::int -> id)
      join on (t3.a::int = ij.id::int)
        scan t5 -> t3
        scan ij
          projection (hash_single_testing.identification_number::int -> identification_number, hash_single_testing.product_code::text -> product_code, hash_single_testing.product_units::bool -> product_units, hash_single_testing.sys_op::int -> sys_op, ts.id::int -> id)
            join on (hash_single_testing.identification_number::int = ts.id::int)
              scan hash_single_testing
              scan ts
                projection (test_space.id::int -> id)
                  scan test_space
    ");
}

#[test]
fn front_sql_select_distinct() {
    // make sure we don't compute extra group by columns at local stage
    let input = r#"explain (logical) SELECT distinct "a", "a" + "b" FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    // here we must compute only two groupby columns at local stage: a, b
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> a, gr_expr_2::int -> col_1)
      group by (gr_expr_1::int, gr_expr_2::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int -> gr_expr_1, t.a::int + t.b::int -> gr_expr_2)
            group by (t.a::int, t.a::int + t.b::int)
              scan t
    ");
}

#[test]
fn front_sql_select_distinct_asterisk() {
    let input = r#"explain (logical) SELECT distinct * FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (gr_expr_1::int -> a, gr_expr_2::int -> b, gr_expr_3::int -> c, gr_expr_4::int -> d)
      group by (gr_expr_1::int, gr_expr_2::int, gr_expr_3::int, gr_expr_4::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int -> gr_expr_1, t.b::int -> gr_expr_2, t.c::int -> gr_expr_3, t.d::int -> gr_expr_4)
            group by (t.a::int, t.b::int, t.c::int, t.d::int)
              scan t
    ");
}

#[test]
fn front_sql_invalid_select_distinct() {
    let input = r#"SELECT distinct "a" FROM "t"
        group by "b"
    "#;

    let err = sql_to_optimized_ir_add_motions_err(input);

    assert_eq!(
        true,
        err.to_string()
            .contains("column \"a\" is not found in grouping expressions!")
    );
}

#[test]
fn front_sql_select_distinct_with_aggr() {
    let input = r#"explain (logical) SELECT distinct sum("a"), "b" FROM "t"
    group by "b"
    "#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (sum(sum_1::decimal::decimal)::decimal -> col_1, gr_expr_1::int -> b)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.b::int -> gr_expr_1, sum(t.a::int::int)::decimal -> sum_1)
            group by (t.b::int)
              scan t
    ");
}

#[test]
fn front_sql_select_distinct_with_aggr2() {
    let input = r#"explain (logical) SELECT distinct sum("a") FROM "t""#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (sum(sum_1::decimal::decimal)::decimal -> col_1)
      motion [policy: full, program: ReshardIfNeeded]
        projection (sum(t.a::int::int)::decimal -> sum_1)
          scan t
    ");
}

#[test]
fn front_sql_insert_on_conflict() {
    let mut input =
        r#"explain (logical) insert into "t" values (1, 1, 1, 1) on conflict do nothing"#;

    let mut plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    insert into t on conflict: nothing
      motion [policy: segment([ref("COLUMN_1"), ref("COLUMN_2")]), program: ReshardIfNeeded]
        values
          value ROW(1::int, 1::int, 1::int, 1::int)
    "#);

    input = r#"explain (logical) insert into "t" values (1, 1, 1, 1) on conflict do replace"#;
    plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    insert into t on conflict: replace
      motion [policy: segment([ref("COLUMN_1"), ref("COLUMN_2")]), program: ReshardIfNeeded]
        values
          value ROW(1::int, 1::int, 1::int, 1::int)
    "#);

    input = r#"explain (logical) insert into "t" values (1, 1, 1, 1)
        on conflict ("a") do update set "c" = "c" + 1"#;
    plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    insert into t on conflict: (a) update set c += 1
      motion [policy: segment([ref("COLUMN_1"), ref("COLUMN_2")]), program: ReshardIfNeeded]
        values
          value ROW(1::int, 1::int, 1::int, 1::int)
    "#);
}

#[test]
fn insert_conflict_do_update_errors() {
    let cases = [
        (
            r#"explain (logical) insert into "t" values (1, 1, 1, 1)
               on conflict do update set "c" = "c" + 1"#,
            "ON CONFLICT DO UPDATE requires explicit conflict target",
        ),
        (
            r#"explain (logical) insert into "t" values (1, 1, 1, 1)
               on conflict ("a") do nothing"#,
            "ON CONFLICT target is only supported with DO UPDATE",
        ),
        (
            r#"explain (logical) insert into "hash_testing"
               values (1, 'p', true, 1)
               on conflict ("identification_number", "product_code") do update set
                   "product_units" = "product_units" + 1"#,
            "could not resolve operator overload for +(bool, int)",
        ),
        (
            r#"explain (logical) insert into "t" values (1, 1, 1, 1)
               on conflict ("a") do update set "c" = "c" and true"#,
            "could not resolve operator overload for and(int, bool)",
        ),
        (
            r#"explain (logical) insert into "t" values (1, 1, 1, 1)
               on conflict ("a") do update set "c" = "c" + false"#,
            "could not resolve operator overload for +(int, bool)",
        ),
        (
            r#"explain (logical) insert into "t" values (1, 1, 1, 1)
               on conflict ("a") do update set "c" = "c" + 1.5"#,
            r#"column "c" is of type int, but update value is of type numeric"#,
        ),
        (
            r#"explain (logical) insert into "t" values (1, 1, 1, 1)
               on conflict ("a") do update set "c" = "c" + 'kek'"#,
            "failed to parse 'kek' as a value of type int",
        ),
        (
            r#"do $$
               begin
                   let x = (select pico_instance_health_status('i1')['state']);
                   insert into "t" values (1, 1, 1, 1)
                       on conflict ("a") do update set "c" = "c" + x;
               end
               $$"#,
            "could not resolve operator overload for +(int, any)",
        ),
        (
            r#"do $$
               begin
                   let c = (select 1);
                   insert into "t" values (1, 1, 1, 1)
                       on conflict ("a") do update set "c" = "c" + 1;
               end
               $$"#,
            r#"column reference "c" is ambiguous: it could refer to either a LET variable or a table column"#,
        ),
        (
            r#"do $$
               begin
                   let c = (select 1);
                   insert into "t" values (1, 1, 1, 1)
                       on conflict ("a") do update set "c" = 1 + "c";
               end
               $$"#,
            r#"column reference "c" is ambiguous: it could refer to either a LET variable or a table column"#,
        ),
        (
            r#"explain (logical) insert into "t" values (1, 1, 1, 1)
               on conflict ("a") do update set "c" = "c""#,
            r#"unsupported ON CONFLICT DO UPDATE expression for column "c""#,
        ),
        (
            r#"explain (logical) insert into "t" values (1, 1, 1, 1)
               on conflict ("a") do update set "c" = null"#,
            r#"unsupported ON CONFLICT DO UPDATE expression for column "c""#,
        ),
        (
            r#"explain (logical) insert into "t" values (1, 1, 1, 1)
               on conflict ("a") do update set "c" = "c" || 'kek'"#,
            r#"unsupported ON CONFLICT DO UPDATE expression for column "c""#,
        ),
        (
            r#"explain (logical) insert into "t2" values (1, 2, 3, 4)
               on conflict ("e", "f") do update set "g" = "g" + 1"#,
            r#"primary key column "g" cannot be updated in ON CONFLICT DO UPDATE"#,
        ),
        (
            r#"explain (logical) insert into "t" values (1, 1, 1, 1)
               on conflict ("a") do update set "a" = "a" + 1"#,
            r#"distribution column "a" cannot be updated in ON CONFLICT DO UPDATE"#,
        ),
        (
            r#"explain (logical) insert into "t3" values ('a', 1)
               on conflict ("a") do update set "bucket_id" = "bucket_id" + 1"#,
            r#"system column "bucket_id" cannot be updated in ON CONFLICT DO UPDATE"#,
        ),
        (
            r#"explain (logical) insert into "t" values (1, 1, 1, 1)
               on conflict ("a") do update set "c" = "c" + 1, "c" = "c" + 2"#,
            r#"the same column is specified twice in update list: "c""#,
        ),
        (
            r#"explain (logical) insert into "t" values (1, 1, 1, 1)
               on conflict ("a", "a") do update set "c" = "c" + 1"#,
            r#"the same column is specified twice in conflict target: "a""#,
        ),
        (
            r#"explain (logical) insert into "t" values (1, 1, 1, 1)
               on conflict ("a") do update set "c" = "d" + 1"#,
            r#"unsupported ON CONFLICT DO UPDATE expression for column "c""#,
        ),
    ];

    for (query, error_pattern) in cases {
        let error = expect_sql_to_ir_error(query, &[]);
        assert!(
            error.to_string().contains(error_pattern),
            "expected {error_pattern:?} in error for query {query:?}, got {error}"
        );
    }
}

#[test]
fn insert_conflict_do_update_accepts_null_rhs() {
    let metadata = &RouterConfigurationMock::new();
    let cases = [
        r#"explain insert into "t" values (1, 1, 1, 1)
           on conflict ("a") do update set "c" = "c" + null"#,
        r#"explain insert into "t" values (1, 1, 1, 1)
           on conflict ("a") do update set "c" = "c" - null"#,
        r#"explain insert into "hash_testing" values (1, 'p', true, 1)
           on conflict ("identification_number", "product_code") do update set
               "product_units" = "product_units" and null"#,
        r#"explain insert into "hash_testing" values (1, 'p', true, 1)
           on conflict ("identification_number", "product_code") do update set
               "product_units" = "product_units" or null"#,
    ];

    for query in cases {
        transform_into_plan(query, &[], metadata).unwrap();
    }
}

/// `c + -value` is `c - value`, for each form of the value.
#[test]
fn insert_conflict_do_update_signs() {
    use crate::ir::operator::ConflictStrategy;

    let metadata = &RouterConfigurationMock::new();
    let update = |rhs: &str| {
        let query = format!(
            r#"explain insert into "t" values (1, 1, 1, 1) on conflict ("a") do update set "c" = {rhs}"#
        );
        let plan = transform_into_plan(&query, &[DerivedType::new(Type::Integer)], metadata)
            .unwrap_or_else(|err| panic!("{rhs}: {err}"));
        let top = plan.get_top().unwrap();
        let Relational::Insert(insert) = plan.get_relation_node(top).unwrap() else {
            panic!("expected INSERT");
        };
        let ConflictStrategy::DoUpdate { payload } = &insert.conflict_strategy else {
            panic!("expected DO UPDATE");
        };
        let [item] = payload.items.as_slice() else {
            panic!("expected one item");
        };
        let value = plan.get_expression_node(item.rhs.expr()).unwrap();
        (item.op.clone(), format!("{value:?}"))
    };
    for (signed, plain) in [
        (r#""c" + - 1"#, r#""c" - 1"#),
        (r#""c" + -(1)"#, r#""c" - 1"#),
        (r#""c" + (- (1))"#, r#""c" - 1"#),
        (r#""c" + -$1"#, r#""c" - $1"#),
        (r#""c" - - 1"#, r#""c" + 1"#),
        (r#""c" - -$1"#, r#""c" + $1"#),
        (r#""c" + - - 1"#, r#""c" + 1"#),
        (r#""c" + + 1"#, r#""c" + 1"#),
        (r#""c" - + 1"#, r#""c" - 1"#),
        (r#"- 1 + "c""#, r#""c" - 1"#),
        (r#"-$1 + "c""#, r#""c" - $1"#),
    ] {
        assert_eq!(update(signed), update(plain), "{signed}");
    }

    for rhs in [
        r#"-"c" + 1"#,
        r#"1 + -"c""#,
        r#"- 1 - "c""#,
        r#""c" + -(1 + 1)"#,
        r#""c" and -true"#,
        r#""c" and + true"#,
    ] {
        let query = format!(
            r#"insert into "t" values (1, 1, 1, 1) on conflict ("a") do update set "c" = {rhs}"#
        );
        let err = expect_sql_to_ir_error(&query, &[]).to_string();
        assert!(
            err.contains(r#"unsupported ON CONFLICT DO UPDATE expression for column "c""#),
            "{rhs}: {err}"
        );
    }
}

#[test]
fn insert_conflict_do_update_accepts_parameter_rhs() {
    let metadata = &RouterConfigurationMock::new();
    transform_into_plan(
        r#"do $$
           begin
               insert into "t" values (1, 1, 1, 1)
                   on conflict ("a") do update set "c" = "c" + $1;
           end
           $$"#,
        &[DerivedType::new(Type::Integer)],
        metadata,
    )
    .unwrap();
}

#[test]
fn insert_conflict_do_update_accepts_typed_let_rhs() {
    let metadata = &RouterConfigurationMock::new();
    transform_into_plan(
        r#"do $$
           begin
               let x = (select cast(pico_instance_health_status('i1')['state'] as int));
               insert into "t" values (1, 1, 1, 1)
                   on conflict ("a") do update set "c" = "c" + x;
           end
           $$"#,
        &[],
        metadata,
    )
    .unwrap();
}

#[test]
fn insert_conflict_do_update_accepts_qualified_self_reference_with_shadowing_let() {
    let metadata = &RouterConfigurationMock::new();
    transform_into_plan(
        r#"do $$
           begin
               let c = (select 1);
               if c > 0 then
                   insert into "t" values (1, 1, 1, 1)
                       on conflict ("a") do update set "c" = t.c + 1;
               end if;
           end
           $$"#,
        &[],
        metadata,
    )
    .unwrap();
}

#[test]
fn front_sql_insert_1() {
    let input = r#"explain (logical) insert into "t" ("b") select "a" from "t"
        where "a" = 1 and "b" = 2 or "a" = 2 and "b" = 3"#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    insert into t on conflict: fail
      motion [policy: segment([value(NULL), ref(a)]), program: ReshardIfNeeded]
        projection (t.a::int -> a)
          selection ((t.a::int = 1::int and t.b::int = 2::int) or (t.a::int = 2::int and t.b::int = 3::int))
            scan t
    ");
}

#[test]
fn front_sql_insert_2() {
    let input = r#"explain (logical) insert into "t" ("a", "b") select "a", "b" from "t"
        where "a" = 1 and "b" = 2"#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    insert into t on conflict: fail
      motion [policy: local segment([ref(a), ref(b)]), program: ReshardIfNeeded]
        projection (t.a::int -> a, t.b::int -> b)
          selection ((t.a::int = 1::int and t.b::int = 2::int))
            scan t
    ");
}

#[test]
fn front_sql_insert_3() {
    // check different column order leads to Segment motion
    let input = r#"explain (logical) insert into "t" ("b", "a") select "a", "b" from "t"
        where "a" = 1 and "b" = 2 or "a" = 3 and "b" = 4"#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    insert into t on conflict: fail
      motion [policy: segment([ref(b), ref(a)]), program: ReshardIfNeeded]
        projection (t.a::int -> a, t.b::int -> b)
          selection ((t.a::int = 1::int and t.b::int = 2::int) or (t.a::int = 3::int and t.b::int = 4::int))
            scan t
    ");
}

#[test]
fn front_sql_insert_4() {
    let input = r#"explain (logical) insert into "t" ("b", "a") select "b", "a" from "t"
        where "a" = 1 and "b" = 2"#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    insert into t on conflict: fail
      motion [policy: local segment([ref(a), ref(b)]), program: ReshardIfNeeded]
        projection (t.b::int -> b, t.a::int -> a)
          selection ((t.a::int = 1::int and t.b::int = 2::int))
            scan t
    ");
}

#[test]
fn front_sql_insert_5() {
    let input = r#"explain (logical) insert into "t" ("b", "a") select 5, 6 from "t"
        where "a" = 1 and "b" = 2"#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    insert into t on conflict: fail
      motion [policy: segment([ref(col_2), ref(col_1)]), program: ReshardIfNeeded]
        projection (5::int -> col_1, 6::int -> col_2)
          selection ((t.a::int = 1::int and t.b::int = 2::int))
            scan t
    ");
}

#[test]
fn front_sql_insert_6() {
    // The values should be materialized on the router, and
    // then dispatched to storages.
    let input = r#"explain (logical) insert into "t" ("a", "b") values (1, 2), (1, 2), (3, 4)"#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    insert into t on conflict: fail
      motion [policy: segment([ref("COLUMN_1"), ref("COLUMN_2")]), program: ReshardIfNeeded]
        values
          value ROW(1::int, 2::int)
          value ROW(1::int, 2::int)
          value ROW(3::int, 4::int)
    "#);
}

#[test]
fn front_sql_insert_7() {
    // Check system column can't be inserted
    let input = r#"explain (logical) insert into "hash_testing" ("identification_number", "product_code", "bucket_id") values (1, '2', 3)"#;

    let metadata = &RouterConfigurationMock::new();
    let plan = transform_into_plan(input, &[], metadata);
    let err = plan.unwrap_err();
    assert_eq!(
        true,
        err.to_string()
            .contains("system column \"bucket_id\" cannot be inserted")
    );
}

#[test]
fn front_sql_insert_8() {
    // Both table have the same columns, but hash_single_testing has different shard key
    let input =
        r#"explain (logical) insert into "hash_testing" select * from "hash_single_testing""#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    insert into hash_testing on conflict: fail
      motion [policy: segment([ref(identification_number), ref(product_code)]), program: [ReshardIfNeeded, TempTableKey(1, 0)]]
        projection (hash_single_testing.identification_number::int -> identification_number, hash_single_testing.product_code::text -> product_code, hash_single_testing.product_units::bool -> product_units, hash_single_testing.sys_op::int -> sys_op)
          scan hash_single_testing
    ");
}

#[test]
fn front_sql_insert_9() {
    let input = r#"explain (logical) insert into "t" ("a", "b") values (?, ?)"#;

    let plan = sql_to_optimized_ir(input, vec![Value::from(1), Value::from(2)]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    insert into t on conflict: fail
      motion [policy: segment([ref("COLUMN_1"), ref("COLUMN_2")]), program: ReshardIfNeeded]
        values
          value ROW(1::int, 2::int)
    "#);
}

#[test]
fn front_sql_insert_duplicate_columns() {
    let input = r#"explain (logical) insert into "t3" ("a", "b", "a") values (1, 2, 3)"#;

    let metadata = &RouterConfigurationMock::new();
    let plan = transform_into_plan(input, &[], metadata);
    let err = plan.unwrap_err();
    assert_eq!(
        true,
        err.to_string()
            .contains("duplicated value: column \"a\" specified more than once")
    );
}

#[test]
fn front_sql_update1() {
    let input = r#"explain (logical) update "t" set "a" = 1"#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    update t (b = col_1, d = col_3, bucket_id = col_4, a = col_0, c = col_2)
      motion [policy: segment([]), program: [PrimaryKey(1), RearrangeForShardedUpdate(0, 1)]]
        projection (1::int -> col_0, t.b::int -> col_1, t.c::int -> col_2, t.d::int -> col_3, t.bucket_id::int -> col_4, t.a::int -> col_5, t.b::int -> col_6)
          scan t
    ");
}

#[test]
fn front_sql_update2() {
    let input = r#"explain (logical) update "t" set "c" = "a" + "b""#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    update t (c = col_0)
      motion [policy: local, program: ReshardIfNeeded]
        projection (t.a::int + t.b::int -> col_0, t.b::int -> col_1)
          scan t
    ");
}

#[test]
fn front_sql_update3() {
    let input = r#"explain (logical) update "t" set "c" = "a" + "b" where "c" = 1"#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    update t (c = col_0)
      motion [policy: local, program: ReshardIfNeeded]
        projection (t.a::int + t.b::int -> col_0, t.b::int -> col_1)
          selection (t.c::int = 1::int)
            scan t
    ");
}

#[test]
fn front_sql_update4() {
    let input = r#"explain (logical) update "t" set
    "d" = "b1"*2,
    "c" = "b1"*2
    from (select "a" as "a1", "b" as "b1" from "t1")
    where "c" = "b1""#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    update t (d = col_0, c = col_0)
      motion [policy: local, program: ReshardIfNeeded]
        projection (unnamed_subquery.b1::int * 2::int -> col_0, t.b::int -> col_1)
          join on (t.c::int = unnamed_subquery.b1::int)
            scan t
            motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0, 1)]]
              scan unnamed_subquery
                projection (t1.a::text -> a1, t1.b::int -> b1)
                  scan t1
    ");
}

#[test]
fn front_sql_update5() {
    let input = r#"explain (logical) update "t3_2" set
    "b" = "id"
    from "test_space"
    where "a" = "id""#;

    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    update t3_2 (b = col_0)
      motion [policy: local, program: ReshardIfNeeded]
        projection (test_space.id::int -> col_0, t3_2.a::int -> col_1)
          join on (t3_2.a::int = test_space.id::int)
            scan t3_2
            scan test_space
    ");
}

#[test]
fn front_sql_update6() {
    let input = r#"explain (logical) update "t3" set
    "b" = 2
    where "b" in (select sum("b") as s from "t3")"#;

    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    update t3 (b = col_0)
      motion [policy: local, program: ReshardIfNeeded]
        projection (2::int -> col_0, t3.a::text -> col_1)
          selection (t3.b::int in ROW($0))
            scan t3
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (sum(sum_1::decimal::decimal)::decimal -> s)
            motion [policy: full, program: ReshardIfNeeded]
              projection (sum(t3.b::int::int)::decimal -> sum_1)
                scan t3
    ");
}

#[test]
fn front_sql_update7() {
    let input = r#"explain (logical) update t3 set b = $1"#;

    let plan = sql_to_optimized_ir(input, vec![Value::from(1)]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    update t3 (b = col_0)
      motion [policy: local, program: ReshardIfNeeded]
        projection (1::int -> col_0, t3.a::text -> col_1)
          scan t3
    ");
}

#[test]
fn front_sql_update8() {
    let input = r#"explain (logical) update t3 set b = $1 + $2"#;

    let plan = sql_to_optimized_ir(input, vec![Value::from(1), Value::from(1)]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    update t3 (b = col_0)
      motion [policy: local, program: ReshardIfNeeded]
        projection (1::int + 1::int -> col_0, t3.a::text -> col_1)
          scan t3
    ");
}

#[test]
fn front_sql_update9() {
    let input = r#"explain (logical) update t3 set b = a"#;

    let metadata = &RouterConfigurationMock::new();
    let err = transform_into_plan(input, &[], metadata).unwrap_err();

    insta::assert_snapshot!(err.to_string(), @r#"column "b" is of type int, but expression is of type text"#);
}

#[test]
fn front_sql_not_true() {
    let input = r#"explain (logical) SELECT "a" FROM "t" WHERE not true"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.a::int -> a)
      selection (false::bool)
        scan t
    ");
}

#[test]
fn front_sql_not_equal() {
    let input = r#"explain (logical) SELECT * FROM (VALUES (1)) where not true = true"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (unnamed_subquery."COLUMN_1"::int -> "COLUMN_1")
      selection (false::bool)
        scan unnamed_subquery
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(1::int)
    "#);
}

#[test]
fn front_sql_not_cast() {
    let input = r#"explain (logical) SELECT * FROM (values (1)) where not cast('true' as bool)"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (unnamed_subquery."COLUMN_1"::int -> "COLUMN_1")
      selection (false::bool)
        scan unnamed_subquery
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(1::int)
    "#);
}

#[test]
fn from_sql_not_column() {
    let input = r#"explain (logical) SELECT * FROM (values (true)) where not "COLUMN_1""#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (unnamed_subquery."COLUMN_1"::bool -> "COLUMN_1")
      selection (not unnamed_subquery."COLUMN_1"::bool)
        scan unnamed_subquery
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(true::bool)
    "#);
}

#[test]
fn front_sql_not_or() {
    let input = r#"explain (logical) SELECT * FROM (values (1)) where not true or true"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (unnamed_subquery."COLUMN_1"::int -> "COLUMN_1")
      selection (true::bool)
        scan unnamed_subquery
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(1::int)
    "#);
}

#[test]
fn front_sql_not_and_with_parentheses() {
    let input = r#"explain (logical) SELECT not (true and false) FROM (values (1))"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (not (true::bool and false::bool) -> col_1)
      scan unnamed_subquery
        motion [policy: full, program: ReshardIfNeeded]
          values
            value ROW(1::int)
    ");
}

#[test]
fn front_sql_not_or_with_parentheses() {
    let input = r#"explain (logical) SELECT * FROM (values (1)) where not (true or true)"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (unnamed_subquery."COLUMN_1"::int -> "COLUMN_1")
      selection (false::bool)
        scan unnamed_subquery
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(1::int)
    "#);
}

#[test]
fn front_sql_not_exists() {
    let input = r#"explain (logical) select * from (values (1)) where not exists (select * from (values (1)))"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (unnamed_subquery."COLUMN_1"::int -> "COLUMN_1")
      selection (not exists ROW($0))
        scan unnamed_subquery
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(1::int)
    subquery $0:
      scan
        projection (unnamed_subquery_1."COLUMN_1"::int -> "COLUMN_1")
          scan unnamed_subquery_1
            motion [policy: full, program: ReshardIfNeeded]
              values
                value ROW(1::int)
    "#);
}

#[test]
fn front_sql_not_in() {
    let input = r#"explain (logical) select * from (values (1)) where 1 not in (select * from (values (1)))"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (unnamed_subquery."COLUMN_1"::int -> "COLUMN_1")
      selection (not 1::int in ROW($0))
        scan unnamed_subquery
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(1::int)
    subquery $0:
      scan
        projection (unnamed_subquery_1."COLUMN_1"::int -> "COLUMN_1")
          scan unnamed_subquery_1
            motion [policy: full, program: ReshardIfNeeded]
              values
                value ROW(1::int)
    "#);
}

#[test]
fn front_sql_not_complex_query() {
    let input = r#"
            explain (logical) select not (not (cast('true' as bool)) and 1 + (?) != 1)
            from
                (select not "id" <> 2 as "nid" from "test_space") as "ts"
                inner join
                (select not not "id" = 1 as "nnid" from "test_space") as "nts"
                on not "nid" or not false = cast((not not true) as bool)
            where not exists (select * from (values (1)) where not true = (?))
        "#;
    let plan = sql_to_optimized_ir(input, vec![Value::from(1), Value::from(true)]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (not (not true::bool and 1::int + 1::int <> 1::int) -> col_1)
      selection (not exists ROW($0))
        join on (true::bool)
          scan ts
            projection (not test_space.id::int <> 2::int -> nid)
              scan test_space
          motion [policy: full, program: ReshardIfNeeded]
            scan nts
              projection (not (not test_space.id::int = 1::int) -> nnid)
                scan test_space
    subquery $0:
      scan
        projection (unnamed_subquery."COLUMN_1"::int -> "COLUMN_1")
          selection (false::bool)
            scan unnamed_subquery
              motion [policy: full, program: ReshardIfNeeded]
                values
                  value ROW(1::int)
    "#);
}

#[test]
fn front_sql_arithmetic_with_parentheses() {
    let input = r#"explain (logical) SELECT (1 + 2) * 3 FROM (values (1))"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection ((1::int + 2::int) * 3::int -> col_1)
      scan unnamed_subquery
        motion [policy: full, program: ReshardIfNeeded]
          values
            value ROW(1::int)
    ");
}

#[test]
fn front_sql_to_date() {
    let input =
        r#"explain (logical) SELECT to_date("COLUMN_1", '%Y/%d/%m') FROM (values ('2010/10/10'))"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (to_date(unnamed_subquery."COLUMN_1"::text::text, '%Y/%d/%m'::text)::datetime -> col_1)
      scan unnamed_subquery
        motion [policy: full, program: ReshardIfNeeded]
          values
            value ROW('2010/10/10'::text)
    "#);
}

#[test]
fn front_sql_current_date() {
    let input = r#"
    explain (logical) SELECT current_date FROM (values ('2010/10/10'))
    where to_date('2010/10/10', '%Y/%d/%m') < current_Date"#;

    let today = chrono::offset::Local::now();
    let today = today.format("%Y-%m-%d 0:00:00.0 %::z");

    // functions getting current date/time all get transformed to concrete values during the optimization
    let plan = sql_to_optimized_ir(input, vec![]);
    let expected_explain = format!(
        r#"projection ('{today}'::datetime -> col_1)
  selection (to_date('2010/10/10'::text, '%Y/%d/%m'::text)::datetime < '{today}'::datetime)
    scan unnamed_subquery
      motion [policy: full, program: ReshardIfNeeded]
        values
          value ROW('2010/10/10'::text)"#
    );

    assert_eq!(expected_explain, explain_logical(&plan).unwrap());
}

#[test]
fn front_sql_datetime_cast_constants() {
    let input =
        r#"explain (logical) SELECT '2026-04-29 00:00:00+03'::datetime, $1::text::datetime"#;
    let plan = sql_to_optimized_ir(input, vec![Value::from("April 29, 2026")]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"projection ('2026-04-29 0:00:00.0 +03:00:00'::datetime -> col_1, '2026-04-29 0:00:00.0 +00:00:00'::datetime -> col_2)");
}

#[test]
fn front_sql_current_user() {
    // `CURRENT_USER` gets transformed to the user name constant on bind
    let input = r#"explain (logical) SELECT current_user FROM (values (1))
    WHERE CURRENT_USER = 'admin'"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection ('admin'::text -> col_1)
      selection ('admin'::text = 'admin'::text)
        scan unnamed_subquery
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(1::int)
    ");
}

#[test]
fn front_sql_current_user_in_group_by() {
    let input = r#"explain (logical) SELECT current_user, count(*) FROM (values (1), (2))
    GROUP BY current_user"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection ('admin'::text -> col_1, count(*)::int -> col_2)
      group by ('admin'::text)
        scan unnamed_subquery
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(1::int)
              value ROW(2::int)
    ");
}

#[test]
fn front_sql_current_user_prefix_is_identifier() {
    // `current_user` must not steal the prefix of a longer identifier
    let input = r#"explain (logical) SELECT current_user_id FROM (SELECT 1 AS current_user_id)"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (unnamed_subquery.current_user_id::int -> current_user_id)
      scan unnamed_subquery
        projection (1::int -> current_user_id)
    ");
}

#[test]
fn front_sql_current_user_quoted_is_identifier() {
    let input = r#"explain (logical) SELECT "current_user" FROM (SELECT 1 AS "current_user")"#;
    let plan = sql_to_optimized_ir(input, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (unnamed_subquery.current_user::int -> current_user)
      scan unnamed_subquery
        projection (1::int -> current_user)
    ");
}

#[test]
fn front_sql_current_user_with_parentheses() {
    // Like in PostgreSQL, `CURRENT_USER` is written without parentheses
    let error = expect_sql_to_ir_error(r#"SELECT current_user()"#, &[]);
    insta::assert_snapshot!(error.to_string(), @r"
    rule parsing error:  --> 1:20
      |
    1 | SELECT current_user()
      |                    ^---
      |
      = expected EOI, DqlOption, ConcatInfixOp, Add, Subtract, Modulo, Multiply, Divide, Eq, Gt, GtEq, Lt, LtEq, NotEq, IndexPostfix, or CastPostfix
    ");
}

#[test]
fn front_sql_check_non_null_columns_specified() {
    let input = r#"insert into "test_space" ("sys_op") values (1)"#;

    let metadata = &RouterConfigurationMock::new();
    let plan = transform_into_plan(input, &[], metadata);
    let err = plan.unwrap_err();
    assert_eq!(
        true,
        err.to_string()
            .contains("NonNull column \"id\" must be specified")
    );
}

#[test]
fn non_existent_references_in_values_do_not_panic() {
    // scenario: somebody mixed up " with '
    let input = r#"insert into "test_space" values(1, "nonexistent_reference")"#;

    let metadata = &RouterConfigurationMock::new();
    let plan = transform_into_plan(input, &[], metadata);
    let err = plan.unwrap_err();

    assert_eq!(
        err.to_string(),
        "could not resolve reference \"nonexistent_reference\""
    );
}

#[test]
fn front_count_no_params() {
    let input = r#"select count() from "test_space""#;

    let metadata = &RouterConfigurationMock::new();
    let plan = transform_into_plan(input, &[], metadata);
    let err = plan.unwrap_err();

    assert_eq!(
        "could not resolve function overload for count()",
        err.to_string()
    );
}

#[test]
fn front_mock_set_param_transaction() {
    let queries_to_check = vec![
        r#"set session default_param = default"#,
        r#"set session stringparam = 'value'"#,
        r#"set session identparam to ident"#,
        r#"set local intparam to -3"#,
        r#"set local doubleparam = -42.5"#,
        r#"set doubleparam = -42.5"#,
        r#"set local time zone local"#,
        r#"set time zone -3"#,
        r#"set time zone 'value'"#,
        r#"SET search_path TO my_schema, public;"#,
        r#"SET datestyle TO postgres, dmy;"#,
        r#"SET TIME ZONE 'PST8PDT';"#,
        r#"SET TIME ZONE 'Europe/Rome';"#,
        r#"SET param To list, 'of', 4, valuez;"#,
        r#"set transaction snapshot 'snapshot-string'"#,
        r#"set transaction read write"#,
        r#"set transaction read only"#,
        r#"set transaction deferrable"#,
        r#"set transaction not deferrable"#,
        r#"set transaction isolation level serializable"#,
        r#"set transaction isolation level repeatable read"#,
        r#"set transaction isolation level read commited"#,
        r#"set transaction isolation level read uncommited"#,
        r#"set session characteristics as transaction read only"#,
        r#"set session characteristics as transaction isolation level read commited"#,
    ];

    let metadata = &RouterConfigurationMock::new();
    for query in queries_to_check {
        let plan = transform_into_plan(query, &[], metadata);
        assert!(plan.is_ok())
    }
}

#[test]
fn front_mock_partition_by() {
    let metadata = &RouterConfigurationMock::new();

    let queries_to_check = vec![
        r#"create table t(a int primary key) partition by list (a)"#,
        r#"create table t(a int primary key) partition by hash (a, b)"#,
        r#"create table t(a int primary key) partition by range (a, b, c)"#,
    ];
    for query in queries_to_check {
        let plan = transform_into_plan(query, &[], metadata);
        assert!(plan.is_ok())
    }

    let queries_to_check = vec![
        r#"create table tp partition of t default"#,
        r#"create table tp partition of t default partition by range (a)"#,
        r#"create table tp partition of t for values in (1)"#,
        r#"create table tp partition of t for values in (1, 2)"#,
        r#"create table tp partition of t for values from (1) to (2)"#,
        r#"create table tp partition of t for values from (1, 3) to (2, 4)"#,
        r#"create table tp partition of t for values from (1, MINVALUE) to (2, MAXVALUE)"#,
        r#"create table tp partition of t for values with (modulus 1, remainder 2)"#,
        r#"create table tp partition of t for values with (modulus 1, remainder 2) partition by range (a, b, c)"#,
    ];
    for query in queries_to_check {
        let err = transform_into_plan(query, &[], metadata).unwrap_err();
        assert!(err
            .to_string()
            .contains("PARTITION OF logic is not supported yet"))
    }
}

#[test]
fn front_create_table_with_tier_syntax() {
    let query = r#"CREATE TABLE warehouse (
        id int PRIMARY KEY,
        type TEXT NOT NULL)
        USING memtx
        DISTRIBUTED BY (id)
        IN TIER "default";"#;

    let metadata = &RouterConfigurationMock::new();
    let plan = transform_into_plan(query, &[], metadata);
    assert!(plan.is_ok());

    let query = r#"CREATE TABLE warehouse (
        id int PRIMARY KEY,
        type TEXT NOT NULL)
        USING memtx
        DISTRIBUTED BY (id)
        IN TIER;"#;

    let metadata = &RouterConfigurationMock::new();
    let plan = transform_into_plan(query, &[], metadata);
    assert!(plan.is_err());
}

#[test]
fn front_create_table_rejects_array_primary_key() {
    // Without this gate the statement reaches DDL and fails there with a raw
    // tarantool message: "field type 'array' is not supported".
    let metadata = &RouterConfigurationMock::new();
    for query in [
        r#"CREATE TABLE bad (a INT[] PRIMARY KEY, b INT) DISTRIBUTED BY (b)"#,
        r#"CREATE TABLE bad (a INT[], b INT, PRIMARY KEY (a)) DISTRIBUTED BY (b)"#,
    ] {
        let err = transform_into_plan(query, &[], metadata)
            .expect_err("array primary key must be rejected at planning");
        let msg = format!("{err}");
        assert!(
            msg.contains("ARRAY columns are not indexable"),
            "unexpected error: {msg}"
        );
    }
}

#[test]
fn front_alter_system_cluster_check_parses_ok() {
    let queries_to_check_ok = vec![
        r#"alter system set param_name = 1"#,
        r#"alter system set "param_name" = 1"#,
        r#"alter system set param_name = 'value'"#,
        r#"alter system set param_name = true"#,
        r#"alter system set param_name to 1"#,
        r#"alter system set param_name to 2.3"#,
        r#"alter system set param_name to default"#,
        r#"alter system set param_name to 'value'"#,
        r#"alter system set param_name to null"#,
        r#"alter system set param_name = 1 for all tiers"#,
        r#"alter system set param_name = 1 for tier tier_name"#,
        r#"alter system set param_name = 1 for tier "tier_name""#,
        r#"alter system reset all"#,
        r#"alter system reset param_name"#,
        r#"alter system reset "param_name""#,
        r#"alter system reset "param_name" for all tiers"#,
        r#"alter system reset "param_name" for tier tier_name"#,
        r#"alter system reset "param_name" for tier "tier_name""#,
    ];
    let metadata = &RouterConfigurationMock::new();
    for query in queries_to_check_ok {
        let plan = transform_into_plan(query, &[], metadata);
        plan.unwrap();
    }

    let queries_to_check_all_expressions_not_supported = vec![
        r#"alter system set param_name = ?"#,
        r#"alter system set param_name = 1 + 1"#,
    ];
    let metadata = &RouterConfigurationMock::new();
    for query in queries_to_check_all_expressions_not_supported {
        let params_types = [DerivedType::new(Type::Integer)];
        let err = transform_into_plan(query, &params_types, metadata).unwrap_err();
        assert!(err
            .to_string()
            .contains("ALTER SYSTEM currently supports only literals as values."))
    }
}

/// A sign before a number is a part of the value, with a space or without it.
#[test]
fn front_alter_system_signed_value() {
    use crate::ir::ddl::AlterSystemType;
    use crate::ir::node::ddl::Ddl;
    use crate::ir::node::Node;

    let metadata = &RouterConfigurationMock::new();
    let value = |text: &str| {
        let query = format!("alter system set param_name = {text}");
        let plan = transform_into_plan(&query, &[], metadata).unwrap();
        let top = plan.get_top().unwrap();
        let Node::Ddl(Ddl::AlterSystemCluster(alter_system)) = plan.get_node(top).unwrap() else {
            panic!("expected ALTER SYSTEM");
        };
        let AlterSystemType::AlterSystemSet { param_value, .. } = &alter_system.ty else {
            panic!("expected SET");
        };
        param_value.clone()
    };
    for text in ["+45000", "+ 45000", "+(45000)", "- -45000"] {
        assert_eq!(value(text), Value::Integer(45000), "{text}");
    }
    for text in ["-45000", "- 45000", "-(45000)", "+ -45000"] {
        assert_eq!(value(text), Value::Integer(-45000), "{text}");
    }
}

#[test]
fn front_alter_system_local_check_parses_ok() {
    let queries_to_check_ok = vec![
        r#"alter system set local param_name = 1"#,
        r#"alter system set local "param_name" = 1"#,
        r#"alter system set local param_name = 'value'"#,
        r#"alter system set local param_name = true"#,
        r#"alter system set local param_name to 1"#,
        r#"alter system set local param_name to 2.3"#,
        r#"alter system set local param_name to default"#,
        r#"alter system set local param_name to 'value'"#,
        r#"alter system set local param_name to null"#,
        r#"alter system reset local all"#,
        r#"alter system reset local param_name"#,
        r#"alter system reset local "param_name""#,
        r#"alter system reset local "param_name""#,
        r#"alter system reset local "param_name""#,
        r#"alter system reset local "param_name""#,
    ];
    let metadata = &RouterConfigurationMock::new();
    for query in queries_to_check_ok {
        let plan = transform_into_plan(query, &[], metadata);
        plan.unwrap();
    }

    let queries_to_check_all_expressions_not_supported = vec![
        r#"alter system set local param_name = ?"#,
        r#"alter system set local param_name = 1 + 1"#,
    ];
    let metadata = &RouterConfigurationMock::new();
    for query in queries_to_check_all_expressions_not_supported {
        let params_types = [DerivedType::new(Type::Integer)];
        let err = transform_into_plan(query, &params_types, metadata).unwrap_err();
        assert!(err
            .to_string()
            .contains("ALTER SYSTEM currently supports only literals as values."))
    }
}

#[test]
fn front_discard_parses_ok() {
    use crate::ir::node::discard::{Discard, DiscardCache, DiscardDomain};
    use crate::ir::node::Node;

    let queries_to_check_ok = [
        (
            "discard cache sql_stmt",
            Discard::Cache(DiscardCache::SqlStmt),
        ),
        (
            "DISCARD CACHE SQL_STMT",
            Discard::Cache(DiscardCache::SqlStmt),
        ),
        (
            "Discard Cache Sql_Router",
            Discard::Cache(DiscardCache::SqlRouter),
        ),
        (
            "discard  cache\tsql_block",
            Discard::Cache(DiscardCache::SqlBlock),
        ),
        (
            "DISCARD CACHE SQL_BLOCK;",
            Discard::Cache(DiscardCache::SqlBlock),
        ),
        (
            r#"discard cache "sql_router""#,
            Discard::Cache(DiscardCache::SqlRouter),
        ),
        ("discard cache", Discard::All(DiscardDomain::Cache)),
        ("DISCARD CACHE;", Discard::All(DiscardDomain::Cache)),
        ("discard cache ", Discard::All(DiscardDomain::Cache)),
    ];
    let metadata = &RouterConfigurationMock::new();
    for (query, expected) in queries_to_check_ok {
        let plan = transform_into_plan(query, &[], metadata).unwrap();
        let top_id = plan.get_top().unwrap();
        assert_eq!(
            plan.get_node(top_id).unwrap(),
            Node::Discard(expected),
            "{query}"
        );
        assert!(plan.top_is(PlanKind::DISCARD).unwrap(), "{query}");
        assert!(
            !plan.top_is(PlanKind::DQL | PlanKind::DML).unwrap(),
            "{query}"
        );
    }

    let queries_to_check_err = [
        "discard",
        "discard foo",
        "discard all",
        "discard sql_stmt",
        "discard cache all",
        "discard cache sql_stmt sql_block",
        "discard cache 'sql_stmt'",
        "discard cachesql_stmt",
        "discardcache",
        "explain discard cache",
    ];
    for query in queries_to_check_err {
        assert!(
            transform_into_plan(query, &[], metadata).is_err(),
            "{query}"
        );
    }

    let queries_with_unknown_cache = [
        ("discard cache foo", r#""foo""#),
        ("discard cache cache", r#""cache""#),
        ("discard cache sql_stmtx", r#""sql_stmtx""#),
        ("DISCARD CACHE SQLSTMT", r#""sqlstmt""#),
        (r#"discard cache "SQL_STMT""#, r#""SQL_STMT""#),
    ];
    for (query, name) in queries_with_unknown_cache {
        let err = transform_into_plan(query, &[], metadata).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("unsupported cache: {name} (supported: sql_stmt, sql_router, sql_block)"),
            "{query}"
        );
    }
}

#[test]
fn front_subqueries_interpreted_as_expression() {
    let input = r#"explain (logical) select (values (2)) from "test_space""#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (ROW($0) -> col_1)
      scan test_space
    subquery $0:
      scan
        motion [policy: full, program: ReshardIfNeeded]
          values
            value ROW(2::int)
    ");
}

#[test]
fn front_subqueries_interpreted_as_expression_as_required_child() {
    let input = r#"explain (logical) select * from (select (values (1)) from "test_space")"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (unnamed_subquery.col_1::int -> col_1)
      scan unnamed_subquery
        projection (ROW($0) -> col_1)
          scan test_space
    subquery $0:
      scan
        motion [policy: full, program: ReshardIfNeeded]
          values
            value ROW(1::int)
    ");
}

#[test]
fn front_subqueries_interpreted_as_expression_nested() {
    let input = r#"explain (logical) select (values ((values (2)))) from "test_space""#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (ROW($1) -> col_1)
      scan test_space
    subquery $0:
      scan
        motion [policy: full, program: ReshardIfNeeded]
          values
            value ROW(2::int)
    subquery $1:
      scan
        motion [policy: full, program: ReshardIfNeeded]
          values
            value ROW(ROW($0))
    ");
}

#[test]
fn front_subqueries_interpreted_as_expression_in_every_values_row() {
    let input = r#"explain (logical) values ((values (1))), ((values (2)))"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    values
      value ROW(ROW($1))
      value ROW(ROW($0))
    subquery $0:
      scan
        motion [policy: full, program: ReshardIfNeeded]
          values
            value ROW(2::int)
    subquery $1:
      scan
        motion [policy: full, program: ReshardIfNeeded]
          values
            value ROW(1::int)
    ");
}

#[test]
fn front_subqueries_interpreted_as_expression_under_group_by() {
    let input =
        r#"explain (logical) SELECT COUNT(*) FROM "test_space" GROUP BY "id" + (VALUES (1))"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (sum(count_1::int::int)::int::int -> col_1)
      group by (gr_expr_1::int)
        motion [policy: full, program: ReshardIfNeeded]
          projection (test_space.id::int + ROW($0) -> gr_expr_1, count(*)::int -> count_1)
            group by (test_space.id::int + ROW($0))
              scan test_space
    subquery $0:
      scan
        motion [policy: full, program: ReshardIfNeeded]
          values
            value ROW(1::int)
    ");
}

#[test]
fn front_select_without_scan() {
    let input = r#"explain (logical) select 1"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"projection (1::int -> col_1)");
}

#[test]
fn front_select_without_scan_2() {
    let input = r#"explain (logical) select (values (1)), (select count(*) from t2)"#;
    let plan = sql_to_optimized_ir(input, vec![]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (ROW($1) -> col_1, ROW($0) -> col_2)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (sum(count_1::int::int)::int::int -> col_1)
            motion [policy: full, program: ReshardIfNeeded]
              projection (count(*)::int -> count_1)
                scan t2
    subquery $1:
      scan
        motion [policy: full, program: ReshardIfNeeded]
          values
            value ROW(1::int)
    ");
}

#[test]
fn front_select_without_scan_3() {
    let input = r#"select *"#;

    let metadata = &RouterConfigurationMock::new();
    let err = transform_into_plan(input, &[], metadata).unwrap_err();

    assert_eq!(
        "invalid type: expected a Column in SelectWithoutScan, got Asterisk.",
        err.to_string()
    );
}

#[test]
fn front_select_without_scan_4() {
    let input = r#"select distinct 1"#;

    let metadata = &RouterConfigurationMock::new();
    let err = transform_into_plan(input, &[], metadata).unwrap_err();

    assert_eq!(
        "invalid type: expected a Column in SelectWithoutScan, got Distinct.",
        err.to_string()
    );
}

#[test]
fn front_select_without_scan_5() {
    let input = r#"explain (logical) select (?, ?) in (select e, f from t2) as foo"#;
    let plan = sql_to_optimized_ir(input, vec![Value::Integer(1), Value::Integer(1)]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (ROW(1::int, 1::int) in ROW($0, $0) -> foo)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t2.e::int -> e, t2.f::int -> f)
            scan t2
    ");
}

#[test]
fn front_select_without_scan_6() {
    let input = r#"explain (logical) select (select 1) from t2 where f in (select 3 as foo)"#;
    let plan = sql_to_optimized_ir(input, vec![Value::Integer(1), Value::Integer(1)]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (ROW($1) -> col_1)
      selection (t2.f::int in ROW($0))
        scan t2
    subquery $0:
      scan
        projection (3::int -> foo)
    subquery $1:
      scan
        projection (1::int -> col_1)
    ");
}

#[test]
fn front_sql_check_concat_with_parameters() {
    let input = r#"explain (logical) values (? || ?)"#;

    let plan = sql_to_optimized_ir(input, vec![Value::from("a"), Value::from("b")]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    values
      value ROW('a'::text || 'b'::text)
    ");
}

#[test]
fn front_different_values_row_len() {
    let input = r#"explain (logical) values (1), (1,2)"#;

    let metadata = &RouterConfigurationMock::new();
    let err = transform_into_plan(input, &[], metadata).unwrap_err();

    assert_eq!("VALUES lists must all be the same length", err.to_string());
}

#[test]
fn front_sql_whitespaces_are_not_ignored() {
    // Deletion of any WHITESPACE in those query will transform
    // them into invalid.
    let correct_queries = [
        r#"create user "emir" with password 'vildanov' using md5"#,
        r#"set value to key"#,
        r#"set transaction isolation level read commited"#,
        r#"grant create on user vasya to emir option(timeout=1)"#,
        r#"alter plugin "abc" 0.1.0 remove service "svc1" from tier "tier1" option(timeout=11)"#,
        r#"create table if not exists t(a int primary key,b int) using memtx distributed by(a,b) wait applied locally option(timeout=1)"#,
        r#"create procedure if not exists name(int,int,varchar(1)) language sql as $$insert into t values(1,2)$$ wait applied globally"#,
        r#"with cte1(a,b) as(select * from t),cte2 as(select * from t) select * from t join t on true group by a having b union all select * from t order by a"#,
        r#"select cast(1 as int) or not exists (values(true)) and 1+1 and true or (a in (select * from t)) and i is not null"#,
    ];

    fn whitespace_positions(s: &str) -> Vec<usize> {
        s.char_indices()
            .filter_map(|(pos, c)| if c.is_whitespace() { Some(pos) } else { None })
            .collect()
    }

    for query in correct_queries {
        let res = ParseTree::parse(crate::frontend::sql::ast::Rule::Command, query);
        assert!(res.is_ok());
    }

    for query in correct_queries {
        let whitespaces = whitespace_positions(query);
        for wp_idx in whitespaces {
            let mut fixed = String::new();
            fixed.push_str(&query[..wp_idx]);
            fixed.push_str(&query[wp_idx + 1..]);
            let res = ParseTree::parse(crate::frontend::sql::ast::Rule::Command, &fixed);
            assert!(res.is_err())
        }
    }
}

#[test]
fn front_sql_check_in_statement() {
    let correct_statements = [
        r#"select 1 in (1)"#,
        r#"select * from t where a in (1)"#,
        r#"select * from t where a in (select a from t)"#,
    ];

    let metadata = &RouterConfigurationMock::new();
    for input in correct_statements {
        let _ = transform_into_plan(input, &[], metadata).unwrap();
    }

    let invalid_statements = [r#"select 1 in 1"#, r#"select * from t where a in 1"#];

    for input in invalid_statements {
        let err = transform_into_plan(input, &[], metadata).unwrap_err();
        assert_eq!(
            "invalid expression: In expression must have query or a list of values as right child",
            err.to_string()
        );
    }
}

/// The comparison of grouping expressions reaches the source of a projection
/// through its child, its GROUP BY and its HAVING, so nested grouped derived
/// tables in a grouping subquery took time exponential in their depth.
#[test]
fn nested_grouped_subqueries_are_compared_once() {
    let mut query = String::from("SELECT a FROM t");
    for level in 1..=30 {
        query = format!("SELECT a FROM ({query}) AS s{level} GROUP BY a HAVING count(*) > 0");
    }
    let sql = format!(
        "SELECT a + (SELECT max(a) FROM ({query}) AS q) FROM t \
         GROUP BY a + (SELECT max(a) FROM ({query}) AS q)"
    );
    let _ = sql_to_optimized_ir(&sql, vec![]);
}

mod multi_queries {
    use super::*;
    use std::iter;

    const GOOD_QUERIES: &[&str] = &[
        r#"select * from foobar"#,
        r#"create user "emir" with password 'vildanov' using md5"#,
        r#"set value to key"#,
        r#"set transaction isolation level read commited"#,
        r#"grant create on user vasya to emir option(timeout=1)"#,
        r#"alter plugin "abc" 0.1.0 remove service "svc1" from tier "tier1" option(timeout=11)"#,
        r#"create table if not exists t(a int primary key,b int) using memtx distributed by(a,b) wait applied locally option(timeout=1)"#,
        r#"create procedure if not exists name(int,int,varchar(1)) language sql as $$insert into t values(1,2)$$ wait applied globally"#,
        r#"with cte1(a,b) as(select * from t),cte2 as(select * from t) select * from t join t as t2 on true group by a having b union all select * from t order by a"#,
        r#"select cast(1 as int) or not exists (values(true)) and 1+1 and true or (a in (select * from t)) and i is not null"#,
    ];

    // Rustfmt would put everything on one line,
    // giving a confusing mess of whitespace and punctuation.
    #[rustfmt::skip]
    const TRAILERS: &[&str] = &[
        ";",
        "     ;",
        ";    ",
        "  ;   ",
    ];

    fn parse(query: &str) -> Result<(), crate::errors::SbroadError> {
        let mut map1 = ParsingPairsMap::new();
        let mut map2 = HashMap::new();
        let mut map3 = HashMap::new();
        let mut standard_parse = crate::frontend::sql::ast::AbstractSyntaxTree::empty();
        standard_parse.fill(query, &mut map1, &mut map2, &mut map3, &mut Vec::new())
    }

    #[test]
    fn trailing_semicolon_parses() {
        for query in GOOD_QUERIES {
            for trailer in TRAILERS {
                let modified_query = format!("{query}{trailer}");
                parse(&modified_query).unwrap_or_else(syntax_error(&modified_query));
            }
        }
    }

    #[test]
    fn multiple_empty_statements_allowed() {
        for query in GOOD_QUERIES {
            for (t1, t2) in iter::zip(TRAILERS, TRAILERS) {
                let modified_query = format!("{query}{t1}{t2}");
                parse(&modified_query).unwrap_or_else(syntax_error(&modified_query));
            }
        }
    }

    #[test]
    fn multistatement_queries_not_allowed() {
        for (start, end) in GOOD_QUERIES.iter().tuples() {
            for trailer in TRAILERS {
                let bad_query = format!("{start}{trailer}{end}");
                assert!(parse(&bad_query).is_err());
            }
        }
    }
}

#[track_caller]
fn syntax_error(query: &str) -> impl '_ + FnOnce(SbroadError) {
    move |err| {
        eprintln!("{err}");
        eprintln!("QUERY[[{query}]]END QUERY");
        panic!("syntax error");
    }
}

mod anonymous_block;
mod array_literal;
mod coalesce;
mod cte;
mod ddl;
mod funcs;
mod global;
mod index;
mod insert;
mod join;
mod json_extract_path;
mod like;
mod limit;
mod params;
mod parse_cost;
mod single;
mod table_function;
mod text_literal_parsing;
mod trim;
mod unary_sign;
mod union;
mod update;
mod view;
mod window_frame;

/// Two stage aggregation replaces the parts of `BETWEEN` like those of any other
/// expression.
#[test]
fn front_sql_between_expression_in_two_stage_aggregation() {
    for query in [
        r#"SELECT "a" FROM "t" GROUP BY "a" HAVING "a" + 1 BETWEEN 0 AND 5"#,
        r#"SELECT "a" + 1 BETWEEN 0 AND 5 AS "b" FROM "t" GROUP BY "a""#,
        r#"SELECT count(*) + 1 BETWEEN 0 AND 5 AS "b" FROM "t""#,
        r#"SELECT "a" + 1 BETWEEN 0 AND 5 AS "z" FROM "t" GROUP BY "z""#,
        r#"SELECT DISTINCT "a" + 1 BETWEEN 0 AND 5 AS "b" FROM "t""#,
    ] {
        let _ = sql_to_optimized_ir(query, vec![]);
    }
}

/// The plan of a nested `BETWEEN` grows linearly with the depth.
#[test]
fn front_sql_nested_between_in_two_stage_aggregation() {
    let mut x = r#""a" = 1"#.to_string();
    for _ in 0..40 {
        x = format!("CASE WHEN {x} THEN 1 ELSE 0 END BETWEEN 0 AND 1");
    }
    for query in [
        format!(r#"explain (logical) SELECT {x} AS "z" FROM "t" GROUP BY {x}"#),
        format!(r#"explain (logical) SELECT {x} AS "z" FROM "t""#),
        format!(r#"explain (logical) SELECT "a" FROM "t" GROUP BY "a" HAVING {x}"#),
        format!(r#"explain (logical) SELECT DISTINCT {x} AS "z" FROM "t""#),
        format!(r#"explain (logical) SELECT count(CASE WHEN {x} THEN 1 END) AS "z" FROM "t""#),
    ] {
        let plan = sql_to_optimized_ir(&query, vec![]);
        explain_logical(&plan).unwrap();
    }
}
