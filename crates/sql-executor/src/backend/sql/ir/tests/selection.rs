use super::*;
use crate::ir::tree::Snapshot;
use insta::assert_yaml_snapshot;

#[test]
fn selection_column_from_values() {
    let query = r#"
        SELECT "COLUMN_1" FROM (VALUES (1))
    "#;

    let output = check_sql_with_snapshot(query, vec![], Snapshot::Latest);
    assert_yaml_snapshot!(output, @r#"
    pattern: "SELECT \"unnamed_subquery\".\"COLUMN_1\" FROM (VALUES ($1::int)) as \"unnamed_subquery\""
    params:
      - Integer: 1
    "#);

    let output = check_sql_with_snapshot(query, vec![], Snapshot::Oldest);
    assert_yaml_snapshot!(output, @r#"
    pattern: "SELECT \"unnamed_subquery\".\"COLUMN_1\" FROM (VALUES ($1::int)) as \"unnamed_subquery\""
    params:
      - Integer: 1
    "#);
}

#[test]
fn selection1() {
    let query = r#"SELECT "product_code" FROM "hash_testing"
        WHERE "identification_number" in
        (SELECT "identification_number" FROM "hash_testing_hist" WHERE "product_code" = 'b') and "product_code" < 'a'"#;

    let output = check_sql_with_snapshot(query, vec![], Snapshot::Latest);
    assert_yaml_snapshot!(output, @r#"
    pattern: "SELECT \"hash_testing\".\"product_code\" FROM \"hash_testing\" WHERE \"hash_testing\".\"product_code\" < $1::text and \"hash_testing\".\"identification_number\" in (SELECT \"hash_testing_hist\".\"identification_number\" FROM \"hash_testing_hist\" WHERE \"hash_testing_hist\".\"product_code\" = $2::text)"
    params:
      - String: a
      - String: b
    "#);

    let output = check_sql_with_snapshot(query, vec![], Snapshot::Oldest);
    assert_yaml_snapshot!(output, @r#"
    pattern: "SELECT \"hash_testing\".\"product_code\" FROM \"hash_testing\" WHERE \"hash_testing\".\"identification_number\" in (SELECT \"hash_testing_hist\".\"identification_number\" FROM \"hash_testing_hist\" WHERE \"hash_testing_hist\".\"product_code\" = $1::text) and \"hash_testing\".\"product_code\" < $2::text"
    params:
      - String: b
      - String: a
    "#);
}

#[test]
fn selection2() {
    let query = r#"SELECT "product_code" FROM "hash_testing"
        WHERE "identification_number" IN (1)
        AND "product_units" = true
        AND ("product_units" OR "product_units" IS NULL)"#;

    let output = check_sql_with_snapshot(query, vec![], Snapshot::Latest);
    assert_yaml_snapshot!(output, @r#"
    pattern: "SELECT \"hash_testing\".\"product_code\" FROM \"hash_testing\" WHERE (\"hash_testing\".\"product_units\", \"hash_testing\".\"identification_number\") = ($1::bool, $2::int) and \"hash_testing\".\"product_units\" or (\"hash_testing\".\"product_units\", \"hash_testing\".\"identification_number\") = ($1::bool, $2::int) and \"hash_testing\".\"product_units\" is null"
    params:
      - Boolean: true
      - Integer: 1
    "#);

    let output = check_sql_with_snapshot(query, vec![], Snapshot::Oldest);
    assert_yaml_snapshot!(output, @r#"
    pattern: "SELECT \"hash_testing\".\"product_code\" FROM \"hash_testing\" WHERE \"hash_testing\".\"identification_number\" in ($1::int) and \"hash_testing\".\"product_units\" = $2::bool and (\"hash_testing\".\"product_units\" or \"hash_testing\".\"product_units\" is null)"
    params:
      - Integer: 1
      - Boolean: true
    "#);
}

/// The local SQL of `query`, with the values of its parameters in place.
fn local_sql(query: &str) -> String {
    let output = check_sql_with_snapshot(query, vec![], Snapshot::Oldest);
    sql_explain::explain::utils::format_query(&output.pattern, &output.params, true)
}

#[test]
fn selection_not_inside_top_in() {
    // The expansion of a top `IN` shares its operands with the `IN` the local
    // SQL renders: pushing the `NOT` down must not rewrite them there.
    insta::assert_snapshot!(
        local_sql("SELECT a FROM t5 WHERE (NOT (b >= 1 AND b <= 1)) IN (false, false)"),
        @r#"
    SELECT
      "t5"."a"
    FROM
      "t5"
    WHERE
      (
        not (
          "t5"."b" >= 1::int
          and "t5"."b" <= 1::int
        )
      ) in (false::bool, false::bool)
    "#
    );
    insta::assert_snapshot!(
        local_sql("SELECT a FROM t5 WHERE (NOT (b = 1 OR b = 3)) IN (true, true)"),
        @r#"
    SELECT
      "t5"."a"
    FROM
      "t5"
    WHERE
      (
        not (
          "t5"."b" = 1::int
          or "t5"."b" = 3::int
        )
      ) in (true::bool, true::bool)
    "#
    );
    // Only `=` under each `NOT`: a `<>` is a negation that reached the `IN`.
    for query in [
        "SELECT a FROM t5 WHERE (NOT (b = 1 OR b = 3)) IN (false)",
        "SELECT a FROM t5 WHERE true IN (NOT (b = 1 OR b = 3), NOT (a = 2 AND b = 2))",
        "SELECT t5.a FROM t5 JOIN t5 AS r ON (NOT (t5.b = 1 OR r.b = 3)) IN (true, true)",
    ] {
        let sql = local_sql(query);
        assert!(!sql.contains("<>"), "{sql}");
    }
}

#[test]
fn selection_not_at_top_keeps_old_condition() {
    // The new top of a pushed `NOT` shares the comparison with the old
    // condition, and tuple merging later rewrites that comparison in place.
    insta::assert_snapshot!(
        local_sql(
            "SELECT a FROM t5 \
             WHERE NOT ((((b >= 0 AND b <= 10) AND (b = 1 OR b = 2)) = false) = true OR b < 0)"
        ),
        @r#"
    SELECT
      "t5"."a"
    FROM
      "t5"
    WHERE
      not (
        (
          (
            "t5"."b" >= 0::int
            and "t5"."b" <= 10::int
            and (
              "t5"."b" = 1::int
              or "t5"."b" = 2::int
            )
          ) = false::bool
        ) = true::bool
        or "t5"."b" < 0::int
      )
    "#
    );
}

#[test]
fn selection_long_not_in_list_at_top() {
    // The 256 comparisons the `NOT` push-down makes of a top `NOT IN` exceed
    // the expression tree limit of the local engine: the `IN` must survive.
    let list = (0..256)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let query = format!("SELECT a FROM t5 WHERE b NOT IN ({list})");
    let output = check_sql_with_snapshot(&query, vec![], Snapshot::Oldest);
    assert!(output.pattern.contains("not "), "{}", output.pattern);
    assert!(output.pattern.contains(" in ("), "{}", output.pattern);
    assert!(!output.pattern.contains(" or "), "{}", output.pattern);
}

#[cfg(feature = "enrich_restrictions")]
#[test]
fn selection_long_in_list_survives_rebuilt_condition() {
    // A moved or rebuilt condition must still render the `IN`: its 256-term
    // `OR` expansion exceeds the expression tree limit of the local engine.
    let list = (0..256)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    // Folding cuts `l.b` out of this expansion, so its `IN` is rebuilt.
    let folded = (0..256)
        .map(|i| format!("r.a > {i}"))
        .collect::<Vec<_>>()
        .join(", ");
    // Folding turns `true = (a > i)` into `a > i`: no `IN` can be rebuilt from
    // that chain, only the logged one serves.
    let unrebuildable = (0..256)
        .map(|i| format!("a > {i}"))
        .collect::<Vec<_>>()
        .join(", ");
    for query in [
        format!("SELECT a FROM global_t WHERE b = 1 AND a IN ({list})"),
        format!("SELECT l.a FROM global_t l JOIN global_t r ON l.a = r.a WHERE l.b IN ({list})"),
        format!("SELECT l.a FROM global_t l JOIN global_t r ON true WHERE (l.b > 0 AND false) IN ({folded})"),
        format!("SELECT a FROM global_t WHERE b = 1 AND true IN ({unrebuildable})"),
    ] {
        let output = check_sql_with_snapshot(&query, vec![], Snapshot::Oldest);
        assert!(output.pattern.contains(" in ("), "{}", output.pattern);
        assert!(!output.pattern.contains(" or "), "{}", output.pattern);
    }
}

#[cfg(feature = "enrich_restrictions")]
#[test]
fn selection_tuple_inequality_survives_rebuilt_condition() {
    // Only `=` splits into an AND of columns: `a > 1 and b > 2` would drop
    // the row (2, 0) that `(a, b) > (1, 2)` keeps.
    for op in [">", ">=", "<", "<=", "<>"] {
        for query in [
            format!("SELECT a FROM global_t WHERE a = 2 AND (a, b) {op} (1, 2)"),
            format!("SELECT s.a FROM (SELECT a, b FROM global_t WHERE a > 0) s WHERE (s.a, s.b) {op} (1, 2)"),
        ] {
            let output = check_sql_with_snapshot(&query, vec![], Snapshot::Oldest);
            assert!(
                output.pattern.contains(&format!("\"b\") {op} (")),
                "{}",
                output.pattern
            );
        }
    }
}
