//! HAVING.

use super::{parse, render, render_table_expr};

#[test]
fn having_simple() {
    let query = r#"FROM t1 HAVING a > 5 AND a < 10 OR a % 10 = 5"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t1 HAVING a > 5 AND a < 10 OR a % 10 = 5"
    );
}

#[test]
fn having_with_group_by_and_aggregates() {
    insta::assert_snapshot!(
        render("SELECT a, count(*) FROM t GROUP BY a HAVING count(*) > 1 AND sum(b) < 10"),
        @"SELECT a, count(*) FROM t GROUP BY a HAVING count(*) > 1 AND sum(b) < 10"
    );
}

/// Without GROUP BY the whole table is one group.
#[test]
fn having_without_group_by() {
    insta::assert_snapshot!(render("SELECT count(*) FROM t HAVING count(*) > 0"), @"SELECT count(*) FROM t HAVING count(*) > 0");
}

#[test]
fn having_before_group_by_is_rejected() {
    assert!(parse("SELECT a FROM t HAVING a > 1 GROUP BY a").is_err());
}
