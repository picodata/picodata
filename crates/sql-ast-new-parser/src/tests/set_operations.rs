//! UNION, EXCEPT and INTERSECT: precedence, associativity and ALL/DISTINCT.

use sql_ast_new_nodes::multiset::{MultisetInner, OpDupElimination, OperationKind};

use super::{operation, parse_multiset, render};

#[test]
fn repeated_union_is_left_associative() {
    let stmt =
        parse_multiset("SELECT 1 UNION SELECT 2 UNION SELECT 3").expect("expected multiset AST");

    let root = operation(&stmt);
    assert_eq!(root.op, OperationKind::Union);
    assert!(matches!(&root.right.inner, MultisetInner::Select(_)));

    let left = operation(&root.left);
    assert_eq!(left.op, OperationKind::Union);
}

#[test]
fn union_and_except_share_left_associative_precedence() {
    let stmt =
        parse_multiset("SELECT 1 EXCEPT SELECT 2 UNION SELECT 3").expect("expected multiset AST");

    let root = operation(&stmt);
    assert_eq!(root.op, OperationKind::Union);
    assert!(matches!(&root.right.inner, MultisetInner::Select(_)));

    let left = operation(&root.left);
    assert_eq!(left.op, OperationKind::Except);
}

#[test]
fn intersect_binds_tighter_than_union() {
    let stmt = parse_multiset("SELECT 1 UNION SELECT 2 INTERSECT SELECT 3")
        .expect("expected multiset AST");

    let root = operation(&stmt);
    assert_eq!(root.op, OperationKind::Union);
    assert!(matches!(&root.left.inner, MultisetInner::Select(_)));

    let right = operation(&root.right);
    assert_eq!(right.op, OperationKind::Intersect);
}

#[test]
fn parentheses_override_multiset_precedence() {
    let stmt = parse_multiset("(SELECT 1 UNION SELECT 2) INTERSECT SELECT 3")
        .expect("expected multiset AST");

    let root = operation(&stmt);
    assert_eq!(root.op, OperationKind::Intersect);

    let left = operation(&root.left);
    assert_eq!(left.op, OperationKind::Union);
}

#[test]
fn parentheses_around_multiset_operation_operands() {
    let stmt = parse_multiset("(SELECT 1 LIMIT 1) UNION SELECT 2").expect("expected multiset AST");

    insta::assert_snapshot!(stmt.to_string(), @"(SELECT 1 LIMIT 1) UNION (SELECT 2)");
    insta::assert_snapshot!(
        render("(SELECT 1 LIMIT 1) UNION VALUES (2) ORDER BY 1 LIMIT 2"),
        @"(SELECT 1 LIMIT 1) UNION (VALUES (2)) ORDER BY 1 ASC LIMIT 2"
    );
}

#[test]
fn parenthesized_first_operand_in_scalar_subquery() {
    insta::assert_snapshot!(
        render("SELECT ((SELECT 1) INTERSECT SELECT 2 UNION SELECT 3 INTERSECT SELECT 4)"),
        @"SELECT (((SELECT 1) INTERSECT (SELECT 2)) UNION ((SELECT 3) INTERSECT (SELECT 4)))"
    );
    insta::assert_snapshot!(
        render("SELECT ((SELECT 1) ORDER BY 1 LIMIT 2), ((SELECT 2) LIMIT 1)"),
        @"SELECT (SELECT 1 ORDER BY 1 ASC LIMIT 2), (SELECT 2 LIMIT 1)"
    );
}

#[test]
fn duplicate_elimination_modifier_is_parsed() {
    let union_all = parse_multiset("SELECT 1 UNION ALL SELECT 2").expect("expected multiset AST");
    assert_eq!(operation(&union_all).op, OperationKind::Union);
    assert_eq!(operation(&union_all).dup_elimination, OpDupElimination::All);
    insta::assert_snapshot!(union_all.to_string(), @"(SELECT 1) UNION ALL (SELECT 2)");

    let except_distinct =
        parse_multiset("SELECT 1 EXCEPT DISTINCT SELECT 2").expect("expected multiset AST");
    assert_eq!(operation(&except_distinct).op, OperationKind::Except);
    assert_eq!(
        operation(&except_distinct).dup_elimination,
        OpDupElimination::Distinct
    );
    insta::assert_snapshot!(except_distinct.to_string(), @"(SELECT 1) EXCEPT (SELECT 2)");

    let intersect_default =
        parse_multiset("SELECT 1 INTERSECT SELECT 2").expect("expected multiset AST");
    assert_eq!(operation(&intersect_default).op, OperationKind::Intersect);
    assert_eq!(
        operation(&intersect_default).dup_elimination,
        OpDupElimination::Distinct
    );
}

#[test]
fn intersect_operation_renders() {
    insta::assert_snapshot!(
        render("SELECT 1 INTERSECT SELECT 2"),
        @"(SELECT 1) INTERSECT (SELECT 2)"
    );
    insta::assert_snapshot!(
        render("SELECT 1 INTERSECT ALL SELECT 2"),
        @"(SELECT 1) INTERSECT ALL (SELECT 2)"
    );
}
