//! The WITH clause, the `UNION` / `EXCEPT` / `INTERSECT` tree, and the clauses
//! that trail a body: ORDER BY, LIMIT, and VALUES as a body of its own.
//!
//! # Cases
//! A CTE is analyzed once, where it is declared, and referred to afterwards by
//! name; the two halves fail differently and are sectioned apart. Declaring one
//! can go wrong on its own terms — a repeated name, a column list that does not
//! match the body it names — while referring to one is a question of what the
//! name resolves to and which columns it carries out.
//!
//! Set operations get a section of their own because a branch is not typed on
//! its own: derivation is postponed to the root of the tree, so the branches
//! settle on one output type together or fail to.
//!
//! # Rejections
//! The statement bodies and trailing clauses the analyzer does not implement
//! yet are pinned here as errors. They must be *rejected*, not silently
//! dropped: a query that quietly loses its ORDER BY returns wrong rows instead
//! of failing.

use super::{analyze_error, analyzed};

// ------------- Declaring a CTE -------------

#[test]
fn duplicating_cte() {
    let query = "WITH a AS (SELECT 1), a AS (SELECT 2) SELECT * FROM a";
    insta::assert_snapshot!(analyze_error(query, &[]), @r#"semantic error: WITH query name "a" specified more than once"#);
}

#[test]
fn cte_inconsistent_columns_count() {
    let query = "WITH cte (a1, a2) AS (SELECT 1 AS a) SELECT a1 FROM cte";
    insta::assert_snapshot!(analyze_error(query, &[]), @r#"semantic error: WITH query "cte" has 1 columns available but 2 columns specified"#);
}

#[test]
fn cte_in_subquery() {
    let query = "WITH c AS (SELECT 1 AS x) SELECT (SELECT c.x FROM c) FROM t1;";
    insta::assert_snapshot!(analyzed(query, &[]), @"WITH c AS (SELECT 1::int AS x) SELECT (SELECT c.x::int FROM c)::int FROM t1");
}

#[test]
fn preceeding_cte_visible() {
    let query = "WITH cte1 AS (SELECT 1 AS a), cte2 AS (SELECT a FROM cte1) SELECT a FROM cte2";
    insta::assert_snapshot!(analyzed(query, &[]), @"WITH cte1 AS (SELECT 1::int AS a), cte2 AS (SELECT cte1.a::int FROM cte1) SELECT cte2.a::int FROM cte2");
}

#[test]
fn preceeding_cte_visible_nested() {
    let query = "WITH cte1 AS (SELECT 1 AS a), cte2 AS (SELECT a FROM cte1) SELECT (WITH cte2 AS (SELECT 'a' AS a) SELECT * FROM cte2), a FROM cte2";
    insta::assert_snapshot!(analyzed(query, &[]), @"WITH cte1 AS (SELECT 1::int AS a), cte2 AS (SELECT cte1.a::int FROM cte1) SELECT (WITH cte2 AS (SELECT 'a'::text AS a) SELECT cte2.a::text FROM cte2)::text, cte2.a::int FROM cte2");
}

#[test]
fn cte_preferrable_over_table() {
    let query = "WITH t1 AS (SELECT 1 AS x) SELECT x FROM t1";
    insta::assert_snapshot!(analyzed(query, &[]), @"WITH t1 AS (SELECT 1::int AS x) SELECT t1.x::int FROM t1");
}

#[test]
fn subquery_with_nested_cte_table_expr() {
    let query =
        "WITH cte1 AS (SELECT 1) SELECT * FROM (WITH cte2 AS (SELECT 2) SELECT * FROM cte2) AS t";
    insta::assert_snapshot!(analyzed(query, &[]), @"WITH cte1 AS (SELECT 1::int) SELECT t.col_1::int FROM (WITH cte2 AS (SELECT 2::int) SELECT cte2.col_1::int FROM cte2) AS t");
}

// ------------- Columns a CTE exposes -------------

#[test]
fn resolve_column_from_cte() {
    let query = "WITH cte AS (SELECT 1 AS a, 2 as b) SELECT a FROM cte";
    insta::assert_snapshot!(analyzed(query, &[]), @"WITH cte AS (SELECT 1::int AS a, 2::int AS b) SELECT cte.a::int FROM cte");
}

#[test]
fn resolve_column_from_cte_with_column_list() {
    let query = "WITH cte (a, b) AS (SELECT 1, 2) SELECT a FROM cte";
    insta::assert_snapshot!(analyzed(query, &[]), @"WITH cte (a, b) AS (SELECT 1::int, 2::int) SELECT cte.a::int FROM cte");
}

#[test]
fn resolve_column_from_cte_with_column_list_nonexisting() {
    let query = "WITH cte (a, b) AS (SELECT 1, 2) SELECT c FROM cte";
    insta::assert_snapshot!(
        analyze_error(query, &[]),
        @"semantic error: cannot resolve column reference 'c'"
    );
}

#[test]
fn qualified_column_reference_to_unnamed_cte_result_column() {
    let query = "WITH cte AS (SELECT a FROM t1) SELECT a FROM cte";
    insta::assert_snapshot!(analyzed(query, &[]), @"WITH cte AS (SELECT t1.a::int FROM t1) SELECT cte.a::int FROM cte");
}

#[test]
fn ambiguous_column_reference_cte() {
    let query = "WITH cte (a, a) AS (SELECT 1, 2) SELECT a FROM cte;";
    insta::assert_snapshot!(analyze_error(query, &[]), @"semantic error: column reference 'a' is ambiguous");
}

#[test]
fn qualified_cte_column_reference_in_correlated_subquery() {
    let query = "SELECT (WITH t1 (a) AS (SELECT 1) SELECT t1.b) FROM t1";
    insta::assert_snapshot!(analyzed(query, &[]), @"SELECT (WITH t1 (a) AS (SELECT 1::int) SELECT t1.b::int)::int FROM t1");
}

#[test]
fn qualified_cte_missing_column_reference_in_correlated_subquery() {
    let query = "SELECT (WITH t1 (a) AS (SELECT 1) SELECT t1.b FROM t1) FROM t1;";
    insta::assert_snapshot!(analyze_error(query, &[]), @"semantic error: cannot resolve column reference 't1.b'");
}

#[test]
fn correlated_subquery_in_cte() {
    let query = "SELECT (WITH q AS (SELECT t2.a) SELECT * FROM q) FROM t2";
    insta::assert_snapshot!(analyzed(query, &[]), @"SELECT (WITH q AS (SELECT t2.a::double) SELECT q.a::double FROM q)::double FROM t2");
}

// ------------- Where a CTE reference points -------------
//
// A reference to a CTE is a position in the WITH clause of the statement that
// declared it, read through the stack of enclosing statements. These pin the
// shapes where the declaring statement is not the referencing one.

/// The declaring statement is the set operation; both operands, one level
/// deeper, read the same declaration.
#[test]
fn cte_referenced_from_both_set_operation_operands() {
    let query = "WITH c AS (SELECT a FROM t3) SELECT a FROM c UNION SELECT a FROM c";
    insta::assert_snapshot!(analyzed(query, &[]), @"WITH c AS (SELECT t3.a::int FROM t3) (SELECT c.a::int FROM c) UNION (SELECT c.a::int FROM c)");
}

/// A CTE declared inside a CTE body refers to an outer CTE two statements up,
/// and the outer statement refers to the inner-declaring one. Each CTE exposes
/// its own column name, so a reference to the wrong declaration cannot render
/// the same: a CTE prints the name it was written with, not the one it reached.
#[test]
fn cte_referenced_from_nested_cte_body() {
    let query = "WITH c1 AS (SELECT a FROM t3), c2 AS (WITH x AS (SELECT a AS y FROM c1) SELECT y AS z FROM x) SELECT z FROM c2";
    insta::assert_snapshot!(analyzed(query, &[]), @"WITH c1 AS (SELECT t3.a::int FROM t3), c2 AS (WITH x AS (SELECT c1.a::int AS y FROM c1) SELECT x.y::int AS z FROM x) SELECT c2.z::int FROM c2");
}

/// An inner `WITH` shadows a same-named CTE of an enclosing statement. The two
/// declarations expose different columns, so binding to the outer one would
/// expand `*` to `a`.
#[test]
fn cte_shadows_same_named_cte_of_enclosing_statement() {
    let query = "WITH c AS (SELECT a FROM t3) SELECT * FROM (WITH c AS (SELECT b FROM t3) SELECT * FROM c) s";
    insta::assert_snapshot!(analyzed(query, &[]), @"WITH c AS (SELECT t3.a::int FROM t3) SELECT s.b::text FROM (WITH c AS (SELECT t3.b::text FROM t3) SELECT c.b::text FROM c) AS s");
}

/// A CTE-backed relation in a correlated scalar subquery: its columns resolve
/// and render through the declaration one level up, next to the outer column.
#[test]
fn cte_column_and_outer_column_in_correlated_subquery() {
    let query =
        "WITH c AS (SELECT a, b FROM t3) SELECT (SELECT c.a FROM c WHERE c.b = t1.e) FROM t1";
    insta::assert_snapshot!(analyzed(query, &[]), @"WITH c AS (SELECT t3.a::int, t3.b::text FROM t3) SELECT (SELECT c.a::int FROM c WHERE (c.b::text = t1.e::text)::bool)::int FROM t1");
}

/// The same subquery over a CTE written as a GROUP BY key and again in HAVING
/// compares equal: both bind to the same positions. The subquery reads the
/// ungrouped `t1.a`, so HAVING is accepted only if the two copies match.
#[test]
fn cte_subquery_grouping_key_matches_having() {
    let query = "WITH c AS (SELECT a FROM t3) SELECT sum(t1.b) FROM t1 GROUP BY (SELECT a FROM c WHERE c.a = t1.a) HAVING (SELECT a FROM c WHERE c.a = t1.a) > 1";
    insta::assert_snapshot!(analyzed(query, &[]), @"WITH c AS (SELECT t3.a::int FROM t3) SELECT sum(t1.b::int)::decimal FROM t1 GROUP BY (SELECT c.a::int FROM c WHERE (c.a::int = t1.a::int)::bool)::int HAVING ((SELECT c.a::int FROM c WHERE (c.a::int = t1.a::int)::bool)::int > 1::int)::bool");
}

/// A subquery declaring its own CTE, written as a GROUP BY key and again in
/// HAVING, compares equal: the declaration and the references under it are
/// positional, so the two copies bind to the same values.
#[test]
fn cte_declaring_subquery_grouping_key_matches_having() {
    let query = "SELECT sum(t1.b) FROM t1 GROUP BY (WITH c AS (SELECT a FROM t3) SELECT c.a FROM c WHERE c.a = t1.a) HAVING (WITH c AS (SELECT a FROM t3) SELECT c.a FROM c WHERE c.a = t1.a) > 1";
    insta::assert_snapshot!(analyzed(query, &[]), @"SELECT sum(t1.b::int)::decimal FROM t1 GROUP BY (WITH c AS (SELECT t3.a::int FROM t3) SELECT c.a::int FROM c WHERE (c.a::int = t1.a::int)::bool)::int HAVING ((WITH c AS (SELECT t3.a::int FROM t3) SELECT c.a::int FROM c WHERE (c.a::int = t1.a::int)::bool)::int > 1::int)::bool");
}

/// The comparison is by value: a CTE body that differs makes the HAVING
/// subquery a different expression, and its outer column is ungrouped. Only
/// the body differs (`t4` for `t3`), so the rejection comes from comparing it.
#[test]
fn cte_declaring_subquery_with_different_body_is_not_grouping_key() {
    let query = "SELECT sum(t1.b) FROM t1 GROUP BY (WITH c AS (SELECT a FROM t3) SELECT c.a FROM c WHERE c.a = t1.a) HAVING (WITH c AS (SELECT a FROM t4) SELECT c.a FROM c WHERE c.a = t1.a) > 1";
    insta::assert_snapshot!(analyze_error(query, &[]), @r#"semantic error: column "t1.a" must appear in the GROUP BY clause or be used in an aggregate function"#);
}

/// The ungrouped column of a CTE-backed relation is named through the scope
/// in the rejection.
#[test]
fn cte_ungrouped_column_named_in_error() {
    let query = "WITH c AS (SELECT a, b FROM t3) SELECT c.b, t1.a FROM c INNER JOIN t1 ON c.a = t1.a GROUP BY t1.a";
    insta::assert_snapshot!(analyze_error(query, &[]), @r#"semantic error: column "c.b" must appear in the GROUP BY clause or be used in an aggregate function"#);
}

// ------------- Set operations -------------

#[test]
fn set_operation_castable_literals() {
    let query = "SELECT 1 UNION SELECT '1'";
    insta::assert_snapshot!(analyzed(query, &[]), @"(SELECT 1::int) UNION (SELECT 1::int)");
}

#[test]
fn set_operation_castable_columns() {
    let query = "SELECT * FROM (SELECT 1 a) UNION (SELECT 1.5 a)";
    insta::assert_snapshot!(analyzed(query, &[]), @"(SELECT a::int FROM (SELECT 1::int AS a)) UNION (SELECT 1.5::decimal AS a)");
}

/// Each level reports the operands it unifies.
#[test]
fn set_operation_types_mismatch() {
    let query = "SELECT a FROM t1 UNION SELECT a FROM t1 EXCEPT SELECT true";
    insta::assert_snapshot!(analyze_error(query, &[]), @"EXCEPT types int and bool cannot be matched");
}

/// The literal is read as the branch's `int` right here, the way Postgres
/// resolves an untyped literal during parse analysis - so a literal that is not
/// valid `int` input fails now rather than at runtime.
#[test]
fn set_operation_uncastable_columns() {
    let query = "SELECT * FROM (SELECT 1 a) UNION (SELECT '1.5' a)";
    insta::assert_snapshot!(
        analyze_error(query, &[]),
        @r#"semantic error: invalid input syntax for type int: "1.5""#
    );
}

/// The inner UNION compares ints: the cast to double sits above it, in the plan.
#[test]
fn inner_set_operation_is_not_cast_to_double() {
    insta::assert_snapshot!(
        analyzed("(SELECT 9007199254740992 UNION SELECT 9007199254740993) UNION ALL SELECT
    0::double", &[]),
        @"((SELECT 9007199254740992::int) UNION (SELECT 9007199254740993::int)) UNION ALL (SELECT CAST(0 AS double))"
    );
}

#[test]
fn inner_set_operation_is_not_cast_to_decimal() {
    insta::assert_snapshot!(
        analyzed("(SELECT 9007199254740992 UNION SELECT 9007199254740993) UNION ALL SELECT
    0::decimal", &[]),
        @"((SELECT 9007199254740992::int) UNION (SELECT 9007199254740993::int)) UNION ALL (SELECT CAST(0 AS decimal))"
    );
}

/// An untyped operand takes the type of its own level, not the outer one's.
#[test]
fn inner_set_operation_literal_takes_inner_type() {
    for (query, expected) in [
        (
            "(SELECT 9007199254740992 UNION SELECT '9007199254740993') UNION ALL SELECT 0::double",
            "((SELECT 9007199254740992::int) UNION (SELECT 9007199254740993::int)) UNION ALL (SELECT CAST(0 AS double))",
        ),
        (
            "(SELECT 9007199254740992 UNION VALUES (9007199254740993)) UNION ALL SELECT 0::double",
            "((SELECT 9007199254740992::int) UNION (VALUES (9007199254740993::int))) UNION ALL (SELECT CAST(0 AS double))",
        ),
    ] {
        assert_eq!(analyzed(query, &[]), expected, "{query}");
    }
}

/// Two untyped operands make their level text, as in PostgreSQL, so a typed
/// level above cannot match it. A VALUES column is typed by its own rows.
#[test]
fn untyped_set_operation_level_is_text() {
    for (query, expected) in [
        (
            "SELECT '01' AS x UNION SELECT '1' UNION ALL SELECT a FROM t3",
            "UNION types text and int cannot be matched",
        ),
        (
            "(SELECT $1 UNION SELECT NULL) UNION SELECT a FROM t1",
            "UNION types text and int cannot be matched",
        ),
        (
            "SELECT 1 EXCEPT (SELECT '1' UNION SELECT '1')",
            "EXCEPT types int and text cannot be matched",
        ),
        (
            "SELECT 1 UNION VALUES ('1')",
            "UNION types int and text cannot be matched",
        ),
    ] {
        assert_eq!(analyze_error(query, &[]), expected, "{query}");
    }
}

/// An untyped operand takes the type of the level directly above it, not of
/// the first typed level inside a parenthesized operand next to it.
#[test]
fn untyped_operand_takes_type_of_own_level() {
    for (query, expected) in [
        (
            "SELECT '1.5' UNION ((SELECT 1 UNION SELECT 2) UNION SELECT 2.5)",
            "(SELECT 1.5::decimal) UNION (((SELECT 1::int) UNION (SELECT 2::int)) UNION (SELECT 2.5::decimal))",
        ),
        (
            "SELECT $1 UNION ((SELECT a FROM t1 UNION SELECT b FROM t1) UNION SELECT c FROM t1)",
            "(SELECT $1::double) UNION (((SELECT t1.a::int FROM t1) UNION (SELECT t1.b::int FROM t1)) UNION (SELECT t1.c::double FROM t1))",
        ),
    ] {
        assert_eq!(analyzed(query, &[]), expected, "{query}");
    }
}

/// A parameter the client typed is a typed operand: the inner UNION compares
/// ints, and the cast to double sits above it.
#[test]
fn typed_parameter_is_not_cast_inside_operand() {
    use sql_ir::ir::types::{DerivedType, UnrestrictedType};

    let int = DerivedType::new(UnrestrictedType::Integer);
    assert_eq!(
        analyzed(
            "(SELECT $1 UNION SELECT $2) UNION ALL SELECT 0::double",
            &[int, int]
        ),
        "((SELECT $1::int) UNION (SELECT $2::int)) UNION ALL (SELECT CAST(0 AS double))"
    );
}

/// The common type is not pushed into an operand: it would run below the
/// operand's DISTINCT, GROUP BY or aggregate.
#[test]
fn set_operation_operand_expressions_keep_own_type() {
    for (query, expected) in [
        (
            "SELECT DISTINCT a + 0 FROM t1 UNION ALL SELECT c FROM t1",
            "(SELECT DISTINCT (t1.a::int + 0::int)::int FROM t1) UNION ALL (SELECT t1.c::double FROM t1)",
        ),
        (
            "SELECT sum(a) FROM t1 UNION ALL SELECT c FROM t1",
            "(SELECT sum(t1.a::int)::decimal FROM t1) UNION ALL (SELECT t1.c::double FROM t1)",
        ),
        (
            "SELECT a + b FROM t1 GROUP BY a + b UNION ALL SELECT c FROM t1",
            "(SELECT (t1.a::int + t1.b::int)::int FROM t1 GROUP BY (t1.a::int + t1.b::int)::int) UNION ALL (SELECT t1.c::double FROM t1)",
        ),
    ] {
        assert_eq!(analyzed(query, &[]), expected, "{query}");
    }
}

#[test]
fn get_cast_from_report_for_homogenours_types() {
    insta::assert_snapshot!(
        analyzed("SELECT * FROM (SELECT 1::int AS x UNION SELECT 2::double) q", &[]),
        @"SELECT q.x::double FROM ((SELECT 1::int AS x) UNION (SELECT CAST(2 AS double))) AS q"
    )
}

// ------------- ORDER BY -------------

/// A bare name names the *output column*, not the input one - so it renders
/// back as the position it resolved to, the same way an explicit alias does.
#[test]
fn order_by_simple() {
    insta::assert_snapshot!(
        analyzed("SELECT a FROM t1 ORDER BY a", &[]),
        @"SELECT t1.a::int FROM t1 ORDER BY 1 ASC"
    );
}

/// ...and only a name no output column carries falls through to the input scope.
#[test]
fn order_by_input_column() {
    insta::assert_snapshot!(
        analyzed("SELECT a FROM t1 ORDER BY b", &[]),
        @"SELECT t1.a::int FROM t1 ORDER BY t1.b::int ASC"
    );
}

#[test]
fn order_by_bind_alias_first() {
    insta::assert_snapshot!(
        analyzed("SELECT a as e FROM t1 ORDER BY e", &[]),
        @"SELECT t1.a::int AS e FROM t1 ORDER BY 1 ASC"
    );
}

#[test]
fn order_by_ungrouped_column_error() {
    insta::assert_snapshot!(
        analyze_error("SELECT sum(b) FROM t1 ORDER BY a;", &[]),
        @r#"semantic error: column "t1.a" must appear in the GROUP BY clause or be used in an aggregate function"#
    );
}

#[test]
fn subquery_with_order_by_referencing_table_column() {
    insta::assert_snapshot!(
        analyzed("SELECT x FROM (SELECT a AS x FROM t1 ORDER BY a) AS s", &[]),
        @"SELECT s.x::int FROM (SELECT t1.a::int AS x FROM t1 ORDER BY t1.a::int ASC) AS s"
    );
}

#[test]
fn order_by_ungrouped_column_of_grouped_query_error() {
    insta::assert_snapshot!(
        analyze_error("SELECT a FROM t1 GROUP BY a ORDER BY b", &[]),
        @r#"semantic error: column "t1.b" must appear in the GROUP BY clause or be used in an aggregate function"#
    );
}

#[test]
fn order_by_aggregate_alias_of_grouped_query() {
    insta::assert_snapshot!(
        analyzed("SELECT a, count(*) AS n FROM t1 GROUP BY a ORDER BY n DESC", &[]),
        @"SELECT t1.a::int, count(*)::int AS n FROM t1 GROUP BY t1.a::int ORDER BY 2 DESC"
    );
}

#[test]
fn order_by_invalid_coercion() {
    insta::assert_snapshot!(
        analyze_error("SELECT 1 FROM t1 ORDER BY a + 'xyz'", &[]),
        @r#"semantic error: invalid input syntax for type int: "xyz""#
    );
}

// ------------- ORDER BY: ordinal positions -------------

/// A position is counted over the output columns, so one past the end is an
/// error rather than something IR construction has to defend against.
#[test]
fn order_by_position_out_of_range_error() {
    insta::assert_snapshot!(
        analyze_error("SELECT a FROM t1 ORDER BY 2", &[]),
        @"semantic error: ORDER BY position 2 is not in select list"
    );
}

#[test]
fn order_by_position_out_of_range_in_grouped_query_error() {
    insta::assert_snapshot!(
        analyze_error("SELECT a, count(*) FROM t1 GROUP BY 1 ORDER BY 3", &[]),
        @"semantic error: ORDER BY position 3 is not in select list"
    );
}

/// Every body counts its own output columns - the check is not the enclosing
/// statement's to make.
#[test]
fn order_by_position_out_of_range_in_from_subquery_error() {
    insta::assert_snapshot!(
        analyze_error("SELECT a FROM (SELECT a FROM t1 ORDER BY 2) s", &[]),
        @"semantic error: ORDER BY position 2 is not in select list"
    );
}

#[test]
fn order_by_position_out_of_range_in_cte_error() {
    insta::assert_snapshot!(
        analyze_error("WITH q AS (SELECT a FROM t1) SELECT a FROM q ORDER BY 2", &[]),
        @"semantic error: ORDER BY position 2 is not in select list"
    );
}

#[test]
fn order_by_position_out_of_range_in_set_operation_error() {
    insta::assert_snapshot!(
        analyze_error("SELECT a FROM t1 UNION SELECT c FROM t5 ORDER BY 2", &[]),
        @"semantic error: ORDER BY position 2 is not in select list"
    );
}

// ------------- ORDER BY: output column names -------------

/// An unaliased element still exposes a name, and ORDER BY may use it: a call
/// is named by its function, so `abs(a)` answers to `abs`.
#[test]
fn order_by_implicit_output_name_of_function_call() {
    insta::assert_snapshot!(
        analyzed("SELECT abs(a) FROM t1 ORDER BY abs", &[]),
        @"SELECT abs(t1.a::int)::int FROM t1 ORDER BY 1 ASC"
    );
}

/// A cast defers to its operand, so `a::text` is still named `a` - and naming
/// the output column is what keeps this out of the grouping check, which would
/// otherwise see an ungrouped read of `t1.a`.
#[test]
fn order_by_implicit_output_name_through_cast() {
    insta::assert_snapshot!(
        analyzed("SELECT a::text FROM t1 GROUP BY 1 ORDER BY a", &[]),
        @"SELECT t1.a::text FROM t1 GROUP BY 1 ORDER BY 1 ASC"
    );
}

/// An implicit name collides with an alias just as two aliases would.
#[test]
fn order_by_ambiguous_between_alias_and_implicit_name_error() {
    insta::assert_snapshot!(
        analyze_error("SELECT b AS a, a FROM t1 ORDER BY a", &[]),
        @r#"semantic error: ORDER BY "a" is ambiguous"#
    );
}

/// Two elements may share a name as long as they are the same expression -
/// then there is no question which one was meant.
#[test]
fn order_by_duplicate_name_of_equal_expressions() {
    insta::assert_snapshot!(
        analyzed("SELECT a AS z, a AS z FROM t1 ORDER BY z", &[]),
        @"SELECT t1.a::int AS z, t1.a::int AS z FROM t1 ORDER BY 1 ASC"
    );
}

#[test]
fn order_by_duplicate_name_of_different_expressions_error() {
    insta::assert_snapshot!(
        analyze_error("SELECT a AS z, b AS z FROM t1 ORDER BY z", &[]),
        @r#"semantic error: ORDER BY "z" is ambiguous"#
    );
}

// ------------- ORDER BY: row expressions -------------

/// `(1, b)` in ORDER BY is a row value, not the list `1, b` that GROUP BY reads
/// the same text as: sorting by it compares rows field by field, the constant
/// `1` first, and folding it into `ORDER BY 1, b` would sort by the first
/// output column instead. So the row reaches the analyzer intact - and is then
/// rejected the way a row is anywhere a scalar is needed, since there is no row
/// type to sort by yet.
#[test]
fn order_by_row_expression_is_not_flattened() {
    insta::assert_snapshot!(
        analyze_error("SELECT a, b FROM t1 ORDER BY (1, b)", &[]),
        @"row value misused"
    );
    insta::assert_snapshot!(
        analyze_error("SELECT a, b FROM t1 ORDER BY (a, b)", &[]),
        @"row value misused"
    );
    // Over a set operation a row is what any expression that is not an output
    // column is.
    insta::assert_snapshot!(
        analyze_error(
            "SELECT a, b FROM t1 UNION SELECT a, b FROM t1 ORDER BY (1, 2)",
            &[]
        ),
        @"semantic error: invalid UNION/INTERSECT/EXCEPT ORDER BY clause"
    );
}

/// Redundant parentheses around a single element are not a row.
#[test]
fn order_by_parenthesized_element_is_not_a_row() {
    insta::assert_snapshot!(
        analyzed("SELECT a, b FROM t1 ORDER BY ((1)), (b)", &[]),
        @"SELECT t1.a::int, t1.b::int FROM t1 ORDER BY 1 ASC, 2 ASC"
    );
}

// ------------- ORDER BY: SELECT DISTINCT -------------

#[test]
fn order_by_distinct_projected_expression() {
    insta::assert_snapshot!(
        analyzed("SELECT DISTINCT a + 1 FROM t1 ORDER BY a + 1", &[]),
        @"SELECT DISTINCT (t1.a::int + 1::int)::int FROM t1 ORDER BY (t1.a::int + 1::int)::int ASC"
    );
}

/// Sorting by a value that is not unique within a distinct group has no
/// defined result, so the sort key has to be one of the projections.
#[test]
fn order_by_distinct_unprojected_column_error() {
    insta::assert_snapshot!(
        analyze_error("SELECT DISTINCT a FROM t1 ORDER BY b", &[]),
        @"semantic error: for SELECT DISTINCT, ORDER BY expressions must appear in select list"
    );
}

#[test]
fn order_by_distinct_unprojected_expression_error() {
    insta::assert_snapshot!(
        analyze_error("SELECT DISTINCT a FROM t1 ORDER BY a + 1", &[]),
        @"semantic error: for SELECT DISTINCT, ORDER BY expressions must appear in select list"
    );
}

// ------------- ORDER BY: over a set operation -------------

/// A set operation takes its output column names from the leftmost branch.
#[test]
fn order_by_set_operation_output_name() {
    insta::assert_snapshot!(
        analyzed("SELECT a FROM t1 UNION SELECT c FROM t5 ORDER BY a", &[]),
        @"(SELECT t1.a::int FROM t1) UNION (SELECT t5.c::int FROM t5) ORDER BY 1 ASC"
    );
}

#[test]
fn order_by_set_operation_leftmost_alias() {
    insta::assert_snapshot!(
        analyzed(
            "SELECT a AS x FROM t1 UNION SELECT c AS y FROM t5 ORDER BY x",
            &[]
        ),
        @"(SELECT t1.a::int AS x FROM t1) UNION (SELECT t5.c::int AS y FROM t5) ORDER BY 1 ASC"
    );
}

/// The output columns of a set operation are distinct columns of the
/// operation, however the leftmost branch computed them, so a name shared by
/// two of them is ambiguous even when that branch projected the same
/// expression twice - unlike a plain SELECT, where equal expressions may share
/// a name (see [`order_by_duplicate_name_of_equal_expressions`]).
#[test]
fn order_by_set_operation_duplicate_output_name_error() {
    insta::assert_snapshot!(
        analyze_error(
            "SELECT a AS x, b AS x FROM t1 UNION SELECT a, b FROM t1 ORDER BY x",
            &[]
        ),
        @r#"semantic error: ORDER BY "x" is ambiguous"#
    );
    insta::assert_snapshot!(
        analyze_error(
            "SELECT a AS x, a AS x FROM t1 UNION SELECT a, b FROM t1 ORDER BY x",
            &[]
        ),
        @r#"semantic error: ORDER BY "x" is ambiguous"#
    );
}

/// Only the leftmost branch names the output columns, so the right branch
/// repeating a name does not make it ambiguous - and a position never is.
#[test]
fn order_by_set_operation_duplicate_name_across_branches_or_by_position() {
    insta::assert_snapshot!(
        analyzed("SELECT a AS x FROM t1 UNION SELECT b AS x FROM t1 ORDER BY x", &[]),
        @"(SELECT t1.a::int AS x FROM t1) UNION (SELECT t1.b::int AS x FROM t1) ORDER BY 1 ASC"
    );
    insta::assert_snapshot!(
        analyzed(
            "SELECT a AS x, b AS x FROM t1 UNION SELECT a, b FROM t1 ORDER BY 1",
            &[]
        ),
        @"(SELECT t1.a::int AS x, t1.b::int AS x FROM t1) UNION (SELECT t1.a::int, t1.b::int FROM t1) ORDER BY 1 ASC"
    );
}

/// A set operation exposes output columns but no input scope of its own, so
/// nothing but an output column reference can be sorted by.
#[test]
fn order_by_set_operation_expression_error() {
    insta::assert_snapshot!(
        analyze_error("SELECT a FROM t1 UNION SELECT c FROM t5 ORDER BY a + 1", &[]),
        @"semantic error: invalid UNION/INTERSECT/EXCEPT ORDER BY clause"
    );
}

#[test]
fn order_by_set_operation_aggregate_error() {
    insta::assert_snapshot!(
        analyze_error("SELECT a FROM t1 UNION SELECT c FROM t5 ORDER BY count(*)", &[]),
        @"semantic error: invalid UNION/INTERSECT/EXCEPT ORDER BY clause"
    );
}

/// A set operation is as wide as any one of its branches, however many there
/// are - the width check walks into the left operand rather than giving up on it.
#[test]
fn set_operation_of_three_branches() {
    insta::assert_snapshot!(
        analyzed(
            "SELECT a FROM t1 UNION SELECT c FROM t5 UNION SELECT a FROM t3",
            &[]
        ),
        @"((SELECT t1.a::int FROM t1) UNION (SELECT t5.c::int FROM t5)) UNION (SELECT t3.a::int FROM t3)"
    );
}

// ------------- LIMIT -------------

#[test]
fn limit_unsigned() {
    insta::assert_snapshot!(
        analyzed("SELECT a FROM t1 LIMIT 10", &[]),
        @"SELECT t1.a::int FROM t1 LIMIT 10"
    );
}

// ------------- VALUES -------------

#[test]
fn values_single_row() {
    insta::assert_snapshot!(
        analyzed("VALUES (1, 'a', true)", &[]),
        @"VALUES (1::int, 'a'::text, true::bool)"
    );
}

#[test]
fn values_rows_unify_column_wise() {
    insta::assert_snapshot!(
        analyzed("VALUES (1), (2.5)", &[]),
        @"VALUES (CAST(1 AS decimal)), (2.5::decimal)"
    );
}

#[test]
fn values_type_mismatch() {
    insta::assert_snapshot!(
        analyze_error("VALUES (1), (true)", &[]),
        @"VALUES types int and bool cannot be matched"
    );
}

#[test]
fn values_of_untyped_nulls() {
    insta::assert_snapshot!(
        analyzed("VALUES (NULL), (NULL)", &[]),
        @"VALUES (NULL::text), (NULL::text)"
    );
}

#[test]
fn values_row_length_mismatch() {
    insta::assert_snapshot!(
        analyze_error("VALUES (1), (2, 3)", &[]),
        @"semantic error: VALUES lists must all be the same length"
    );
}

#[test]
fn values_expression_error_beats_length_mismatch() {
    insta::assert_snapshot!(
        analyze_error("VALUES (1), (x, 2)", &[]),
        @"semantic error: cannot resolve column reference 'x'"
    );
}

#[test]
fn values_aggregate_is_rejected() {
    insta::assert_snapshot!(
        analyze_error("VALUES (max(1))", &[]),
        @"semantic error: aggregate functions are not allowed in VALUES"
    );
}

#[test]
fn values_column_reference_is_rejected() {
    insta::assert_snapshot!(
        analyze_error("VALUES (a)", &[]),
        @"semantic error: cannot resolve column reference 'a'"
    );
}

#[test]
fn values_element_may_be_a_subquery() {
    insta::assert_snapshot!(
        analyzed("VALUES ((SELECT 1)), (2)", &[]),
        @"VALUES ((SELECT 1::int)::int), (2::int)"
    );
}

// ------------- VALUES: trailing clauses -------------

#[test]
fn values_order_by_ordinal() {
    insta::assert_snapshot!(
        analyzed("VALUES (2), (1) ORDER BY 1", &[]),
        @"VALUES (2::int), (1::int) ORDER BY 1 ASC"
    );
}

#[test]
fn values_order_by_output_name() {
    insta::assert_snapshot!(
        analyzed(r#"VALUES (2, 'b'), (1, 'a') ORDER BY "COLUMN_2" DESC, "COLUMN_1""#, &[]),
        @"VALUES (2::int, 'b'::text), (1::int, 'a'::text) ORDER BY 2 DESC, 1 ASC"
    );
}

#[test]
fn values_order_by_position_out_of_range() {
    insta::assert_snapshot!(
        analyze_error("VALUES (1) ORDER BY 2", &[]),
        @"semantic error: ORDER BY position 2 is not in select list"
    );
}

#[test]
fn values_order_by_unknown_name() {
    insta::assert_snapshot!(
        analyze_error("VALUES (1) ORDER BY x", &[]),
        @"semantic error: cannot resolve column reference 'x'"
    );
}

#[test]
fn values_order_by_expression_is_rejected() {
    insta::assert_snapshot!(
        analyze_error(r#"VALUES (1) ORDER BY "COLUMN_1" + 1"#, &[]),
        @"semantic error: ORDER BY expressions over VALUES are not supported yet"
    );
}

#[test]
fn values_limit() {
    insta::assert_snapshot!(
        analyzed("VALUES (1), (2), (3) LIMIT 2", &[]),
        @"VALUES (1::int), (2::int), (3::int) LIMIT 2"
    );
}

// ------------- VALUES as a row source -------------

#[test]
fn values_in_from() {
    assert_eq!(
        analyzed(
            r#"SELECT "COLUMN_2", "COLUMN_1" FROM (VALUES (1, 'a'), (2, 'b'))"#,
            &[]
        ),
        concat!(
            r#"SELECT "COLUMN_2"::text, "COLUMN_1"::int "#,
            r#"FROM (VALUES (1::int, 'a'::text), (2::int, 'b'::text))"#,
        )
    );
}

#[test]
fn values_in_from_asterisk() {
    insta::assert_snapshot!(
        analyzed("SELECT * FROM (VALUES (1, true))", &[]),
        @r#"SELECT "COLUMN_1"::int, "COLUMN_2"::bool FROM (VALUES (1::int, true::bool))"#
    );
}

#[test]
fn values_in_from_aliased() {
    insta::assert_snapshot!(
        analyzed(r#"SELECT v."COLUMN_1" FROM (VALUES (1, 2)) v"#, &[]),
        @r#"SELECT v."COLUMN_1"::int FROM (VALUES (1::int, 2::int)) AS v"#
    );
}

#[test]
fn values_in_from_unknown_column() {
    insta::assert_snapshot!(
        analyze_error("SELECT x FROM (VALUES (1))", &[]),
        @"semantic error: cannot resolve column reference 'x'"
    );
}

#[test]
fn values_cte() {
    insta::assert_snapshot!(
        analyzed(r#"WITH w AS (VALUES (1), (2)) SELECT "COLUMN_1" FROM w"#, &[]),
        @r#"WITH w AS (VALUES (1::int), (2::int)) SELECT w."COLUMN_1"::int FROM w"#
    );
}

#[test]
fn values_cte_renamed() {
    insta::assert_snapshot!(
        analyzed("WITH w(x) AS (VALUES (1), (2)) SELECT x FROM w", &[]),
        @"WITH w (x) AS (VALUES (1::int), (2::int)) SELECT w.x::int FROM w"
    );
    insta::assert_snapshot!(
        analyzed("WITH w(x, y) AS (VALUES (1, 2)) SELECT * FROM w", &[]),
        @"WITH w (x, y) AS (VALUES (1::int, 2::int)) SELECT w.x::int, w.y::int FROM w"
    );
}

#[test]
fn values_cte_column_count_mismatch() {
    insta::assert_snapshot!(
        analyze_error("WITH w(x, y) AS (VALUES (1)) SELECT x FROM w", &[]),
        @r#"semantic error: WITH query "w" has 1 columns available but 2 columns specified"#
    );
}

// ------------- VALUES in set operations -------------

#[test]
fn values_union_select() {
    insta::assert_snapshot!(
        analyzed("VALUES (1) UNION SELECT 2.5", &[]),
        @"(VALUES (1::int)) UNION (SELECT 2.5::decimal)"
    );
}

#[test]
fn values_union_order_by_name() {
    insta::assert_snapshot!(
        analyzed(r#"VALUES (1, 2) UNION SELECT 3, 4 ORDER BY "COLUMN_2""#, &[]),
        @"(VALUES (1::int, 2::int)) UNION (SELECT 3::int, 4::int) ORDER BY 2 ASC"
    );
}

#[test]
fn values_union_column_count_mismatch() {
    insta::assert_snapshot!(
        analyze_error("VALUES (1) UNION SELECT 1, 2", &[]),
        @"semantic error: operands of UNION operation have different number of columns"
    );
}

#[test]
fn union_chain_column_count_mismatch() {
    insta::assert_snapshot!(
        analyze_error("SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3, 4", &[]),
        @"semantic error: operands of UNION operation have different number of columns"
    );
}

// ------------- VALUES as a subquery expression -------------

#[test]
fn values_scalar_subquery() {
    insta::assert_snapshot!(
        analyzed("SELECT (VALUES (1))", &[]),
        @"SELECT (VALUES (1::int))::int"
    );
}

#[test]
fn values_scalar_subquery_two_columns() {
    insta::assert_snapshot!(
        analyze_error("SELECT (VALUES (1, 2))", &[]),
        @"semantic error: subquery must return only one column"
    );
}

#[test]
fn values_correlated() {
    insta::assert_snapshot!(
        analyzed("SELECT (VALUES (a)) FROM t1", &[]),
        @"SELECT (VALUES (t1.a::int))::int FROM t1"
    );
}

#[test]
fn values_aggregate_of_outer_level() {
    insta::assert_snapshot!(
        analyzed("SELECT (VALUES (max(a))) FROM t1", &[]),
        @"SELECT (VALUES (max(t1.a::int)::int))::int FROM t1"
    );
}

#[test]
fn values_in_predicate() {
    insta::assert_snapshot!(
        analyzed("SELECT a FROM t1 WHERE a IN (VALUES (1), (2))", &[]),
        @"SELECT t1.a::int FROM t1 WHERE (t1.a::int IN (VALUES (1::int), (2::int))::int)::bool"
    );
}

// ------------- Limits -------------

/// Bind stops past `MAX_DEPTH`, where a statement takes `STATEMENT_DEPTH`: an
/// AND chain, nested subqueries and a set operation chain.
#[test]
fn depth_limit() {
    let nested = |n, expr| (0..n).fold(expr, |inner, _| format!("(SELECT {inner})"));
    let arms = |n| vec!["SELECT a FROM t1"; n].join(" UNION ALL ");
    let conjuncts = |n| format!("SELECT {}", vec!["1 = 1"; n].join(" AND "));
    // The operands of the deepest comparison are a level below it.
    let chain = crate::MAX_DEPTH - crate::STATEMENT_DEPTH - 1;
    // A statement per arm, and the column of the first.
    let union = (crate::MAX_DEPTH - 1) / crate::STATEMENT_DEPTH;
    let deep_enough = [
        conjuncts(chain),
        format!("SELECT {}", nested(39, "1".to_owned())),
        arms(union),
    ];
    let too_deep = [
        conjuncts(chain + 1),
        format!("SELECT {}", nested(40, "1".to_owned())),
        arms(union + 1),
    ];
    for query in deep_enough {
        analyzed(&query, &[]);
    }
    for query in too_deep {
        let err = analyze_error(&query, &[]);
        assert!(
            err.starts_with("query is too complex: it nests deeper than 200"),
            "{err}"
        );
    }
}

#[test]
fn values_and_select_target_width() {
    let targets = |n| vec!["1"; n].join(", ");
    for template in ["SELECT {targets}", "VALUES ({targets}), ({targets})"] {
        let query = |n| template.replace("{targets}", &targets(n));
        analyzed(&query(2000), &[]);
        assert_eq!(
            analyze_error(&query(2001), &[]),
            "target lists can have at most 2000 entries"
        );
    }
    analyzed(&format!("VALUES {}", vec!["(1)"; 2001].join(", ")), &[]);
}

/// Binding checks the keys written in each clause.
#[test]
fn key_count_limit() {
    for (template, limit) in [
        ("SELECT a FROM t1 ORDER BY {keys}", 2000),
        ("SELECT count(*) FROM t1 GROUP BY {keys}", 2000),
        ("SELECT row_number() OVER (ORDER BY {keys}) FROM t1", 2000),
        (
            "SELECT row_number() OVER (PARTITION BY b ORDER BY {keys}) FROM t1",
            1999,
        ),
        (
            "SELECT row_number() OVER w FROM t1 WINDOW w AS (PARTITION BY {keys})",
            2000,
        ),
    ] {
        let query = |n| template.replace("{keys}", &vec!["a"; n].join(", "));
        analyzed(&query(limit), &[]);
        assert_eq!(
            analyze_error(&query(limit + 1), &[]),
            "target lists can have at most 2000 entries",
            "{template}"
        );
    }
}
