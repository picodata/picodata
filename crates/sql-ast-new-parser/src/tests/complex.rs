//! Statements that combine the features the other modules test one at a time.

use sql_ast_new_nodes::rendering::normalize_whitespace;

use super::{parse, render};

#[test]
fn dql_with_cte_and_multiset_ops() {
    let query = r#"
        WITH
        cte1 (c1, c2) AS (SELECT * FROM t1),
        cte2 (c3, c4) AS (SELECT * FROM t2)
            (SELECT *, a, a + b * 2 AS a1, (SELECT * FROM t2) AS q1, t1.c AS c1
            FROM (SELECT * FROM t) AS t1 INDEXED BY idx
            WHERE a <> 2 AND b < 4)
        UNION ALL
            SELECT * FROM cte2
    "#;
    let ast = parse(query).expect("expected to build AST");
    let ast_str = normalize_whitespace(&ast.to_string());

    insta::assert_snapshot!(ast_str, @"WITH cte1 (c1, c2) AS (SELECT * FROM t1), cte2 (c3, c4) AS (SELECT * FROM t2) (SELECT *, a, a + b * 2 AS a1, (SELECT * FROM t2) AS q1, t1.c AS c1 FROM (SELECT * FROM t) AS t1 INDEXED BY idx WHERE a <> 2 AND b < 4) UNION ALL (SELECT * FROM cte2)");
}

#[test]
fn dql_with_window_functions() {
    let query = r#"
        SELECT a, row_number() OVER w, sum(b) OVER (PARTITION BY a)
        FROM t
        WHERE a > 1
        GROUP BY a
        HAVING a > 2
        WINDOW w AS (ORDER BY a)
        ORDER BY a
        LIMIT 5
    "#;
    let ast = parse(query).expect("expected to build AST");
    let ast_str = normalize_whitespace(&ast.to_string());

    insta::assert_snapshot!(ast_str, @"SELECT a, row_number() OVER w, sum(b) OVER (PARTITION BY a) FROM t WHERE a > 1 GROUP BY a HAVING a > 2 WINDOW w AS (ORDER BY a ASC) ORDER BY a ASC LIMIT 5");
}

#[test]
fn dql_with_all_expression_kinds() {
    let query = r#"
        SELECT count(*), CASE WHEN a IS NOT NULL THEN abs(b)::int ELSE $1 END AS c
        FROM t
        WHERE a LIKE 'x%' ESCAPE '\'
            AND b NOT BETWEEN 1 AND 10
            AND c IN (1, 2)
            AND EXISTS (SELECT 1 FROM u)
            AND TRIM(LEADING 'x' FROM name) || SUBSTRING(name FROM 1 FOR 3) <> ''
            AND ts < CURRENT_TIMESTAMP(3)
    "#;
    let ast = parse(query).expect("expected to build AST");
    let ast_str = normalize_whitespace(&ast.to_string());

    insta::assert_snapshot!(ast_str, @r"SELECT count(*), CASE WHEN a IS NOT NULL THEN abs(b)::int ELSE $1 END AS c FROM t WHERE a LIKE 'x%' ESCAPE '\' AND b NOT BETWEEN 1 AND 10 AND c IN (1, 2) AND EXISTS (SELECT 1 FROM u) AND TRIM(LEADING 'x' FROM name) || SUBSTRING(name FROM 1 FOR (3)) <> '' AND ts < CURRENT_TIMESTAMP(3)");
}

/// Every clause at once: a CTE, a SELECT using each of its clauses as one
/// branch of a set operation, VALUES as another, the statement tail and
/// OPTION.
#[test]
fn every_clause_in_one_statement() {
    let query = r#"
        WITH recent (id, total) AS (
            SELECT o.id, sum(o.amount) FROM orders AS o WHERE o.ts > $1 GROUP BY o.id
        )
        SELECT DISTINCT c.name, r.total, rank() OVER w AS pos,
            count(*) FILTER (WHERE r.total > 10)
                OVER (PARTITION BY c.region ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
        FROM customers AS c
        INNER JOIN recent AS r ON c.id = r.id
        LEFT JOIN regions USING (region)
        WHERE c.active AND r.total BETWEEN $2 AND $3
        GROUP BY c.name, r.total, c.region
        HAVING count(*) > 1
        WINDOW w AS (ORDER BY r.total DESC NULLS LAST)
        UNION ALL
        SELECT name, 0, 0, 0 FROM archived
        EXCEPT
        VALUES ('x', 1, 2, 3)
        ORDER BY 2 DESC, 1
        LIMIT 10
        OPTION (sql_vdbe_opcode_max = 100)
    "#;
    insta::assert_snapshot!(render(query), @"WITH recent (id, total) AS (SELECT o.id, sum(o.amount) FROM orders AS o WHERE o.ts > $1 GROUP BY o.id) ((SELECT DISTINCT c.name, r.total, rank() OVER w AS pos, count(*) FILTER (WHERE r.total > 10) OVER (PARTITION BY c.region ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM customers AS c INNER JOIN recent AS r ON c.id = r.id LEFT OUTER JOIN regions USING (region) WHERE c.active AND r.total BETWEEN $2 AND $3 GROUP BY c.name, r.total, c.region HAVING count(*) > 1 WINDOW w AS (ORDER BY r.total DESC NULLS LAST)) UNION ALL (SELECT name, 0, 0, 0 FROM archived)) EXCEPT (VALUES ('x', 1, 2, 3)) ORDER BY 2 DESC, 1 ASC LIMIT 10 OPTION(sql_vdbe_opcode_max = 100)");
}

/// A statement in every position one can nest: a CTE body, FROM, the select
/// list, and WHERE and HAVING operands, with set operations inside.
#[test]
fn statements_nested_in_every_position() {
    let query = r#"
        WITH c AS (SELECT a FROM t1 UNION SELECT a FROM t2)
        SELECT (SELECT max(a) FROM c), s.a
        FROM (SELECT a FROM t3 INTERSECT SELECT a FROM t4) AS s
        INNER JOIN c ON s.a = c.a
        WHERE s.a IN (SELECT a FROM t5 EXCEPT SELECT a FROM t6)
            AND EXISTS (SELECT 1 FROM t7 WHERE t7.a = s.a)
            AND s.a > (SELECT min(a) FROM t8)
        GROUP BY s.a
        HAVING sum(s.a) > (SELECT count(*) FROM t9)
    "#;
    insta::assert_snapshot!(render(query), @"WITH c AS ((SELECT a FROM t1) UNION (SELECT a FROM t2)) SELECT (SELECT max(a) FROM c), s.a FROM ((SELECT a FROM t3) INTERSECT (SELECT a FROM t4)) AS s INNER JOIN c ON s.a = c.a WHERE s.a IN ((SELECT a FROM t5) EXCEPT (SELECT a FROM t6)) AND EXISTS (SELECT 1 FROM t7 WHERE t7.a = s.a) AND s.a > (SELECT min(a) FROM t8) GROUP BY s.a HAVING sum(s.a) > (SELECT count(*) FROM t9)");
}
