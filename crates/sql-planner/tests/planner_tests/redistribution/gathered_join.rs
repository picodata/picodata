//! Joins with an input gathered on the router (`ORDER BY .. LIMIT`,
//! `DISTINCT`, an aggregate over a sharded table): the join moves that input
//! next to the other one first, and a subquery of its `ON` gets its Motion
//! from where the joined rows then are, as in the other joins. `t5` is sharded
//! by `a`, `global_t` is global.

use sql::explain::explain_logical;
use sql::helpers::sql_to_ir_without_bind;

fn explain(query: &str) -> String {
    let mut plan = sql_to_ir_without_bind(&format!("EXPLAIN (LOGICAL) {query}"), &[]);
    plan.optimize().unwrap();
    explain_logical(&plan).unwrap()
}

/// The policy of the Motion over the subquery `$0`, if it has one.
fn subquery_motion(plan: &str) -> Option<&str> {
    let (_, body) = plan
        .split_once("subquery $0:\n")
        .unwrap_or_else(|| panic!("no subquery $0:\n{plan}"));
    let line = body.lines().next()?.trim_start();
    line.strip_prefix("motion [policy: ")?.split(", ").next()
}

const LIMIT: &str = "(SELECT a, b FROM t5 ORDER BY b LIMIT 5)";

#[test]
fn on_subquery_of_gathered_join_runs_in_place() {
    let joins = [
        format!("t5 l JOIN {LIMIT} r ON l.a = r.a"),
        "t5 l JOIN (SELECT DISTINCT a, b FROM t5) r ON l.a = r.a".to_string(),
        "(SELECT a, b FROM t5) l JOIN (SELECT a, count(*) b FROM t5 GROUP BY a) r \
         ON l.a = r.a"
            .to_string(),
    ];
    let conditions = [
        "l.a = 1 AND r.b IN (SELECT b FROM t5 WHERE a = 1)",
        "l.a = 1 AND r.b IN (SELECT b FROM global_t)",
        "r.a = 1 AND r.b NOT IN (SELECT b FROM t5 WHERE a = 1)",
        "l.a = 1 AND r.b = (SELECT max(b) FROM t5 WHERE a = 1)",
        "l.a IN (SELECT a FROM t5 WHERE b = 1)",
    ];
    for join in &joins {
        for condition in conditions {
            // The push-down moves the conjuncts into the `ON`, a user writes
            // them there.
            for query in [
                format!("SELECT l.b, r.b FROM {join} WHERE {condition}"),
                format!("SELECT l.b, r.b FROM {join} AND {condition}"),
            ] {
                let plan = explain(&query);
                assert_eq!(subquery_motion(&plan), None, "{query}\n{plan}");
            }
        }
    }
    // The rows of `l` stay on the bucket of `l.a`, as in an inner join.
    let query = format!(
        "SELECT l.b, r.b FROM t5 l LEFT JOIN {LIMIT} r \
         ON l.a = r.a AND l.a IN (SELECT a FROM t5 WHERE b = 1)"
    );
    let plan = explain(&query);
    assert_eq!(subquery_motion(&plan), None, "{query}\n{plan}");
}

#[test]
fn on_subquery_of_gathered_join_moves_to_rows_elsewhere() {
    let by_key = format!("SELECT l.b FROM t5 l JOIN {LIMIT} r ON l.a = r.a WHERE");
    for query in [
        // `r` goes to the bucket of `r.a`, the subquery reads `b`.
        format!("{by_key} r.b IN (SELECT b FROM t5)"),
        // `NOT IN` needs every row of the subquery.
        format!("{by_key} r.b NOT IN (SELECT b FROM t5 WHERE a = 1)"),
        // The pin and the subquery read different buckets.
        format!("{by_key} l.a = 1 AND r.b IN (SELECT b FROM t5 WHERE a = 2)"),
        // A join by a column other than the key copies `r` to every node.
        format!(
            "SELECT l.b FROM t5 l JOIN {LIMIT} r ON l.b = r.b \
             WHERE r.a IN (SELECT a FROM t5 WHERE b = 1)"
        ),
        // Both inputs are gathered: the join runs on the router.
        format!(
            "SELECT l.b FROM {LIMIT} l JOIN (SELECT DISTINCT a, b FROM t5) r \
             ON l.a = r.a WHERE l.a IN (SELECT a FROM t5 WHERE b = 1)"
        ),
    ] {
        let plan = explain(&query);
        assert_eq!(subquery_motion(&plan), Some("full"), "{query}\n{plan}");
    }
}
