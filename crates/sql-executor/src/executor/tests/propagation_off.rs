//! `sql_predicate_propagation` off: the checks of `facts_proof` hold, the
//! facts route what the tree walk alone does not narrow, and propagation on
//! only narrows what a query moves and reads. The module goes with the
//! parameter.

use std::rc::Rc;

use super::facts_proof::{
    bindings, check_dml, check_every_stage, param_count, route_binding, wrap, BASES, DML,
};
use super::single_bucket::LEFT_JOIN_PRESERVED_SIDE;
use crate::executor::bucket_discovery::tests::join_buckets;
use crate::executor::engine::mock::RouterRuntimeMock;
use crate::executor::engine::Router;
use crate::executor::ExecutingQuery;
use crate::ir::bucket::Buckets;
use crate::ir::node::relational::Relational;
use crate::ir::node::Motion;
use crate::ir::options::Options;
use crate::ir::transformation::redistribution::MotionPolicy;
use crate::ir::transformation::with_predicate_propagation;
use crate::ir::types::{DerivedType, UnrestrictedType};
use crate::ir::value::Value;
use crate::test_helpers::ExecutingQueryExt;
use crate::utils::MutexLike;
use sql_frontend::frontend::sql::transform_into_plan;

#[test]
fn facts_proof_keeps_its_promise_on_every_stage() {
    with_predicate_propagation(false, check_every_stage);
}

#[test]
fn facts_proof_keeps_its_promise_on_dml() {
    with_predicate_propagation(false, check_dml);
}

/// What a statement bound to `params` moves, its Full and Segment Motions,
/// and, if it moves nothing, the buckets it reads.
type Route = ((usize, usize), Option<Buckets>);

fn route(coordinator: &RouterRuntimeMock, sql: &str, bindings: &[Vec<Value>]) -> Vec<Route> {
    let types = vec![DerivedType::new(UnrestrictedType::Integer); param_count(sql)];
    let plan = {
        let metadata = coordinator.metadata().lock();
        let mut plan = transform_into_plan(sql, &types, &*metadata).unwrap();
        plan.optimize().unwrap();
        plan
    };
    let mut routes = Vec::with_capacity(bindings.len());
    for params in bindings {
        let mut bound = plan.clone();
        bound
            .bind_statement(params.clone(), Options::default())
            .unwrap();
        let mut query = ExecutingQuery::from_plan(coordinator, bound).unwrap();
        let plan = query.get_exec_plan().get_ir_plan();
        let mut moves = (0, 0);
        for motion in plan.slices().slices().iter().flat_map(|s| s.positions()) {
            match plan.get_relation_node(*motion).unwrap() {
                Relational::Motion(Motion {
                    policy: MotionPolicy::Full,
                    ..
                }) => moves.0 += 1,
                Relational::Motion(Motion {
                    policy: MotionPolicy::Segment(_),
                    ..
                }) => moves.1 += 1,
                _ => {}
            }
        }
        let top = plan.get_top().unwrap();
        let buckets = (moves == (0, 0)).then(|| query.bucket_discovery(top).unwrap());
        routes.push((moves, buckets));
    }
    routes
}

/// Shapes that lost their route when propagation moved a key condition into
/// one operand of a join, and the LEFT JOIN that only propagation routes.
const JOINS: [&str; 5] = [
    "SELECT x.a FROM t5 x JOIN t5 y ON x.a = y.a JOIN t5 z ON y.a = z.a WHERE x.a IN (1, 2)",
    "SELECT x.a FROM t5 x JOIN t5 y ON x.a = y.a JOIN t5 z ON y.a = z.a \
     WHERE x.a = $1 OR x.a = $2",
    "SELECT x.a FROM t5 x JOIN (SELECT a, b FROM t5) y ON x.a = y.a WHERE x.a = $1::int",
    "SELECT x.a FROM t5 x JOIN t3_2 y ON x.b = y.a WHERE x.b = 1 AND x.a = 1",
    LEFT_JOIN_PRESERVED_SIDE,
];

/// With propagation on, each plan must have fewer Full Motions or the same
/// number of Full Motions and no more Segment Motions. If both plans have
/// zero Full and Segment Motions, the buckets read with propagation on
/// must be a subset of those read with it off.
#[test]
fn propagation_only_narrows() {
    let coordinator = RouterRuntimeMock::new();
    let mut failures = Vec::new();
    let mut narrowed = 0;
    let statements = BASES
        .iter()
        .flat_map(|base| wrap(base))
        .chain(DML.iter().chain(&JOINS).map(ToString::to_string));
    for sql in statements {
        let bindings = bindings(param_count(&sql));
        let on = with_predicate_propagation(true, || route(&coordinator, &sql, &bindings));
        let off = with_predicate_propagation(false, || route(&coordinator, &sql, &bindings));
        for ((params, on), off) in bindings.iter().zip(on).zip(off) {
            let narrower = match (&on.1, &off.1) {
                (Some(on), Some(off)) => &on.disjunct(off) == off,
                _ => true,
            };
            if on.0 > off.0 || !narrower {
                failures.push(format!("{sql} {params:?}: on {on:?}, off {off:?}"));
            } else if on != off {
                narrowed += 1;
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert!(narrowed > 0, "both modes route every statement alike");
}

/// A lost witness is found where the tree walk alone does not narrow the
/// route: `x.a = x.b` keeps the pin of `x.a` out of the walk's reach. With
/// propagation on, enrichment writes the pin into the filter, where the walk
/// sees it.
#[test]
fn lost_witness_fails_instead_of_running_wider() {
    let sql = "SELECT x.a FROM t5 x JOIN t5 y ON x.a = y.a WHERE x.a = x.b AND x.b = 1";
    let coordinator = RouterRuntimeMock::new();
    let mut plan = with_predicate_propagation(false, || {
        let metadata = coordinator.metadata().lock();
        let mut plan = transform_into_plan(sql, &[], &*metadata).unwrap();
        plan.optimize_statement().unwrap();
        plan
    });
    plan.bind_statement(vec![], Options::default()).unwrap();
    let mut checked = 0;
    route_binding(&coordinator, plan.clone(), true, &mut checked).unwrap();

    assert!(!plan.facts_proof.routes.is_empty());
    Rc::make_mut(&mut plan.facts_proof).routes.clear();
    let error = route_binding(&coordinator, plan, true, &mut checked).unwrap_err();
    assert!(
        error.contains("proven single-node by the planner"),
        "{error}"
    );
}

/// The inputs of a node that AddMotions keeps on one bucket are checked
/// together, not only each on its own: with the witness of one input
/// distorted to the bucket of 2, each still reads one bucket, but not the
/// same one. `b = 1 AND a = b` keeps the pin of `a` out of the walk's reach.
/// EXCEPT is routed by its left input alone, so it is not checked so; a
/// pinned SELECT without FROM has a check of its own. With propagation on,
/// enrichment writes the pin into the filter, where the walk sees it.
#[test]
fn inputs_split_by_a_distorted_witness_fail() {
    use crate::ir::bucket::facts_route::{FactsRoute, FactsRoutePart};

    const PIN: &str = "SELECT a FROM t5 WHERE b = 1 AND a = b";
    const COUNT: &str = "SELECT count(*) FROM t5 WHERE b = 1 AND a = b";
    let queries = [
        format!("{PIN} UNION {PIN}"),
        format!("{COUNT} UNION ALL {COUNT}"),
        format!("{PIN} UNION {PIN} UNION {PIN}"),
    ];
    let coordinator = RouterRuntimeMock::new();
    for sql in &queries {
        let mut plan = with_predicate_propagation(false, || {
            let metadata = coordinator.metadata().lock();
            let mut plan = transform_into_plan(sql, &[], &*metadata).unwrap();
            plan.optimize_statement().unwrap();
            plan
        });
        plan.bind_statement(vec![], Options::default()).unwrap();
        let mut checked = 0;
        route_binding(&coordinator, plan.clone(), true, &mut checked).unwrap();

        let proof = Rc::make_mut(&mut plan.facts_proof);
        let host = *proof.routes.keys().next().unwrap();
        proof.routes.insert(
            host,
            vec![FactsRoute::Key(vec![FactsRoutePart::Value(Value::from(2))])],
        );
        let error = route_binding(&coordinator, plan, true, &mut checked).unwrap_err();
        assert!(
            error.contains("proven single-node by the planner"),
            "{sql}: {error}"
        );
    }
}

/// The facts of the preserved side of a LEFT JOIN stop at the join, so the
/// Motion of `single_bucket::left_join_preserved_side_pins_bucket` stays.
#[test]
fn left_join_preserved_side_keeps_motion() {
    let coordinator = RouterRuntimeMock::new();
    let query = with_predicate_propagation(false, || {
        ExecutingQuery::from_text_and_params(&coordinator, LEFT_JOIN_PRESERVED_SIDE, vec![])
    })
    .unwrap();
    let slices = query.get_exec_plan().get_ir_plan().slices().slices();
    assert!(!slices.is_empty(), "a Motion expected");
}

/// The condition folds in the join's `ON`; with propagation, an INNER join's
/// parameter check moves above the join (see `enrich_markers` of
/// `bucket_discovery`).
#[test]
fn folded_join_condition() {
    let inner = r#"SELECT a."id" FROM "test_space" AS a JOIN "test_space_hist" AS b ON "#;
    let left = r#"SELECT a."id" FROM "test_space" AS a LEFT JOIN "test_space_hist" AS b ON "#;
    let cases = [
        ("false", vec![], Value::Boolean(false)),
        (
            r#"a."id" = b."id" AND $1 = 1"#,
            vec![Value::from(2)],
            Value::Boolean(false),
        ),
    ];
    with_predicate_propagation(false, || {
        for (condition, params, folded) in cases {
            let sql = format!("{inner}{condition}");
            let buckets = join_buckets(&sql, params.clone(), &folded);
            assert_eq!(Buckets::new_empty(), buckets, "{sql}");
            // A LEFT JOIN keeps its left side whatever the condition.
            let sql = format!("{left}{condition}");
            let buckets = join_buckets(&sql, params, &folded);
            assert_eq!(Buckets::All, buckets, "{sql}");
        }
    });
}

/// ON NULL remains NULL for both join kinds.
#[test]
fn null_join_condition() {
    with_predicate_propagation(false, || {
        let sql = r#"SELECT a."id" FROM "test_space" AS a JOIN "test_space_hist" AS b ON null"#;
        assert_eq!(
            Buckets::new_empty(),
            join_buckets(sql, vec![], &Value::Null)
        );
        let sql =
            r#"SELECT a."id" FROM "test_space" AS a LEFT JOIN "test_space_hist" AS b ON null"#;
        assert_eq!(Buckets::All, join_buckets(sql, vec![], &Value::Null));
    });
}
