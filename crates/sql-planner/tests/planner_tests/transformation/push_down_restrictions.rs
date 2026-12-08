use std::collections::HashSet;

use insta::assert_snapshot;
use sql::explain::ir::LogicalExplain;
use sql::helpers::sql_to_ir_without_bind;
use sql::ir::expression::VolatilityType;
use sql::ir::node::expression::{Expression, MutExpression};
use sql::ir::node::relational::Relational;
use sql::ir::node::{
    Join, NodeId, Projection, ScalarFunction, ScanRelation, Selection, SubQueryReference,
};
use sql::ir::transformation::{PlanningState, Stage};
use sql::ir::tree::traversal::{NodeIter, PostOrder};
use sql::ir::types::{DerivedType, UnrestrictedType};
use sql::ir::Plan;

/// Run every pass before the push-down over `plan`, then the push-down
/// itself, stopping after push-down. Checks the result is
/// consistent and a second run changes nothing.
fn push_down(mut plan: Plan) -> Plan {
    let top = plan.get_top().unwrap();
    let mut state = plan
        .optimize_before(top, Stage::PushDownRestrictions)
        .unwrap();
    plan.push_down_restrictions(top, &mut state).unwrap();
    assert_restrictions_are_fresh(&plan, top, &state);
    assert_selections_keep_input_classes(&plan, top, &state);
    assert_subquery_lists_match_conditions(&plan, top);
    assert_rerun_changes_nothing(&plan, top, &state);
    plan
}

/// [`push_down`] over the plan of `query`.
fn run_push_down(query: &str) -> Plan {
    push_down(sql_to_ir_without_bind(query, &[]))
}

/// The stored restrictions equal a full rebuild over `top`.
#[track_caller]
fn assert_restrictions_are_fresh(plan: &Plan, top: NodeId, state: &PlanningState) {
    let mut fresh = PlanningState::default();
    plan.clone()
        .analyze_restrictions_in_subtree(top, &mut fresh)
        .unwrap();
    assert_eq!(state.restrictions, fresh.restrictions, "stale restrictions");
}

/// Every `Selection` passes its input's equality classes through unchanged,
/// the new ones included.
#[track_caller]
fn assert_selections_keep_input_classes(plan: &Plan, top: NodeId, state: &PlanningState) {
    let facts = state.facts.as_ref().expect("facts are analyzed");
    for id in rel_nodes(plan, top) {
        let Relational::Selection(Selection { child, .. }) = plan.get_relation_node(id).unwrap()
        else {
            continue;
        };
        for pos in 0..plan.columns_len(id).unwrap() {
            assert_eq!(
                facts.class_of_slot(id, pos),
                facts.class_of_slot(*child, pos),
                "classes of {id:?} and its input differ at {pos}"
            );
        }
    }
}

/// Every `Selection` and `Join` lists exactly the subqueries its condition
/// references, each once.
#[track_caller]
fn assert_subquery_lists_match_conditions(plan: &Plan, top: NodeId) {
    let key = |id: &NodeId| (id.arena_type(), id.offset());
    for id in rel_nodes(plan, top) {
        let rel = plan.get_relation_node(id).unwrap();
        let condition = match rel {
            Relational::Selection(Selection { filter, .. }) => *filter,
            Relational::Join(Join { condition, .. }) => *condition,
            _ => continue,
        };
        let mut referenced: Vec<NodeId> = Vec::new();
        for ref_id in plan.get_sq_refs_from_subtree(condition).unwrap() {
            let Expression::SubQueryReference(SubQueryReference { rel_id, .. }) =
                plan.get_expression_node(ref_id).unwrap()
            else {
                unreachable!();
            };
            if !referenced.contains(rel_id) {
                referenced.push(*rel_id);
            }
        }
        let mut listed: Vec<NodeId> = rel.subqueries().to_vec();
        let len = listed.len();
        listed.sort_unstable_by_key(key);
        listed.dedup();
        assert_eq!(listed.len(), len, "{id:?} lists a subquery twice");
        referenced.sort_unstable_by_key(key);
        assert_eq!(listed, referenced, "stale subqueries of {id:?}");
    }
}

/// A second push-down moves no clause and leaves the restrictions as they are.
#[track_caller]
fn assert_rerun_changes_nothing(plan: &Plan, top: NodeId, state: &PlanningState) {
    let mut again = plan.clone();
    let mut again_state = state.clone();
    again.push_down_restrictions(top, &mut again_state).unwrap();
    assert_eq!(logical(&again), logical(plan), "rerun moved a clause");
    assert_eq!(
        again_state.restrictions, state.restrictions,
        "rerun changed restrictions"
    );
}

fn logical(plan: &Plan) -> String {
    let top = plan.get_top().unwrap();
    LogicalExplain::new(plan, top).unwrap().to_string()
}

/// The relational nodes under `root`, subquery bodies included, each once
/// however many parents it has.
fn rel_nodes(plan: &Plan, root: NodeId) -> Vec<NodeId> {
    let mut seen = HashSet::new();
    let mut nodes = Vec::new();
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        if seen.insert(id) {
            nodes.push(id);
            stack.extend(plan.nodes.rel_iter(id));
        }
    }
    nodes
}

fn scans_alias(plan: &Plan, body: NodeId, alias: &str) -> bool {
    rel_nodes(plan, body).into_iter().any(|id| {
        matches!(
            plan.get_relation_node(id).unwrap(),
            Relational::ScanRelation(ScanRelation { alias: Some(scan), .. }) if scan == alias
        )
    })
}

/// The only node listing a subquery that scans `alias`, and that subquery.
/// Fails if no node or more than one (owner, subquery) pair matches.
#[track_caller]
fn listed_body(plan: &Plan, alias: &str) -> (NodeId, NodeId) {
    let top = plan.get_top().unwrap();
    let mut found = Vec::new();
    for owner in rel_nodes(plan, top) {
        for subquery in plan.get_relation_node(owner).unwrap().subqueries().iter() {
            if scans_alias(plan, *subquery, alias) {
                found.push((owner, *subquery));
            }
        }
    }
    match found[..] {
        [one] => one,
        [] => panic!("no node lists a subquery over {alias}"),
        _ => panic!("several (owner, subquery) pairs over {alias}: {found:?}"),
    }
}

fn subqueries_of(plan: &Plan, owner: NodeId) -> Vec<NodeId> {
    plan.get_relation_node(owner).unwrap().subqueries().to_vec()
}

/// The `WHERE` of the outermost query: the Selection under the top projection.
fn top_where(plan: &Plan) -> NodeId {
    let top = plan.get_top().unwrap();
    let Relational::Projection(Projection {
        child: Some(child), ..
    }) = plan.get_relation_node(top).unwrap()
    else {
        panic!("the top is a projection");
    };
    assert!(matches!(
        plan.get_relation_node(*child).unwrap(),
        Relational::Selection(_)
    ));
    *child
}

#[test]
fn an_or_over_one_join_operand_enters_the_on() {
    // The OR reads `t` only. It moves into the empty ON of the inner join;
    // AddMotions takes it below a Motion over `t`, if one is added.
    let plan =
        run_push_down(r#"SELECT * FROM "t" JOIN "t2" ON true WHERE "t"."b" = 1 OR "t"."c" = 2"#);
    assert_snapshot!(logical(&plan), @"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (t.b::int = 1::int or t.c::int = 2::int)
        scan t
        scan t2
    ");
}

#[test]
fn an_or_over_both_join_operands_enters_the_on() {
    // The OR becomes a join clause in the empty ON of the inner join.
    let plan =
        run_push_down(r#"SELECT * FROM "t" JOIN "t2" ON true WHERE "t"."b" = 1 OR "t2"."f" = 2"#);
    assert_snapshot!(logical(&plan), @"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (t.b::int = 1::int or t2.f::int = 2::int)
        scan t
        scan t2
    ");
}

#[test]
fn an_or_takes_a_place_only_alone() {
    // DNF multiplies the branches of the conjuncts of one condition, so an OR
    // goes only to a place with no conjunct, and nothing joins an OR: each
    // stays here.
    for query in [
        r#"SELECT * FROM "t" JOIN "t2" ON "t"."a" = "t2"."e" WHERE "t"."b" = 1 OR "t"."c" = 2"#,
        r#"SELECT * FROM (SELECT * FROM "t" WHERE "d" > 0) AS "s"
           WHERE "s"."b" = 1 OR "s"."c" = 2"#,
        r#"SELECT * FROM (SELECT * FROM "t" WHERE "b" = 1 OR "c" = 2) AS "s"
           WHERE "s"."d" > 0"#,
    ] {
        let before = logical(&sql_to_ir_without_bind(query, &[]));
        assert_eq!(logical(&run_push_down(query)), before, "{query}");
    }
}

#[test]
fn ors_of_two_owners_share_no_place() {
    // Both ORs would go to the empty filter over `t`: the one of the inner
    // WHERE does, the outer one stays.
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM (SELECT * FROM "t") AS "u"
                          WHERE "u"."b" = 1 OR "u"."c" = 2) AS "s"
           WHERE "s"."d" = 3 OR "s"."a" = 4"#,
    );
    assert_snapshot!(logical(&plan), @"
    projection (s.a::int -> a, s.b::int -> b, s.c::int -> c, s.d::int -> d)
      selection (s.d::int = 3::int or s.a::int = 4::int)
        scan s
          projection (u.a::int -> a, u.b::int -> b, u.c::int -> c, u.d::int -> d)
            scan u
              projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
                selection (t.b::int = 1::int or t.c::int = 2::int)
                  scan t
    ");
}

#[test]
fn a_one_sided_or_stays_in_the_on() {
    // The OR reads `t2` only, and the INNER ON already filters that operand.
    let plan = run_push_down(
        r#"SELECT * FROM "t" JOIN "t2" ON "t"."a" = "t2"."e" AND ("t2"."f" = 1 OR "t2"."g" = 2)"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on ((t.a::int = t2.e::int and (t2.f::int = 1::int or t2.g::int = 2::int)))
        scan t
        scan t2
    ");
}

#[test]
fn an_or_shares_no_place_with_other_conjuncts() {
    // Both ORs and the comparison read `t` only. An OR takes a place only
    // alone, and the first OR alone in the ON would be checked after the later
    // conjuncts on `t`, which it may guard: all stay.
    let plan = run_push_down(
        r#"SELECT * FROM "t" JOIN "t2" ON true
           WHERE ("t"."b" = 1 OR "t"."c" = 2) AND ("t"."d" = 3 OR "t"."b" = 4) AND "t"."c" > 5"#,
    );
    assert_snapshot!(logical(&plan), @"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      selection (((t.b::int = 1::int or t.c::int = 2::int) and (t.d::int = 3::int or t.b::int = 4::int) and t.c::int > 5::int))
        join on (true::bool)
          scan t
          scan t2
    ");
}

#[test]
fn an_existing_selection_is_reused() {
    // The subquery already filters `t`: the comparison joins that filter.
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM "t" WHERE "d" > 0) AS "s"
           WHERE "s"."b" > 1"#,
    );
    assert_snapshot!(logical(&plan), @"
    projection (s.a::int -> a, s.b::int -> b, s.c::int -> c, s.d::int -> d)
      scan s
        projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
          selection ((t.d::int > 0::int and t.b::int > 1::int))
            scan t
    ");
}

#[test]
fn a_bare_projection_remaps_the_column_positions() {
    // `x` and `y` are `c` and `a` below the projection: the moved OR reads
    // them at their positions in `t`.
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT "c" AS "x", "a" AS "y" FROM "t") AS "s" JOIN "t2" ON true
           WHERE "s"."x" = 1 OR "s"."y" = 2"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (s.x::int -> x, s.y::int -> y, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (true::bool)
        scan s
          projection (t.c::int -> x, t.a::int -> y)
            selection (t.c::int = 1::int or t.a::int = 2::int)
              scan t
        scan t2
    ");
}

#[test]
fn a_computed_column_keeps_the_or_in_the_on() {
    // `x` is `a + 1`: the OR cannot enter the subquery, so the ON of the join
    // hosts it.
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT "a" + 1 AS "x", "b" FROM "t") AS "s" JOIN "t2" ON true
           WHERE "s"."x" = 1 OR "s"."b" = 2"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (s.x::int -> x, s.b::int -> b, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (s.x::int = 1::int or s.b::int = 2::int)
        scan s
          projection (t.a::int + 1::int -> x, t.b::int -> b)
            scan t
        scan t2
    ");
}

#[test]
fn an_or_over_the_preserved_side_stays_above_a_left_join() {
    // The WHERE right above a LEFT JOIN already filters its preserved side;
    // AddMotions takes it below a Motion over that side, if one is added.
    let plan = run_push_down(
        r#"SELECT * FROM "t" LEFT JOIN "t2" ON "t"."a" = "t2"."e"
           WHERE "t"."b" = 1 OR "t"."c" IS NULL"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      selection (t.b::int = 1::int or t.c::int is null)
        left join on (t.a::int = t2.e::int)
          scan t
          scan t2
    ");
}

#[test]
fn an_or_over_the_nullable_side_stays_above_a_left_join() {
    // Pushing this OR into the right input could remove all matches for a
    // left row. The LEFT JOIN would then emit a null-extended row, whereas
    // the original WHERE rejects the matching rows with f neither 1 nor NULL.
    let plan = run_push_down(
        r#"SELECT * FROM "t" LEFT JOIN "t2" ON "t"."a" = "t2"."e"
           WHERE "t2"."f" = 1 OR "t2"."f" IS NULL"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      selection (t2.f::int = 1::int or t2.f::int is null)
        left join on (t.a::int = t2.e::int)
          scan t
          scan t2
    ");
}

#[test]
fn an_or_over_both_sides_of_a_left_join_stays_above_it() {
    let plan = run_push_down(
        r#"SELECT * FROM "t" LEFT JOIN "t2" ON "t"."a" = "t2"."e"
           WHERE "t"."b" = 1 OR "t2"."f" IS NULL"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      selection (t.b::int = 1::int or t2.f::int is null)
        left join on (t.a::int = t2.e::int)
          scan t
          scan t2
    ");
}

#[test]
fn an_aggregate_is_not_crossed() {
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT "b", count(*) AS "n" FROM "t" GROUP BY "b") AS "s"
           WHERE "s"."b" = 1 OR "s"."b" = 2"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (s.b::int -> b, s.n::int -> n)
      selection (s.b::int = 1::int or s.b::int = 2::int)
        scan s
          projection (t.b::int -> b, count(*)::int -> n)
            group by (t.b::int)
              scan t
    ");
}

#[test]
fn a_limit_is_not_crossed() {
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT "a", "b" FROM "t" LIMIT 10) AS "s"
           WHERE "s"."a" = 1 OR "s"."b" = 2"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (s.a::int -> a, s.b::int -> b)
      selection (s.a::int = 1::int or s.b::int = 2::int)
        scan s
          limit 10
            projection (t.a::int -> a, t.b::int -> b)
              scan t
    ");
}

#[test]
fn a_union_is_not_crossed() {
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT "a", "b" FROM "t" UNION ALL SELECT "e", "f" FROM "t2") AS "s"
           WHERE "s"."a" = 1 OR "s"."b" = 2"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (s.a::int -> a, s.b::int -> b)
      selection (s.a::int = 1::int or s.b::int = 2::int)
        scan s
          union all
            projection (t.a::int -> a, t.b::int -> b)
              scan t
            projection (t2.e::int -> e, t2.f::int -> f)
              scan t2
    ");
}

#[test]
fn an_or_with_an_in_subquery_moves_with_its_subquery() {
    // The subquery is uncorrelated: the OR's columns pick `t`, and the `IN`
    // body moves with it. The second OR stays: two ORs share no place.
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM "t") AS "t" JOIN "t2" ON true
           WHERE ("t"."b" = 1 OR "t"."a" IN (SELECT "e" FROM "t2" AS "x" WHERE "x"."f" = 1 OR "x"."g" = 2))
             AND ("t"."c" = 1 OR "t"."d" = 2)"#,
    );
    assert_snapshot!(logical(&plan), @"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      selection (t.c::int = 1::int or t.d::int = 2::int)
        join on (true::bool)
          scan t
            projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
              selection (t.b::int = 1::int or t.a::int in ROW($0))
                scan t
          scan t2
    subquery $0:
      scan
        projection (x.e::int -> e)
          selection (x.f::int = 1::int or x.g::int = 2::int)
            scan t2 -> x
    ");
}

#[test]
fn a_shared_cte_body_is_not_changed_for_one_consumer() {
    let plan = run_push_down(
        r#"WITH "c" AS (SELECT "a", "b" FROM "t")
           SELECT * FROM "c" AS "c1" JOIN "c" AS "c2" ON true
           WHERE "c1"."a" = 1 OR "c1"."b" = 2"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (c1.a::int -> a, c1.b::int -> b, c2.a::int -> a, c2.b::int -> b)
      join on (c1.a::int = 1::int or c1.b::int = 2::int)
        scan cte c1($0)
        scan cte c2($0)
    subquery $0:
      projection (t.a::int -> a, t.b::int -> b)
        scan t
    ");
}

#[test]
fn an_inner_join_operand_takes_the_or_in_its_own_on() {
    // An operand that is itself a join cannot be wrapped, so an OR over both
    // operands of the lower join lands in that join's ON.
    let plan = run_push_down(
        r#"SELECT * FROM "t" JOIN "t2" ON true JOIN "t2" AS "x"
           ON "t"."b" = 1 OR "t2"."f" = 2"#,
    );
    assert_snapshot!(logical(&plan), @"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h, x.e::int -> e, x.f::int -> f, x.g::int -> g, x.h::int -> h)
      join on (true::bool)
        join on (t.b::int = 1::int or t2.f::int = 2::int)
          scan t
          scan t2
        scan t2 -> x
    ");
}

#[test]
fn an_unsupported_wrap_over_a_left_join_keeps_the_clause_in_place() {
    // The OR needs both operands of the LEFT JOIN, whose ON never hosts it,
    // and the LEFT JOIN cannot be wrapped: it stays in the upper ON.
    let plan = run_push_down(
        r#"SELECT * FROM "t" LEFT JOIN "t2" ON "t"."a" = "t2"."e" JOIN "t2" AS "x"
           ON "t"."b" = 1 OR "t2"."f" = 2"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h, x.e::int -> e, x.f::int -> f, x.g::int -> g, x.h::int -> h)
      join on (t.b::int = 1::int or t2.f::int = 2::int)
        left join on (t.a::int = t2.e::int)
          scan t
          scan t2
        scan t2 -> x
    ");
}

#[test]
fn a_clause_without_columns_stays() {
    let plan = push_down(sql_to_ir_without_bind(
        r#"SELECT * FROM "t" JOIN "t2" ON true WHERE $1 = 1 OR $2 = 2"#,
        &[DerivedType::new(UnrestrictedType::Integer); 2],
    ));
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      selection ($1::int = 1::int or $2::int = 2::int)
        join on (true::bool)
          scan t
          scan t2
    ");
}

#[test]
fn an_or_descends_through_a_passthrough_subquery_stack() {
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM (SELECT "a", "b" FROM "t") AS "u") AS "s"
           JOIN "t2" ON "s"."a" = "t2"."e"
           WHERE "s"."a" = 1 OR "s"."b" = 2"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (s.a::int -> a, s.b::int -> b, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (s.a::int = t2.e::int)
        scan s
          projection (u.a::int -> a, u.b::int -> b)
            scan u
              projection (t.a::int -> a, t.b::int -> b)
                selection (t.a::int = 1::int or t.b::int = 2::int)
                  scan t
        scan t2
    ");
}

#[test]
fn each_filter_of_a_nested_chain_lands_as_if_walked_alone() {
    // The walks of the filters below have passed the edges the ones above
    // go through: they take their landings. `a > 2` goes down to the scan,
    // `a > 3` reads `a + 1` and stays, `a > 4` stops there too, and `b > 5`
    // stays behind it, as `a > 4` may guard it.
    let plan = run_push_down(
        r#"SELECT "a" FROM (
             SELECT "a", "b" FROM (
               SELECT "a" + 1 AS "a", "b" FROM (
                 SELECT "a", "b" FROM (SELECT "a", "b" FROM "t") AS "u0" WHERE "a" > 1
               ) AS "u1" WHERE "a" > 2
             ) AS "u2" WHERE "a" > 3
           ) AS "u3" WHERE "a" > 4 AND "b" > 5"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (u3.a::int -> a)
      scan u3
        projection (u2.a::int -> a, u2.b::int -> b)
          selection ((u2.a::int > 3::int and u2.a::int > 4::int and u2.b::int > 5::int))
            scan u2
              projection (u1.a::int + 1::int -> a, u1.b::int -> b)
                scan u1
                  projection (u0.a::int -> a, u0.b::int -> b)
                    scan u0
                      projection (t.a::int -> a, t.b::int -> b)
                        selection ((t.a::int > 1::int and t.a::int > 2::int))
                          scan t
    ");
}

#[test]
fn each_two_column_filter_of_a_nested_chain_lands_as_if_walked_alone() {
    // A filter of two columns takes the landing of the one below it too.
    let plan = run_push_down(
        r#"SELECT "a" FROM (
             SELECT "a", "b" FROM (SELECT "a", "b" FROM "t") AS "u0" WHERE "a" < "b"
           ) AS "u1" WHERE "a" <> "b""#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (u1.a::int -> a)
      scan u1
        projection (u0.a::int -> a, u0.b::int -> b)
          scan u0
            projection (t.a::int -> a, t.b::int -> b)
              selection ((t.a::int < t.b::int and t.a::int <> t.b::int))
                scan t
    ");
}

#[test]
fn a_scalar_subquery_with_an_aggregate_moves_with_its_clause() {
    // The aggregate is inside the body, not in the moved clause.
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM "t") AS "t" JOIN "t2" ON true
           WHERE "t"."b" = (SELECT max("e") FROM "t2" AS "x") OR "t"."c" = 1"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (true::bool)
        scan t
          projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
            selection (t.b::int = ROW($0) or t.c::int = 1::int)
              scan t
        scan t2
    subquery $0:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

#[test]
fn two_subqueries_of_one_or_move_together() {
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM "t") AS "t" JOIN "t2" ON true
           WHERE "t"."a" IN (SELECT "e" FROM "t2" AS "x") OR "t"."b" IN (SELECT "f" FROM "t2" AS "y")"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (true::bool)
        scan t
          projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
            selection (t.a::int in ROW($1) or t.b::int in ROW($0))
              scan t
        scan t2
    subquery $0:
      scan
        projection (y.f::int -> f)
          scan t2 -> y
    subquery $1:
      scan
        projection (x.e::int -> e)
          scan t2 -> x
    ");
}

#[test]
fn one_body_of_a_not_in_is_listed_once_at_its_new_owner() {
    // `NOT IN` states its subquery once per value in one conjunct that reads
    // `t` only: the new filter lists the body once.
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM "t") AS "t" JOIN "t2" ON true
           WHERE NOT ((SELECT max("e") FROM "t2" AS "x") IN ("t"."a", "t"."b"))"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (true::bool)
        scan t
          projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
            selection (not ROW($0) in ROW(t.a::int, t.b::int))
              scan t
        scan t2
    subquery $0:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

#[test]
fn a_subquery_clause_joins_an_existing_selection() {
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM "t" WHERE "d" > 0) AS "s"
           WHERE "s"."b" IN (SELECT "e" FROM "t2")"#,
    );
    assert_snapshot!(logical(&plan), @"
    projection (s.a::int -> a, s.b::int -> b, s.c::int -> c, s.d::int -> d)
      scan s
        projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
          selection ((t.d::int > 0::int and t.b::int in ROW($0)))
            scan t
    subquery $0:
      scan
        projection (t2.e::int -> e)
          scan t2
    ");
}

#[test]
fn a_subquery_clause_over_both_operands_enters_the_on() {
    // The clause moves into the ON of the inner join with its subquery.
    let plan = run_push_down(
        r#"SELECT * FROM "t" JOIN "t2" ON "t"."a" = "t2"."e"
           WHERE "t"."b" + "t2"."f" IN (SELECT "e" FROM "t2" AS "x")"#,
    );
    assert_snapshot!(logical(&plan), @"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on ((t.a::int = t2.e::int and t.b::int + t2.f::int in ROW($0)))
        scan t
        scan t2
    subquery $0:
      scan
        projection (x.e::int -> e)
          scan t2 -> x
    ");
}

#[test]
fn a_body_shared_across_join_operands_enters_the_on() {
    // `NOT IN` over a subquery is one conjunct and reads the two operands: it
    // moves into the ON of the inner join, with the body.
    let plan = run_push_down(
        r#"SELECT * FROM "t" JOIN "t2" ON true
           WHERE NOT ((SELECT max("e") FROM "t2" AS "x") IN ("t"."a", "t2"."f"))"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (not (ROW($0) = t.a::int or ROW($0) = t2.f::int))
        scan t
        scan t2
    subquery $0:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

#[test]
fn a_body_kept_by_a_remaining_conjunct_does_not_move() {
    // `$0 <> t2.f` reads the nullable side and stays above the LEFT JOIN, so
    // `$0 <> t.a`, which could descend alone, stays with it.
    let plan = run_push_down(
        r#"SELECT * FROM "t" LEFT JOIN "t2" ON "t"."a" = "t2"."e"
           WHERE NOT ((SELECT max("e") FROM "t2" AS "x") IN ("t"."a", "t2"."f"))"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      selection (not ROW($0) in ROW(t.a::int, t2.f::int))
        left join on (t.a::int = t2.e::int)
          scan t
          scan t2
    subquery $0:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

#[test]
fn the_old_owner_keeps_only_the_subqueries_it_still_references() {
    // The first conjunct leaves with its body; the second stays above the
    // LEFT JOIN with its own.
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM "t") AS "t" LEFT JOIN "t2" ON "t"."a" = "t2"."e"
           WHERE "t"."b" IN (SELECT "e" FROM "t2" AS "x")
             AND ("t2"."f" IN (SELECT "f" FROM "t2" AS "y") OR "t2"."f" IS NULL)"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      selection (t2.f::int in ROW($1) or t2.f::int is null)
        left join on (t.a::int = t2.e::int)
          scan t
            projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
              selection (t.b::int in ROW($0))
                scan t
          scan t2
    subquery $0:
      scan
        projection (x.e::int -> e)
          scan t2 -> x
    subquery $1:
      scan
        projection (y.f::int -> f)
          scan t2 -> y
    ");
}

#[test]
fn a_moved_subquery_gets_its_motion_at_the_new_owner() {
    // The full pipeline: the body is covered by a motion under the filter
    // it moved to.
    let mut plan = sql_to_ir_without_bind(
        r#"SELECT * FROM (SELECT * FROM "t") AS "t" JOIN "t2" ON "t"."a" = "t2"."e"
           WHERE "t"."b" IN (SELECT "e" FROM "t2" AS "x") OR "t"."c" = 1"#,
        &[],
    );
    plan.optimize().unwrap();
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (t.a::int = t2.e::int)
        scan t
          projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
            selection (t.b::int in ROW($0) or t.c::int = 1::int)
              scan t
        motion [policy: full, program: ReshardIfNeeded]
          projection (t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h, t2.bucket_id::int -> bucket_id)
            scan t2
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (x.e::int -> e)
            scan t2 -> x
    ");
}

#[test]
fn a_component_descends_to_the_lower_join_that_first_needs_both_sides() {
    // Through the upper INNER JOIN, the subquery and its projection to the lower
    // join, whose ON is the first place that sees both `t` and `t2`.
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM "t" JOIN "t2" ON "t"."a" = "t2"."e") AS "s"
           JOIN "t2" AS "z" ON true
           WHERE NOT ((SELECT max("e") FROM "t2" AS "x") IN ("s"."b", "s"."f"))"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (s.a::int -> a, s.b::int -> b, s.c::int -> c, s.d::int -> d, s.e::int -> e, s.f::int -> f, s.g::int -> g, s.h::int -> h, z.e::int -> e, z.f::int -> f, z.g::int -> g, z.h::int -> h)
      join on (true::bool)
        scan s
          projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
            join on ((t.a::int = t2.e::int and not (ROW($0) = t.b::int or ROW($0) = t2.f::int)))
              scan t
              scan t2
        scan t2 -> z
    subquery $0:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

#[test]
fn a_component_over_one_join_operand_descends_below_the_join() {
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM "t") AS "s" JOIN "t2" ON true
           WHERE NOT ((SELECT max("e") FROM "t2" AS "x") IN ("s"."a", "s"."b"))"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (s.a::int -> a, s.b::int -> b, s.c::int -> c, s.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (true::bool)
        scan s
          projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
            selection (not ROW($0) in ROW(t.a::int, t.b::int))
              scan t
        scan t2
    subquery $0:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

#[test]
fn a_component_stops_at_the_last_place_common_to_its_conjuncts() {
    // `NOT IN` reads `s.b` and `z.f`: it stops at the upper join, the deepest
    // place that sees both, and moves into its ON.
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM "t" JOIN "t2" ON "t"."a" = "t2"."e") AS "s"
           JOIN "t2" AS "z" ON true
           WHERE NOT ((SELECT max("e") FROM "t2" AS "x") IN ("s"."b", "z"."f"))"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (s.a::int -> a, s.b::int -> b, s.c::int -> c, s.d::int -> d, s.e::int -> e, s.f::int -> f, s.g::int -> g, s.h::int -> h, z.e::int -> e, z.f::int -> f, z.g::int -> g, z.h::int -> h)
      join on (not (ROW($0) = s.b::int or ROW($0) = z.f::int))
        scan s
          projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
            join on (t.a::int = t2.e::int)
              scan t
              scan t2
        scan t2 -> z
    subquery $0:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

#[test]
fn a_constant_in_a_not_in_list_moves_with_it() {
    // `10` in the list reads no column: the `NOT IN` moves by `t.a`.
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM "t") AS "t" JOIN "t2" ON true
           WHERE NOT ((SELECT max("e") FROM "t2" AS "x") IN ("t"."a", 10))"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (true::bool)
        scan t
          projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
            selection (not ROW($0) in ROW(t.a::int, 10::int))
              scan t
        scan t2
    subquery $0:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

#[test]
fn a_column_less_component_stays() {
    let plan = run_push_down(
        r#"SELECT * FROM "t" JOIN "t2" ON true
           WHERE NOT ((SELECT max("e") FROM "t2" AS "x") IN (1, 10))"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      selection (not ROW($0) in ROW(1::int, 10::int))
        join on (true::bool)
          scan t
          scan t2
    subquery $0:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

#[test]
fn a_not_in_list_component_moves_whole_into_the_on() {
    // `NOT (x IN (b, c, f))` stays one conjunct over the body `x`; it reads
    // `t2`, so it stops at the join and moves into its ON.
    let plan = run_push_down(
        r#"SELECT * FROM "t" JOIN "t2" ON "t"."a" = "t2"."e"
           WHERE NOT ((SELECT max("e") FROM "t2" AS "x") IN ("t"."b", "t"."c", "t2"."f"))"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on ((t.a::int = t2.e::int and not (ROW($0) = t.b::int or ROW($0) = t.c::int or ROW($0) = t2.f::int)))
        scan t
        scan t2
    subquery $0:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

#[test]
fn a_not_in_list_component_stays_whole_above_a_left_join() {
    // `x <> t2.f` reads the nullable side and cannot leave the WHERE. Alone,
    // `x <> t.b` and `x <> t.c` would descend to `t`; sharing `x`, they stay.
    // Nothing moves, so EXPLAIN shows the WHERE as written, before the NOT is
    // pushed into the three conjuncts.
    let plan = run_push_down(
        r#"SELECT * FROM "t" LEFT JOIN "t2" ON "t"."a" = "t2"."e"
           WHERE NOT ((SELECT max("e") FROM "t2" AS "x") IN ("t"."b", "t"."c", "t2"."f"))"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      selection (not ROW($0) in ROW(t.b::int, t.c::int, t2.f::int))
        left join on (t.a::int = t2.e::int)
          scan t
          scan t2
    subquery $0:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

#[test]
fn a_long_not_in_relocates_each_column_on_its_own() {
    // The list reads four columns of `v` and a constant. The projection
    // reverses the columns, so every reference must land on its own column
    // of `t`.
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT "d" AS "p", "c" AS "q", "b" AS "r", "a" AS "s" FROM "t") AS "v"
           JOIN "t2" ON true
           WHERE NOT ((SELECT max("e") FROM "t2" AS "x") IN ("v"."s", "v"."r", "v"."q", 10, "v"."p" + "v"."s"))"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (v.p::int -> p, v.q::int -> q, v.r::int -> r, v.s::int -> s, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (true::bool)
        scan v
          projection (t.d::int -> p, t.c::int -> q, t.b::int -> r, t.a::int -> s)
            selection (not ROW($0) in ROW(t.a::int, t.b::int, t.c::int, 10::int, t.d::int + t.a::int))
              scan t
        scan t2
    subquery $0:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

#[test]
fn components_and_independent_conjuncts_keep_their_order_at_a_common_place() {
    // Two `NOT IN` with an independent comparison between them all land on
    // `t`: there they keep the WHERE order.
    let plan = run_push_down(
        r#"SELECT * FROM (SELECT * FROM "t") AS "t" JOIN "t2" ON true
           WHERE NOT ((SELECT max("e") FROM "t2" AS "x") IN ("t"."a", "t"."b"))
             AND "t"."c" > 1
             AND NOT ((SELECT max("f") FROM "t2" AS "y") IN ("t"."c", "t"."d"))"#,
    );
    assert_snapshot!(logical(&plan), @"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (true::bool)
        scan t
          projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
            selection ((not ROW($1) in ROW(t.a::int, t.b::int) and t.c::int > 1::int and not ROW($0) in ROW(t.c::int, t.d::int)))
              scan t
        scan t2
    subquery $0:
      scan
        projection (max(y.f::int::int)::int -> col_1)
          scan t2 -> y
    subquery $1:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

/// The halves of `BETWEEN` read one operand of an inner join each: both move
/// into its ON.
#[test]
fn the_halves_of_between_enter_the_on_of_an_inner_join() {
    let plan =
        run_push_down("SELECT t5.a FROM t5 JOIN t3_2 ON true WHERE 5 BETWEEN t5.a AND t3_2.b");
    assert_snapshot!(logical(&plan), @r"
    projection (t5.a::int -> a)
      join on ((5::int >= t5.a::int and 5::int <= t3_2.b::int))
        scan t5
        scan t3_2
    ");
}

/// An outer join keeps its condition, so `BETWEEN` there stays whole.
#[test]
fn between_in_an_outer_join_condition_stays_whole() {
    let plan = run_push_down(
        "SELECT t5.a FROM t5 LEFT JOIN t3_2 \
         ON t5.a = t3_2.a AND 5 BETWEEN t5.b AND t3_2.b",
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t5.a::int -> a)
      left join on ((t5.a::int = t3_2.a::int and 5::int between t5.b::int and t3_2.b::int))
        scan t5
        scan t3_2
    ");
}

#[test]
fn a_shared_body_moved_into_the_on_gets_its_motion_there() {
    // A BETWEEN over both operands, as in
    // `a_body_shared_across_join_operands_enters_the_on`, through the whole
    // pipeline: the body's motion is chosen against the ON that takes it.
    let mut plan = sql_to_ir_without_bind(
        r#"SELECT * FROM "t" JOIN "t2" ON true
           WHERE (SELECT max("e") FROM "t2" AS "x") BETWEEN "t"."a" AND "t2"."f""#,
        &[],
    );
    plan.optimize().unwrap();
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (ROW($0) between t.a::int and t2.f::int)
        scan t
        motion [policy: full, program: ReshardIfNeeded]
          projection (t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h, t2.bucket_id::int -> bucket_id)
            scan t2
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (max(max_1::int)::int -> col_1)
            motion [policy: full, program: ReshardIfNeeded]
              projection (max(x.e::int::int)::int -> max_1)
                scan t2 -> x
    ");
}

#[test]
fn a_subquery_moved_into_the_on_of_a_pinned_join_stays_in_place() {
    // The clause reads both operands and enters the ON. The join is pinned by
    // `x.a = 1` after the Motion of its inner child, Segment or Full, and the
    // subquery reads that bucket: it runs there without a Motion, as it would
    // in the WHERE.
    let optimized = |query| {
        let mut plan = sql_to_ir_without_bind(query, &[]);
        plan.optimize().unwrap();
        logical(&plan)
    };
    assert_snapshot!(optimized(
        "SELECT x.a FROM t5 x JOIN t5 y ON x.a = y.b \
         WHERE x.a = 1 AND y.a + x.b IN (SELECT b FROM t5 WHERE a = 1)"
    ), @"
    projection (x.a::int -> a)
      join on ((ROW(y.b::int, x.a::int) = ROW(1::int, 1::int) and y.a::int + x.b::int in ROW($0)))
        scan t5 -> x
        motion [policy: segment([ref(b)]), program: [ReshardIfNeeded, TempTableKey(1)]]
          projection (y.bucket_id::int -> bucket_id, y.a::int -> a, y.b::int -> b)
            selection (y.b::int = 1::int)
              scan t5 -> y
    subquery $0:
      scan
        projection (t5.b::int -> b)
          selection (t5.a::int = 1::int)
            scan t5
    ");
    assert_snapshot!(optimized(
        "SELECT x.a FROM t5 x JOIN t5 y ON x.b = y.b \
         WHERE x.a = 1 AND y.a + x.b IN (SELECT b FROM t5 WHERE a = 1)"
    ), @"
    projection (x.a::int -> a)
      join on ((x.b::int = y.b::int and x.a::int = 1::int and y.a::int + x.b::int in ROW($0)))
        scan t5 -> x
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(1)]]
          projection (y.bucket_id::int -> bucket_id, y.a::int -> a, y.b::int -> b)
            scan t5 -> y
    subquery $0:
      scan
        projection (t5.b::int -> b)
          selection (t5.a::int = 1::int)
            scan t5
    ");
}

#[test]
fn an_unmovable_not_in_stays() {
    // `NOT IN` reads the body and a call of `lower`; the OR is independent.
    let mut plan = sql_to_ir_without_bind(
        r#"SELECT * FROM "t" JOIN "t2" ON true
           WHERE NOT (CAST((SELECT max("e") FROM "t2" AS "x") AS text)
                 IN (lower(CAST("t"."a" AS text)), 'z'))
             AND ("t"."c" = 1 OR "t"."d" = 2)"#,
        &[],
    );

    // Mark `lower` volatile in the plan to exercise the movement guard: the
    // `NOT IN` must then stay in place.
    let Relational::Selection(Selection { filter, .. }) =
        plan.get_relation_node(top_where(&plan)).unwrap()
    else {
        unreachable!();
    };
    let calls: Vec<NodeId> = PostOrder::new(
        &plan.nodes,
        |node| plan.nodes.expr_iter(node, false),
        *filter,
    )
    .expressions()
    .filter(|(_, expr)| matches!(expr, Expression::ScalarFunction(_)))
    .map(|(id, _)| id)
    .collect();
    let mut marked = 0;
    for call in calls {
        if let MutExpression::ScalarFunction(ScalarFunction {
            name,
            volatility_type,
            ..
        }) = plan.get_mut_expression_node(call).unwrap()
        {
            if name == "lower" {
                *volatility_type = VolatilityType::Volatile;
                marked += 1;
            }
        }
    }
    assert_eq!(marked, 1);

    let plan = push_down(plan);

    // The OR is independent and enters the ON right under the WHERE.
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      selection (not ROW($0)::text in ROW(lower(t.a::int::text)::text, 'z'::text))
        join on (t.c::int = 1::int or t.d::int = 2::int)
          scan t
          scan t2
    subquery $0:
      scan
        projection (max(x.e::int::int)::int -> col_1)
          scan t2 -> x
    ");
}

/// How the owners' subquery lists change when a clause moves. EXPLAIN shows
/// where each clause and body ends up but not the order of an owner's list,
/// so each test also checks that order directly.
mod subquery_lists {
    use super::*;

    #[test]
    fn a_new_filter_lists_a_copied_body_once() {
        // `NOT IN` states `x + y` once per value: the moved copy names x, y, x, y.
        let plan = run_push_down(
            "SELECT t5.a FROM (SELECT * FROM t5) AS t5 JOIN t3_2 ON true \
             WHERE NOT ((SELECT max(a) FROM t3_2 AS x) + (SELECT max(b) FROM t3_2 AS y) \
             IN (t5.a, t5.b))",
        );
        assert_snapshot!(logical(&plan), @r"
        projection (t5.a::int -> a)
          join on (true::bool)
            scan t5
              projection (t5.a::int -> a, t5.b::int -> b)
                selection (not ROW($1) + ROW($0) in ROW(t5.a::int, t5.b::int))
                  scan t5
            scan t3_2
        subquery $0:
          scan
            projection (max(y.b::int::int)::int -> col_1)
              scan t3_2 -> y
        subquery $1:
          scan
            projection (max(x.a::int::int)::int -> col_1)
              scan t3_2 -> x
        ");
        let (owner, x) = listed_body(&plan, "x");
        let (y_owner, y) = listed_body(&plan, "y");
        assert_eq!(y_owner, owner);
        assert_eq!(subqueries_of(&plan, owner), vec![x, y]);
    }

    #[test]
    fn the_old_owner_drops_only_the_body_that_left() {
        // `a` and `b` read the nullable side and stay; `c`, listed between
        // them, leaves for `t`.
        let plan = run_push_down(
            r#"SELECT * FROM (SELECT * FROM "t") AS "t" LEFT JOIN "t2" ON "t"."a" = "t2"."e"
               WHERE "t2"."f" IN (SELECT "e" FROM "t2" AS "a")
                 AND "t"."b" IN (SELECT "e" FROM "t2" AS "c")
                 AND "t2"."g" IN (SELECT "e" FROM "t2" AS "b")"#,
        );
        assert_snapshot!(logical(&plan), @r"
        projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
          selection ((t2.f::int in ROW($2) and t2.g::int in ROW($1)))
            left join on (t.a::int = t2.e::int)
              scan t
                projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
                  selection (t.b::int in ROW($0))
                    scan t
              scan t2
        subquery $0:
          scan
            projection (c.e::int -> e)
              scan t2 -> c
        subquery $1:
          scan
            projection (b.e::int -> e)
              scan t2 -> b
        subquery $2:
          scan
            projection (a.e::int -> e)
              scan t2 -> a
        ");
        let (owner, a) = listed_body(&plan, "a");
        let (_, b) = listed_body(&plan, "b");
        assert_eq!(subqueries_of(&plan, owner), vec![a, b]);
        let (c_owner, c) = listed_body(&plan, "c");
        assert_eq!(subqueries_of(&plan, c_owner), vec![c]);
    }

    #[test]
    fn a_receiving_filter_keeps_its_list_and_appends_new_bodies() {
        // The conjuncts join the inner WHERE, which lists p, q: r and u
        // follow them in the order the query names them.
        let plan = run_push_down(
            r#"SELECT * FROM (SELECT * FROM "t"
                              WHERE "t"."c" IN (SELECT "e" FROM "t2" AS "p")
                                AND "t"."d" IN (SELECT "e" FROM "t2" AS "q")) AS "s"
               WHERE "s"."a" IN (SELECT "e" FROM "t2" AS "r") AND "s"."b" IN (SELECT "e" FROM "t2" AS "u")"#,
        );
        assert_snapshot!(logical(&plan), @"
        projection (s.a::int -> a, s.b::int -> b, s.c::int -> c, s.d::int -> d)
          scan s
            projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
              selection ((t.c::int in ROW($3) and t.d::int in ROW($2) and t.a::int in ROW($1) and t.b::int in ROW($0)))
                scan t
        subquery $0:
          scan
            projection (u.e::int -> e)
              scan t2 -> u
        subquery $1:
          scan
            projection (r.e::int -> e)
              scan t2 -> r
        subquery $2:
          scan
            projection (q.e::int -> e)
              scan t2 -> q
        subquery $3:
          scan
            projection (p.e::int -> e)
              scan t2 -> p
        ");
        let (inner, p) = listed_body(&plan, "p");
        let bodies = ["q", "r", "u"].map(|alias| listed_body(&plan, alias).1);
        assert_eq!(subqueries_of(&plan, inner), [&[p][..], &bodies].concat());
    }

    #[test]
    fn a_receiving_filter_without_new_bodies_keeps_its_list() {
        let plan = run_push_down(
            r#"SELECT * FROM (SELECT * FROM "t"
                              WHERE "t"."c" IN (SELECT "e" FROM "t2" AS "p")
                                AND "t"."d" IN (SELECT "e" FROM "t2" AS "q")) AS "s"
               WHERE "s"."a" > 1"#,
        );
        assert_snapshot!(logical(&plan), @"
        projection (s.a::int -> a, s.b::int -> b, s.c::int -> c, s.d::int -> d)
          scan s
            projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
              selection ((t.c::int in ROW($1) and t.d::int in ROW($0) and t.a::int > 1::int))
                scan t
        subquery $0:
          scan
            projection (q.e::int -> e)
              scan t2 -> q
        subquery $1:
          scan
            projection (p.e::int -> e)
              scan t2 -> p
        ");
        let (inner, p) = listed_body(&plan, "p");
        let (_, q) = listed_body(&plan, "q");
        assert_eq!(subqueries_of(&plan, inner), vec![p, q]);
    }
}

#[test]
fn a_clause_sharing_one_reference_node_enters_the_on() {
    // The expanded IN list repeats its needle `t1.c` through one shared
    // reference node. The clause reads `t1` only and moves into the empty ON
    // of the inner join right under the WHERE.
    let plan = push_down(sql_to_ir_without_bind(
        r#"SELECT t1.c AS c0, t1.b AS c1 FROM t2 AS t0 JOIN t AS t1 ON true
           WHERE t1.c IN ($1, t1.c, t1.a, $2, t1.c) OR t1.b >= t1.a
           ORDER BY c0 ASC, c1 DESC NULLS FIRST"#,
        &[DerivedType::new(UnrestrictedType::Integer); 2],
    ));
    assert_snapshot!(logical(&plan), @"
    projection (c0::int, c1::int)
      order by (c0::int asc, not c1::int is null, c1::int desc)
        scan
          projection (t1.c::int -> c0, t1.b::int -> c1)
            join on (t1.c::int = $1::int or t1.c::int = t1.c::int or t1.c::int = t1.a::int or t1.c::int = $2::int or t1.c::int = t1.c::int or t1.b::int >= t1.a::int)
              scan t2 -> t0
              scan t -> t1
    ");
}

#[test]
fn a_not_in_over_one_operand_stays_in_the_on() {
    // `x NOT IN (false, false)` stays one conjunct. It reads `v` only, which
    // the INNER ON already filters, so it stays.
    let plan = run_push_down(
        r#"SELECT * FROM (VALUES (1)) AS v JOIN t ON (v."COLUMN_1" IS NOT NULL) NOT IN (FALSE, FALSE)"#,
    );
    assert_snapshot!(logical(&plan), @r#"
    projection (v."COLUMN_1"::int -> "COLUMN_1", t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      join on (not ((not v."COLUMN_1"::int is null) = false::bool or (not v."COLUMN_1"::int is null) = false::bool))
        scan v
          values
            value ROW(1::int)
        scan t
    "#);
}

// A filter on a table function whose arguments reference the other join
// operand gets no carrier subquery, which could not see that operand; the ON
// of the join sees it.
#[test]
fn lateral_function_filter_enters_the_on() {
    let plan = run_push_down(
        r#"SELECT g.value FROM "t" JOIN generate_series(1, "t"."c") g ON "t"."a" = g.value WHERE g.value > 1"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (g.value::int -> value)
      join on ((t.a::int = g.value::int and g.value::int > 1::int))
        scan t
        scan generate_series(1::int, t.c::int::int) -> g
    ");
}

// A table function without such references is placed like a table: the
// filter moves into the ON of the inner join.
#[test]
fn function_filter_enters_the_on_like_table() {
    let plan = run_push_down(
        r#"SELECT g.value FROM "t" JOIN generate_series(1, 10) g ON "t"."a" = g.value WHERE g.value > 1"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (g.value::int -> value)
      join on ((t.a::int = g.value::int and g.value::int > 1::int))
        scan t
        scan generate_series(1::int, 10::int) -> g
    ");
}

// Folding cuts `t.b` out of the `IN` expansion, so the clause reads `t2` only
// and moves into the ON of the inner join right under the WHERE.
#[test]
fn folded_in_reading_one_operand_enters_the_on() {
    let plan = run_push_down(
        r#"SELECT * FROM "t" JOIN "t2" ON true WHERE ("t"."b" > 0 AND false) IN ("t2"."f" > 0, "t2"."f" < 0)"#,
    );
    assert_snapshot!(logical(&plan), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.e::int -> e, t2.f::int -> f, t2.g::int -> g, t2.h::int -> h)
      join on (false::bool = (t2.f::int > 0::int) or false::bool = (t2.f::int < 0::int))
        scan t
        scan t2
    ");
}

/// A block scans its arena once, before its first statement, for a
/// `BETWEEN` to split: the one of a later statement is split all the same.
#[test]
fn a_block_splits_the_between_of_a_later_statement() {
    use sql::ir::node::block::Block;
    use sql::ir::node::BlockEntries;

    let mut plan = sql_to_ir_without_bind(
        r#"DO $$ BEGIN
             DELETE FROM "t" WHERE "a" = 1;
             DELETE FROM "t" WHERE "a" BETWEEN "b" AND 3;
           END $$"#,
        &[],
    );
    plan.optimize_block().unwrap();
    let Block::Anonymous(block) = plan.get_block_node(plan.get_top().unwrap()).unwrap() else {
        unreachable!("an anonymous block");
    };
    let last = *BlockEntries::new(&block.statements).last().unwrap().query;
    let filters: Vec<NodeId> = PostOrder::new(&plan.nodes, |node| plan.nodes.rel_iter(node), last)
        .relational()
        .filter_map(|(_, rel)| match rel {
            Relational::Selection(Selection { filter, .. }) => Some(*filter),
            _ => None,
        })
        .collect();
    assert!(!filters.is_empty(), "the DELETE keeps its filter");
    for filter in filters {
        let between = PostOrder::new(
            &plan.nodes,
            |node| plan.nodes.expr_iter(node, false),
            filter,
        )
        .expressions()
        .any(|(_, expr)| matches!(expr, Expression::Between(_)));
        assert!(!between, "the BETWEEN of the last statement is split");
    }
}
