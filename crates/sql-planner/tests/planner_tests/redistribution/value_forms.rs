//! Equal values of some types are stored in several forms, each hashed to its
//! own bucket: `1`, `1.0` and `1.00` decimals, an integer and a decimal, one
//! moment in two time zones. A class holds values of one type only, and the
//! facts pin a sharding key only for INT, TEXT, UUID and BOOL keys: a pin of
//! another type would miss the rows stored in another form. Elsewhere the
//! node keeps its motion and is routed by its condition. Classes of the other
//! types still co-locate join sides, as on master.
//!
//! `t5` is sharded by the integer `a` (`b` is an integer), `dec_t` by the
//! decimal `a`, `t` by the integers `(a, b)`.

use sql::helpers::sql_to_ir_without_bind;
use sql::ir::bucket::Buckets;
use sql::ir::options::Options;
use sql::ir::types::{DerivedType, UnrestrictedType};
use sql::ir::value::Value;
use sql::ir::Plan;
use sql_executor::executor::engine::mock::RouterRuntimeMock;
use sql_executor::executor::ExecutingQuery;

fn optimized(query: &str, params: &[DerivedType]) -> Plan {
    let mut plan = sql_to_ir_without_bind(query, params);
    plan.optimize().unwrap();
    plan
}

fn explain(query: &str) -> String {
    sql::explain::explain_logical(&optimized(&format!("EXPLAIN (LOGICAL) {query}"), &[])).unwrap()
}

/// Whether the facts pinned a key or `bucket_id` of `query`.
fn pinned(query: &str) -> bool {
    !optimized(query, &[]).facts_proof.routes.is_empty()
}

/// The buckets the mock executor routes the input of the top `count(*)` of
/// `plan`, bound to `params`, to: the aggregate itself runs on any node when
/// its input reads no bucket.
fn routed(plan: &Plan, params: Vec<Value>) -> Result<Buckets, String> {
    let mut bound = plan.clone();
    bound.bind_statement(params, Options::default()).unwrap();
    let top = bound.get_top().unwrap();
    let top = bound.get_first_rel_child(top).unwrap();
    let runtime = RouterRuntimeMock::new();
    let mut executing = ExecutingQuery::from_plan(&runtime, bound).unwrap();
    executing.bucket_discovery(top).map_err(|e| e.to_string())
}

fn decimal(s: &str) -> Value {
    Value::Decimal(Box::new(s.parse().unwrap()))
}

/// A constant joins the class of the columns of its type only, and pins an
/// INT key through `a = b`; one of another type does not.
#[test]
fn int_key_is_pinned_through_a_column_by_a_value_of_its_type() {
    let query = "SELECT count(*) FROM t5 WHERE a = b AND b = 1";
    assert!(pinned(query), "{query}");
    assert!(
        optimized(query, &[]).slices().slices().is_empty(),
        "{query}"
    );
    for query in [
        "SELECT count(*) FROM t5 WHERE a = b AND b = 1.0",
        "SELECT count(*) FROM t5 WHERE a = 1.0",
        "SELECT count(*) FROM t5 WHERE a = 1e0",
    ] {
        assert!(!pinned(query), "{query}");
    }
}

/// DECIMAL, DOUBLE and DATETIME keys are never pinned by the facts.
#[test]
fn keys_of_types_stored_in_several_forms_are_not_pinned() {
    for query in [
        "SELECT count(*) FROM dec_t WHERE a = 1.0",
        "SELECT count(*) FROM dec_t WHERE a = 1.0 AND a = 1.00",
        "SELECT count(*) FROM dec_t AS l JOIN dec_t AS r ON l.a = r.a WHERE r.a = 1.0",
    ] {
        assert!(!pinned(query), "{query}");
        assert!(
            !optimized(query, &[]).slices().slices().is_empty(),
            "{query}"
        );
    }
}

#[test]
fn only_types_stored_in_one_form_hash_by_value() {
    use UnrestrictedType::*;
    for ty in [Integer, String, Uuid, Boolean] {
        assert!(DerivedType::new(ty).hashes_by_value(), "{ty:?}");
    }
    for ty in [Decimal, Double, Datetime, Map, Any] {
        assert!(!DerivedType::new(ty).hashes_by_value(), "{ty:?}");
    }
    assert!(!DerivedType::unknown().hashes_by_value());
}

/// Decimal keys co-locate join sides as on master, by `ON` or by constants.
/// Equal keys stored in two forms may live in different buckets, and such
/// pairs are lost, as on master and as by `IN` over the same keys: only a
/// broadcast of one side would find them, which is not worth its price.
#[test]
fn join_on_decimal_keys_is_co_located_as_on_master() {
    for query in [
        "SELECT l.b FROM t5 AS l JOIN t5 AS r ON l.a = r.a",
        "SELECT l.b FROM dec_t AS l JOIN dec_t AS r ON l.a = r.a",
        "SELECT l.b FROM dec_t AS l LEFT JOIN dec_t AS r ON l.a = r.a",
        "SELECT l.b FROM dec_t AS l JOIN dec_t AS r ON true WHERE l.a = 1.00 AND r.a = 1.0",
        "SELECT l.b FROM dec_t AS l WHERE l.a IN (SELECT r.a FROM dec_t AS r)",
    ] {
        let explain = explain(query);
        assert!(!explain.contains("motion"), "{query}\n{explain}");
    }
    // The other side is resharded by the key, not broadcast.
    let query =
        "SELECT l.b FROM dec_t AS l JOIN (SELECT b::decimal AS x FROM t5) AS r ON l.a = r.x";
    let explain = explain(query);
    assert!(explain.contains("policy: segment"), "{query}\n{explain}");
}

/// Two constants of one class contradict each other: no bucket.
#[test]
fn unequal_constants_of_a_class_leave_no_bucket() {
    let plan = optimized(
        "SELECT count(*) FROM t5 WHERE a = b AND b = 1 AND a = 2",
        &[],
    );
    assert_eq!(Ok(Buckets::new_empty()), routed(&plan, vec![]));
}

/// A composite key is pinned only when every part is.
#[test]
fn composite_key_needs_every_part_pinned() {
    assert!(pinned("SELECT count(*) FROM t WHERE a = 1 AND b = 2"));
    for query in [
        "SELECT count(*) FROM t WHERE a = 1 AND b = 2.0",
        "SELECT count(*) FROM t WHERE a = 1",
    ] {
        assert!(!pinned(query), "{query}");
    }
}

/// `bucket_id` is pinned by its number, of any numeric type (see
/// `bucket_id_number_rounds_as_on_master`), and a parameter routes by its
/// bound value: NULL leaves no bucket, a value of another type than the
/// parameter is refused, not hashed apart.
#[test]
fn special_values() {
    assert!(pinned("SELECT count(*) FROM t5 WHERE bucket_id = 42"));
    assert!(pinned("SELECT count(*) FROM t5 WHERE bucket_id = 42.0"));

    let int = DerivedType::new(UnrestrictedType::Integer);
    let plan = optimized("SELECT count(*) FROM t5 WHERE a = b AND b = $1", &[int]);
    assert!(plan.slices().slices().is_empty());
    let bucket = {
        use sql_executor::executor::engine::Sharding;
        RouterRuntimeMock::new()
            .determine_bucket_id(&[&Value::from(1)])
            .unwrap()
    };
    assert_eq!(
        Ok(Buckets::new_filtered([bucket].into_iter().collect())),
        routed(&plan, vec![Value::from(1)])
    );
    assert_eq!(Ok(Buckets::new_empty()), routed(&plan, vec![Value::Null]));
    let err = routed(&plan, vec![decimal("1.0")]).unwrap_err();
    assert!(err.contains("facts route expects int"), "{err}");
}

/// `bucket_id` is the bucket number, not a hash: a number of another type
/// pins it to the bucket it rounds to, as the condition walk does on master
/// (`value_to_bucket_id`), at planning for a literal and at bind for a
/// parameter. A number of no bucket leaves the node no bucket.
#[test]
fn bucket_id_number_rounds_as_on_master() {
    let one = |id| Ok(Buckets::new_filtered([id].into_iter().collect()));
    let query = |value: &str| format!("SELECT count(*) FROM test_space WHERE bucket_id = {value}");
    for value in ["42", "42.0", "42.5", "42e0"] {
        let plan = optimized(&query(value), &[]);
        assert!(plan.slices().slices().is_empty(), "{value}");
        assert_eq!(one(42), routed(&plan, vec![]), "{value}");
    }
    for value in ["0.5", "-3.0"] {
        let plan = optimized(&query(value), &[]);
        assert!(plan.slices().slices().is_empty(), "{value}");
        assert_eq!(Ok(Buckets::new_empty()), routed(&plan, vec![]), "{value}");
    }

    let dec = DerivedType::new(UnrestrictedType::Decimal);
    let plan = optimized(&query("$1"), &[dec]);
    assert!(plan.slices().slices().is_empty());
    assert_eq!(one(42), routed(&plan, vec![decimal("42.5")]));
    assert_eq!(
        Ok(Buckets::new_empty()),
        routed(&plan, vec![decimal("0.5")])
    );
    assert_eq!(Ok(Buckets::new_empty()), routed(&plan, vec![Value::Null]));
    let err = routed(&plan, vec![Value::from(42.5)]).unwrap_err();
    assert!(err.contains("facts route expects decimal"), "{err}");

    let double = DerivedType::new(UnrestrictedType::Double);
    let plan = optimized(&query("$1"), &[double]);
    assert!(plan.slices().slices().is_empty());
    assert_eq!(one(42), routed(&plan, vec![Value::from(42.5)]));
}

/// A number of another type compared with `bucket_id` together with other
/// pins: the route holds every bucket a row may be in, and the condition
/// walk drops the buckets the pins disagree on.
#[test]
fn bucket_id_number_with_other_pins_routes_as_on_master() {
    let one = |id| Ok(Buckets::new_filtered([id].into_iter().collect()));
    let none = Ok(Buckets::new_empty());
    let dec = DerivedType::new(UnrestrictedType::Decimal);

    let plan = optimized(
        "SELECT count(*) FROM test_space WHERE bucket_id = 42 AND bucket_id = $1",
        &[dec],
    );
    assert_eq!(one(42), routed(&plan, vec![decimal("42.0")]));
    assert_eq!(none, routed(&plan, vec![decimal("43.0")]));

    let plan = optimized(
        "SELECT count(*) FROM test_space WHERE bucket_id = $1 AND bucket_id = $2",
        &[dec, dec],
    );
    assert_eq!(
        one(42),
        routed(&plan, vec![decimal("42.5"), decimal("42.7")])
    );
    assert_eq!(none, routed(&plan, vec![decimal("42.5"), decimal("43.5")]));
}

/// A number of no bucket in the `ON` of a LEFT JOIN empties its right input
/// only: the left rows stay.
#[test]
fn bucket_id_number_of_no_bucket_keeps_left_join_rows() {
    let plan = optimized(
        "SELECT t5.a FROM t5 LEFT JOIN test_space AS ts ON ts.bucket_id = 0.5",
        &[],
    );
    assert_eq!(Ok(Buckets::All), routed(&plan, vec![]));
    let plan = optimized(
        "SELECT t5.a FROM t5 LEFT JOIN test_space AS ts ON ts.bucket_id = $1",
        &[DerivedType::new(UnrestrictedType::Decimal)],
    );
    assert_eq!(Ok(Buckets::All), routed(&plan, vec![decimal("0.5")]));
}

/// Enrichment keeps `bucket_id = 42.5`: it is no `bucket_id = 42` for the
/// storage, only for routing.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn enrichment_keeps_a_bucket_id_number_of_another_type() {
    let explain = explain("SELECT id FROM test_space WHERE bucket_id = 42.5");
    assert!(explain.contains("42.5::decimal"), "{explain}");
}

/// Enrichment derives `key = pin` from no decimal class: the condition walk
/// would pin the key by the form of the pin.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn enrichment_derives_no_pin_of_a_decimal_key() {
    insta::assert_snapshot!(
        explain("SELECT l.b FROM t5 AS l JOIN t5 AS r ON l.a = r.a WHERE r.a = 1"),
        @r"
    projection (l.b::int -> b)
      selection (true::bool)
        join on (ROW(l.a::int, r.a::int) = ROW(1::int, 1::int))
          scan t5 -> l
          scan t5 -> r
    "
    );
    insta::assert_snapshot!(
        explain("SELECT l.b FROM dec_t AS l JOIN dec_t AS r ON l.a = r.a WHERE r.a = 1.0"),
        @r"
    projection (l.b::int -> b)
      selection (r.a::decimal = 1.0::decimal)
        join on (l.a::decimal = r.a::decimal)
          scan dec_t -> l
          scan dec_t -> r
    "
    );
}

/// The buckets of the input of the Motion that sends the scan aliased
/// `alias`, found by the plan's structure, bound to `params`. Every other
/// Motion sends one row
/// of decimals `1.0`: a subquery in the input has a value to route by, and a
/// nested Motion adds one bucket only, so a filter that narrows the input
/// shows.
#[cfg(feature = "enrich_restrictions")]
fn motion_input_buckets_of_scan(plan: &Plan, alias: &str, params: Vec<Value>) -> Buckets {
    use sql::ir::relation::ColumnRole;
    use sql_executor::executor::vtable::{VTableColumn, VirtualTable};

    use sql::ir::node::relational::Relational;
    use sql::ir::node::{ScanRelation, ScanSubQuery};
    use sql::ir::tree::traversal::{NodeIter, PostOrder};

    let mut bound = plan.clone();
    bound.bind_statement(params, Options::default()).unwrap();
    let rel_tree =
        |top| PostOrder::new(&bound.nodes, |node| bound.nodes.rel_iter(node), top).relational();
    let reads_alias = |top| {
        rel_tree(top).any(|(_, rel)| match rel {
            Relational::ScanRelation(ScanRelation { alias: a, .. })
            | Relational::ScanSubQuery(ScanSubQuery { alias: a, .. }) => {
                a.as_deref() == Some(alias)
            }
            _ => false,
        })
    };
    let motions: Vec<_> = rel_tree(bound.get_top().unwrap())
        .filter(|(_, rel)| matches!(rel, Relational::Motion(_)))
        .map(|(motion, _)| motion)
        .collect();
    let roots: Vec<_> = motions
        .iter()
        .filter(|&&motion| reads_alias(bound.get_motion_child(motion).unwrap()))
        .map(|&motion| bound.get_motion_subtree_root(motion).unwrap())
        .collect();
    let [root] = roots[..] else {
        panic!("expected one Motion over {alias}, got {roots:?}");
    };
    let runtime = RouterRuntimeMock::new();
    let mut executing = ExecutingQuery::from_plan(&runtime, bound).unwrap();
    for motion in motions {
        let plan = executing.get_exec_plan().get_ir_plan();
        let output = plan.get_relational_output(motion).unwrap();
        let width = plan.get_row_list(output).unwrap().len();
        let mut vtable = VirtualTable::new();
        for _ in 0..width {
            vtable.add_column(VTableColumn {
                r#type: DerivedType::new(UnrestrictedType::Decimal),
                role: ColumnRole::User,
                is_nullable: true,
            });
        }
        vtable.add_tuple(vec![decimal("1.0"); width]);
        executing
            .get_mut_exec_plan()
            .set_motion_vtable(&motion, vtable, &runtime)
            .unwrap();
    }
    executing.bucket_discovery(root).unwrap()
}

/// A filter on a DECIMAL, DOUBLE or DATETIME key stays above the join:
/// moved down to the scan of `y`, below its motion, it would let the bucket
/// walk route `y` by the form of its constant (`1.00`, `1e0`, one moment in
/// one time zone) and miss the rows stored in another form. So does an `OR`
/// that reads it, and so does the filter of a subquery's key, which push-down
/// would move into the subquery body. Neither is it copied below the motion:
/// the motion input of `y` reads every bucket.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn filter_on_a_key_stored_in_several_forms_is_not_pushed_down() {
    // A table, the type of its columns, and per value its `x.b` and `y.a`
    // forms in SQL and the `y.a` form in EXPLAIN.
    for (table, ty, [(x_one, one, one_shown), (_, two, two_shown)]) in [
        (
            "dec_pair",
            "decimal",
            [
                ("1.0", "1.00", "1.00::decimal"),
                ("2.0", "2.00", "2.00::decimal"),
            ],
        ),
        (
            "dbl_pair",
            "double",
            [("1.0e0", "1e0", "1::double"), ("2.0e0", "2e0", "2::double")],
        ),
        (
            "dt_pair",
            "datetime",
            [
                (
                    "'2000-01-01T03:00:00+03:00'::datetime",
                    "'2000-01-01T00:00:00Z'::datetime",
                    "'2000-01-01 0:00:00.0 +00:00:00'::datetime",
                ),
                (
                    "",
                    "'2000-01-02T00:00:00Z'::datetime",
                    "'2000-01-02 0:00:00.0 +00:00:00'::datetime",
                ),
            ],
        ),
    ] {
        let one_filter = format!("y.a::{ty} = {one_shown}");
        for (query, filter) in [
            (
                format!(
                    "SELECT x.a, y.a FROM {table} x JOIN {table} y ON x.b = y.a \
                     WHERE x.b = {x_one} AND y.a = {one}"
                ),
                one_filter.clone(),
            ),
            (
                format!(
                    "SELECT x.a, y.a FROM {table} x JOIN {table} y ON x.b = y.a \
                     WHERE x.b = {x_one} AND (y.a = {one} OR y.a = {two})"
                ),
                format!("{one_filter} or y.a::{ty} = {two_shown}"),
            ),
            (
                format!(
                    "SELECT y.a FROM {table} x JOIN (SELECT a, b FROM {table}) y \
                     ON x.b = y.a WHERE y.a = {one}"
                ),
                one_filter.clone(),
            ),
        ] {
            let explain = explain(&query);
            let filter_at = explain.find(&filter).expect(&explain);
            let motion_at = explain.find("motion").expect(&explain);
            assert!(filter_at < motion_at, "{query}\n{explain}");
            assert_eq!(
                Buckets::All,
                motion_input_buckets_of_scan(&optimized(&query, &[]), "y", vec![]),
                "{query}\n{explain}"
            );
        }
    }
}

/// A range on such a key is no routing condition: it goes down below the
/// motion of `y`, and the motion input still reads every bucket.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn range_on_a_key_stored_in_several_forms_is_pushed_down() {
    for (table, ty, bound, shown) in [
        ("dec_pair", "decimal", "100.0", "100.0::decimal"),
        ("dbl_pair", "double", "1e2", "100::double"),
        (
            "dt_pair",
            "datetime",
            "'2000-01-01T00:00:00Z'::datetime",
            "'2000-01-01 0:00:00.0 +00:00:00'::datetime",
        ),
    ] {
        let query = format!(
            "SELECT x.a, y.a FROM {table} x JOIN {table} y ON x.b = y.b WHERE y.a > {bound}"
        );
        let explain = explain(&query);
        let filter_at = explain
            .find(&format!("y.a::{ty} > {shown}"))
            .expect(&explain);
        let motion_at = explain.find("motion").expect(&explain);
        assert!(motion_at < filter_at, "{query}\n{explain}");
        assert_eq!(
            Buckets::All,
            motion_input_buckets_of_scan(&optimized(&query, &[]), "y", vec![]),
            "{query}\n{explain}"
        );
    }
}

/// An `OR` of ranges on such a key routes no bucket either: it goes down
/// below the motion of `y` as a whole.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn or_of_ranges_on_a_key_stored_in_several_forms_is_pushed_down() {
    let query = "SELECT x.a, y.a FROM dec_pair x JOIN dec_pair y ON x.b = y.b \
                 WHERE y.a < 1.0 OR y.a > 2.0";
    let explain = explain(query);
    let filter_at = explain
        .find("y.a::decimal < 1.0::decimal or y.a::decimal > 2.0::decimal")
        .expect(&explain);
    let motion_at = explain.find("motion").expect(&explain);
    assert!(motion_at < filter_at, "{query}\n{explain}");
    assert_eq!(
        Buckets::All,
        motion_input_buckets_of_scan(&optimized(query, &[]), "y", vec![]),
        "{query}\n{explain}"
    );
}

/// An INT key filtered by a DECIMAL or DOUBLE value stays above the join as
/// well: below the motion of `t2` the bucket walk would route it by the
/// hash of `1.0`, not of the integer `1` the rows are stored by. So does a
/// parameter of such a type.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn filter_on_an_int_key_by_a_value_stored_in_several_forms_is_not_pushed_down() {
    let join = r#"SELECT t1."id" FROM "test_space" AS t1
        JOIN "test_space" AS t2 ON t1."sysFrom" = t2."sysFrom""#;
    for (value, shown, params) in [
        ("1.0", "1.0::decimal", vec![]),
        ("1e0", "1::double", vec![]),
        (
            "$1",
            "$1::decimal",
            vec![DerivedType::new(UnrestrictedType::Decimal)],
        ),
    ] {
        let query = format!(r#"{join} WHERE t2."id" = {value}"#);
        let plan = optimized(&format!("EXPLAIN (LOGICAL) {query}"), &params);
        let explain = sql::explain::explain_logical(&plan).unwrap();
        let filter_at = explain
            .find(&format!("t2.id::int = {shown}"))
            .expect(&explain);
        let motion_at = explain.find("motion").expect(&explain);
        assert!(filter_at < motion_at, "{query}\n{explain}");
        if params.is_empty() {
            assert_eq!(
                Buckets::All,
                motion_input_buckets_of_scan(&optimized(&query, &[]), "t2", vec![]),
                "{query}\n{explain}"
            );
        }
    }
}

/// An equality on a decimal column out of the key of the Motion input goes
/// down below the Motion: the bucket walk routes the input by its key only,
/// and the Motion sends each row by the hash of its own value. Push-down
/// leaves it out of the subquery `y`, as a Motion there would reshard by it.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn equality_on_a_column_out_of_the_motion_input_key_goes_below_the_motion() {
    for query in [
        "SELECT x.a, y.b FROM dec_pair x JOIN dec_pair y ON x.b = y.b WHERE y.b = 1.0",
        "SELECT x.a, y.b FROM dec_pair x JOIN dec_pair y ON x.b = y.b \
         WHERE y.b = 1.0 OR y.b = 2.00",
        "SELECT x.a FROM dec_pair x JOIN (SELECT a, b FROM dec_pair) y ON x.a = y.b \
         WHERE y.b = 1.0",
    ] {
        let explain = explain(query);
        let filter_at = explain.find("y.b::decimal = 1.0::decimal").expect(&explain);
        let motion_at = explain.find("motion").expect(&explain);
        assert!(motion_at < filter_at, "{query}\n{explain}");
        assert_eq!(
            Buckets::All,
            motion_input_buckets_of_scan(&optimized(query, &[]), "y", vec![]),
            "{query}\n{explain}"
        );
    }
}

/// A Motion input keyed by a decimal through a Segment Motion, an outer join
/// or the result type of a subquery: a filter equal to a value of
/// such a type stays above the join, where the walk does not route the input
/// by its form, and the input of the Motion that sends it reads every bucket.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn equality_on_a_motion_input_key_of_a_type_stored_in_several_forms_stays() {
    for (query, alias, filter) in [
        (
            "SELECT x.a, u.a FROM dec_pair AS x \
             JOIN (SELECT sum(b) AS a FROM t5 UNION ALL SELECT a FROM dec_pair) AS u \
             ON x.b = u.a WHERE u.a = 1.00",
            "u",
            "selection (u.a::decimal = 1.00::decimal)",
        ),
        (
            "SELECT z.a FROM dec_pair z JOIN (SELECT x.a AS xa, y.b AS yb, x.b AS xb \
             FROM dec_pair x LEFT JOIN dec_pair y ON x.a = y.b) q \
             ON z.a = q.xb WHERE q.yb = 1.0",
            "q",
            "selection (q.yb::decimal = 1.0::decimal)",
        ),
        (
            "SELECT z.a FROM t5 z JOIN (SELECT x.a AS xa, y.b AS yb, x.b AS xb \
             FROM t5 x LEFT JOIN t5 y ON x.a = y.b) q ON z.a = q.xb \
             WHERE q.yb IN (SELECT b FROM dec_pair)",
            "q",
            "selection (q.yb::int in ROW($0))",
        ),
    ] {
        let explain = explain(query);
        let filter_at = explain.find(filter).expect(&explain);
        let motion_at = explain.find("motion").expect(&explain);
        assert!(filter_at < motion_at, "{query}\n{explain}");
        assert_eq!(
            Buckets::All,
            motion_input_buckets_of_scan(&optimized(query, &[]), alias, vec![]),
            "{query}\n{explain}"
        );
    }
}

/// A comparison of an equality with a parameter is no range: binding `false`
/// folds `(y.a = 1.0) <> $1` to `y.a = 1.0`, an equality on the key of `y`.
/// It stays above the join, and the Motion input of `y` reads every bucket
/// once bound.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn equality_compared_with_a_parameter_is_not_pushed_down() {
    let query = "SELECT x.a, y.b FROM dec_pair x JOIN dec_pair y ON x.b = y.b \
                 WHERE (y.a = 1.0) <> $1";
    let plan = optimized(query, &[DerivedType::new(UnrestrictedType::Boolean)]);
    for value in [false, true] {
        assert_eq!(
            Buckets::All,
            motion_input_buckets_of_scan(&plan, "y", vec![Value::from(value)]),
            "{value}"
        );
    }
}

/// A cast that changes the type may change the value: `a::double::int`
/// rounds a big integer, and the row stored by the hash of
/// `9007199254740993` has `k = 9007199254740992`. The distribution takes
/// `k` for a copy of the key `a`, as on master, so a filter on it stays
/// above the join and narrows no Motion input, so does a cast in the right
/// branch of a `UNION ALL` only.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn filter_on_a_key_through_a_type_changing_cast_narrows_no_motion_input() {
    for query in [
        "SELECT x.a FROM t5 AS x JOIN (SELECT a::double::int AS k, b FROM t5) AS y \
         ON x.b = y.b WHERE y.k = 9007199254740992",
        "SELECT x.a FROM t5 AS x JOIN (SELECT a AS k, b FROM t5 \
         UNION ALL SELECT a::double::int AS k, b FROM t5) AS y \
         ON x.b = y.b WHERE y.k = 9007199254740992",
        "SELECT x.a, y.k FROM t5 AS x JOIN (SELECT a::decimal AS k, b FROM t5) AS y \
         ON x.b = y.b WHERE y.k = 1.0",
        // `t3.a` is a TEXT key: the row '01' gives k = 1 but lives in the
        // bucket of '01', not of 1.
        "SELECT x.a FROM t5 AS x JOIN (SELECT a::int AS k, b FROM t3) AS y \
         ON x.b = y.b WHERE y.k = 1",
    ] {
        assert_eq!(
            Buckets::All,
            motion_input_buckets_of_scan(&optimized(query, &[]), "y", vec![]),
            "{query}\n{}",
            explain(query)
        );
    }
}

/// A cast that changes the type inside the condition hides the key from the
/// type of the condition: `y.a::int = 1` on the TEXT key `a` is merged with
/// `y.b = 2` into `(y.b, y.a::int) = (2, 1)`, and the walk takes the cast for
/// the key and routes by the hash of the integer `1`, missing the row `'01'`.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn equality_on_a_key_under_a_type_changing_cast_narrows_no_motion_input() {
    for query in [
        "SELECT x.a FROM t5 x JOIN t3 y ON x.b = y.b WHERE y.a::int = 1 AND y.b = 2",
        "SELECT x.a FROM t5 x JOIN t5 y ON x.b = y.b WHERE y.a::text = '1' AND y.b = 2",
    ] {
        assert_eq!(
            Buckets::All,
            motion_input_buckets_of_scan(&optimized(query, &[]), "y", vec![]),
            "{query}\n{}",
            explain(query)
        );
    }
}

/// Enrichment derives no pin of a column computed by a type-changing cast
/// either: one subquery deeper, `q.k = 9007199254740992` would land inside
/// `y`, below its Motion.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn enrichment_derives_no_pin_of_a_column_through_a_type_changing_cast() {
    for (query, params) in [
        (
            "SELECT x.a FROM t5 x JOIN (SELECT k, b FROM \
             (SELECT a::double::int AS k, b FROM t5) q) y ON x.b = y.b \
             WHERE y.k = 9007199254740992",
            vec![],
        ),
        (
            "SELECT x.a FROM t5 x JOIN (SELECT k, b FROM \
             (SELECT a::double::int AS k, b FROM t5) q) y ON x.b = y.b WHERE y.k = $1",
            vec![Value::Integer(9007199254740992)],
        ),
        (
            "SELECT x.a FROM t5 x JOIN (SELECT k, b FROM \
             (SELECT a::int AS k, b FROM dec_pair) q) y ON x.b = y.b WHERE y.k = 1",
            vec![],
        ),
    ] {
        let types: Vec<_> = params
            .iter()
            .map(|_| DerivedType::new(UnrestrictedType::Integer))
            .collect();
        // The source filter stays above the join: without it every bucket
        // is read too, but the rows are not filtered.
        let explain = sql::explain::explain_logical(&optimized(
            &format!("EXPLAIN (LOGICAL) {query}"),
            &types,
        ))
        .unwrap();
        let filter = explain.find("selection (y.k::int = ");
        assert!(
            filter.is_some_and(|filter| explain.find("join on").is_some_and(|join| filter < join)),
            "{query}\n{explain}"
        );
        assert_eq!(
            Buckets::All,
            motion_input_buckets_of_scan(&optimized(query, &types), "y", params),
            "{query}\n{explain}"
        );
    }
}

/// A long chain of casts in a condition is planned as without the feature:
/// telling whether it casts a column to another type does not hit the limit
/// on the casts above a node.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn long_chain_of_casts_in_a_condition_is_planned() {
    let chain = "::int".repeat(13);
    let query = format!(
        "SELECT x.a FROM t5 x JOIN t5 y ON x.b = y.b WHERE (y.a{chain}) IS NULL AND y.b = 2"
    );
    let mut plan = sql_to_ir_without_bind(&query, &[]);
    plan.optimize().unwrap();
}

/// NULL equals nothing, so its form routes no row: `IN (1, 2, NULL)` goes
/// below the motion and narrows its input as `IN (1, 2)` does.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn null_in_a_list_does_not_keep_the_filter_above_the_motion() {
    let narrowed = |query| motion_input_buckets_of_scan(&optimized(query, &[]), "y", vec![]);
    let without_null = narrowed("SELECT x.a FROM t5 x JOIN t5 y ON x.b = y.b WHERE y.a IN (1, 2)");
    assert_ne!(Buckets::All, without_null);
    let query = "SELECT x.a FROM t5 x JOIN t5 y ON x.b = y.b WHERE y.a IN (1, 2, NULL)";
    assert_eq!(without_null, narrowed(query), "{query}\n{}", explain(query));
}
