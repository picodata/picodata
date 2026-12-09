//! Views are inlined into the query that references them as a subquery
//! named after the view. These tests use the mock metadata, which builds
//! the plan of a view from its query text each time.

use crate::errors::{Entity, SbroadError};
use crate::frontend::sql::ast_new::RawAst;
use crate::frontend::sql::{
    build_view_plan, check_view_query_lists_columns, transform_into_plan, transform_into_plan_old,
    Ast,
};
use crate::ir::function::Function;
use crate::ir::metadata::Metadata;
use crate::ir::node::{ddl::Ddl, CreateView, DropView};
use crate::ir::relation::Table;
use crate::ir::tree::traversal::PostOrder;
use crate::ir::{ExplainOptions, Plan};
use pretty_assertions::assert_eq;
use sql_ast_new_to_ir::AstTranslator;
use sql_executor::executor::engine::mock::RouterConfigurationMock;
use sql_explain::explain::explain_logical;

/// Mock metadata with the views used by the tests.
fn metadata() -> RouterConfigurationMock {
    RouterConfigurationMock::new()
        .with_view("v", r#"SELECT "a", "b" FROM "t" WHERE "a" > 1"#, &[])
        .with_view("gv", r#"SELECT "a" FROM "global_t""#, &[])
        .with_view("named", r#"SELECT "a", "b" FROM "t""#, &["x", "y"])
        .with_view("short", r#"SELECT "a", "b" FROM "t""#, &["x"])
        .with_view("unnamed_subquery", r#"SELECT "a" FROM "t""#, &[])
        .with_view(
            "nested",
            r#"SELECT x FROM named WHERE y IN (SELECT "a" FROM "t")"#,
            &[],
        )
        .with_view(
            "with_cte",
            r#"WITH c AS (SELECT "a" FROM "t") SELECT "a" FROM c"#,
            &[],
        )
        .with_view(
            "union_view",
            r#"SELECT "a" FROM "t" UNION ALL SELECT "a" FROM "t""#,
            &["a"],
        )
        .with_view("values_view", r#"VALUES (1, 2)"#, &["p", "q"])
        .with_view("bv", r#"SELECT "a", "bucket_id" FROM "t""#, &[])
        .with_view("untyped", r#"SELECT NULL AS x, "a" FROM "t""#, &[])
}

/// The plan of `sql` from the new pipeline.
fn new_pipeline(sql: &str, metadata: &impl Metadata) -> Result<Plan, SbroadError> {
    Ok(RawAst::new(sql)?.analyze(metadata, &[])?.translate()?)
}

/// The optimized plan of `explain (logical) <query>` from the old pipeline.
/// The new one does not parse EXPLAIN: it plans the query itself and must give
/// the same plan, with no node left marked as copied from a view.
fn optimized(sql: &str) -> Plan {
    let optimize = |plan: Result<Plan, SbroadError>| {
        let mut plan = plan.unwrap_or_else(|e| panic!("{sql}: {e}"));
        plan.bind_params(vec![], Default::default()).unwrap();
        plan.optimize().unwrap();
        plan
    };
    let old = optimize(transform_into_plan_old(sql, &[], &metadata()));
    let query = sql.strip_prefix("explain (logical) ").unwrap();
    let mut new = optimize(new_pipeline(query, &metadata()));
    new.explain_options = ExplainOptions::Logical;
    assert_eq!(
        explain_logical(&new).unwrap(),
        explain_logical(&old).unwrap(),
        "{query}"
    );
    let mut nodes = PostOrder::new(
        &new.nodes,
        |id| new.subtree_iter(id),
        new.get_top().unwrap(),
    );
    assert!(!nodes.any(|(id, _)| new.is_imported_node(id)), "{query}");
    old
}

#[test]
fn view_is_inlined_as_a_subquery() {
    let plan = optimized(r#"explain (logical) SELECT * FROM v"#);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (v.a::int -> a, v.b::int -> b)
      scan v
        projection (t.a::int -> a, t.b::int -> b)
          selection (t.a::int > 1::int)
            scan t
    ");
}

#[test]
fn view_keeps_its_name_and_takes_an_alias() {
    let plan =
        optimized(r#"explain (logical) SELECT v."a", x."b" FROM v JOIN v AS x ON v."a" = x."a""#);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (v.a::int -> a, x.b::int -> b)
      join on (v.a::int = x.a::int)
        scan v
          projection (t.a::int -> a, t.b::int -> b)
            selection (t.a::int > 1::int)
              scan t
        motion [policy: full, program: ReshardIfNeeded]
          scan x
            projection (t.a::int -> a, t.b::int -> b)
              selection (t.a::int > 1::int)
                scan t
    ");
}

#[test]
fn view_with_explicit_column_names() {
    let plan = optimized(r#"explain (logical) SELECT x, y FROM named"#);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (named.x::int -> x, named.y::int -> y)
      scan named
        projection (t.a::int -> x, t.b::int -> y)
          scan t
    ");
}

/// As in PostgreSQL, a view may name only its first columns.
#[test]
fn view_names_only_its_first_columns() {
    let plan = optimized(r#"explain (logical) SELECT * FROM short"#);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (short.x::int -> x, short.b::int -> b)
      scan short
        projection (t.a::int -> x, t.b::int -> b)
          scan t
    ");
}

/// An unnamed subquery takes a name that no view of the query has.
#[test]
fn unnamed_subquery_does_not_take_the_name_of_a_view() {
    let plan = optimized(
        r#"explain (logical) SELECT unnamed_subquery."a" FROM unnamed_subquery
        JOIN (SELECT "b" FROM "t") ON true"#,
    );
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (unnamed_subquery.a::int -> a)
      join on (true::bool)
        scan unnamed_subquery
          projection (t.a::int -> a)
            scan t
        motion [policy: full, program: ReshardIfNeeded]
          scan unnamed_subquery_1
            projection (t.b::int -> b)
              scan t
    ");
}

#[test]
fn nested_view_with_a_subquery() {
    let plan = optimized(r#"explain (logical) SELECT * FROM nested"#);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (nested.x::int -> x)
      scan nested
        projection (named.x::int -> x)
          selection (named.y::int in ROW($0))
            scan named
              projection (t.a::int -> x, t.b::int -> y)
                scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t.a::int -> a)
            scan t
    ");
}

#[test]
fn view_with_a_cte() {
    let plan = optimized(r#"explain (logical) SELECT * FROM with_cte"#);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (with_cte.a::int -> a)
      scan with_cte
        projection (c.a::int -> a)
          scan cte c($0)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        projection (t.a::int -> a)
          scan t
    ");
}

#[test]
fn view_over_a_union_and_over_values() {
    let plan = optimized(r#"explain (logical) SELECT * FROM union_view"#);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (union_view.a::int -> a)
      scan union_view
        union all
          projection (t.a::int -> a)
            scan t
          projection (t.a::int -> a)
            scan t
    ");

    let plan = optimized(r#"explain (logical) SELECT p FROM values_view"#);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (values_view.p::int -> p)
      scan values_view
        projection (values_view."COLUMN_1"::int -> p, values_view."COLUMN_2"::int -> q)
          scan values_view
            motion [policy: full, program: ReshardIfNeeded]
              values
                value ROW(1::int, 2::int)
    "#);
}

/// The router gives a view all the names of its `format` on each use. The
/// names the query gives itself rename nothing: the plan is the one that
/// CREATE VIEW checked with the list of the statement.
#[test]
fn view_plan_with_the_names_of_its_format() {
    let plan_with = |query: &str, columns: &[&str]| {
        let metadata = RouterConfigurationMock::new().with_view("v", query, columns);
        let sql = "explain (logical) SELECT * FROM v";
        let mut plan = transform_into_plan(sql, &[], &metadata).unwrap();
        plan.bind_params(vec![], Default::default()).unwrap();
        plan.optimize().unwrap();
        explain_logical(&plan).unwrap()
    };
    for (query, names) in [
        (r#"SELECT "a", "b" FROM "t" LIMIT 1"#, ["a", "b"]),
        (r#"SELECT "a", "b" FROM "t" ORDER BY "a""#, ["a", "b"]),
        ("VALUES (1, 2)", ["COLUMN_1", "COLUMN_2"]),
    ] {
        assert_eq!(plan_with(query, &[]), plan_with(query, &names), "{query}");
        assert_eq!(
            plan_with(query, &[]),
            plan_with(query, &names[..1]),
            "{query}"
        );
    }
    let explain = |columns: &[&str]| plan_with(r#"SELECT "a", "b" FROM "t" LIMIT 1"#, columns);
    insta::assert_snapshot!(explain(&["a", "b"]), @"
    projection (v.a::int -> a, v.b::int -> b)
      scan v
        limit 1
          motion [policy: full, program: ReshardIfNeeded]
            limit 1
              projection (t.a::int -> a, t.b::int -> b)
                scan t
    ");
    assert_eq!(explain(&["x"]), explain(&["x", "b"]));
    insta::assert_snapshot!(explain(&["x", "b"]), @"
    projection (v.x::int -> x, v.b::int -> b)
      scan v
        projection (v.a::int -> x, v.b::int -> b)
          scan v
            limit 1
              motion [policy: full, program: ReshardIfNeeded]
                limit 1
                  projection (t.a::int -> a, t.b::int -> b)
                    scan t
    ");
}

#[test]
fn global_view_joined_with_a_sharded_table() {
    let plan =
        optimized(r#"explain (logical) SELECT t."b" FROM gv JOIN "t" AS t ON gv."a" = t."a""#);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (t.b::int -> b)
      join on (gv.a::int = t.a::int)
        scan gv
          projection (global_t.a::int -> a)
            scan global_t
        scan t
    ");
}

/// The `bucket_id` column of a view is a sharding column, as it is for the
/// same subquery written in the query: a join on it needs no motion.
#[test]
fn view_keeps_the_bucket_id_of_its_table() {
    let join = |source: &str| {
        let plan = optimized(&format!(
            r#"explain (logical) SELECT bv."a" FROM {source} JOIN "t" ON bv."bucket_id" = "t"."bucket_id""#
        ));
        explain_logical(&plan).unwrap()
    };
    let view = join("bv");
    assert_eq!(view, join(r#"(SELECT "a", "bucket_id" FROM "t") AS bv"#));
    insta::assert_snapshot!(view, @"
    projection (bv.a::int -> a)
      join on (bv.bucket_id::int = t.bucket_id::int)
        scan bv
          projection (t.a::int -> a, t.bucket_id::int -> bucket_id)
            scan t
        scan t
    ");
}

/// A query depends on the tables of its views, so the plan records them.
#[test]
fn view_tables_and_versions_reach_the_plan() {
    let plan = transform_into_plan(r#"SELECT * FROM nested"#, &[], &metadata()).unwrap();
    assert!(plan.relations.get("t").is_some());
    // The mock has no view ids, so the version map stays empty.
    assert!(plan.view_version_map.is_empty());
}

/// An untyped column of a view, as `NULL AS x`, is text, as it is when the
/// query of the view is written in place as a subquery.
#[test]
fn untyped_view_column_is_text() {
    let mut plan = new_pipeline(r#"SELECT x FROM untyped"#, &metadata()).unwrap();
    plan.explain_options = ExplainOptions::Logical;
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (untyped.x::text -> x)
      scan untyped
        projection (NULL::unknown -> x, t.a::int -> a)
          scan t
    ");
    let error = new_pipeline(r#"SELECT * FROM untyped WHERE x = 1"#, &metadata()).unwrap_err();
    assert_eq!(
        error.to_string(),
        "could not resolve operator overload for =(text, int)"
    );
}

/// A failed table lookup is an error of the query, not a missing table that
/// sends the lookup on to the views.
#[test]
fn failed_table_lookup_is_not_a_missing_table() {
    struct BrokenCatalog;
    impl Metadata for BrokenCatalog {
        fn table(&self, _: &str) -> Result<Table, SbroadError> {
            Err(SbroadError::Other("broken catalog".into()))
        }
        fn get_index_id(&self, _: &str, _: &str) -> Result<u32, SbroadError> {
            unreachable!()
        }
        fn function(&self, _: &str) -> Result<&Function, SbroadError> {
            unreachable!()
        }
    }
    let error = new_pipeline(r#"SELECT * FROM "t""#, &BrokenCatalog).unwrap_err();
    assert_eq!(error, SbroadError::Other("broken catalog".into()));
}

/// A CTE shadows a view with the same name.
#[test]
fn cte_shadows_a_view() {
    let plan = optimized(r#"explain (logical) WITH v AS (SELECT "b" FROM "t") SELECT * FROM v"#);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (v.b::int -> b)
      scan cte v($0)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        projection (t.b::int -> b)
          scan t
    ");
}

#[test]
fn views_are_read_only() {
    for sql in [
        r#"INSERT INTO v VALUES (1, 2)"#,
        r#"UPDATE v SET "b" = 1"#,
        r#"DELETE FROM v"#,
        r#"TRUNCATE v"#,
    ] {
        let error = transform_into_plan(sql, &[], &metadata()).unwrap_err();
        assert_eq!(
            error,
            SbroadError::Invalid(Entity::Table, Some(r#""v" is a view, not a table"#.into())),
            "{sql}"
        );
    }
}

#[test]
fn create_view_is_parsed_with_its_query_text() {
    let sql = r#"CREATE VIEW IF NOT EXISTS "V" (x, "Y") AS SELECT "a", "b" FROM "t" WAIT APPLIED LOCALLY OPTION (TIMEOUT = 3)"#;
    let plan = transform_into_plan(sql, &[], &metadata()).unwrap();
    let node = plan.get_ddl_node(plan.get_top().unwrap()).unwrap();
    let Ddl::CreateView(CreateView {
        name,
        columns,
        query,
        if_not_exists,
        wait_applied_globally,
        timeout,
    }) = node
    else {
        panic!("expected CREATE VIEW, got {node:?}")
    };
    assert_eq!(name, "V");
    assert_eq!(columns, &["x", "Y"]);
    assert_eq!(query, r#"SELECT "a", "b" FROM "t""#);
    assert!(if_not_exists);
    assert!(!wait_applied_globally);
    assert_eq!(timeout.us, 3_000_000);

    // The body is not parsed into the plan: there is no scan of "t".
    assert!(plan.relations.get("t").is_none());

    // Without the trailing options the body runs to the end of the statement.
    let sql = r#"create view v as select "a" as wait from "t" where "a" = 1 order by 1 limit 1"#;
    let plan = transform_into_plan(sql, &[], &metadata()).unwrap();
    let Ddl::CreateView(CreateView { query, columns, .. }) =
        plan.get_ddl_node(plan.get_top().unwrap()).unwrap()
    else {
        panic!("expected CREATE VIEW")
    };
    assert_eq!(
        query,
        r#"select "a" as wait from "t" where "a" = 1 order by 1 limit 1"#
    );
    assert!(columns.is_empty());

    let error = transform_into_plan(
        r#"CREATE VIEW v (a, a) AS SELECT "a", "b" FROM "t""#,
        &[],
        &metadata(),
    )
    .unwrap_err();
    assert_eq!(
        error,
        SbroadError::DuplicatedValue(r#"column "a" specified more than once"#.into())
    );
}

#[test]
fn drop_view_is_parsed() {
    let sql = r#"DROP VIEW IF EXISTS v WAIT APPLIED GLOBALLY OPTION (TIMEOUT = 2)"#;
    let plan = transform_into_plan(sql, &[], &metadata()).unwrap();
    let node = plan.get_ddl_node(plan.get_top().unwrap()).unwrap();
    let Ddl::DropView(DropView {
        name,
        if_exists,
        wait_applied_globally,
        timeout,
    }) = node
    else {
        panic!("expected DROP VIEW, got {node:?}")
    };
    assert_eq!(name, "v");
    assert!(if_exists);
    assert!(wait_applied_globally);
    assert_eq!(timeout.us, 2_000_000);
}

/// The query of a view lists its columns: `*` and `t.*` are rejected in
/// any select list of it. `count(*)`, a product and a string stay.
#[test]
fn view_query_lists_its_columns() {
    let error = || {
        SbroadError::Invalid(
            Entity::View,
            Some(r#"the query of view "v" must list its columns instead of *"#.into()),
        )
    };
    for query in [
        r#"SELECT * FROM "t""#,
        r#"SELECT "t".* FROM "t""#,
        r#"SELECT "a", * FROM "t""#,
        r#"SELECT "a" FROM (SELECT * FROM "t")"#,
        r#"WITH c AS (SELECT * FROM "t") SELECT "a" FROM c"#,
        r#"SELECT "a" FROM "t" UNION ALL SELECT * FROM "global_t""#,
        r#"SELECT "a" FROM "t" WHERE EXISTS (SELECT * FROM "t")"#,
        r#"SELECT "a" FROM "t" WHERE "a" IN (SELECT * FROM "global_t")"#,
        r#"SELECT DISTINCT * FROM "t""#,
        r#"SELECT x.*, y."a" FROM "global_t" AS x JOIN "t" AS y ON true"#,
        r#"VALUES ((SELECT * FROM "t"))"#,
    ] {
        assert_eq!(
            check_view_query_lists_columns("v", query),
            Err(error()),
            "{query}"
        );
    }
    for query in [
        r#"SELECT count(*) AS n FROM "t""#,
        r#"SELECT "a" * 2 AS d, '*' AS s FROM "t""#,
        r#"SELECT count(*) OVER () AS n FROM "t""#,
        r#"SELECT count(DISTINCT "a") AS n FROM "t""#,
        r#"VALUES (1, 2)"#,
    ] {
        assert_eq!(
            check_view_query_lists_columns("v", query),
            Ok(()),
            "{query}"
        );
    }
}

#[test]
fn view_query_is_checked() {
    let metadata = metadata();

    let error =
        build_view_plan("v", r#"SELECT "a" FROM "t" WHERE "a" = $1"#, &[], &metadata).unwrap_err();
    assert_eq!(
        error,
        SbroadError::Invalid(
            Entity::View,
            Some(r#"the query of view "v" must not have parameters"#.into())
        )
    );

    let error = build_view_plan("v", r#"DELETE FROM "t""#, &[], &metadata).unwrap_err();
    assert_eq!(
        error,
        SbroadError::Invalid(
            Entity::View,
            Some(r#"the query of view "v" must be a SELECT or VALUES"#.into())
        )
    );

    let error = build_view_plan(
        "v",
        r#"SELECT "a" FROM "t""#,
        &["x".into(), "y".into()],
        &metadata,
    )
    .unwrap_err();
    assert_eq!(
        error,
        SbroadError::UnexpectedNumberOfValues("expected 1 columns in view, got 2".into())
    );

    let error =
        build_view_plan("v", r#"SELECT "a" AS x, "b" AS x FROM "t""#, &[], &metadata).unwrap_err();
    assert_eq!(
        error,
        SbroadError::DuplicatedValue(r#"column "x" specified more than once"#.into())
    );

    // The names of the view take part in the check.
    let error =
        build_view_plan("v", r#"SELECT "a", "b" FROM "t""#, &["b".into()], &metadata).unwrap_err();
    assert_eq!(
        error,
        SbroadError::DuplicatedValue(r#"column "b" specified more than once"#.into())
    );

    let error =
        build_view_plan("v", r#"SELECT "a" FROM "no_such_table""#, &[], &metadata).unwrap_err();
    assert_eq!(
        error,
        SbroadError::NotFound(Entity::Table, r#"with name "no_such_table""#.into())
    );
}

/// The arguments of functions, TRIM and LIKE in a view got their casts when
/// the view plan was built. The query that uses the view must not cast them
/// again: its type report does not know the nodes of the view.
#[test]
fn view_with_function_calls() {
    let metadata = RouterConfigurationMock::new()
        .with_view("arr", "SELECT value FROM unnest(ARRAY[1, 2, 3])", &[])
        .with_view(
            "funcs",
            r#"SELECT lower("b"::text) AS l, trim("b"::text) AS r FROM "t" WHERE "b"::text LIKE 'x%'"#,
            &[],
        );
    let optimized = |sql: &str| {
        let mut plan = transform_into_plan(sql, &[], &metadata).unwrap();
        plan.bind_params(vec![], Default::default()).unwrap();
        plan.optimize().unwrap();
        plan
    };

    let plan = optimized(r#"explain (logical) SELECT * FROM arr"#);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @"
    projection (arr.value::int -> value)
      scan arr
        projection (unnest.value::int -> value)
          scan unnest(ARRAY[1::int, 2::int, 3::int])
    ");

    let plan = optimized(
        r#"explain (logical) SELECT "a" FROM "t" WHERE "a" IN (SELECT value FROM arr) AND EXISTS (SELECT l FROM funcs WHERE l = 'x')"#,
    );
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.a::int -> a)
      selection ((t.a::int in ROW($1) and exists ROW($0)))
        scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (funcs.l::text -> l)
            selection (funcs.l::text = 'x'::text)
              scan funcs
                projection (lower(t.b::int::text)::text -> l, TRIM(t.b::int::text) -> r)
                  selection (t.b::int::text LIKE 'x%'::text ESCAPE '\'::text)
                    scan t
    subquery $1:
      scan
        projection (arr.value::int -> value)
          scan arr
            projection (unnest.value::int -> value)
              scan unnest(ARRAY[1::int, 2::int, 3::int])
    ");

    let plan = optimized(r#"explain (logical) SELECT upper(l), r FROM funcs"#);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (upper(funcs.l::text::text)::text -> col_1, funcs.r::text -> r)
      scan funcs
        projection (lower(t.b::int::text)::text -> l, TRIM(t.b::int::text) -> r)
          selection (t.b::int::text LIKE 'x%'::text ESCAPE '\'::text)
            scan t
    ");
}
