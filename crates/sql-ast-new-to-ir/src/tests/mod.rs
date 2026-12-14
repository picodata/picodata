use sql_ast_new_corpus::MockCatalog;

use sql_ast_new_nodes::{AbstractSyntaxTree, MAX_TARGET_ENTRIES};

use sql_frontend::frontend::sql::transform_into_plan_old;

use sql_frontend::frontend::sql::Ast;
use sql_ir::ir::metadata::Metadata;
use sql_ir::ir::node::expression::Expression;
use sql_ir::ir::node::relational::Relational;
use sql_ir::ir::node::{Projection, Reference, ReferenceAsteriskSource, ReferenceTarget};
use sql_ir::ir::relation::{ColumnRole, SpaceEngine};
use sql_ir::ir::tree::traversal::PostOrder;
use sql_ir::ir::types::{DerivedType, NestedType, UnrestrictedType};
use sql_ir::ir::Plan;

use super::{AnalyzedAst, AstTranslator};

// -------------------------------- Utils ---------------------------------

/// The catalog these tests analyze against.
///
/// `MockCatalog` — the builder `sql-ast-new-corpus` registers the corpus schema
/// on — takes tables the way a `CREATE TABLE` would give them, so what a case
/// reads off `t1` is right here and not behind a fixture's own conventions.
/// This suite types every SQL construct it can, and wants a column of each type
/// to do it with; register further test-local tables here and every helper
/// below sees them.
///
/// Note that `text` and `string` are one type (`UnrestrictedType::String`), so
/// the DDL pinned by [`mocked_tables_reference`] renders both spellings as
/// `text`.
fn catalog() -> MockCatalog {
    use UnrestrictedType::{Boolean, Datetime, Decimal, Double, Integer, Map, String};

    let mut catalog = MockCatalog::new();
    catalog.add_sharded(
        "t1",
        &[
            ("a", Integer, true),
            ("b", Integer, false),
            ("c", Double, true),
            ("d", Decimal, true),
            ("e", String, true),
            ("f", String, true),
            ("g", Boolean, true),
        ],
        &["a", "b"],
        &["b"],
    );
    catalog.add_sharded(
        "t2",
        &[
            ("a", Double, true),
            ("b", Decimal, false),
            ("c", Integer, true),
            ("d", String, true),
            ("e", Boolean, true),
            ("f", Datetime, true),
            ("g", String, true),
        ],
        &["c", "d"],
        &["b"],
    );
    catalog.add_sharded(
        "t3",
        &[("a", Integer, true), ("b", String, false)],
        &["a", "b"],
        &["a"],
    );
    catalog.add_sharded(
        "t4",
        &[("a", Integer, true), ("b", String, false)],
        &["a", "b"],
        &["a"],
    );
    catalog.add_sharded(
        "t5",
        &[("c", Integer, true), ("d", String, false)],
        &["c", "d"],
        &["c"],
    );
    // The one table with a composite primary key. Functional dependency is a
    // whole-key rule - grouping by part of a key determines nothing - and a
    // single-column key cannot tell the two apart.
    catalog.add_sharded(
        "t6",
        &[
            ("k1", Integer, false),
            ("k2", Integer, false),
            ("v", Integer, true),
        ],
        &["k1"],
        &["k1", "k2"],
    );
    // The one table with a JSON column: the only container a bracket chain
    // can index more than once (nested arrays are not supported).
    catalog.add_sharded(
        "t7",
        &[("a", Integer, false), ("m", Map, true)],
        &["a"],
        &["a"],
    );

    // Add indexes
    catalog.add_index("t1_a", "t1", &["a"]);

    catalog
}

/// Render one mocked table as the CREATE TABLE statement it stands in for
/// (user columns only; types in their `::type`-suffix spelling).
fn table_ddl(catalog: &MockCatalog, name: &str) -> String {
    let table = catalog.table(name).expect("mocked table must exist");
    let key_columns = |positions: &[usize]| {
        positions
            .iter()
            .map(|&pos| format!("\"{}\"", table.columns[pos].name))
            .collect::<Vec<_>>()
            .join(", ")
    };

    let mut ddl = format!("CREATE TABLE \"{}\" (\n", table.name);
    for column in &table.columns {
        if *column.get_role() != ColumnRole::User {
            continue;
        }
        let ty = column.r#type.get().as_ref().expect("mocked type is known");
        let nullability = if column.is_nullable {
            "NULL"
        } else {
            "NOT NULL"
        };
        ddl.push_str(&format!("    \"{}\" {ty} {nullability},\n", column.name));
    }
    ddl.push_str(&format!(
        "    PRIMARY KEY ({})\n",
        key_columns(&table.primary_key.positions)
    ));
    let engine = match table.engine() {
        SpaceEngine::Memtx => "MEMTX",
        SpaceEngine::Vinyl => "VINYL",
    };
    let sharding_key = key_columns(table.get_sk().expect("mocked table is sharded"));
    ddl.push_str(&format!(
        ") USING {engine} DISTRIBUTED BY ({sharding_key});"
    ));
    ddl
}

/// The mocked tables used throughout these tests, rendered from the catalog
/// itself so this reference cannot go stale.
#[test]
fn mocked_tables_reference() {
    let catalog = catalog();
    let ddl = ["t1", "t2", "t3", "t4", "t5", "t6", "t7"]
        .map(|name| table_ddl(&catalog, name))
        .join("\n\n");
    insta::assert_snapshot!(ddl, @r#"
    CREATE TABLE "t1" (
        "a" int NULL,
        "b" int NOT NULL,
        "c" double NULL,
        "d" decimal NULL,
        "e" text NULL,
        "f" text NULL,
        "g" bool NULL,
        PRIMARY KEY ("b")
    ) USING MEMTX DISTRIBUTED BY ("a", "b");

    CREATE TABLE "t2" (
        "a" double NULL,
        "b" decimal NOT NULL,
        "c" int NULL,
        "d" text NULL,
        "e" bool NULL,
        "f" datetime NULL,
        "g" text NULL,
        PRIMARY KEY ("b")
    ) USING MEMTX DISTRIBUTED BY ("c", "d");

    CREATE TABLE "t3" (
        "a" int NULL,
        "b" text NOT NULL,
        PRIMARY KEY ("a")
    ) USING MEMTX DISTRIBUTED BY ("a", "b");

    CREATE TABLE "t4" (
        "a" int NULL,
        "b" text NOT NULL,
        PRIMARY KEY ("a")
    ) USING MEMTX DISTRIBUTED BY ("a", "b");

    CREATE TABLE "t5" (
        "c" int NULL,
        "d" text NOT NULL,
        PRIMARY KEY ("c")
    ) USING MEMTX DISTRIBUTED BY ("c", "d");

    CREATE TABLE "t6" (
        "k1" int NOT NULL,
        "k2" int NOT NULL,
        "v" int NULL,
        PRIMARY KEY ("k1", "k2")
    ) USING MEMTX DISTRIBUTED BY ("k1");

    CREATE TABLE "t7" (
        "a" int NOT NULL,
        "m" map NULL,
        PRIMARY KEY ("a")
    ) USING MEMTX DISTRIBUTED BY ("a");
    "#);
}

fn analyzed<'q>(
    query: &'q str,
    param_types: &'q [DerivedType],
    metadata: &'q impl Metadata,
) -> AnalyzedAst<'q> {
    AbstractSyntaxTree::<'q>::new(query)
        .expect("expected to build AST")
        .analyze(metadata, param_types)
        .expect("expected to analyze AST")
}

/// The hidden item of a sort key counts toward the width of the projection, and
/// a key that reads the projected items adds none.
#[test]
fn hidden_sort_item_counts_toward_width() {
    let meta = catalog();
    let query = |width: usize, key| {
        let items = vec!["a"; width - 1].join(", ");
        format!("SELECT {items}, b + 1 FROM t1 ORDER BY {key}")
    };
    analyzed(&query(2000, "a + 1"), &[], &meta)
        .translate()
        .unwrap();
    for key in ["b", "b + 1"] {
        analyzed(&query(1999, key), &[], &meta).translate().unwrap();
        let err = analyzed(&query(2000, key), &[], &meta)
            .translate()
            .map(drop)
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "target lists can have at most 2000 entries",
            "{key}"
        );
    }
}

#[test]
fn effective_sort_key_count_limit() {
    let meta = catalog();
    let doubled_keys = vec!["a NULLS LAST"; MAX_TARGET_ENTRIES / 2].join(", ");
    let partition_keys = vec!["a"; MAX_TARGET_ENTRIES - 1].join(", ");
    for template in [
        format!("SELECT a FROM t1 ORDER BY {doubled_keys}{{extra}}"),
        format!("SELECT row_number() OVER (ORDER BY {doubled_keys}{{extra}}) FROM t1"),
        format!(
            "SELECT row_number() OVER w FROM t1 WINDOW w AS (ORDER BY {doubled_keys}{{extra}})"
        ),
        format!(
            "SELECT row_number() OVER (w ORDER BY b{{extra}}) FROM t1 \
                 WINDOW w AS (PARTITION BY {partition_keys})"
        ),
    ] {
        analyzed(&template.replace("{extra}", ""), &[], &meta)
            .translate()
            .unwrap();
        let err = analyzed(&template.replace("{extra}", ", a"), &[], &meta)
            .translate()
            .map(drop)
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "target lists can have at most 2000 entries"
        );
    }
}

#[test]
fn select_without_scan() {
    let meta = catalog();
    let query = "SELECT 1, 2";

    let ir = analyzed(query, &[], &meta)
        .translate()
        .expect("expected to translate AST into IR plan");

    let arena = ir
        .formatted_arena()
        .expect("expected to get formatted arena");

    insta::assert_snapshot!(arena, @"
    ---------------------------------------------
    [id: 432] relation: SelectWithoutScan
    	Children:
    	Output:	[id: 064] expression: Row
    		List:
    		[id: 132] expression: Alias [name = col_1]
    			Child:
    			[id: 032] expression: Constant [value = 1]
    		[id: 332] expression: Alias [name = col_2]
    			Child:
    			[id: 232] expression: Constant [value = 2]
    ---------------------------------------------
    ")
}

#[test]
fn scan_with_indexed_by() {
    let meta = catalog();
    let query = "SELECT 1 + a FROM t1 INDEXED BY t1_a";

    let ir = analyzed(query, &[], &meta)
        .translate()
        .expect("expected to translate AST into IR plan");

    let arena = ir
        .formatted_arena()
        .expect("expected to get formatted arena");

    insta::assert_snapshot!(arena, @"
    ---------------------------------------------
    [id: 096] relation: ScanRelation
    	Relation: t1
    	[No children]
    	Columns: [a: int, b: int, c: double, d: decimal, e: text, f: text, g: bool, bucket_id: int (system)]
    ---------------------------------------------
    ---------------------------------------------
    [id: 296] relation: Projection
    	Children:
    		Child_id = 096
    	Output:	[id: 064] expression: Row
    		List:
    		[id: 232] expression: Alias [name = col_1]
    			Child:
    			[id: 132] expression: Arithmetic: [op: +]
    				Child
    				Left child
    				[id: 032] expression: Constant [value = 1]
    				Right child
    				[id: 196] expression: Reference
    					Alias: a
    					Referenced table name (or alias): t1
    					target_id: 096
    					Position: 0
    					Column type: int
    ---------------------------------------------
    ");

    assert!(ir.indexes.indexes.contains_key("t1_a"));
}

/// The scan keeps the bare index name: storage SQL quotes it once more.
#[test]
fn scan_with_indexed_by_quoted() {
    use sql_ir::ir::node::Node96;

    let mut meta = catalog();
    meta.add_index("T1_b", "t1", &["b"]);
    let query = r#"SELECT a FROM t1 INDEXED BY "T1_b""#;
    let indexed_by = |ir: &Plan| {
        ir.nodes.iter96().find_map(|node| match node {
            Node96::ScanRelation(scan) => scan.indexed_by.clone(),
            _ => None,
        })
    };

    let new = analyzed(query, &[], &meta).translate().unwrap();
    let old = transform_into_plan_old(query, &[], &meta).unwrap();
    assert_eq!(indexed_by(&new).as_deref(), Some("T1_b"));
    assert_eq!(indexed_by(&new), indexed_by(&old));
    assert!(new.indexes.indexes.contains_key("T1_b"));
}

#[test]
fn simple_select_with_cte() {
    let meta = catalog();
    let query = "WITH cte AS (SELECT a FROM t2) SELECT 1 + a FROM t1 INDEXED BY t1_a";

    let ir = analyzed(query, &[], &meta)
        .translate()
        .expect("expected to translate AST into IR plan");

    let arena = ir
        .formatted_arena()
        .expect("expected to get formatted arena");

    insta::assert_snapshot!(arena, @"
    ---------------------------------------------
    [id: 396] relation: ScanRelation
    	Relation: t1
    	[No children]
    	Columns: [a: int, b: int, c: double, d: decimal, e: text, f: text, g: bool, bucket_id: int (system)]
    ---------------------------------------------
    ---------------------------------------------
    [id: 596] relation: Projection
    	Children:
    		Child_id = 396
    	Output:	[id: 164] expression: Row
    		List:
    		[id: 332] expression: Alias [name = col_1]
    			Child:
    			[id: 232] expression: Arithmetic: [op: +]
    				Child
    				Left child
    				[id: 132] expression: Constant [value = 1]
    				Right child
    				[id: 496] expression: Reference
    					Alias: a
    					Referenced table name (or alias): t1
    					target_id: 396
    					Position: 0
    					Column type: int
    ---------------------------------------------
    ");

    assert!(ir.indexes.indexes.contains_key("t1_a"));
}

// --------------------------------- CTE ----------------------------------

/// Plan arena (reachable from the top) built by the new pipeline.
fn new_arena(query: &str, meta: &MockCatalog) -> String {
    analyzed(query, &[], meta)
        .translate()
        .expect("expected to translate AST into IR plan")
        .formatted_arena()
        .expect("expected to get formatted arena for new pipeline IR")
}

/// Plan arena built by the old pipeline.
fn old_arena(query: &str, meta: &MockCatalog) -> String {
    transform_into_plan_old(query, &[], meta)
        .expect("expected to transform query into IR plan with old pipeline")
        .formatted_arena()
        .expect("expected to get formatted arena for old pipeline IR")
}

/// Arena with node ids renumbered by first appearance: the old pipeline adds
/// argument casts and ordinal references in post-passes, so its raw ids
/// differ from an in-order translation of the same plan.
fn normalized(arena: &str) -> String {
    let id =
        regex::Regex::new(r"(id: |Child_id = |target_id: |Subquery_id = |rel_id: )(\d+)").unwrap();
    let mut seen: Vec<String> = Vec::new();
    id.replace_all(arena, |caps: &regex::Captures| {
        let raw = &caps[2];
        let pos = seen.iter().position(|s| s == raw).unwrap_or_else(|| {
            seen.push(raw.to_owned());
            seen.len() - 1
        });
        format!("{}{pos}", &caps[1])
    })
    .into_owned()
}

/// Asterisk marks of every projection's output columns, in post-order:
/// `formatted_arena` does not print them.
fn star_tags(plan: &Plan) -> Vec<Vec<Option<ReferenceAsteriskSource>>> {
    let top = plan.get_top().expect("expected plan top");
    PostOrder::new(&plan.nodes, |node| plan.nodes.rel_iter(node), top)
        .filter_map(|(id, _)| match plan.get_relation_node(id) {
            Ok(Relational::Projection(Projection { output, .. })) => Some(*output),
            _ => None,
        })
        .map(|output| {
            let cols = plan.get_row_list(output).expect("expected output row");
            cols.iter()
                .map(|&col| {
                    let child = plan.get_child_under_alias(col).expect("expected alias");
                    match plan.get_expression_node(child) {
                        Ok(Expression::Reference(r)) => r.asterisk_source.clone(),
                        _ => None,
                    }
                })
                .collect()
        })
        .collect()
}

/// DISTINCT flag of every projection, in post-order: `formatted_arena` does
/// not print it.
fn distinct_flags(plan: &Plan) -> Vec<bool> {
    let top = plan.get_top().expect("expected plan top");
    PostOrder::new(&plan.nodes, |node| plan.nodes.rel_iter(node), top)
        .filter_map(|(id, _)| match plan.get_relation_node(id) {
            Ok(Relational::Projection(Projection { is_distinct, .. })) => Some(*is_distinct),
            _ => None,
        })
        .collect()
}

fn new_star_tags(query: &str) -> Vec<Vec<Option<ReferenceAsteriskSource>>> {
    let meta = catalog();
    let plan = analyzed(query, &[], &meta)
        .translate()
        .expect("expected to translate AST into IR plan");
    star_tags(&plan)
}

/// The new pipeline must build the same plan as the old one.
fn assert_same_as_old(query: &str) {
    let meta = catalog();
    pretty_assertions::assert_eq!(
        normalized(&new_arena(query, &meta)),
        normalized(&old_arena(query, &meta))
    );
    let old = transform_into_plan_old(query, &[], &meta).expect("expected old plan");
    pretty_assertions::assert_eq!(new_star_tags(query), star_tags(&old), "asterisk marks");
    let new = analyzed(query, &[], &meta).translate().unwrap();
    assert_eq!(distinct_flags(&new), distinct_flags(&old), "DISTINCT");
}

/// An unaliased item is named after the column it reads, otherwise `col_N`
/// counted over the unnamed items only.
#[test]
fn unaliased_items() {
    for query in [
        "SELECT a FROM t1",
        "SELECT * FROM t1",
        "SELECT t1.* FROM t1",
        "SELECT a, a + 1, b, 2 FROM t1",
        "SELECT 1, 2",
        "SELECT * FROM (SELECT 1, a FROM t1)",
        "SELECT x FROM (SELECT a AS x FROM t1)",
        "SELECT a FROM t1 GROUP BY a",
        "SELECT a FROM t1 GROUP BY 1",
    ] {
        assert_same_as_old(query);
    }
}

/// Columns from `*` / `t.*` are marked like the old pipeline marks them: the
/// storage SQL writes the `*` back, which reads duplicate names by position.
#[test]
fn asterisk_tags() {
    for query in [
        "SELECT * FROM t1",
        "SELECT t1.* FROM t1",
        "SELECT *, * FROM t1",
        "SELECT a, *, t1.* FROM t1",
        "SELECT * FROM t1 JOIN t2 ON true",
        "SELECT t2.* FROM t1 JOIN t2 ON true",
        "SELECT * FROM (SELECT * FROM t1)",
        "WITH c AS (SELECT a FROM t1) SELECT * FROM c",
        "SELECT * FROM t1 GROUP BY 1, 2, 3, 4, 5, 6, 7",
        "SELECT * FROM t1 GROUP BY a, b, c, d, e, f, g",
    ] {
        assert_same_as_old(query);
    }
}

/// A `*` over a USING merge is not the FROM clause's column list, so none of
/// it is marked: one `*` in the storage SQL would bring back the merged-away
/// column. `t.*` is not affected by the merge. Old has no USING.
#[test]
fn asterisk_tags_using() {
    let tags = new_star_tags("SELECT * FROM t1 JOIN t1 AS x USING (a)");
    assert!(tags.iter().flatten().all(Option::is_none), "{tags:?}");

    let tags = new_star_tags("SELECT t1.* FROM t1 JOIN t1 AS x USING (a)");
    let t1 = Some(ReferenceAsteriskSource::new(Some("t1".into()), 0));
    assert_eq!(tags, vec![vec![t1; 7]]);
}

/// PostgreSQL names a call after the function, a cast and CASE after their
/// operand; old names them `col_N`.
#[test]
fn item_names_diverge_from_old() {
    let meta = catalog();
    let alias = regex::Regex::new(r"Alias \[name = (\w+)\]").unwrap();
    let names = |arena: &str| {
        let names: Vec<_> = alias
            .captures_iter(arena)
            .map(|c| c[1].to_owned())
            .collect();
        names.join(" ")
    };
    for (query, new_names, old_names) in [
        ("SELECT count(*) FROM t1", "count", "col_1"),
        ("SELECT CAST(a AS text) FROM t1", "a", "col_1"),
        ("SELECT CASE WHEN g THEN 1 ELSE b END FROM t1", "b", "col_1"),
        ("SELECT count(*), 1 FROM t1", "count col_1", "col_1 col_2"),
        ("SELECT row_number() OVER () FROM t1", "row_number", "col_1"),
        // Inner item, then the outer one reading it.
        (
            "SELECT * FROM (SELECT count(*) FROM t1)",
            "count count",
            "col_1 col_1",
        ),
    ] {
        assert_eq!(names(&new_arena(query, &meta)), new_names, "{query}");
        assert_eq!(names(&old_arena(query, &meta)), old_names, "{query}");
    }
}

#[test]
fn cte_reference() {
    assert_same_as_old("WITH c AS (SELECT a AS a FROM t1) SELECT a AS a FROM c");
}

#[test]
fn cte_alias_names_the_scan() {
    assert_same_as_old("WITH c AS (SELECT a AS a FROM t1) SELECT a AS a FROM c AS q");
}

#[test]
fn cte_column_list_renames_by_position() {
    // `a` of `c` is the body's second column, `t1.b`.
    assert_same_as_old("WITH c (b, a) AS (SELECT a AS a, b AS b FROM t1) SELECT a AS a FROM c");
}

#[test]
fn cte_references_earlier_sibling() {
    assert_same_as_old(
        "WITH c1 AS (SELECT a AS a FROM t1), c2 AS (SELECT a AS a FROM c1) SELECT a AS a FROM c2",
    );
}

#[test]
fn cte_shadows_table() {
    assert_same_as_old("WITH t1 AS (SELECT c AS c FROM t2) SELECT c AS c FROM t1");
}

#[test]
fn cte_main_select_without_from() {
    // No FROM: one row, not one row per row of the CTE body.
    assert_same_as_old("WITH c AS (SELECT a AS a FROM t1) SELECT 1");
}

#[test]
fn cte_body_without_from_after_other_cte() {
    assert_same_as_old(
        "WITH c1 AS (SELECT a AS a FROM t1), c2 AS (SELECT 1 AS x) SELECT x AS x FROM c2",
    );
}

#[test]
fn cte_referenced_from_subquery() {
    assert_same_as_old(
        "WITH c AS (SELECT a AS a FROM t1) SELECT a AS a FROM (SELECT a AS a FROM c)",
    );
}

// The old pipeline rejects the cases below; they check which body the scan reads.

#[test]
fn cte_shadowed_by_nested_with() {
    // The old pipeline rejects the redefinition; the inner `c` wins here.
    let arena = new_arena(
        "WITH c AS (SELECT a AS a FROM t1) \
         SELECT b AS b FROM (WITH c AS (SELECT b AS b FROM t2) SELECT b AS b FROM c)",
        &catalog(),
    );
    assert!(arena.contains("Relation: t2"));
    assert!(!arena.contains("Relation: t1"));
}

#[test]
fn cte_body_with_own_with() {
    // The old grammar does not parse a WITH inside a CTE body.
    let arena = new_arena(
        "WITH c AS (WITH d AS (SELECT a AS a FROM t1) SELECT a AS a FROM d) SELECT a AS a FROM c",
        &catalog(),
    );
    assert_eq!(arena.matches("relation: ScanCte").count(), 2);
    assert!(arena.contains("Relation: t1"));
}

// -------------------------------- WHERE ---------------------------------

#[test]
fn where_comparison() {
    assert_same_as_old("SELECT a AS a FROM t1 WHERE b > 1");
}

#[test]
fn where_bucket_id() {
    assert_same_as_old("SELECT bucket_id AS x FROM t1 WHERE bucket_id = 1");
}

#[test]
fn where_each_comparison_op() {
    for op in ["=", "<>", "<", ">", "<=", ">="] {
        assert_same_as_old(&format!("SELECT a AS a FROM t1 WHERE a {op} b"));
    }
}

#[test]
fn where_and_or() {
    assert_same_as_old("SELECT a AS a FROM t1 WHERE b > 1 AND e = 'x' OR g");
}

#[test]
fn where_not() {
    assert_same_as_old("SELECT a AS a FROM t1 WHERE NOT g");
}

#[test]
fn where_and_chain_stays_left_nested() {
    assert_same_as_old("SELECT a AS a FROM t1 WHERE a = 1 AND b = 2 AND g");
}

/// The old pipeline rotates a right-nested AND one level up.
#[test]
fn where_right_nested_and_is_rotated() {
    assert_same_as_old("SELECT a AS a FROM t1 WHERE a = 1 AND (b = 2 AND g)");
    assert_same_as_old("SELECT a AS a FROM t1 WHERE a = 1 AND (b = 2 AND (e = 'x' AND g))");
    assert_same_as_old("SELECT a AS a FROM t1 WHERE a = 1 AND ((b = 2 AND e = 'x') AND g)");
}

#[test]
fn where_over_cte() {
    assert_same_as_old("WITH c AS (SELECT a AS a FROM t1) SELECT a AS a FROM c WHERE a > 1");
}

// ------------------------------- GROUP BY -------------------------------

#[test]
fn group_by_column() {
    assert_same_as_old("SELECT a AS a, count(*) AS c FROM t1 GROUP BY a");
}

#[test]
fn group_by_two_columns() {
    assert_same_as_old("SELECT a AS a, b AS b, sum(c) AS s FROM t1 GROUP BY a, b");
}

#[test]
fn group_by_expression() {
    assert_same_as_old("SELECT a + b AS s, count(*) AS c FROM t1 GROUP BY a + b");
}

#[test]
fn group_by_key_not_in_select_list() {
    assert_same_as_old("SELECT count(*) AS c FROM t1 GROUP BY a");
}

#[test]
fn group_by_ordinal_of_column() {
    assert_same_as_old("SELECT a AS a, count(*) AS c FROM t1 GROUP BY 1");
}

#[test]
fn group_by_alias_of_column() {
    assert_same_as_old("SELECT a AS x, count(*) AS c FROM t1 GROUP BY x");
}

#[test]
fn group_by_alias_of_expression() {
    assert_same_as_old("SELECT a + 1 AS x, count(*) AS c FROM t1 GROUP BY x");
}

#[test]
fn group_by_repeated_keys() {
    assert_same_as_old("SELECT a AS a, count(*) AS c FROM t1 GROUP BY a, a");
    assert_same_as_old("SELECT a AS a, count(*) AS c FROM t1 GROUP BY 1, 1");
}

/// The GroupBy node's section of an arena dump.
fn group_by_section(arena: &str) -> &str {
    let start = arena.find("relation: GroupBy").expect("plan has a GroupBy");
    let end = arena[start..].find("-----").expect("section ends");
    &arena[start..start + end]
}

/// Old pipeline defect: `replace_group_by_ordinals_with_references`
/// (sql-frontend `ir_populator/plan_ext.rs`) rewrites an ordinal only when
/// the select item is a bare column, so here the constant `1` stays the
/// grouping key. The new pipeline groups by the item, as `GROUP BY x` does.
#[test]
fn group_by_ordinal_of_expression_diverges_from_old() {
    let meta = catalog();
    let by_ordinal = "SELECT a + 1 AS x, count(*) AS c FROM t1 GROUP BY 1";
    let by_alias = "SELECT a + 1 AS x, count(*) AS c FROM t1 GROUP BY x";
    let new = new_arena(by_ordinal, &meta);
    pretty_assertions::assert_eq!(new, new_arena(by_alias, &meta));
    assert!(group_by_section(&new).contains("Arithmetic: [op: +]"));

    let old = group_by_section(&old_arena(by_ordinal, &meta)).to_owned();
    assert!(old.contains("Constant [value = 1]"));
    assert!(!old.contains("Arithmetic"));
}

/// Two keys naming one alias group by two copies of the aliased expression.
#[test]
fn group_by_repeated_alias() {
    let meta = catalog();
    for (by_alias, by_expr) in [
        (
            "SELECT a AS x, count(*) AS c FROM t1 GROUP BY x, x",
            "SELECT a AS x, count(*) AS c FROM t1 GROUP BY a, a",
        ),
        (
            "SELECT a + 1 AS x, count(*) AS c FROM t1 GROUP BY x, x",
            "SELECT a + 1 AS x, count(*) AS c FROM t1 GROUP BY a + 1, a + 1",
        ),
    ] {
        pretty_assertions::assert_eq!(
            normalized(&new_arena(by_alias, &meta)),
            normalized(&new_arena(by_expr, &meta))
        );
        assert_same_as_old(by_alias);
    }
}

// ------------------------------ Aggregates ------------------------------

#[test]
fn aggregates_without_group_by() {
    assert_same_as_old(
        "SELECT count(*) AS c, sum(a) AS s, min(b) AS mn, max(c) AS mx, avg(d) AS av, total(a) AS t FROM t1",
    );
}

/// Every aggregate argument is cast to its own type (Tarantool overload resolution).
#[test]
fn aggregate_argument_is_cast() {
    let query = "SELECT count(b) AS c FROM t1";
    assert_same_as_old(query);
    assert!(new_arena(query, &catalog()).contains("Cast [to = int]"));
}

/// An aggregate under a cast keeps its own type: the final stage reads it.
#[test]
fn aggregate_under_cast() {
    use sql_ir::ir::node::{Node64, ScalarFunction};

    let meta = catalog();
    for query in [
        "SELECT CAST(sum(c) AS int) AS x FROM t1",
        "SELECT CAST(count(*) AS text) AS x FROM t1",
        // An implicit cast: the old pipeline leaves `count(*)` uncast.
        "SELECT a AS a FROM t1 GROUP BY a HAVING count(*) > min(c)",
    ] {
        if !query.contains("HAVING") {
            assert_same_as_old(query);
        }
        let mut ir = analyzed(query, &[], &meta).translate().unwrap();
        assert!(ir.nodes.iter64().all(|node| !matches!(
            node,
            Node64::ScalarFunction(ScalarFunction { func_type, .. }) if func_type.get().is_none()
        )));
        ir.optimize().unwrap();
    }
}

#[test]
fn count_distinct() {
    assert_same_as_old("SELECT count(DISTINCT a) AS c FROM t1");
}

#[test]
fn group_concat() {
    assert_same_as_old("SELECT group_concat(e, ',') AS g FROM t1");
    assert_same_as_old("SELECT string_agg(f, ';') AS g FROM t1");
    assert_same_as_old("SELECT group_concat(DISTINCT e) AS g FROM t1");
}

// -------------------------------- HAVING --------------------------------

#[test]
fn having_aggregate() {
    assert_same_as_old("SELECT a AS a, count(*) AS c FROM t1 GROUP BY a HAVING count(*) > 1");
}

/// The select-list copy of an ordinal key must read the Having node, not the GroupBy.
#[test]
fn having_over_ordinal_key() {
    assert_same_as_old("SELECT a AS a, count(*) AS c FROM t1 GROUP BY 1 HAVING count(*) > 1");
}

#[test]
fn having_aggregate_and_key() {
    assert_same_as_old(
        "SELECT a AS a, max(b) AS m FROM t1 GROUP BY a HAVING max(b) > 10 AND a > 1",
    );
}

#[test]
fn having_key_not_in_select_list() {
    assert_same_as_old("SELECT count(*) AS c FROM t1 GROUP BY a HAVING a > 1");
}

#[test]
fn having_without_group_by() {
    assert_same_as_old("SELECT count(*) AS c FROM t1 HAVING count(*) > 0");
}

// ------------------------------- Combined -------------------------------

#[test]
fn where_group_by_having() {
    assert_same_as_old(
        "SELECT a AS a, max(b) AS m FROM t1 WHERE b > 0 GROUP BY a HAVING max(b) > 10",
    );
}

#[test]
fn distinct_with_group_by() {
    assert_same_as_old("SELECT DISTINCT a AS a FROM t1 GROUP BY a");
}

// --------------------------------- JOIN ---------------------------------

#[test]
fn join_on() {
    for query in [
        "SELECT t1.a AS a, t2.c AS c FROM t1 JOIN t2 ON t1.a = t2.c",
        "SELECT t1.a AS a, t2.c AS c FROM t1 LEFT JOIN t2 ON t1.a = t2.c",
        "SELECT t3.a AS a FROM t3 JOIN t4 ON true",
        "SELECT x.a AS a, y.b AS b FROM t3 AS x JOIN t4 AS y ON x.a = y.a",
        // The right-nested AND is rotated the way the old pipeline does it.
        "SELECT t1.a AS a FROM t1 JOIN t2 ON t1.a = t2.c AND (t1.b = t2.c AND t2.d = t1.e)",
    ] {
        assert_same_as_old(query);
    }
}

/// The second ON reads the chain built so far through the first join; WHERE
/// and the select list read the whole chain.
#[test]
fn join_chain() {
    assert_same_as_old(
        "SELECT t1.a AS a, t3.b AS b FROM t1 JOIN t2 ON t1.a = t2.c JOIN t3 ON t3.a = t2.c \
         WHERE t2.c = 1 AND t3.a = 2",
    );
}

/// The old pipeline turns CROSS JOIN into `INNER JOIN ... ON true`.
#[test]
fn join_cross() {
    for query in [
        "SELECT t1.a AS a, t2.c AS c FROM t1 CROSS JOIN t2",
        "SELECT * FROM t1 CROSS JOIN t2",
        "SELECT t1.a AS a FROM t1 CROSS JOIN t2 JOIN t3 ON t3.a = t2.c",
    ] {
        assert_same_as_old(query);
    }
}

#[test]
fn join_cte() {
    assert_same_as_old(
        "WITH c AS (SELECT c AS c FROM t2) SELECT t1.a AS a FROM t1 JOIN c ON t1.a = c.c",
    );
}

#[test]
fn join_grouped() {
    assert_same_as_old(
        "SELECT t1.a AS a, count(*) AS n FROM t1 JOIN t2 ON t1.a = t2.c \
         GROUP BY t1.a HAVING count(*) > 1",
    );
}

/// The old grammar has no USING, so the oracle is the equivalent ON query.
/// A bare reference to the merged column arrives as an identity cast, which
/// translation elides.
#[test]
fn join_using() {
    let meta = catalog();
    for (using, on) in [
        (
            "SELECT a AS a FROM t3 JOIN t4 USING (a)",
            "SELECT t3.a AS a FROM t3 JOIN t4 ON t3.a = t4.a",
        ),
        (
            "SELECT t3.a AS a FROM t3 LEFT JOIN t4 USING (a, b)",
            "SELECT t3.a AS a FROM t3 LEFT JOIN t4 ON t3.a = t4.a AND t3.b = t4.b",
        ),
    ] {
        assert_same_as_old(on);
        pretty_assertions::assert_eq!(
            normalized(&new_arena(using, &meta)),
            normalized(&new_arena(on, &meta))
        );
    }
}

/// USING over differently typed columns waits for Cast translation.
#[test]
fn join_using_mixed_types_unsupported() {
    let meta = catalog();
    assert!(
        analyzed("SELECT 1 AS x FROM t1 JOIN t2 USING (a)", &[], &meta)
            .translate()
            .is_err()
    );
}

/// Old pipeline defect: `build_join_condition_ir` (sql-frontend `ast/mod.rs`)
/// parses ON like any boolean expression, so an aggregate or a window function
/// lands in the join condition. PostgreSQL and the new analyzer reject both.
#[test]
fn join_on_aggregate_or_window_diverges_from_old() {
    let meta = catalog();
    for (query, old_marker) in [
        (
            "SELECT t1.a AS a FROM t1 JOIN t2 ON sum(t1.a) = t2.c",
            "ScalarFunction [name = sum",
        ),
        (
            "SELECT t1.a AS a FROM t1 JOIN t2 ON row_number() OVER () = t2.c",
            "expression: Over",
        ),
    ] {
        let err = AbstractSyntaxTree::new(query)
            .expect("expected to build AST")
            .analyze(&meta, &[])
            .err()
            .expect("expected the analyzer to reject the condition");
        assert!(err.to_string().contains("JOIN conditions"), "{err}");
        assert!(old_arena(query, &meta).contains(old_marker));
    }
}

// ---------------------------- SET OPERATIONS ----------------------------

#[test]
fn set_operations() {
    for query in [
        "SELECT a AS a FROM t1 UNION SELECT a AS a FROM t3",
        "SELECT a AS a FROM t1 UNION ALL SELECT a AS a FROM t3",
        "SELECT a AS a FROM t1 EXCEPT SELECT a AS a FROM t3",
        "SELECT a AS a FROM t1 EXCEPT DISTINCT SELECT a AS a FROM t3",
        // Left-associative: `(t1 UNION ALL t3) EXCEPT t4`.
        "SELECT a AS a FROM t1 UNION ALL SELECT a AS a FROM t3 EXCEPT SELECT a AS a FROM t4",
        "SELECT a AS a FROM t1 WHERE b = 1 UNION SELECT a AS a FROM t3 WHERE a = 2",
    ] {
        assert_same_as_old(query);
    }
}

#[test]
fn set_operation_with_cte() {
    assert_same_as_old(
        "WITH c AS (SELECT a AS a FROM t1) SELECT a AS a FROM c UNION SELECT a AS a FROM c",
    );
    // A non-projection CTE body is wrapped into a subquery to rename its columns.
    assert_same_as_old(
        "WITH c (x) AS (SELECT a AS a FROM t1 UNION SELECT a AS a FROM t3) SELECT x AS x FROM c",
    );
}

#[test]
fn set_operation_unsupported() {
    let meta = catalog();
    for (query, err) in [
        (
            "SELECT a AS a FROM t1 INTERSECT SELECT a AS a FROM t3",
            "INTERSECT is not supported",
        ),
        (
            "SELECT a AS a FROM t1 EXCEPT ALL SELECT a AS a FROM t3",
            "EXCEPT ALL is not supported",
        ),
    ] {
        let res = analyzed(query, &[], &meta).translate();
        assert_eq!(res.err().unwrap().to_string(), err, "{query}");
    }
}

/// The old grammar does not parse a WITH in an operand; the inner `c` wins there,
/// so the plan reaches its body (the only `b` alias).
#[test]
fn set_operation_operand_with_own_with() {
    let arena = new_arena(
        "WITH c AS (SELECT a AS a FROM t1) SELECT a AS a FROM c \
         UNION ALL (WITH c AS (SELECT b AS b FROM t1) SELECT b AS y FROM c)",
        &catalog(),
    );
    assert_eq!(arena.matches("relation: ScanCte").count(), 2);
    assert!(arena.contains("Alias [name = b]"));
}

/// SQL applies ORDER BY and LIMIT written after an operand to the whole
/// operation, so such an operand is read as `SELECT * FROM (operand)`; the
/// old grammar parses only that form.
#[test]
fn set_operation_operand_with_order_by_or_limit() {
    let meta = catalog();
    for (query, explicit) in [
        (
            "SELECT a AS a FROM t1 UNION ALL (SELECT a AS a FROM t3 LIMIT 1)",
            "SELECT a AS a FROM t1 UNION ALL SELECT * FROM (SELECT a AS a FROM t3 LIMIT 1)",
        ),
        (
            "(SELECT a AS a FROM t1 LIMIT 1) UNION ALL SELECT a AS a FROM t3",
            "SELECT * FROM (SELECT a AS a FROM t1 LIMIT 1) UNION ALL SELECT a AS a FROM t3",
        ),
        (
            "SELECT a AS a FROM t1 EXCEPT (SELECT a AS a FROM t3 ORDER BY 1 DESC LIMIT 1)",
            "SELECT a AS a FROM t1 EXCEPT \
             SELECT * FROM (SELECT a AS a FROM t3 ORDER BY 1 DESC LIMIT 1)",
        ),
        (
            "(SELECT a AS a FROM t1 ORDER BY 1) UNION SELECT a AS a FROM t3",
            "SELECT * FROM (SELECT a AS a FROM t1 ORDER BY 1) UNION SELECT a AS a FROM t3",
        ),
        // An operation in parentheses with its own LIMIT.
        (
            "SELECT a AS a FROM t1 \
             UNION ALL (SELECT a AS a FROM t3 UNION ALL SELECT a AS a FROM t4 LIMIT 1)",
            "SELECT a AS a FROM t1 UNION ALL \
             SELECT * FROM (SELECT a AS a FROM t3 UNION ALL SELECT a AS a FROM t4 LIMIT 1)",
        ),
        // Only `*` reads duplicate names by position.
        (
            "SELECT a AS x, b AS x FROM t3 UNION ALL (SELECT a AS x, b AS x FROM t4 LIMIT 1)",
            "SELECT a AS x, b AS x FROM t3 UNION ALL \
             SELECT * FROM (SELECT a AS x, b AS x FROM t4 LIMIT 1)",
        ),
    ] {
        pretty_assertions::assert_eq!(
            normalized(&new_arena(query, &meta)),
            normalized(&old_arena(explicit, &meta)),
            "{query}"
        );
        let old = transform_into_plan_old(explicit, &[], &meta).unwrap();
        assert_eq!(new_star_tags(query), star_tags(&old), "{query}");
    }
}

// --------------------------- ORDER BY / LIMIT ---------------------------

#[test]
fn order_by_and_limit() {
    for query in [
        "SELECT a AS a, b AS b FROM t1 ORDER BY 2 DESC, 1",
        // An expression sorts by the projected columns it reads.
        "SELECT a AS a, b AS b FROM t1 ORDER BY a + b",
        "SELECT a AS a FROM t1 ORDER BY t1.a",
        "SELECT a AS a, count(*) AS c FROM t1 GROUP BY a ORDER BY t1.a + 1",
        "SELECT a AS a FROM t1 ORDER BY (SELECT 1), t1.a DESC",
        // NULLS ordering sorts by IS NULL first.
        "SELECT a AS a FROM t1 ORDER BY a DESC NULLS FIRST",
        "SELECT a AS a FROM t1 ORDER BY a NULLS LAST",
        "SELECT a AS a, b AS b FROM t1 ORDER BY a + b DESC NULLS FIRST",
        "SELECT a AS a FROM t1 LIMIT 0",
        "SELECT a AS a FROM t1 LIMIT ALL",
        "SELECT a AS a FROM t1 ORDER BY 1 LIMIT 2",
        "SELECT DISTINCT a AS a FROM t1 ORDER BY 1",
        "SELECT 1 AS x ORDER BY 1",
        "SELECT a AS a, count(*) AS c FROM t1 GROUP BY a ORDER BY 2 DESC",
        "SELECT a AS a FROM t1 UNION ALL SELECT a AS a FROM t3 ORDER BY 1 LIMIT 1",
        "SELECT a AS a FROM t1 EXCEPT SELECT a AS a FROM t3 LIMIT 1",
        "SELECT x AS x FROM (SELECT a AS x FROM t1 ORDER BY 1 LIMIT 3)",
        "WITH c AS (SELECT a AS a FROM t1 ORDER BY 1 LIMIT 1) SELECT a AS a FROM c",
        "SELECT a AS a FROM t1 WHERE a = (SELECT a AS a FROM t3 ORDER BY 1 LIMIT 1)",
    ] {
        assert_same_as_old(query);
    }
}

/// The old grammar parses neither form.
#[test]
fn order_by_and_limit_new_only() {
    let meta = catalog();
    let arena = new_arena("VALUES (1), (2) ORDER BY 1 LIMIT 1", &meta);
    assert!(arena.contains("Order_by_element: 1"), "{arena}");
    assert!(arena.contains("Limit 1"), "{arena}");
}

/// A bare output name sorts by position; old by a reference to the column.
#[test]
fn order_by_name_diverges_from_old() {
    let meta = catalog();
    pretty_assertions::assert_eq!(
        normalized(&new_arena(
            "SELECT a AS a, b AS b FROM t1 ORDER BY b",
            &meta
        )),
        normalized(&old_arena(
            "SELECT a AS a, b AS b FROM t1 ORDER BY 2",
            &meta
        )),
    );
}

/// The AST does not keep an omitted direction apart from ASC.
#[test]
fn order_by_explicit_asc_diverges_from_old() {
    let meta = catalog();
    pretty_assertions::assert_eq!(
        normalized(&new_arena("SELECT a AS a FROM t1 ORDER BY 1 ASC", &meta)),
        normalized(&old_arena("SELECT a AS a FROM t1 ORDER BY 1", &meta)),
    );
}

/// A name in a sort expression reads the input column (PostgreSQL); old reads
/// the output column of that name, here `t1.b`.
#[test]
fn order_by_input_column_diverges_from_old() {
    let meta = catalog();
    pretty_assertions::assert_eq!(
        normalized(&new_arena(
            "SELECT b AS a, a AS b FROM t1 ORDER BY a + 1",
            &meta
        )),
        normalized(&old_arena(
            "SELECT b AS a, a AS b FROM t1 ORDER BY b + 1",
            &meta
        )),
    );
    pretty_assertions::assert_eq!(
        normalized(&new_arena(
            "SELECT b AS a, a AS b FROM t1 ORDER BY row_number() OVER (ORDER BY a)",
            &meta
        )),
        normalized(&old_arena(
            "SELECT b AS a, a AS b FROM t1 ORDER BY row_number() OVER (ORDER BY b)",
            &meta
        )),
    );
}

fn top_names(plan: &Plan) -> Vec<String> {
    let columns = plan.columns_of(plan.get_top().unwrap()).unwrap();
    columns.map(|column| column.unwrap().name.into()).collect()
}

/// `query` sorts by keys outside its select list (old rejects it), so its plan
/// is old's one for `explicit`, which projects them as trailing items, under a
/// projection of the first `visible` columns read through a subquery.
fn assert_hidden_same_as_old(query: &str, explicit: &str, visible: usize) {
    let old = transform_into_plan_old(explicit, &[], &catalog()).unwrap();
    assert_projected_back_same_as_old(query, explicit, &top_names(&old)[..visible]);
}

/// The plan of `query` is old's one for `explicit` under a projection of
/// `names` read through a subquery.
fn assert_projected_back_same_as_old(query: &str, explicit: &str, names: &[String]) {
    let meta = catalog();
    let mut new = analyzed(query, &[], &meta).translate().unwrap();
    let old = transform_into_plan_old(explicit, &[], &meta).unwrap();
    assert_eq!(top_names(&new), names, "{query}");
    let top = new.get_top().unwrap();
    let sq = new.get_first_rel_child(top).unwrap();
    assert!(
        matches!(new.get_relation_node(sq), Ok(Relational::ScanSubQuery(_))),
        "{query}"
    );
    // Top item `i` reads the subquery column `i`.
    let items = new
        .get_row_list(new.get_relational_output(top).unwrap())
        .unwrap();
    for (pos, &item) in items.iter().enumerate() {
        let child = new.get_child_under_alias(item).unwrap();
        assert!(
            matches!(
                new.get_expression_node(child),
                Ok(Expression::Reference(Reference {
                    target: ReferenceTarget::Single(t),
                    position,
                    ..
                })) if *t == sq && *position == pos
            ),
            "{query}"
        );
    }
    let below = new.get_first_rel_child(sq).unwrap();
    pretty_assertions::assert_eq!(
        normalized(&new.formatted_arena_subtree(below).unwrap()),
        normalized(&old.formatted_arena().unwrap()),
        "{query}"
    );
    // The top projection comes last in post-order.
    let tags = star_tags(&new);
    assert_eq!(tags[..tags.len() - 1], star_tags(&old), "{query}");
    let flags = distinct_flags(&new);
    assert_eq!(flags[..flags.len() - 1], distinct_flags(&old), "{query}");
    // LIMIT pushdown expects the projection over ORDER BY to keep every column.
    new.optimize().unwrap();
}

/// ORDER BY reads the body by name, so a duplicate name is renamed under it
/// and restored above it.
#[test]
fn order_by_duplicate_names() {
    for (query, explicit, names) in [
        (
            "SELECT a AS c, b AS c FROM t1 ORDER BY 1",
            "SELECT a AS c, b AS col_1 FROM t1 ORDER BY 1",
            &["c", "c"][..],
        ),
        (
            "SELECT a AS c, b AS c FROM t1 ORDER BY 2 LIMIT 1",
            "SELECT a AS c, b AS col_1 FROM t1 ORDER BY 2 LIMIT 1",
            &["c", "c"],
        ),
        // The new name does not clash with an item.
        (
            "SELECT a AS c, b AS c, c AS col_1 FROM t1 ORDER BY 1",
            "SELECT a AS c, b AS col_2, c AS col_1 FROM t1 ORDER BY 1",
            &["c", "c", "col_1"],
        ),
        // Nor does a hidden key.
        (
            "SELECT a AS c, b AS c FROM t1 ORDER BY e",
            "SELECT a AS c, b AS col_1, e AS col_2 FROM t1 ORDER BY col_2",
            &["c", "c"],
        ),
        (
            "SELECT 1 AS c, 2 AS c ORDER BY 1",
            "SELECT 1 AS c, 2 AS col_1 ORDER BY 1",
            &["c", "c"],
        ),
        // A set operation is named by its left operand.
        (
            "SELECT a AS c, a AS c FROM t1 UNION ALL SELECT a AS x, a AS y FROM t3 ORDER BY 1",
            "SELECT a AS c, a AS col_1 FROM t1 UNION ALL SELECT a AS x, a AS y FROM t3 ORDER BY 1",
            &["c", "c"],
        ),
    ] {
        let names: Vec<String> = names.iter().map(|name| name.to_string()).collect();
        assert_projected_back_same_as_old(query, explicit, &names);
    }
    // An operand under LIMIT, which old does not parse.
    let query = "(SELECT a AS c, a AS c FROM t1 LIMIT 1) \
                 UNION ALL SELECT a AS x, a AS y FROM t3 ORDER BY 1";
    let new = analyzed(query, &[], &catalog()).translate().unwrap();
    assert_eq!(top_names(&new), ["c", "c"]);
}

/// SQL writes the items of `*` back as `*`, so a `*` with a duplicate name
/// is expanded into references before it is renamed.
#[test]
fn order_by_duplicate_names_of_asterisk() {
    for (query, explicit, names) in [
        (
            "SELECT * FROM t3 JOIN t4 ON true ORDER BY 3",
            "SELECT t3.a AS a, t3.b AS b, t4.a AS col_1, t4.b AS col_2 \
             FROM t3 JOIN t4 ON true ORDER BY 3",
            &["a", "b", "a", "b"][..],
        ),
        (
            "SELECT * FROM t3 JOIN t4 ON true ORDER BY 3 LIMIT 1",
            "SELECT t3.a AS a, t3.b AS b, t4.a AS col_1, t4.b AS col_2 \
             FROM t3 JOIN t4 ON true ORDER BY 3 LIMIT 1",
            &["a", "b", "a", "b"],
        ),
        (
            "SELECT * FROM t3 JOIN t4 ON true ORDER BY 1 + 1",
            "SELECT t3.a AS a, t3.b AS b, t4.a AS col_1, t4.b AS col_2, 1 + 1 AS col_3 \
             FROM t3 JOIN t4 ON true ORDER BY col_3",
            &["a", "b", "a", "b"],
        ),
        // A `*` without a duplicate stays.
        (
            "SELECT t3.*, t4.* FROM t3 JOIN t4 ON true ORDER BY 3",
            "SELECT t3.*, t4.a AS col_1, t4.b AS col_2 FROM t3 JOIN t4 ON true ORDER BY 3",
            &["a", "b", "a", "b"],
        ),
        // The whole `*` is expanded, not only its duplicate.
        (
            "SELECT a, * FROM t3 ORDER BY 1",
            "SELECT a, t3.a AS col_1, t3.b AS b FROM t3 ORDER BY 1",
            &["a", "a", "b"],
        ),
    ] {
        let names: Vec<String> = names.iter().map(|name| name.to_string()).collect();
        assert_projected_back_same_as_old(query, explicit, &names);
    }
}

/// Storage cannot compare arrays. Query and window ORDER BY reject array keys.
#[test]
fn order_by_rejects_array_sort_keys() {
    let mut meta = catalog();
    meta.add_sharded(
        "arr",
        &[
            ("a", UnrestrictedType::Integer, false),
            ("xs", UnrestrictedType::Array(NestedType::Integer), true),
        ],
        &["a"],
        &["a"],
    );
    for query in [
        "SELECT * FROM arr ORDER BY xs",
        "SELECT * FROM arr ORDER BY 2",
        "SELECT * FROM arr ORDER BY 2 NULLS LAST",
        "SELECT * FROM arr ORDER BY arr.xs",
        "SELECT a FROM arr ORDER BY xs",
        "SELECT xs FROM arr UNION ALL SELECT xs FROM arr ORDER BY 1",
        "SELECT a FROM arr ORDER BY ARRAY[a]",
        "SELECT a FROM arr ORDER BY ARRAY[a] NULLS LAST",
        "SELECT a FROM arr ORDER BY (SELECT xs FROM arr LIMIT 1)",
        "SELECT count(*) OVER (ORDER BY a, ARRAY[a]) FROM arr",
        "SELECT count(*) OVER w FROM (SELECT ARRAY[1,2] AS arr FROM t1) t \
         WINDOW w AS (ORDER BY arr)",
        "SELECT count(*) OVER (w ORDER BY xs NULLS FIRST) FROM arr WINDOW w AS (PARTITION BY a)",
    ] {
        let err = analyzed(query, &[], &meta).translate().unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid expression: Array is not supported as a sort type for ORDER BY",
            "{query}"
        );
    }
    for query in [
        "SELECT * FROM arr ORDER BY 1",
        "SELECT a FROM arr ORDER BY ARRAY[a][1] DESC",
        "SELECT count(*) OVER (ORDER BY xs[1]) FROM arr",
    ] {
        analyzed(query, &[], &meta).translate().unwrap();
    }
}

/// Only `*` reads a name its source repeats, so the source is renamed first
/// and the `*` is expanded over it.
#[test]
fn order_by_duplicate_names_of_asterisk_over_duplicates() {
    for (query, explicit, names) in [
        (
            "SELECT * FROM (SELECT a AS x, b AS x FROM t3) AS s ORDER BY 2",
            "SELECT s.x AS x, s.col_1 AS col_1 \
             FROM (SELECT a AS x, b AS col_1 FROM t3) AS s ORDER BY 2",
            &["x", "x"][..],
        ),
        (
            "SELECT * FROM (SELECT * FROM t3 JOIN t4 ON true) AS s ORDER BY 3",
            "SELECT s.a AS a, s.b AS b, s.col_1 AS col_1, s.col_2 AS col_2 \
             FROM (SELECT t3.a AS a, t3.b AS b, t4.a AS col_1, t4.b AS col_2 \
             FROM t3 JOIN t4 ON true) AS s ORDER BY 3",
            &["a", "b", "a", "b"],
        ),
        (
            "SELECT * FROM (SELECT a AS x, b AS x FROM t3) AS s ORDER BY 1 + 1",
            "SELECT s.x AS x, s.col_1 AS col_1, 1 + 1 AS col_2 \
             FROM (SELECT a AS x, b AS col_1 FROM t3) AS s ORDER BY col_2",
            &["x", "x"],
        ),
        (
            "SELECT * FROM (SELECT a AS id, a AS x, b AS x FROM t3) AS s WHERE id > 2 ORDER BY 3",
            "SELECT s.id AS id, s.x AS x, s.col_1 AS col_1 FROM \
             (SELECT a AS id, a AS x, b AS col_1 FROM t3) AS s WHERE id > 2 ORDER BY 3",
            &["id", "x", "x"],
        ),
        (
            "SELECT * FROM (SELECT 1 AS x) JOIN (SELECT 2 AS x) ON true ORDER BY 2",
            "SELECT unnamed_subquery.x AS x, unnamed_subquery_1.x AS col_1 \
             FROM (SELECT 1 AS x) AS unnamed_subquery \
             JOIN (SELECT 2 AS x) AS unnamed_subquery_1 ON true ORDER BY 2",
            &["x", "x"],
        ),
        (
            "SELECT * FROM (SELECT a AS x FROM t3) JOIN (SELECT a AS x FROM t4) ON true \
             WHERE true ORDER BY 1 + 1",
            "SELECT unnamed_subquery.x AS x, unnamed_subquery_1.x AS col_1, 1 + 1 AS col_2 \
             FROM (SELECT a AS x FROM t3) AS unnamed_subquery \
             JOIN (SELECT a AS x FROM t4) AS unnamed_subquery_1 \
             ON true WHERE true ORDER BY col_2",
            &["x", "x"],
        ),
        // The source is one side of a join.
        (
            "SELECT s.* FROM (SELECT a AS x, b AS x FROM t3) AS s JOIN t4 ON true ORDER BY 2",
            "SELECT s.x AS x, s.col_1 AS col_1 \
             FROM (SELECT a AS x, b AS col_1 FROM t3) AS s JOIN t4 ON true ORDER BY 2",
            &["x", "x"],
        ),
        // The source restored its names after its own ORDER BY: it is read
        // below the restore, which would only be renamed again.
        (
            "SELECT * FROM (SELECT a AS x, b AS x FROM t3 ORDER BY 2) AS s ORDER BY 2",
            "SELECT s.x AS x, s.col_1 AS col_1 \
             FROM (SELECT a AS x, b AS col_1 FROM t3 ORDER BY 2) AS s ORDER BY 2",
            &["x", "x"],
        ),
        (
            "SELECT * FROM (SELECT a AS x, b AS x FROM t3 ORDER BY 2 LIMIT 1) AS s ORDER BY 2",
            "SELECT s.x AS x, s.col_1 AS col_1 \
             FROM (SELECT a AS x, b AS col_1 FROM t3 ORDER BY 2 LIMIT 1) AS s ORDER BY 2",
            &["x", "x"],
        ),
    ] {
        let names: Vec<String> = names.iter().map(|name| name.to_string()).collect();
        assert_projected_back_same_as_old(query, explicit, &names);
    }

    // The wrapper of an operand with ORDER BY reads names its operand
    // restored (old does not parse the operand).
    let meta = catalog();
    let query =
        "(SELECT a AS x, b AS x FROM t3 ORDER BY 2) UNION ALL SELECT a, b FROM t4 ORDER BY 2";
    let plan = analyzed(query, &[], &meta).translate().unwrap();
    assert_eq!(top_names(&plan), ["x", "x"]);
    let sq = plan.get_first_rel_child(plan.get_top().unwrap()).unwrap();
    let sorted = plan.get_first_rel_child(sq).unwrap();
    let names = plan.columns_of(sorted).unwrap();
    let names: Vec<String> = names.map(|column| column.unwrap().name.into()).collect();
    assert_eq!(names, ["x", "col_1"]);
}

/// A key the select list does not project sorts by a hidden item.
#[test]
fn order_by_hidden_column() {
    for (query, explicit, visible) in [
        (
            "SELECT a AS a FROM t1 ORDER BY b",
            "SELECT a AS a, b AS col_1 FROM t1 ORDER BY col_1",
            1,
        ),
        (
            "SELECT a AS a FROM t1 ORDER BY a + b DESC",
            "SELECT a AS a, a + b AS col_1 FROM t1 ORDER BY col_1 DESC",
            1,
        ),
        (
            "SELECT a AS a, b AS b FROM t1 ORDER BY 2, c, e",
            "SELECT a AS a, b AS b, c AS col_1, e AS col_2 FROM t1 ORDER BY 2, col_1, col_2",
            2,
        ),
        // A later key reads the hidden item of an earlier one.
        (
            "SELECT a AS a FROM t1 ORDER BY b, b + 1",
            "SELECT a AS a, b AS col_1 FROM t1 ORDER BY col_1, col_1 + 1",
            1,
        ),
        // The name does not clash with an item.
        (
            "SELECT a AS col_1 FROM t1 ORDER BY b",
            "SELECT a AS col_1, b AS col_2 FROM t1 ORDER BY col_2",
            1,
        ),
        (
            "SELECT a AS a FROM t1 ORDER BY b NULLS FIRST LIMIT 1",
            "SELECT a AS a, b AS col_1 FROM t1 ORDER BY col_1 NULLS FIRST LIMIT 1",
            1,
        ),
        (
            "SELECT a AS a FROM t1 GROUP BY a ORDER BY count(*)",
            "SELECT a AS a, count(*) AS col_1 FROM t1 GROUP BY a ORDER BY col_1",
            1,
        ),
        (
            "SELECT a AS a FROM t1 GROUP BY a ORDER BY count(*) LIMIT 2",
            "SELECT a AS a, count(*) AS col_1 FROM t1 GROUP BY a ORDER BY col_1 LIMIT 2",
            1,
        ),
        // The projection owns the subquery of a hidden key.
        (
            "SELECT a AS a FROM t1 ORDER BY b + (SELECT 1) LIMIT 1",
            "SELECT a AS a, b + (SELECT 1) AS col_1 FROM t1 ORDER BY col_1 LIMIT 1",
            1,
        ),
        // A key without columns may reach storage as a position: it is hidden too.
        (
            "SELECT a AS a FROM t1 ORDER BY 1 + 1",
            "SELECT a AS a, 1 + 1 AS col_1 FROM t1 ORDER BY col_1",
            1,
        ),
        (
            "SELECT 1 AS x ORDER BY 1 + 1",
            "SELECT 1 AS x, 1 + 1 AS col_1 ORDER BY col_1",
            1,
        ),
        // A parameter is a constant key, as in PostgreSQL; old rejects it.
        (
            "SELECT a AS a FROM t1 ORDER BY $1",
            "SELECT a AS a, $1 AS col_1 FROM t1 ORDER BY col_1",
            1,
        ),
        // A projected key under DISTINCT repeats the item, so the groups stay.
        (
            "SELECT DISTINCT a + 1 AS x FROM t1 ORDER BY a + 1",
            "SELECT DISTINCT a + 1 AS x, a + 1 AS col_1 FROM t1 ORDER BY col_1",
            1,
        ),
    ] {
        assert_hidden_same_as_old(query, explicit, visible);
    }
}

/// Old sums the sorted output, not each group (PostgreSQL).
#[test]
fn order_by_aggregate_diverges_from_old() {
    let meta = catalog();
    let query = "SELECT a AS a, count(*) AS c FROM t1 GROUP BY a ORDER BY sum(a)";
    let old = old_arena(query, &meta);
    let old_order_by = old.split("relation: OrderBy").nth(1).unwrap();
    let old_order_by = old_order_by.split("Children:").next().unwrap();
    assert!(old_order_by.contains("ScalarFunction [name = sum"), "{old}");
    assert_hidden_same_as_old(
        query,
        "SELECT a AS a, count(*) AS c, sum(a) AS col_1 FROM t1 GROUP BY a ORDER BY col_1",
        2,
    );
}

/// Operands keep their own types: the plan unifies them at the set operation
/// node, above an operand's DISTINCT or GROUP BY.
#[test]
fn set_operation_mixed_types() {
    for query in [
        "SELECT a AS a FROM t1 UNION SELECT c AS c FROM t1",
        "SELECT DISTINCT a AS a FROM t1 UNION ALL SELECT c AS c FROM t1",
        "SELECT a AS a FROM t1 GROUP BY 1 UNION ALL SELECT c AS c FROM t1",
        "SELECT a AS a FROM t1 UNION SELECT a AS a FROM t3 UNION ALL SELECT c AS c FROM t1",
        "SELECT a AS a FROM t1 EXCEPT SELECT d AS d FROM t1",
        "SELECT 1 AS x UNION SELECT c AS x FROM t1",
        // No cast below the operand's DISTINCT, aggregate or GROUP BY.
        "SELECT DISTINCT a + 0 AS x FROM t1 UNION ALL SELECT c AS c FROM t1",
        "SELECT sum(a) AS s FROM t1 UNION ALL SELECT c AS c FROM t1",
        "SELECT a + b AS x FROM t1 GROUP BY a + b UNION ALL SELECT c AS c FROM t1",
        // A reference to the unified column has the unified type.
        "WITH q AS (SELECT a AS x FROM t1 UNION SELECT c AS x FROM t1) SELECT x AS x FROM q",
    ] {
        assert_same_as_old(query);
    }
}

// ------------------------------ SUBQUERIES ------------------------------

#[test]
fn from_subquery() {
    for query in [
        "SELECT x AS x FROM (SELECT a AS x FROM t1) AS s",
        "SELECT s.x AS x FROM (SELECT a AS x FROM t1) AS s WHERE s.x > 1",
        "SELECT a AS a FROM (SELECT a AS a FROM t1)",
        // Unnamed subqueries are named in scan order, inner first.
        "SELECT a AS a FROM (SELECT a AS a FROM (SELECT a AS a FROM t1))",
        "SELECT x AS x FROM (SELECT a AS x FROM t1) JOIN (SELECT a AS y FROM t3) ON x = y",
        "SELECT t1.a AS a FROM t1 JOIN (SELECT a AS a FROM t3) AS s ON t1.a = s.a",
    ] {
        assert_same_as_old(query);
    }
}

/// An unnamed subquery skips names the query uses, wherever they appear.
#[test]
fn unnamed_subquery_skips_used_aliases() {
    for query in [
        "SELECT x AS x FROM (SELECT a AS x FROM t1) AS unnamed_subquery JOIN (SELECT a AS y FROM t3) ON x = y",
        "SELECT x AS x FROM (SELECT a AS x FROM t1) JOIN (SELECT a AS y FROM t3) AS unnamed_subquery ON x = y",
        "SELECT a AS a FROM (SELECT a AS a FROM (SELECT a AS a FROM t1)) AS unnamed_subquery",
        "SELECT x AS x FROM (SELECT a AS x FROM t1) JOIN (SELECT a AS y FROM t3) AS unnamed_subquery_1 ON x = y \
         JOIN (SELECT a AS z FROM t4) ON x = z",
        "SELECT x AS x FROM (SELECT a AS x FROM t1) JOIN t3 AS unnamed_subquery ON x = unnamed_subquery.a",
        "WITH unnamed_subquery AS (SELECT a AS y FROM t3) \
         SELECT x AS x FROM (SELECT a AS x FROM t1) JOIN unnamed_subquery AS u ON x = u.y",
    ] {
        assert_same_as_old(query);
    }

    let mut meta = catalog();
    meta.add_sharded(
        "unnamed_subquery",
        &[("a", UnrestrictedType::Integer, false)],
        &["a"],
        &["a"],
    );
    let query = "SELECT x AS x FROM (SELECT a AS x FROM t1) JOIN unnamed_subquery ON x = unnamed_subquery.a";
    pretty_assertions::assert_eq!(
        normalized(&new_arena(query, &meta)),
        normalized(&old_arena(query, &meta))
    );
}

/// The optimizer names a motion over a join from the same set.
#[test]
fn unnamed_join_skips_used_aliases() {
    let meta = catalog();
    let query =
        "WITH c AS (SELECT a AS a FROM t3) SELECT unnamed_join.a AS a FROM c AS unnamed_join \
                 LEFT JOIN t1 ON unnamed_join.a = t1.a LEFT JOIN c AS d ON unnamed_join.a = d.a";
    let optimized = |mut ir: Plan| ir.optimize().unwrap().formatted_arena().unwrap();
    let new = optimized(analyzed(query, &[], &meta).translate().unwrap());
    let old = optimized(transform_into_plan_old(query, &[], &meta).unwrap());
    assert!(new.contains("alias = unnamed_join_1]"));
    pretty_assertions::assert_eq!(normalized(&new), normalized(&old));
}

#[test]
fn expression_subquery() {
    for query in [
        "SELECT a AS a FROM t1 WHERE a IN (SELECT a AS a FROM t3)",
        "SELECT a AS a FROM t1 WHERE a NOT IN (SELECT a AS a FROM t3)",
        // Differently typed (int vs double): no cast on either side, compared as is,
        // like the old pipeline.
        "SELECT a AS a FROM t1 WHERE c IN (SELECT a AS a FROM t3)",
        "SELECT a AS a FROM t1 WHERE a IN (SELECT c AS c FROM t1)",
        "SELECT a AS a FROM t1 WHERE a = (SELECT c AS c FROM t1)",
        "SELECT a AS a FROM t1 WHERE c = (SELECT a AS a FROM t3)",
        "SELECT a AS a FROM t1 WHERE EXISTS (SELECT a AS a, b AS b FROM t3)",
        "SELECT a AS a FROM t1 WHERE NOT EXISTS (SELECT a AS a FROM t3)",
        "SELECT a AS a FROM t1 WHERE a = (SELECT a AS a FROM t3)",
        "SELECT a AS a FROM t1 WHERE a > (SELECT max(a) AS m FROM t3)",
        // The owner lists subqueries in expression order.
        "SELECT a AS a FROM t1 WHERE a IN (SELECT a AS a FROM t3) AND b IN (SELECT a AS a FROM t4)",
        "SELECT a AS a FROM t1 GROUP BY a, (SELECT a AS a FROM t3)",
        "SELECT a AS a FROM t1 GROUP BY a HAVING a IN (SELECT a AS a FROM t3)",
        "SELECT (SELECT a AS a FROM t3) AS x FROM t1",
        "SELECT (SELECT 1 AS y) AS x",
        "SELECT t1.a AS a FROM t1 JOIN t3 ON t1.a IN (SELECT a AS a FROM t4)",
        "SELECT x AS x FROM (SELECT a AS x FROM t1 WHERE a IN (SELECT a AS a FROM t3))",
        "SELECT a AS a FROM t1 WHERE a IN (SELECT a AS a FROM t3 WHERE a IN (SELECT a AS a FROM t4))",
    ] {
        assert_same_as_old(query);
    }
}

/// The optimizer takes only a bare operand against a subquery, not a cast one.
#[test]
fn expression_subquery_coerced_optimizes() {
    let meta = catalog();
    for query in [
        "SELECT a AS a FROM t1 WHERE a IN (SELECT c AS c FROM t1)",
        "SELECT a AS a FROM t1 WHERE a = (SELECT c AS c FROM t1)",
        "SELECT a AS a FROM t1 WHERE c = (SELECT a AS a FROM t3)",
        "SELECT a AS a FROM t1 WHERE a IN (SELECT a AS a FROM t3 UNION SELECT c AS c FROM t1)",
        // An integer left operand against a decimal sum.
        "SELECT a AS a FROM t1 WHERE a IN (SELECT sum(a) FROM t3)",
        "SELECT a AS a FROM t1 WHERE a IN (SELECT sum(a) OVER () FROM t3)",
        "SELECT a AS a FROM t1 WHERE a IN (SELECT sum(a) FILTER (WHERE a > 1) OVER () FROM t3)",
        "SELECT a AS a FROM t1 WHERE a IN (SELECT sum(a) OVER (PARTITION BY b) FROM t3)",
        "SELECT a AS a FROM t1 WHERE a = (SELECT sum(a) FROM t3)",
    ] {
        let mut plan = analyzed(query, &[], &meta).translate().unwrap();
        plan.optimize().unwrap_or_else(|e| panic!("{query}: {e}"));
    }
}

/// A row compares with every column of the subquery.
#[test]
fn row_compared_with_subquery() {
    for query in [
        "SELECT a AS a FROM t1 WHERE (a, b) IN (SELECT a AS a, a AS b FROM t3)",
        "SELECT a AS a FROM t1 WHERE (a, b) NOT IN (SELECT a AS a, a AS b FROM t3)",
        "SELECT a AS a FROM t1 WHERE (a, b) = (SELECT a AS a, a AS b FROM t3)",
        "SELECT a AS a FROM t1 WHERE (a, b) < (SELECT a AS a, a AS b FROM t3)",
        "SELECT a AS a FROM t1 WHERE (a, c) IN (SELECT a AS a, a AS b FROM t3)",
        "SELECT (a, b) IN (SELECT a AS a, a AS b FROM t3) AS x FROM t1 GROUP BY a, b",
    ] {
        assert_same_as_old(query);
    }
}

#[test]
fn expression_subquery_unsupported() {
    let meta = catalog();
    let query = "SELECT a AS a FROM t1 WHERE EXISTS (SELECT a AS a FROM t3 WHERE t3.a = t1.a)";
    assert!(analyzed(query, &[], &meta).translate().is_err(), "{query}");
}

#[test]
fn group_by_ordinal_of_expression_subquery() {
    let meta = catalog();
    for query in [
        "SELECT (SELECT 1 AS y) AS x FROM t1 GROUP BY 1",
        "SELECT a IN (SELECT a FROM t3) AS x, count(*) OVER () FROM t1 GROUP BY x, 1 ORDER BY x",
        // The projected copy of the key reads its subquery too.
        "SELECT b + (SELECT max(a) FROM t3) AS x, count(*) FROM t1 GROUP BY x",
        "SELECT b + (SELECT max(a) FROM t3) AS x, count(*) FROM t1 GROUP BY 1",
    ] {
        let mut plan = analyzed(query, &[], &meta).translate().unwrap();
        plan.optimize().unwrap_or_else(|e| panic!("{query}: {e}"));
    }
}

#[test]
fn table_function() {
    for query in [
        "SELECT value AS v FROM generate_series(1, 3)",
        "SELECT * FROM generate_series(1, 3, 2) WITH ORDINALITY AS g",
        "SELECT g.value AS v, g.ordinality AS o FROM generate_series(1, 3) WITH ORDINALITY AS g",
        "SELECT value AS v FROM unnest(ARRAY[1, 2])",
        "SELECT * FROM unnest(ARRAY[1], ARRAY['a']) WITH ORDINALITY",
        // The arguments read the join chain on the left.
        "SELECT t1.a AS a, s.value AS v FROM t1 JOIN generate_series(1, t1.a) AS s ON true",
        "SELECT s.value AS v FROM t1 JOIN t3 ON t1.a = t3.a LEFT \
         JOIN generate_series(t1.a, t3.a) AS s ON true",
        "SELECT value AS v FROM generate_series(1, (SELECT max(a) AS m FROM t3))",
    ] {
        assert_same_as_old(query);
    }
}

// -------------------------------- VALUES --------------------------------

#[test]
fn values() {
    for query in [
        "VALUES (1, 'a'), (2, 'b')",
        "VALUES (NULL), (1)",
        // The parameter takes the type of the other row.
        "VALUES ($1), (1)",
        // The subquery is owned by `Values`.
        "VALUES ((SELECT a AS a FROM t3))",
        "WITH w(x) AS (VALUES (1)) SELECT x AS x FROM w",
    ] {
        assert_same_as_old(query);
    }
}

#[test]
fn in_values() {
    for query in [
        "SELECT a AS a FROM t1 WHERE a IN (VALUES (1), (2))",
        "SELECT a AS a FROM t1 WHERE a NOT IN (VALUES (1), (2))",
        "SELECT a AS a FROM t1 WHERE (a, b) IN (VALUES (1, 2))",
        "SELECT (VALUES (1)) AS x",
    ] {
        assert_same_as_old(query);
    }
}

/// VALUES columns keep the old names `COLUMN_1..N`, not PostgreSQL's `column1..N`.
#[test]
fn values_column_names() {
    for query in [
        "SELECT * FROM (VALUES (1, 2))",
        "WITH w AS (VALUES (1)) SELECT * FROM w",
        r#"SELECT "COLUMN_2" AS x FROM (VALUES (1, 2)) WHERE "COLUMN_1" = 1"#,
    ] {
        assert_same_as_old(query);
    }
}

/// The analyzer casts the int row to the common type; old leaves it as is.
#[test]
fn values_mixed_types_diverges_from_old() {
    let meta = catalog();
    let query = "VALUES (1), ((SELECT c AS c FROM t1))";
    assert!(new_arena(query, &meta).contains("Cast [to = double]"));
    assert!(!old_arena(query, &meta).contains("Cast"));
}

// ----------------------------- Expressions ------------------------------

/// The new pipeline builds the same plan as the old one and leaves no IR type
/// field (`func_type`, `col_type`, `cast_to`, `param_type`) unknown.
fn assert_typed_same_as_old(query: &str) {
    assert_same_as_old(query);
    let arena = new_arena(query, &catalog());
    assert!(!arena.contains("unknown"), "{query}\n{arena}");
}

/// Numeric coercions are intentional; the old pipeline leaves operands unchanged.
#[test]
fn numeric_coercions_diverge_from_old() {
    let meta = catalog();
    for (query, explicit) in [
        (
            "SELECT a + c AS x FROM t1",
            "SELECT CAST(a AS double) + c AS x FROM t1",
        ),
        (
            "SELECT CASE WHEN g THEN a ELSE c END AS x FROM t1",
            "SELECT CASE WHEN g THEN CAST(a AS double) ELSE c END AS x FROM t1",
        ),
        (
            "SELECT CASE WHEN g THEN c ELSE a END AS x FROM t1",
            "SELECT CASE WHEN g THEN c ELSE CAST(a AS double) END AS x FROM t1",
        ),
    ] {
        let new = new_arena(query, &meta);
        pretty_assertions::assert_eq!(
            normalized(&new),
            normalized(&old_arena(explicit, &meta)),
            "{query}"
        );
        assert_eq!(new.matches("Cast [to = double]").count(), 1, "{query}");
        assert!(!old_arena(query, &meta).contains("Cast"), "{query}");
    }
}

/// A compared operand drops its numeric coercion, as in the old pipeline: the
/// storage compares numbers by value, and a sharding key stays bare for bucket
/// discovery. An explicit cast stays, of a literal or parameter too: the
/// rounded value is what compares.
#[test]
fn numeric_comparisons_same_as_old() {
    for query in [
        "SELECT a AS a FROM t1 WHERE c = a",
        "SELECT a AS a FROM t1 WHERE c = 1",
        "SELECT a AS a FROM t1 WHERE a = 1e0",
        "SELECT a AS a FROM t1 WHERE a = 1.5",
        "SELECT a AS a FROM t1 WHERE c = 9007199254740993",
        "SELECT a AS a FROM t1 WHERE (a, c) = (1e0, 1)",
        "SELECT a AS a FROM t1 WHERE a IN (1, 1.5)",
        "SELECT a AS a FROM t1 WHERE a BETWEEN 1e0 AND 1.5",
        "SELECT t1.a AS a FROM t1 JOIN t3 ON t1.c = t3.a",
        "SELECT a AS a FROM t1 WHERE CAST(a AS double) = c",
        "SELECT a AS a FROM t1 WHERE a = 9007199254740993::double",
        "SELECT a AS a FROM t1 WHERE a = CAST(2.0000000000000001 AS double)",
        "SELECT a AS a FROM t1 WHERE a IN (9007199254740993::double)",
        "SELECT a AS a FROM t1 WHERE a BETWEEN 1::double AND 9007199254740993::double",
        "SELECT count(*) FILTER (WHERE c = 1) OVER () AS x FROM t1",
        "SELECT count(*) OVER (PARTITION BY a = c) AS x FROM t1",
    ] {
        assert_typed_same_as_old(query);
    }
}

/// Coercion intentionally rounds 2^53 + 1 to 2^53 in arithmetic.
#[test]
fn numeric_coercion_rounds_large_integer() {
    use sql_ir::ir::node::Node32;
    use sql_ir::ir::value::Value;

    let meta = catalog();
    let mut ir = analyzed("SELECT c + 9007199254740993 AS x FROM t1", &[], &meta)
        .translate()
        .unwrap();
    ir.cast_constants().unwrap();
    assert!(ir.nodes.iter32_with_ids().any(|(_, node)| {
        matches!(node, Node32::Constant(c) if c.value == Value::from(9007199254740992.0))
    }));
}

#[test]
fn concat() {
    for query in [
        "SELECT e || f AS x FROM t1",
        "SELECT e || a AS x FROM t1",
        "SELECT a AS a FROM t1 WHERE e || 'x' = f",
    ] {
        assert_typed_same_as_old(query);
    }
}

/// Tarantool concats only strings: both operands are cast to text.
#[test]
fn concat_operands_are_cast_to_text() {
    let arena = new_arena("SELECT e || f AS x FROM t1", &catalog());
    assert_eq!(arena.matches("Cast [to = text]").count(), 2);
}

#[test]
fn parameter() {
    for query in [
        "SELECT a AS a FROM t1 WHERE a = $1",
        "SELECT a AS a FROM t1 WHERE a = $1 AND e = $2",
        "SELECT a AS a FROM t1 WHERE a = ? AND e = ?",
        "SELECT $1 + a AS x FROM t1",
    ] {
        assert_typed_same_as_old(query);
    }
}

/// A cast operand keeps its own type.
#[test]
fn cast_operand() {
    for query in [
        "SELECT CAST(ARRAY[1, 2][1] AS text) AS x",
        "SELECT CAST(ARRAY[1, 2] AS text) AS x",
        "SELECT CAST(m['k'] AS int) AS x FROM t7",
        "SELECT CAST(lower(e) AS int) AS x FROM t1",
        "SELECT CAST(count(*) AS text) AS x FROM t1",
    ] {
        assert_typed_same_as_old(query);
    }
}

/// A client-typed parameter keeps its type under an explicit cast.
#[test]
fn cast_operand_parameter() {
    let meta = catalog();
    let query = "SELECT CAST($1 AS text) AS x";
    let int = [DerivedType::new(UnrestrictedType::Integer)];
    let new = analyzed(query, &int, &meta).translate().unwrap();
    let old = transform_into_plan_old(query, &int, &meta).unwrap();
    pretty_assertions::assert_eq!(
        normalized(&new.formatted_arena().unwrap()),
        normalized(&old.formatted_arena().unwrap())
    );
}

/// A client-typed parameter keeps its type under an implicit cast, and
/// compares without one, as in the old pipeline.
#[test]
fn implicit_cast_operand_parameter() {
    let meta = catalog();
    let int = [DerivedType::new(UnrestrictedType::Integer)];
    let arena = analyzed("SELECT $1 + 1.5 AS x", &int, &meta)
        .translate()
        .unwrap()
        .formatted_arena()
        .unwrap();
    assert!(arena.contains("Cast"), "{arena}");
    assert!(!arena.contains("unknown"), "{arena}");

    // An explicit cast of it stays: the rounded value is what compares.
    for query in [
        "SELECT a AS a FROM t1 WHERE $1 = 1.5",
        "SELECT a AS a FROM t1 WHERE c = $1::double",
    ] {
        let new = analyzed(query, &int, &meta).translate().unwrap();
        let old = transform_into_plan_old(query, &int, &meta).unwrap();
        pretty_assertions::assert_eq!(
            normalized(&new.formatted_arena().unwrap()),
            normalized(&old.formatted_arena().unwrap()),
            "{query}"
        );
    }
}

#[test]
fn time_functions() {
    for query in [
        "SELECT CURRENT_DATE AS x",
        "SELECT CURRENT_TIMESTAMP AS x",
        "SELECT LOCALTIMESTAMP AS x",
        "SELECT LOCALTIMESTAMP(3) AS x",
        // Precision is clamped to 6.
        "SELECT CURRENT_TIMESTAMP(9) AS x",
        "SELECT a AS a FROM t2 WHERE f < CURRENT_DATE",
        "SELECT CURRENT_USER AS x",
        "SELECT e = current_user AS x, count(*) AS y FROM t1 GROUP BY e = current_user",
    ] {
        assert_typed_same_as_old(query);
    }
}

#[test]
fn format_casts_values_to_text() {
    for query in [
        "SELECT format('%s|%s', 1, NULL) AS x",
        "SELECT format('%L', $1, e) AS x FROM t1",
    ] {
        assert_typed_same_as_old(query);
    }
}

#[test]
fn in_list() {
    for query in [
        "SELECT a AS a FROM t1 WHERE a IN (1, 2)",
        "SELECT a AS a FROM t1 WHERE a NOT IN (b, 1)",
        "SELECT a AS a FROM t1 WHERE e IN ('x', f)",
        "SELECT a AS a FROM t1 WHERE c IN (a, b)",
    ] {
        assert_typed_same_as_old(query);
    }
}

#[test]
fn array_literal() {
    for query in [
        "SELECT ARRAY[1, 2] AS x",
        "SELECT ARRAY[a, b] AS x FROM t1",
        "SELECT ARRAY[e, 'x'] AS x FROM t1",
    ] {
        assert_typed_same_as_old(query);
    }
}

#[test]
fn case() {
    for query in [
        "SELECT CASE a WHEN 1 THEN b WHEN 2 THEN a ELSE 0 END AS x FROM t1",
        "SELECT CASE WHEN g THEN e END AS x FROM t1",
        "SELECT CASE WHEN a > 1 THEN 'x' WHEN g THEN e ELSE f END AS x FROM t1",
        "SELECT a AS a FROM t1 WHERE CASE WHEN g THEN a > 1 ELSE b > 1 END",
    ] {
        assert_typed_same_as_old(query);
    }
}

#[test]
fn is() {
    for query in [
        "SELECT a AS a FROM t1 WHERE g IS NULL",
        "SELECT a AS a FROM t1 WHERE a IS NOT NULL",
        "SELECT a AS a FROM t1 WHERE g IS UNKNOWN",
        "SELECT a AS a FROM t1 WHERE g IS NOT UNKNOWN",
        "SELECT a AS a FROM t1 WHERE g IS TRUE",
        "SELECT a AS a FROM t1 WHERE g IS NOT TRUE",
        "SELECT a AS a FROM t1 WHERE g IS FALSE",
        "SELECT a AS a FROM t1 WHERE g IS NOT FALSE",
        "SELECT g IS NULL AS x FROM t1",
    ] {
        assert_typed_same_as_old(query);
    }
}

#[test]
fn between() {
    for query in [
        "SELECT a AS a FROM t1 WHERE a BETWEEN 1 AND 2",
        "SELECT a AS a FROM t1 WHERE a NOT BETWEEN b AND 2",
        "SELECT a + 1 AS x FROM t1 WHERE a + 1 BETWEEN b AND 2",
        "SELECT a BETWEEN 1 AND 2 AS x FROM t1",
        "SELECT a AS a FROM t1 WHERE b = 1 AND a BETWEEN 1 AND 2",
        "SELECT a AS a FROM t1 WHERE (SELECT a AS a FROM t3) BETWEEN 1 AND 2",
    ] {
        assert_typed_same_as_old(query);
    }
}

#[test]
fn index_chain() {
    for query in [
        "SELECT ARRAY[1, 2][1] AS x",
        "SELECT ARRAY[1, 2][a] AS x FROM t1",
        // A JSON element is `any`: IS NULL is what takes it without a cast.
        "SELECT a AS a FROM t7 WHERE m['k'] IS NULL",
        "SELECT a AS a FROM t7 WHERE m['k'][1]['j'] IS NULL",
    ] {
        assert_typed_same_as_old(query);
    }
}

#[test]
fn index_chain_with_slices() {
    for query in [
        "SELECT ARRAY[1, 2][1:2] AS x",
        "SELECT ARRAY[1, 2][a:] AS x FROM t1",
        "SELECT ARRAY[1, 2][:2][1] AS x",
        "SELECT ARRAY[1, 2][:] AS x",
        "SELECT ARRAY[1, 2][:][:2][1:][1] AS x",
        "SELECT m['k'][1:2] AS x FROM t7",
    ] {
        assert_typed_same_as_old(query);
    }
}

/// One IR node holds the whole bracket chain.
#[test]
fn index_chain_is_one_node() {
    let arena = new_arena(
        "SELECT a AS a FROM t7 WHERE m['k'][1]['j'] IS NULL",
        &catalog(),
    );
    assert_eq!(arena.matches("expression: Index").count(), 1);
    let keys = arena.split("Indexes:").nth(1).expect("index keys");
    assert_eq!(keys.matches("expression: Constant").count(), 3);
}

#[test]
fn like() {
    for query in [
        "SELECT a AS a FROM t1 WHERE e LIKE f",
        "SELECT a AS a FROM t1 WHERE e LIKE 'x%'",
        "SELECT a AS a FROM t1 WHERE e LIKE f ESCAPE '#'",
        "SELECT e LIKE f AS x FROM t1",
        "SELECT a AS a FROM t1 WHERE $1 LIKE e",
        "SELECT a AS a FROM t1 WHERE NOT e LIKE f",
        "SELECT CAST(e LIKE f AS text) AS x FROM t1",
    ] {
        assert_typed_same_as_old(query);
    }
}

#[test]
fn ilike() {
    for query in [
        "SELECT a AS a FROM t1 WHERE e ILIKE f",
        "SELECT a AS a FROM t1 WHERE e ILIKE 'X%'",
        "SELECT a AS a FROM t1 WHERE e ILIKE f ESCAPE '#'",
        "SELECT e ILIKE f AS x FROM t1",
        "SELECT a AS a FROM t1 WHERE $1 ILIKE e",
        "SELECT a AS a FROM t1 WHERE NOT e ILIKE f",
        "SELECT a AS a FROM t1 WHERE NULL ILIKE e",
    ] {
        assert_typed_same_as_old(query);
    }
}

/// The old grammar has no infix `NOT LIKE`, only a prefix `NOT`.
#[test]
fn not_like_is_negated_like() {
    let meta = catalog();
    for (new, old) in [
        (
            "SELECT a AS a FROM t1 WHERE e NOT LIKE f",
            "SELECT a AS a FROM t1 WHERE NOT e LIKE f",
        ),
        (
            "SELECT a AS a FROM t1 WHERE e NOT ILIKE f",
            "SELECT a AS a FROM t1 WHERE NOT e ILIKE f",
        ),
    ] {
        pretty_assertions::assert_eq!(
            normalized(&new_arena(new, &meta)),
            normalized(&old_arena(old, &meta))
        );
    }
}

/// ILIKE folds both sides with `lower`, the escape is taken as is.
#[test]
fn ilike_lowers_both_sides_only() {
    let arena = new_arena(
        "SELECT a AS a FROM t1 WHERE e ILIKE f ESCAPE '#'",
        &catalog(),
    );
    assert_eq!(arena.matches("name = lower").count(), 2);
}

#[test]
fn substring() {
    for query in [
        "SELECT SUBSTRING(e FROM 2 FOR 3) AS x FROM t1",
        "SELECT SUBSTRING(e, 2, 3) AS x FROM t1",
        "SELECT SUBSTRING(e FROM 2) AS x FROM t1",
        "SELECT SUBSTRING(e, 2) AS x FROM t1",
        "SELECT SUBSTRING(e FROM 'a.c') AS x FROM t1",
        "SELECT SUBSTRING(e FROM 'x' FOR '#') AS x FROM t1",
        "SELECT SUBSTRING(e FOR 3) AS x FROM t1",
        "SELECT SUBSTRING(e SIMILAR 'a%' ESCAPE '#') AS x FROM t1",
        "SELECT SUBSTRING($1 FROM 2) AS x",
        "SELECT a AS a FROM t1 WHERE SUBSTRING(e FROM 1 FOR 2) = f",
        "SELECT CAST(SUBSTRING(e FROM 2) AS int) AS x FROM t1",
    ] {
        assert_typed_same_as_old(query);
    }
}

/// `SUBSTRING(s FOR n)` is `substr(s, 1, n)`.
#[test]
fn substring_for_is_substr_from_one() {
    let arena = new_arena("SELECT SUBSTRING(e FOR 3) AS x FROM t1", &catalog());
    assert!(arena.contains("name = substr,"), "{arena}");
    assert!(arena.contains("Constant [value = 1]"), "{arena}");
}

#[test]
fn scalar_function() {
    for query in [
        "SELECT lower(e) AS x FROM t1",
        "SELECT upper(e) AS x FROM t1 WHERE lower(f) = 'x'",
        "SELECT coalesce(a, b) AS x FROM t1",
        "SELECT coalesce(e, 'x') AS x FROM t1",
        "SELECT abs(a) AS x FROM t1",
        "SELECT version() AS x",
        "SELECT lower(lower(e)) AS x FROM t1",
    ] {
        assert_typed_same_as_old(query);
    }
}

/// The catalog types `abs` as `any`; the call takes its analyzed type.
#[test]
fn scalar_function_takes_analyzed_type() {
    let arena = new_arena("SELECT abs(a) AS x FROM t1", &catalog());
    assert!(arena.contains("name = abs, type = int"), "{arena}");
}

#[test]
fn volatile_functions() {
    for query in [
        "SELECT pico_instance_uuid() AS x",
        "SELECT pico_raft_leader_id() AS x",
        "SELECT lower(pico_instance_uuid()) AS x FROM t1",
        "SELECT count(pico_instance_uuid()) AS x FROM t1",
        "VALUES (pico_instance_uuid())",
        "SELECT pico_instance_uuid() AS x FROM t1 GROUP BY x",
        "SELECT pico_instance_uuid() AS x FROM t1 ORDER BY 1",
        "SELECT CASE pico_instance_uuid() WHEN 'x' THEN 1 ELSE 2 END AS x",
        "SELECT CASE WHEN true THEN pico_instance_uuid() ELSE 'x' END AS x",
        "SELECT a AS a FROM t1 WHERE (SELECT pico_instance_uuid() AS x) = 'x'",
        "SELECT a AS a FROM t1 ORDER BY (SELECT pico_instance_uuid() AS x)",
    ] {
        assert_typed_same_as_old(query);
    }

    let meta = catalog();
    let plan = analyzed("SELECT pico_instance_uuid() AS x", &[], &meta)
        .translate()
        .unwrap();
    let output = plan
        .get_relation_node(plan.get_top().unwrap())
        .unwrap()
        .explicit_output()
        .unwrap();
    assert!(plan.contains_volatile(output, true).unwrap());

    // Output names sort by position in the new pipeline, by reference in the old one.
    assert_eq!(
        new_arena("SELECT pico_instance_uuid() AS x FROM t1 ORDER BY x", &meta),
        new_arena("SELECT pico_instance_uuid() AS x FROM t1 ORDER BY 1", &meta)
    );
}

/// Old leaves an expression's GROUP BY ordinal as a constant, even for a volatile call.
#[test]
fn volatile_group_by_ordinal_diverges_from_old() {
    let meta = catalog();
    let query = "SELECT pico_instance_uuid() AS x FROM t1 GROUP BY 1";
    let new = new_arena(query, &meta);
    assert_eq!(
        new,
        new_arena("SELECT pico_instance_uuid() AS x FROM t1 GROUP BY x", &meta)
    );
    assert!(group_by_section(&new).contains("ScalarFunction [name = .proc_instance_uuid"));
    assert!(group_by_section(&old_arena(query, &meta)).contains("Constant [value = 1]"));
}

#[test]
fn trim() {
    for query in [
        "SELECT TRIM(e) AS x FROM t1",
        "SELECT TRIM(LEADING FROM e) AS x FROM t1",
        "SELECT TRIM(TRAILING 'x' FROM e) AS x FROM t1",
        "SELECT TRIM(BOTH f FROM e) AS x FROM t1",
        "SELECT TRIM('x' FROM e) AS x FROM t1",
        "SELECT a AS a FROM t1 WHERE TRIM(e) = f",
    ] {
        assert_typed_same_as_old(query);
    }
}

/// Old pipeline defect: a standalone SIMILAR is built as LIKE, which matches
/// differently. IR has no SIMILAR, so the new pipeline rejects it.
#[test]
fn similar_diverges_from_old() {
    let meta = catalog();
    let query = "SELECT a AS a FROM t1 WHERE e SIMILAR f";
    let err = analyzed(query, &[], &meta).translate().unwrap_err();
    assert!(err.to_string().contains("not supported"), "{err}");
    assert!(old_arena(query, &meta).contains("expression: Like"));
}

/// A sign has the type of its operand. Both pipelines nest it the same way
/// among the other operators.
#[test]
fn unary_sign() {
    let meta = catalog();
    for (query, op, ty) in [
        ("SELECT -a AS x FROM t1", "-", UnrestrictedType::Integer),
        ("SELECT -c AS x FROM t1", "-", UnrestrictedType::Double),
        ("SELECT -d AS x FROM t1", "-", UnrestrictedType::Decimal),
        ("SELECT +c AS x FROM t1", "+", UnrestrictedType::Double),
        ("SELECT +(42) AS x", "+", UnrestrictedType::Integer),
    ] {
        assert_typed_same_as_old(query);
        let plan = analyzed(query, &[], &meta).translate().unwrap();
        let top = plan.get_top().unwrap();
        let column = plan.columns_of(top).unwrap().next().unwrap().unwrap();
        assert_eq!(column.r#type.get(), &Some(ty), "{query}");
        let arena = plan.formatted_arena().unwrap();
        assert!(
            arena.contains(&format!("Unary [op: {op}]")),
            "{query}: {arena}"
        );
    }
    for query in [
        "SELECT - -a AS x FROM t1",
        "SELECT -a * b AS x FROM t1",
        "SELECT a * -b AS x FROM t1",
        "SELECT -(a + b) * b AS x FROM t1",
        "SELECT -a::double AS x FROM t1",
        "SELECT (-a)::text AS x FROM t1",
        "SELECT -a || e AS x FROM t1",
        "SELECT a ++ b AS x FROM t1",
        "SELECT a +- b AS x FROM t1",
        "SELECT a AS x FROM t1 WHERE -a IS NULL",
        "SELECT a AS x FROM t1 WHERE NOT -a = 1",
        "SELECT a AS x FROM t1 WHERE a BETWEEN -b AND - 1",
    ] {
        assert_typed_same_as_old(query);
    }
    // A minus before a number is a part of it.
    for (query, number) in [
        ("SELECT - 42 AS x", "SELECT -42 AS x"),
        ("SELECT -(42) AS x", "SELECT -42 AS x"),
        ("SELECT - -42 AS x", "SELECT 42 AS x"),
        ("SELECT -(1.5) AS x", "SELECT -1.5 AS x"),
        ("SELECT -(1e3) AS x", "SELECT -1e3 AS x"),
    ] {
        assert_typed_same_as_old(query);
        pretty_assertions::assert_eq!(
            normalized(&new_arena(query, &meta)),
            normalized(&new_arena(number, &meta)),
            "{query}"
        );
    }
}

// --------------------------- Window functions ---------------------------

#[test]
fn window_functions() {
    for query in [
        "SELECT row_number() OVER () AS x FROM t1",
        "SELECT ROW_NUMBER() OVER () AS x FROM t1",
        "SELECT count(*) OVER () AS x FROM t1",
        "SELECT count(a) OVER () AS x FROM t1",
        "SELECT sum(a) OVER () AS x FROM t1",
        "SELECT SUM(a) OVER () AS x FROM t1",
        "SELECT avg(c) OVER () AS x FROM t1",
        "SELECT min(e) OVER () AS x FROM t1",
        "SELECT max(d) OVER () AS x FROM t1",
        "SELECT total(a) OVER () AS x FROM t1",
        "SELECT last_value(e) OVER () AS x FROM t1",
        "SELECT group_concat(e) OVER () AS x FROM t1",
        "SELECT group_concat(e, f) OVER () AS x FROM t1",
        "SELECT string_agg(e, f) OVER () AS x FROM t1",
        "SELECT sum(a + b) OVER () AS x FROM t1",
        "SELECT count(*) FILTER (WHERE a > 1) OVER () AS x FROM t1",
        "SELECT sum(a) FILTER (WHERE g) OVER () AS x FROM t1",
    ] {
        assert_same_as_old(query);
    }
}

#[test]
fn window_specification() {
    for query in [
        "SELECT count(*) OVER (PARTITION BY a) AS x FROM t1",
        "SELECT count(*) OVER (PARTITION BY a, e) AS x FROM t1",
        "SELECT count(*) OVER (PARTITION BY a + 1) AS x FROM t1",
        "SELECT count(*) OVER (PARTITION BY 1) AS x FROM t1",
        "SELECT count(*) OVER (ORDER BY a) AS x FROM t1",
        "SELECT count(*) OVER (ORDER BY a ASC) AS x FROM t1",
        "SELECT count(*) OVER (ORDER BY a DESC) AS x FROM t1",
        "SELECT count(*) OVER (ORDER BY a, e DESC) AS x FROM t1",
        "SELECT count(*) OVER (ORDER BY a NULLS FIRST) AS x FROM t1",
        "SELECT count(*) OVER (ORDER BY a DESC NULLS LAST) AS x FROM t1",
        "SELECT count(*) OVER (ORDER BY a + 1 NULLS LAST) AS x FROM t1",
        "SELECT count(*) OVER (ORDER BY 1) AS x FROM t1",
        "SELECT count(*) OVER (PARTITION BY a ORDER BY e) AS x FROM t1",
    ] {
        assert_same_as_old(query);
    }
}

#[test]
fn window_rejects_array_partition_keys() {
    let meta = catalog();
    for query in [
        "SELECT count(*) OVER (PARTITION BY b, ARRAY[a]) FROM t1",
        "SELECT count(*) OVER (w) FROM t1 WINDOW w AS (PARTITION BY ARRAY[b])",
        "SELECT count(*) OVER w FROM (SELECT ARRAY[b] AS xs FROM t1) AS t \
         WINDOW w AS (PARTITION BY xs)",
    ] {
        let err = analyzed(query, &[], &meta).translate().unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid expression: Array is not supported as a sort type for PARTITION BY",
            "{query}"
        );
    }
}

#[test]
fn window_frame() {
    for frame in [
        "ROWS UNBOUNDED PRECEDING",
        "ROWS 1 PRECEDING",
        "ROWS CURRENT ROW",
        "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
        "ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING",
        "ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING",
        "ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING",
        "ROWS 1 + 1 PRECEDING",
        "ROWS $1 PRECEDING",
        "ORDER BY a ROWS 1 PRECEDING",
        "PARTITION BY b ORDER BY a ROWS 1 PRECEDING",
        "ORDER BY a RANGE UNBOUNDED PRECEDING",
        "ORDER BY a RANGE CURRENT ROW",
        "ORDER BY a RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
    ] {
        assert_same_as_old(&format!("SELECT count(*) OVER ({frame}) AS x FROM t1"));
    }
}

#[test]
fn named_window() {
    for query in [
        "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS ()",
        "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (PARTITION BY a)",
        "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (ORDER BY a)",
        "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (ORDER BY a DESC)",
        "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (PARTITION BY a \
         ORDER BY e ROWS 1 PRECEDING)",
        "SELECT count(*) OVER w AS x FROM t1 \
         WINDOW w AS (ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
        // An unused definition is not listed.
        "SELECT a AS x FROM t1 WINDOW w AS (PARTITION BY a)",
        "SELECT count(*) OVER v AS x FROM t1 WINDOW w AS (PARTITION BY a), v AS (PARTITION BY b)",
        "SELECT count(*) OVER w AS x, count(*) OVER (ORDER BY a) AS y FROM t1 \
         WINDOW w AS (PARTITION BY b)",
        "SELECT count(*) OVER (ORDER BY a) AS y, count(*) OVER w AS x FROM t1 \
         WINDOW w AS (PARTITION BY b)",
    ] {
        assert_same_as_old(query);
    }
}

/// Separate keys let column reduction remap each reference once.
#[test]
fn named_window_nulls_order_diverges_from_old() {
    let meta = catalog();
    for order in ["a NULLS FIRST", "a DESC NULLS LAST"] {
        let query = format!("SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (ORDER BY {order})");
        assert_ne!(
            normalized(&new_arena(&query, &meta)),
            normalized(&old_arena(&query, &meta)),
            "{query}"
        );
    }

    let optimized = |mut ir: Plan| normalized(&ir.optimize().unwrap().formatted_arena().unwrap());
    for (query, inline) in [
        (
            "SELECT b, row_number() OVER w AS r FROM t1 WINDOW w AS (ORDER BY b DESC NULLS FIRST)",
            "SELECT b, row_number() OVER (ORDER BY b DESC NULLS FIRST) AS r FROM t1",
        ),
        (
            "SELECT count(*) OVER w AS x, sum(a) OVER w AS y FROM t1 \
             WINDOW w AS (PARTITION BY c ORDER BY e DESC NULLS LAST)",
            "SELECT count(*) OVER (PARTITION BY c ORDER BY e DESC NULLS LAST) AS x, \
             sum(a) OVER (PARTITION BY c ORDER BY e DESC NULLS LAST) AS y FROM t1",
        ),
    ] {
        pretty_assertions::assert_eq!(
            optimized(analyzed(query, &[], &meta).translate().unwrap()),
            optimized(transform_into_plan_old(inline, &[], &meta).unwrap()),
            "{query}"
        );
    }
}

/// An unused definition's parameter still counts: bind scans the whole arena.
#[test]
fn unused_named_window_keeps_parameter() {
    let int = [DerivedType::new(UnrestrictedType::Integer)];
    assert_options_same_as_old("SELECT a AS x FROM t1 WINDOW w AS (PARTITION BY $1)", &int);
}

#[test]
fn window_subqueries() {
    for query in [
        "SELECT sum((SELECT a AS a FROM t3)) OVER () AS x FROM t1",
        "SELECT count(*) FILTER (WHERE a IN (SELECT a AS a FROM t3)) OVER () AS x FROM t1",
        "SELECT count(*) OVER (PARTITION BY (SELECT a AS a FROM t3)) AS x FROM t1",
        "SELECT count(*) OVER (ORDER BY (SELECT a AS a FROM t3)) AS x FROM t1",
        "SELECT count(*) OVER (ROWS (SELECT a AS a FROM t3) PRECEDING) AS x FROM t1",
        // A definition owns its subqueries only if a call uses it.
        "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (PARTITION BY (SELECT a AS a FROM t3))",
        "SELECT a AS x FROM t1 WINDOW w AS (PARTITION BY (SELECT a AS a FROM t3))",
        "SELECT count(*) OVER v AS x FROM t1 \
         WINDOW w AS (PARTITION BY (SELECT a AS a \
         FROM t3)), v AS (PARTITION BY (SELECT a AS a FROM t4))",
        // Listed in definition order, not in call order.
        "SELECT count(*) OVER v AS x, count(*) OVER w AS y FROM t1 \
         WINDOW w AS (PARTITION BY (SELECT a AS a \
         FROM t3)), v AS (PARTITION BY (SELECT a AS a FROM t4))",
        // A subquery has windows of its own.
        "SELECT (SELECT count(*) OVER () AS y FROM t3) AS x FROM t1",
        "SELECT a AS x FROM t1 WHERE a IN (SELECT row_number() OVER () AS y FROM t3)",
        "SELECT (SELECT count(*) OVER w AS y FROM t3 WINDOW w AS (PARTITION BY a)) AS x, \
         count(*) OVER w AS z FROM t1 WINDOW w AS (PARTITION BY b)",
        "SELECT 1 AS x FROM t6 WINDOW w AS (PARTITION BY (SELECT 1 AS y FROM t6 WINDOW w AS ()))",
        "SELECT count(*) OVER w AS x FROM t6 \
         WINDOW w AS (PARTITION BY (SELECT max(v) OVER w2 AS y FROM t6 WINDOW w2 AS ()))",
    ] {
        assert_same_as_old(query);
    }
}

#[test]
fn select_list_window_in_subquery() {
    let query = "SELECT (SELECT row_number() OVER () AS r FROM t3) AS x FROM t1 \
                 WINDOW w AS (PARTITION BY (SELECT a FROM t4))";
    let arena = new_arena(query, &catalog());
    assert_eq!(arena.matches("Window id:").count(), 1, "{arena}");
    assert_eq!(arena.matches("Subquery_id").count(), 1, "{arena}");
    assert!(!arena.contains("Relation: t4"), "{arena}");
}

#[test]
fn window_in_context() {
    for query in [
        "SELECT row_number() OVER () + 1 AS x FROM t1",
        "SELECT CASE WHEN a > 1 THEN row_number() OVER () ELSE 0 END AS x FROM t1",
        "SELECT CAST(count(*) OVER () AS text) AS x FROM t1",
        "SELECT DISTINCT row_number() OVER () AS x FROM t1",
        "SELECT a AS a, count(*) OVER () AS x FROM t1 WHERE a > 1",
        "SELECT sum(sum(a)) OVER () AS x FROM t1 GROUP BY b",
        "SELECT sum(a) OVER (PARTITION BY a) AS x FROM t1 GROUP BY a",
        "SELECT count(*) OVER w AS x FROM t1 GROUP BY a WINDOW w AS (PARTITION BY a)",
        "SELECT a AS a, sum(a) OVER () AS x FROM t1 GROUP BY a HAVING a > 1",
        "SELECT count(*) OVER w AS x FROM t1 GROUP BY a HAVING a > 1 WINDOW w AS (ORDER BY sum(b))",
        "SELECT count(*) OVER (PARTITION BY t3.a) AS x FROM t1 JOIN t3 ON t1.a = t3.a",
        "WITH c AS (SELECT a AS a FROM t3) SELECT count(*) OVER (PARTITION BY a) AS x FROM c",
        "WITH c AS (SELECT count(*) OVER () AS a FROM t3) SELECT a AS a FROM c",
        "SELECT x AS x FROM (SELECT row_number() OVER () AS x FROM t1) AS s",
        "SELECT row_number() OVER () AS x FROM t1 UNION ALL SELECT row_number() OVER () AS y \
         FROM t3",
        "SELECT CASE row_number() OVER () WHEN 1 THEN 2 ELSE 3 END AS x FROM t1",
        "SELECT row_number() OVER () IN (1, 2) AS x FROM t1",
        "SELECT row_number() OVER () IS NULL AS x FROM t1",
        "SELECT max(e) OVER () LIKE 'a' AS x FROM t1",
        "SELECT row_number() OVER () AS x FROM t1 LIMIT 1",
        "SELECT * FROM (SELECT row_number() OVER () AS x, a AS a FROM t1) AS s",
        "SELECT t1.*, row_number() OVER () AS x FROM t1",
        "SELECT count(*) OVER w AS x FROM (SELECT a AS a FROM t3) AS s \
         WINDOW w AS (PARTITION BY a)",
        "SELECT a AS a, count(*) OVER (ORDER BY a) AS x FROM t1 GROUP BY 1",
        "SELECT a AS y, count(*) OVER (ORDER BY a) AS x FROM t1 GROUP BY y",
        "SELECT sum(a + 1) OVER (PARTITION BY a + 1) AS x FROM t1 GROUP BY a + 1",
        "SELECT sum(a) OVER (ORDER BY count(*)) AS x FROM t1 GROUP BY a",
        "SELECT count(*) AS y, row_number() OVER () AS x FROM t1",
        "VALUES ((SELECT row_number() OVER () AS y FROM t3))",
    ] {
        assert_same_as_old(query);
    }
}

#[test]
fn window_literals_and_parameters() {
    for query in [
        "SELECT count('a') OVER () AS x FROM t1",
        "SELECT sum(1) OVER () AS x FROM t1",
        "SELECT max(1.5) OVER () AS x FROM t1",
        "SELECT last_value(NULL) OVER () AS x FROM t1",
        "SELECT count(*) OVER (PARTITION BY 'a') AS x FROM t1",
        "SELECT count(*) OVER (ORDER BY 'a') AS x FROM t1",
        "SELECT sum($1) OVER () AS x FROM t1",
        "SELECT count(*) FILTER (WHERE $1) OVER () AS x FROM t1",
        "SELECT count(*) OVER (PARTITION BY $1) AS x FROM t1",
        "SELECT count(*) OVER (ORDER BY $1) AS x FROM t1",
        "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (PARTITION BY $1)",
        "SELECT count(*) OVER (ROWS '1' PRECEDING) AS x FROM t1",
        "SELECT count(pico_instance_uuid()) OVER () AS x FROM t1",
    ] {
        assert_same_as_old(query);
    }
}

/// `SelectWithoutScan` has no window list; its window must not leak to the next projection.
#[test]
fn window_without_scan() {
    for query in [
        "SELECT row_number() OVER () AS x",
        "SELECT max(1) OVER () AS x",
        "WITH c AS (SELECT max(1) OVER () AS x) SELECT max(a) OVER () AS y FROM t1",
    ] {
        assert_same_as_old(query);
    }
}

#[test]
fn window_and_query_order_by() {
    for query in [
        "SELECT b AS b, count(*) OVER () AS x FROM t1 ORDER BY 2 LIMIT 1",
        // The key reads the output in place, over the motion under ORDER BY.
        "SELECT b AS b FROM t1 ORDER BY row_number() OVER (ORDER BY b)",
        "SELECT b AS b FROM t1 ORDER BY row_number() OVER (PARTITION BY b ORDER BY b DESC) DESC",
        "SELECT b AS b FROM t1 ORDER BY sum(b) OVER ()",
        "SELECT b AS b FROM t1 ORDER BY row_number() OVER (ORDER BY b) LIMIT 1",
        "SELECT b AS b FROM t1 ORDER BY row_number() OVER (ORDER BY (SELECT a AS a FROM t3))",
    ] {
        assert_same_as_old(query);
    }
}

#[test]
fn window_sort_key_blocks_limit_pushdown() {
    let meta = catalog();
    for (key, pushes_limit) in [
        ("b", true),
        ("row_number() OVER (PARTITION BY b ORDER BY b)", false),
        ("last_value(b) OVER (PARTITION BY b ORDER BY b) + 1", false),
    ] {
        let query = format!("SELECT b FROM t1 ORDER BY {key} DESC LIMIT 1");
        let new = analyzed(&query, &[], &meta).translate().unwrap();
        let old = transform_into_plan_old(&query, &[], &meta).unwrap();
        for mut plan in [new, old] {
            let plan = plan.optimize().unwrap();
            let top = plan.get_top().unwrap();
            let motion_id = PostOrder::new(&plan.nodes, |node| plan.nodes.rel_iter(node), top)
                .find(|(id, _)| matches!(plan.get_relation_node(*id), Ok(Relational::Motion(_))))
                .expect("expected a motion below LIMIT")
                .0;
            let local_root = plan.get_motion_child(motion_id).unwrap();
            assert_eq!(
                matches!(
                    plan.get_relation_node(local_root).unwrap(),
                    Relational::Limit(_)
                ),
                pushes_limit,
                "{query}"
            );
        }
    }
}

/// Copies drive the motions like the definition written out.
#[test]
fn base_window_motions() {
    let meta = catalog();
    let optimized = |mut ir: Plan| ir.optimize().unwrap().formatted_arena().unwrap();
    for (query, written_out) in [
        (
            "SELECT count(*) OVER (w ORDER BY b) AS x FROM t1 WINDOW w AS (PARTITION BY c)",
            "SELECT count(*) OVER (PARTITION BY c ORDER BY b) AS x FROM t1",
        ),
        (
            "SELECT count(*) OVER (w ORDER BY b) AS x FROM t1 WINDOW w AS (PARTITION BY a, b)",
            "SELECT count(*) OVER (PARTITION BY a, b ORDER BY b) AS x FROM t1",
        ),
        (
            "SELECT count(*) OVER (w) AS x FROM t1 WINDOW w AS ()",
            "SELECT count(*) OVER () AS x FROM t1",
        ),
    ] {
        let new = optimized(analyzed(query, &[], &meta).translate().unwrap());
        let old = optimized(transform_into_plan_old(written_out, &[], &meta).unwrap());
        pretty_assertions::assert_eq!(normalized(&new), normalized(&old), "{query}");
    }
}

/// `Projection.windows` drives the motions.
#[test]
fn window_motions() {
    let meta = catalog();
    let optimized = |mut ir: Plan| ir.optimize().unwrap().formatted_arena().unwrap();
    for query in [
        "SELECT count(*) OVER () AS x FROM t1",
        "SELECT count(*) OVER (PARTITION BY a, b) AS x FROM t1",
        "SELECT count(*) OVER (PARTITION BY c) AS x FROM t1",
        "SELECT count(*) OVER (PARTITION BY c) AS x, count(*) OVER (PARTITION BY d) AS y FROM t1",
        "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (PARTITION BY c)",
        "SELECT a AS x FROM t1 WINDOW w AS ()",
        "SELECT b AS b FROM t1 ORDER BY row_number() OVER (ORDER BY b)",
        "SELECT sum(sum(a)) OVER () AS x FROM t1 GROUP BY b",
    ] {
        let new = optimized(analyzed(query, &[], &meta).translate().unwrap());
        let old = optimized(transform_into_plan_old(query, &[], &meta).unwrap());
        pretty_assertions::assert_eq!(normalized(&new), normalized(&old), "{query}");
    }
}

/// A copy of a base window is its definition written out; old parses no base window.
#[test]
fn base_window() {
    let meta = catalog();
    for (query, written_out) in [
        (
            "SELECT count(*) OVER (w) AS x FROM t1 WINDOW w AS ()",
            "SELECT count(*) OVER () AS x FROM t1",
        ),
        (
            "SELECT count(*) OVER (w) AS x FROM t1 WINDOW w AS (PARTITION BY a)",
            "SELECT count(*) OVER (PARTITION BY a) AS x FROM t1",
        ),
        (
            "SELECT count(*) OVER (W) AS x FROM t1 WINDOW w AS (PARTITION BY a)",
            "SELECT count(*) OVER (PARTITION BY a) AS x FROM t1",
        ),
        // An own ORDER BY or frame joins what the base has.
        (
            "SELECT count(*) OVER (w ORDER BY b) AS x FROM t1 WINDOW w AS (PARTITION BY a)",
            "SELECT count(*) OVER (PARTITION BY a ORDER BY b) AS x FROM t1",
        ),
        (
            "SELECT count(*) OVER (w ORDER BY b DESC NULLS FIRST) AS x FROM t1 \
             WINDOW w AS (PARTITION BY a)",
            "SELECT count(*) OVER (PARTITION BY a ORDER BY b DESC NULLS FIRST) AS x FROM t1",
        ),
        (
            "SELECT count(*) OVER (w ROWS 1 PRECEDING) AS x FROM t1 WINDOW w AS (PARTITION BY a)",
            "SELECT count(*) OVER (PARTITION BY a ROWS 1 PRECEDING) AS x FROM t1",
        ),
        (
            "SELECT count(*) OVER (w ORDER BY b ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS x \
             FROM t1 \
             WINDOW w AS (PARTITION BY a)",
            "SELECT count(*) OVER (PARTITION BY a \
             ORDER BY b ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS x FROM t1",
        ),
        // The inherited ORDER BY stays as a definition has it.
        (
            "SELECT count(*) OVER (w ROWS 1 PRECEDING) AS x FROM t1 \
             WINDOW w AS (PARTITION BY a ORDER BY b)",
            "SELECT count(*) OVER v AS x FROM t1 WINDOW v AS (PARTITION BY a \
             ORDER BY b ROWS 1 PRECEDING)",
        ),
        // In a definition.
        (
            "SELECT count(*) OVER v AS x FROM t1 WINDOW w AS (PARTITION BY a), v AS (w)",
            "SELECT count(*) OVER v AS x FROM t1 WINDOW v AS (PARTITION BY a)",
        ),
        (
            "SELECT count(*) OVER v AS x FROM t1 WINDOW w AS (PARTITION BY a), v AS (w ORDER BY b)",
            "SELECT count(*) OVER v AS x FROM t1 WINDOW v AS (PARTITION BY a ORDER BY b)",
        ),
        (
            "SELECT count(*) OVER u AS x FROM t1 \
             WINDOW w AS (PARTITION BY a), v AS (w), u AS (v ORDER BY b ROWS 1 PRECEDING)",
            "SELECT count(*) OVER u AS x FROM t1 WINDOW u AS (PARTITION BY a \
             ORDER BY b ROWS 1 PRECEDING)",
        ),
        // Each call has its own copy; the base keeps its node.
        (
            "SELECT count(*) OVER (w ORDER BY b) AS x, sum(a) OVER (w ORDER BY e) AS y FROM t1 \
             WINDOW w AS (PARTITION BY a)",
            "SELECT count(*) OVER (PARTITION BY a \
             ORDER BY b) AS x, sum(a) OVER (PARTITION BY a ORDER BY e) AS y FROM t1",
        ),
        (
            "SELECT count(*) OVER w AS x, count(*) OVER (w ORDER BY b) AS y FROM t1 \
             WINDOW w AS (PARTITION BY a)",
            "SELECT count(*) OVER w AS x, count(*) OVER (PARTITION BY a ORDER BY b) AS y \
             FROM t1 WINDOW w AS (PARTITION BY a)",
        ),
        // Subqueries.
        (
            "SELECT count(*) OVER (w ORDER BY b) AS x FROM t1 \
             WINDOW w AS (PARTITION BY (SELECT a AS a FROM t3))",
            "SELECT count(*) OVER (PARTITION BY (SELECT a AS a FROM t3) ORDER BY b) AS x FROM t1",
        ),
        (
            "SELECT count(*) OVER (w ORDER BY (SELECT a AS a FROM t3)) AS x FROM t1 \
             WINDOW w AS (PARTITION BY a)",
            "SELECT count(*) OVER (PARTITION BY a ORDER BY (SELECT a AS a FROM t3)) AS x FROM t1",
        ),
        (
            "SELECT count(*) OVER v AS x FROM t1 WINDOW w AS (PARTITION BY (SELECT a AS a \
             FROM t3)), v AS (w)",
            "SELECT count(*) OVER v AS x FROM t1 WINDOW v AS (PARTITION BY (SELECT a AS a \
             FROM t3))",
        ),
        (
            "SELECT a AS x FROM t1 WINDOW w AS (PARTITION BY (SELECT a AS a FROM t3)), v AS (w)",
            "SELECT a AS x FROM t1",
        ),
        (
            "SELECT (SELECT count(*) OVER (w) AS y FROM t3 WINDOW w AS (PARTITION BY a)) AS x \
             FROM t1",
            "SELECT (SELECT count(*) OVER (PARTITION BY a) AS y FROM t3) AS x FROM t1",
        ),
        // Parameters.
        (
            "SELECT count(*) OVER (w) AS x FROM t1 WINDOW w AS (PARTITION BY $1)",
            "SELECT count(*) OVER (PARTITION BY $1) AS x FROM t1",
        ),
    ] {
        pretty_assertions::assert_eq!(
            normalized(&new_arena(query, &meta)),
            normalized(&old_arena(written_out, &meta)),
            "{query}"
        );
    }
}

/// Copies read the subquery of their base, so it is listed once.
#[test]
fn base_window_subquery_is_shared() {
    let meta = catalog();
    let query =
        "SELECT count(*) OVER (w ORDER BY b) AS x, count(*) OVER (w ORDER BY e) AS y FROM t1 \
                 WINDOW w AS (PARTITION BY (SELECT a AS a FROM t3))";
    let new = new_arena(query, &meta);
    assert_eq!(new.matches("Subquery_id").count(), 1, "{new}");
    assert_eq!(new.matches("Window id:").count(), 2, "{new}");
    analyzed(query, &[], &meta)
        .translate()
        .unwrap()
        .optimize()
        .unwrap();
}

/// Old drops the definitions before the query ORDER BY. A call there has its
/// own copy, so it sorts like an inline window, and the select items keep reading
/// the input.
#[test]
fn named_window_in_query_order_by() {
    let meta = catalog();
    for (query, written_out) in [
        (
            "SELECT b AS b FROM t1 WINDOW w AS (PARTITION BY b) ORDER BY count(*) OVER w",
            "SELECT b AS b FROM t1 ORDER BY count(*) OVER (PARTITION BY b)",
        ),
        (
            "SELECT b AS b FROM t1 WINDOW w AS (ORDER BY b DESC) \
             ORDER BY count(*) OVER w DESC LIMIT 1",
            "SELECT b AS b FROM t1 ORDER BY count(*) OVER (ORDER BY b DESC) DESC LIMIT 1",
        ),
        (
            "SELECT count(*) OVER w AS x, b AS b FROM t1 WINDOW w AS (PARTITION BY b) \
             ORDER BY row_number() OVER w",
            "SELECT count(*) OVER (PARTITION BY b) AS x, b AS b FROM t1 \
             ORDER BY row_number() OVER (PARTITION BY b)",
        ),
    ] {
        assert!(
            transform_into_plan_old(query, &[], &meta).is_err(),
            "{query}"
        );
        pretty_assertions::assert_eq!(
            normalized(&new_arena(query, &meta)),
            normalized(&old_arena(written_out, &meta)),
            "{query}"
        );
        analyzed(query, &[], &meta)
            .translate()
            .unwrap()
            .optimize()
            .unwrap();
    }
    for (query, explicit, visible) in [
        // Its column is not in the output.
        (
            "SELECT a AS a FROM t1 WINDOW w AS (PARTITION BY b) ORDER BY count(*) OVER w",
            "SELECT a AS a, count(*) OVER (PARTITION BY b) AS col_1 FROM t1 ORDER BY col_1",
            1,
        ),
        (
            "SELECT a AS a FROM t1 GROUP BY a WINDOW w AS (ORDER BY count(*) DESC) \
             ORDER BY row_number() OVER w DESC",
            "SELECT a AS a, row_number() OVER (ORDER BY count(*) DESC) AS col_1 FROM t1 \
             GROUP BY a ORDER BY col_1 DESC",
            1,
        ),
        // A subquery the select list does not read gets its owner here.
        (
            "SELECT b AS b FROM t1 WINDOW w AS (PARTITION BY (SELECT a AS a FROM t3)) \
             ORDER BY count(*) OVER w",
            "SELECT b AS b, count(*) OVER w AS col_1 FROM t1 \
             WINDOW w AS (PARTITION BY (SELECT a AS a FROM t3)) ORDER BY col_1",
            1,
        ),
    ] {
        assert_hidden_same_as_old(query, explicit, visible);
    }
    // A subquery the select list reads too is listed once.
    let query = "SELECT count(*) OVER w AS x FROM t1 \
                 WINDOW w AS (PARTITION BY (SELECT a AS a FROM t3)) ORDER BY row_number() OVER w";
    let new = new_arena(query, &meta);
    assert_eq!(new.matches("Subquery_id").count(), 1, "{new}");
    assert_eq!(new.matches("Window id:").count(), 2, "{new}");
    analyzed(query, &[], &meta)
        .translate()
        .unwrap()
        .optimize()
        .unwrap();
}

/// Old pipeline defect: its calls share one `Window` node, and the column
/// reduction under a motion rewrites the references of that node once per call.
#[test]
fn named_window_used_twice_diverges_from_old() {
    let meta = catalog();
    let optimized = |mut ir: Plan| ir.optimize().unwrap().formatted_arena().unwrap();
    let query =
        "SELECT count(*) OVER w AS x, sum(a) OVER w AS y FROM t1 WINDOW w AS (PARTITION BY c)";
    let written_out =
        "SELECT count(*) OVER (PARTITION BY c) AS x, sum(a) OVER (PARTITION BY c) AS y FROM t1";
    pretty_assertions::assert_eq!(
        normalized(&new_arena(query, &meta)),
        normalized(&old_arena(written_out, &meta)),
    );
    pretty_assertions::assert_eq!(
        normalized(&optimized(analyzed(query, &[], &meta).translate().unwrap())),
        normalized(&optimized(
            transform_into_plan_old(written_out, &[], &meta).unwrap()
        )),
    );
    let mut old = transform_into_plan_old(query, &[], &meta).unwrap();
    let err = old.optimize().expect_err("expected old to fail");
    assert!(err.to_string().contains("not among the columns"), "{err}");
}

/// A copy has its own nodes, so it sorts like an inline window.
#[test]
fn base_window_in_query_order_by() {
    let meta = catalog();
    // In place, over the output.
    pretty_assertions::assert_eq!(
        normalized(&new_arena(
            "SELECT b AS b FROM t1 WINDOW w AS (PARTITION BY b) ORDER BY count(*) OVER (w \
             ORDER BY b)",
            &meta
        )),
        normalized(&old_arena(
            "SELECT b AS b FROM t1 ORDER BY count(*) OVER (PARTITION BY b ORDER BY b)",
            &meta
        )),
    );
    for (query, explicit) in [
        // Its column is not in the output.
        (
            "SELECT b AS b FROM t1 WINDOW w AS (PARTITION BY a) ORDER BY count(*) OVER (w \
             ORDER BY b)",
            "SELECT b AS b, count(*) OVER (PARTITION BY a ORDER BY b) AS col_1 FROM t1 \
             ORDER BY col_1",
        ),
        // Its subquery belongs to the body, not to ORDER BY.
        (
            "SELECT b AS b FROM t1 WINDOW w AS (PARTITION BY (SELECT a AS a FROM t3)) \
             ORDER BY count(*) OVER (w ORDER BY b)",
            "SELECT b AS b, count(*) OVER (PARTITION BY (SELECT a AS a FROM t3) \
             ORDER BY b) AS col_1 FROM t1 ORDER BY col_1",
        ),
    ] {
        assert_hidden_same_as_old(query, explicit, 1);
    }
}

/// A window key outside the select list runs in the body (old rejects it).
#[test]
fn window_as_hidden_sort_key() {
    for (query, explicit) in [
        (
            "SELECT a AS a FROM t1 ORDER BY row_number() OVER (ORDER BY b)",
            "SELECT a AS a, row_number() OVER (ORDER BY b) AS col_1 FROM t1 ORDER BY col_1",
        ),
        (
            "SELECT a AS a FROM t1 ORDER BY row_number() OVER ()",
            "SELECT a AS a, row_number() OVER () AS col_1 FROM t1 ORDER BY col_1",
        ),
        (
            "SELECT a AS a FROM t1 ORDER BY row_number() OVER () LIMIT 1",
            "SELECT a AS a, row_number() OVER () AS col_1 FROM t1 ORDER BY col_1 LIMIT 1",
        ),
        (
            "SELECT b AS b FROM t1 GROUP BY b ORDER BY sum(sum(a)) OVER ()",
            "SELECT b AS b, sum(sum(a)) OVER () AS col_1 FROM t1 GROUP BY b ORDER BY col_1",
        ),
        // No projection, so no list of windows.
        (
            "SELECT 1 AS x ORDER BY row_number() OVER ()",
            "SELECT 1 AS x, row_number() OVER () AS col_1 ORDER BY col_1",
        ),
    ] {
        assert_hidden_same_as_old(query, explicit, 1);
    }
}

/// The AST does not keep an omitted direction apart from ASC; old spells it in
/// a named window only if the query does.
#[test]
fn named_window_explicit_asc_diverges_from_old() {
    let meta = catalog();
    pretty_assertions::assert_eq!(
        normalized(&new_arena(
            "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (ORDER BY a ASC)",
            &meta
        )),
        normalized(&old_arena(
            "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (ORDER BY a)",
            &meta
        )),
    );
}

/// Old pipeline defect: an integer in a named window's ORDER BY is a position
/// in the input, while PostgreSQL and an inline window read a constant.
#[test]
fn named_window_order_by_literal_diverges_from_old() {
    let meta = catalog();
    let query = "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (ORDER BY 1)";
    assert!(new_arena(query, &meta).contains("Constant [value = 1]"));
    assert!(old_arena(query, &meta).contains("Order_by_element: 1 [order_type = None]"));
}

/// Old rejects such keys in a named window, though not in an inline one.
#[test]
fn named_window_order_by_without_columns_diverges_from_old() {
    let meta = catalog();
    for query in [
        "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (ORDER BY 1 + 1)",
        "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (ORDER BY $1)",
        "SELECT count(*) OVER w AS x FROM t1 GROUP BY a WINDOW w AS (PARTITION BY a \
         ORDER BY count(*))",
    ] {
        analyzed(query, &[], &meta).translate().unwrap();
        assert!(
            transform_into_plan_old(query, &[], &meta).is_err(),
            "{query}"
        );
    }
}

/// Old pipeline defect: the projection of the select item's subquery drains the
/// shared queue and drops the definition's subquery, which its window still reads.
#[test]
fn named_window_subquery_lost_diverges_from_old() {
    let meta = catalog();
    let query = "SELECT (SELECT a AS a FROM t4) AS y, count(*) OVER w AS x FROM t1 \
                 WINDOW w AS (PARTITION BY (SELECT a AS a FROM t3))";
    let new = new_arena(query, &meta);
    assert_eq!(new.matches("Subquery_id").count(), 2, "{new}");
    let old = old_arena(query, &meta);
    assert_eq!(old.matches("Subquery_id").count(), 1, "{old}");
    assert!(!old.contains("Relation: t3"), "{old}");
    analyzed(query, &[], &meta)
        .translate()
        .unwrap()
        .optimize()
        .unwrap();
}

/// Old pipeline defect: an ORDER BY window stays in the walker's list and lands
/// in the next projection, whose subtree does not hold it.
#[test]
fn query_order_by_window_leak_diverges_from_old() {
    let meta = catalog();
    let query =
        "SELECT b AS b FROM (SELECT b AS b FROM t1 ORDER BY row_number() OVER (ORDER BY b)) AS s";
    assert!(!new_arena(query, &meta).contains("Window id:"));
    assert!(old_arena(query, &meta).contains("Window id:"));
}

#[test]
fn window_in_between() {
    assert_same_as_old("SELECT row_number() OVER () BETWEEN 1 AND 2 AS x FROM t1");
}

#[test]
fn window_rejects_range_offsets() {
    let meta = catalog();
    for query in [
        "SELECT count(*) OVER (ORDER BY c RANGE 1.5 PRECEDING) FROM t1",
        "SELECT count(*) OVER (ORDER BY a RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t1",
        "SELECT count(*) OVER w FROM t1 \
         WINDOW w AS (ORDER BY a RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING)",
        "SELECT count(*) OVER (w RANGE $1 PRECEDING) FROM t1 WINDOW w AS (ORDER BY c)",
    ] {
        let err = analyzed(query, &[], &meta).translate().unwrap_err();
        assert_eq!(
            err.to_string(),
            "RANGE must use only UNBOUNDED or CURRENT ROW",
            "{query}"
        );
    }
}

/// Old pipeline defect: it looks up the raw text of a window or function name,
/// while the definition's name is normalized.
#[test]
fn window_quoted_names_diverge_from_old() {
    let meta = catalog();
    for (query, plain) in [
        (
            "SELECT count(*) OVER W AS x FROM t1 WINDOW w AS (PARTITION BY a)",
            "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (PARTITION BY a)",
        ),
        (
            "SELECT count(*) OVER \"w\" AS x FROM t1 WINDOW w AS (PARTITION BY a)",
            "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (PARTITION BY a)",
        ),
        (
            "SELECT count(*) OVER \"W\" AS x FROM t1 WINDOW \"W\" AS (PARTITION BY a)",
            "SELECT count(*) OVER w AS x FROM t1 WINDOW w AS (PARTITION BY a)",
        ),
        (
            "SELECT \"row_number\"() OVER () AS x FROM t1",
            "SELECT row_number() OVER () AS x FROM t1",
        ),
    ] {
        pretty_assertions::assert_eq!(
            normalized(&new_arena(query, &meta)),
            normalized(&old_arena(plain, &meta)),
            "{query}"
        );
        assert!(
            transform_into_plan_old(query, &[], &meta).is_err(),
            "{query}"
        );
    }
}

// ------------------------------- OPTION ---------------------------------

/// The arena comparison misses what the plan keeps outside the tree: query
/// options, the types of parameters (an OPTION one has no node under the top)
/// and the tier.
fn assert_options_same_as_old(query: &str, param_types: &[DerivedType]) {
    let meta = catalog();
    let new = analyzed(query, param_types, &meta).translate().unwrap();
    let old = transform_into_plan_old(query, param_types, &meta).unwrap();
    pretty_assertions::assert_eq!(new.raw_options, old.raw_options, "{query}");
    pretty_assertions::assert_eq!(
        new.collect_parameter_types(),
        old.collect_parameter_types(),
        "{query}"
    );
    pretty_assertions::assert_eq!(
        normalized(&new.formatted_arena().unwrap()),
        normalized(&old.formatted_arena().unwrap())
    );
}

#[test]
fn option() {
    for query in [
        "SELECT a FROM t1 OPTION (sql_vdbe_opcode_max = 5)",
        "SELECT a FROM t1 OPTION (SQL_VDBE_OPCODE_MAX = 5, SQL_MOTION_ROW_MAX = 10)",
        "SELECT a FROM t1 OPTION (read_preference = replica, forward = ro_to_rw)",
        "SELECT a FROM t1 OPTION (READ_PREFERENCE = Leader, forward = OFF)",
        "SELECT a FROM t1 OPTION (read_preference = any, forward = on)",
        // Order is kept: duplicates are rejected later, by `check_raw_options`.
        "SELECT a FROM t1 OPTION (sql_motion_row_max = 1, sql_motion_row_max = 2)",
        "SELECT a FROM t1 OPTION (sql_vdbe_opcode_max = $1, read_preference = $2)",
        "SELECT a FROM t1 OPTION (forward = $2, sql_motion_row_max = $1)",
        // The body types the parameter first.
        "SELECT a FROM t1 WHERE a = $1 OPTION (sql_motion_row_max = $1)",
        "SELECT a FROM t1 WHERE c = $1 OPTION (sql_motion_row_max = $1)",
        "SELECT a FROM t1 WHERE e = $1 OPTION (read_preference = $1)",
    ] {
        assert_options_same_as_old(query, &[]);
    }
}

/// A client type wins over the one the option expects.
#[test]
fn option_client_typed_parameter() {
    let text = [DerivedType::new(UnrestrictedType::String)];
    assert_options_same_as_old("SELECT a FROM t1 OPTION (sql_vdbe_opcode_max = $1)", &text);
    let int = [DerivedType::new(UnrestrictedType::Integer)];
    assert_options_same_as_old("SELECT a FROM t1 OPTION (forward = $1)", &int);
}

#[test]
fn option_out_of_range() {
    let meta = catalog();
    let query = "SELECT a FROM t1 OPTION (sql_vdbe_opcode_max = 9223372036854775808)";
    assert!(analyzed(query, &[], &meta).translate().is_err());
    assert!(transform_into_plan_old(query, &[], &meta).is_err());
}

// -------------------------------- Tier ----------------------------------

/// [`catalog`] with `t8` sharded in tier `other` and a global `g`.
fn tiered_catalog() -> MockCatalog {
    use UnrestrictedType::Integer;

    let mut catalog = catalog().on_storage(SpaceEngine::Memtx, "other");
    catalog.add_sharded("t8", &[("a", Integer, false)], &["a"], &["a"]);
    catalog.add_global("g", &[("a", Integer, false)], &["a"]);
    catalog
}

#[test]
fn tier() {
    let meta = tiered_catalog();
    for (query, tier) in [
        ("SELECT a FROM t1", None),
        ("SELECT a FROM t8", Some("other")),
        // Global tables have no tier.
        ("SELECT a FROM g", None),
        ("SELECT t8.a FROM t8 JOIN g ON t8.a = g.a", Some("other")),
        (
            "SELECT a FROM t8 WHERE a IN (SELECT a FROM g)",
            Some("other"),
        ),
    ] {
        let new = analyzed(query, &[], &meta).translate().unwrap();
        let old = transform_into_plan_old(query, &[], &meta).unwrap();
        assert_eq!(new.tier.as_deref(), tier, "{query}");
        assert_eq!(new.tier, old.tier, "{query}");
    }
}

#[test]
fn tables_from_different_tiers() {
    let meta = tiered_catalog();
    for query in [
        "SELECT t1.a FROM t1 JOIN t8 ON t1.a = t8.a",
        "SELECT a FROM t1 WHERE a IN (SELECT a FROM t8)",
        "WITH c AS (SELECT a FROM t8) SELECT t1.a FROM t1 JOIN c ON t1.a = c.a",
    ] {
        let new = analyzed(query, &[], &meta).translate().unwrap_err();
        let old = transform_into_plan_old(query, &[], &meta).unwrap_err();
        assert_eq!(new.to_string(), old.to_string(), "{query}");
        assert!(
            new.to_string().contains("different tiers"),
            "{query}: {new}"
        );
    }
}
