#![cfg_attr(
    not(test),
    deny(
        clippy::unimplemented,
        clippy::panic,
        clippy::unreachable,
        clippy::expect_used,
        clippy::unwrap_used
    )
)]
#![deny(
    rustdoc::broken_intra_doc_links,
    unreachable_pub,
    unused_lifetimes,
    single_use_lifetimes
)]
#![allow(rustdoc::private_intra_doc_links)]

use std::collections::{HashMap, HashSet};

use smol_str::{format_smolstr, SmolStr};

use sql_ast_new_nodes::error::{ast_err, ast_invariant_err, check_target_count, AstErr, AstResult};
use sql_ast_new_nodes::expr::{
    Between, BinaryOp, BinaryOperation, BooleanOp, Case, Cast, CastSyntax, CmpOp, Exists, Expr,
    ExprInner, FunctionCall, FunctionCallArgs, InExpr, IndexKey, IsExpr, IsValue, Like, Literal,
    ResolvedFn, Substring, TimeFunction, Trim, TrimKind, UnaryOp, UnaryOperation, ValuesRow,
};
use sql_ast_new_nodes::multiset::{
    Cte, Limit, MultisetInner, MultisetStmt, OpDupElimination, Operation, OperationKind, OrderBy,
    OrderByDirection, OrderByElement, OrderByNulls, ValuesStmt,
};
use sql_ast_new_nodes::select::{ProjectionExpr, SelectStmt};
use sql_ast_new_nodes::table_expression::{
    AnalyzedCteOrTable, BoundVar, From, FromEntry, GroupBy, JoinKind, JoinedTable, OrdrByGrpByElem,
    TableExpression, TableFactor, TableFactorInner, TableFunction,
};
use sql_ast_new_nodes::window::{
    FrameBound, FrameBounds, FrameType, NamedWindows, WindowFrame, WindowFunction,
    WindowFunctionArgs, WindowRef, WindowSpec,
};
use sql_ast_new_nodes::{Analyzed, Ident, Node, SqlOption, SqlOptionParameter, SqlOptionValue};

use sql_ast_new_nodes::AbstractSyntaxTree;

use sql_ir::errors::{Entity, SbroadError};
use sql_ir::ir::aliases::AliasGenerator;
use sql_ir::ir::columns::RelColumn;
use sql_ir::ir::expression::{FunctionFeature, Substring as IrSubstring, TrimKind as IrTrimKind};
use sql_ir::ir::function::Function;
use sql_ir::ir::index::Index;
use sql_ir::ir::node::expression::{Expression, MutExpression};
use sql_ir::ir::node::relational::{MutRelational, Relational};
use sql_ir::ir::node::{
    Alias, ArrayLiteral, BoolExpr, Bound, BoundType, CountAsterisk, CurrentUser, Frame as IrFrame,
    FrameType as IrFrameType, IndexExpr, IndexKey as IrIndexKey, Node64, NodeId, Over, Projection,
    Reference, ReferenceAsteriskSource, ReferenceTarget, ScalarFunction, ScanSubQuery,
    SelectWithoutScan, SubQueryReference, TimeParameters, Timestamp, Trim as IrTrim, Window,
};
use sql_ir::ir::operator::{
    Bool, JoinKind as IrJoinKind, OrderByElement as IrOrderByElement, OrderByEntity, OrderByType,
    Unary,
};
use sql_ir::ir::options::{OptionKind, OptionParamValue, OptionSpec};
use sql_ir::ir::subtree_cloner::SubtreeCloner;
use sql_ir::ir::tree::traversal::{NodeIter, PostOrder};
use sql_ir::ir::types::{CastType, DerivedType, UnrestrictedType};
use sql_ir::ir::value::Value;
use sql_ir::ir::Plan;
use sql_ir::utils::get_unnamed_column_alias;

/// A valid query the translator does not support yet (a limitation, not a bug).
pub(crate) fn unsupported_err(msg: SmolStr) -> AstErr {
    ast_err(msg)
}

/// Internal error caused by broken invariants.
pub(crate) fn internal_err(msg: SmolStr) -> AstErr {
    ast_invariant_err(msg)
}

type AnalyzedAst<'q> = AbstractSyntaxTree<'q, Analyzed>;

/// Conversion of `Analyzed` AST into IR tree.
pub trait AstTranslator<'q> {
    /// Translation of AST tree into IR.
    fn translate(self) -> AstResult<Plan>;
}

/// Conversion of `Analyzed` AST into IR tree.
pub(crate) trait NodeTranslator<'q> {
    type ResType;

    /// Translation of AST tree into IR.
    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType>;
}

pub(crate) struct Ctx<'q> {
    /// One frame per statement depth.
    frames: Vec<Frame>,
    /// Select list of the statement in progress, parked while GROUP BY
    /// translates the items its ordinals name.
    proj_exprs: Vec<ProjExpr<'q>>,
    /// FROM aliases and CTE names of the whole query.
    used_aliases: HashSet<SmolStr>,
    /// Unaliased FROM subqueries, named once every alias is known.
    unnamed_subqueries: Vec<NodeId>,
    /// Projection that only gives back the names its ORDER BY renamed ->
    /// the node it reads through a subquery.
    restores: HashMap<NodeId, NodeId>,
}

/// Translation state of one statement depth.
#[derive(Default)]
struct Frame {
    /// CTEs visible at this depth, by position.
    ctes: Vec<NodeId>,
    /// Column offset of each FROM entry already folded into the join chain.
    offsets: Vec<usize>,
    /// The table being joined while its ON/USING condition translates.
    pending: Option<NodeId>,
    /// Expression subqueries waiting for the relational node that owns them.
    subqueries: Vec<NodeId>,
    /// WINDOW clause of this statement: `OVER w` reads it deep in an expression.
    named_windows: Vec<(SmolStr, NodeId)>,
    /// Whether an OVER call was translated at this statement depth.
    has_window_call: bool,
}

impl Ctx<'_> {
    fn empty() -> Self {
        Self {
            frames: Vec::new(),
            proj_exprs: Vec::new(),
            used_aliases: HashSet::new(),
            unnamed_subqueries: Vec::new(),
            restores: HashMap::new(),
        }
    }

    fn frame_mut(&mut self) -> AstResult<&mut Frame> {
        self.frames
            .last_mut()
            .ok_or_else(|| internal_err(format_smolstr!("expected actual statement frame")))
    }

    fn take_subqueries(&mut self) -> AstResult<Vec<NodeId>> {
        Ok(std::mem::take(&mut self.frame_mut()?.subqueries))
    }

    /// `Window` node of a definition; the analyzer has resolved the name.
    fn named_window(&mut self, name: &Ident) -> AstResult<NodeId> {
        self.frame_mut()?
            .named_windows
            .iter()
            .find(|(window, _)| window == name.as_str())
            .map(|(_, window_id)| *window_id)
            .ok_or_else(|| internal_err(format_smolstr!("expected window {}", name.as_str())))
    }

    /// Hands the subqueries of just translated expressions to their owner.
    fn attach_subqueries(&mut self, ir: &mut Plan, owner: NodeId) -> AstResult<()> {
        let subqueries = self.take_subqueries()?;
        ir.set_subqueries(owner, subqueries)?;
        Ok(())
    }
}

/// Select list item while GROUP BY may still consume it.
enum ProjExpr<'q> {
    Orig(ProjectionExpr<'q, Analyzed>),
    /// Translated as a GROUP BY key; the select list clones its subtree.
    Translated {
        key_id: NodeId,
        name: Option<Ident>,
        star: Option<ReferenceAsteriskSource>,
        subqueries: Vec<NodeId>,
    },
}

/// Lets `mem::take` pull an item out of [`Ctx::proj_exprs`].
impl Default for ProjExpr<'_> {
    fn default() -> Self {
        Self::Orig(ProjectionExpr::new(Expr::default(), None))
    }
}

impl<'q> AstTranslator<'q> for AnalyzedAst<'q> {
    fn translate(self) -> AstResult<Plan> {
        let mut ir = Plan::new();
        let mut ctx = Ctx::empty();
        self.root.translate(&mut ir, &mut ctx)?;

        // A generated name must not clash with any name of the query, as in the old pipeline.
        ctx.used_aliases.extend(ir.relations.tables.keys().cloned());
        // The subqueries of the views copied into the plan, the views themselves included.
        ctx.used_aliases
            .extend(ir.nodes.iter64().filter_map(|node| match node {
                Node64::ScanSubQuery(ScanSubQuery {
                    alias: Some(alias), ..
                }) => Some(alias.clone()),
                _ => None,
            }));
        let mut aliases = AliasGenerator::new(ctx.used_aliases);
        for id in ctx.unnamed_subqueries {
            let name = aliases.subquery_alias(&ir);
            ir.get_mut_relation_node(id)?.set_scan_name(Some(name))?;
        }

        // The analyzer has checked the call and cast its arguments: lower it to subscripts.
        ir.desugar_json_extract_path();
        ir.set_tier()?;
        // Only the build passes of the old pipeline read the nodes copied from views.
        ir.forget_imported_nodes();
        Ok(ir)
    }
}

impl<'q> NodeTranslator<'q> for Node<'q, Analyzed> {
    type ResType = ();

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        match self {
            Node::Empty => return Err(internal_err(format_smolstr!("expected non-empty tree"))),
            Node::DqlStmt(dql_stmt) => {
                let root = dql_stmt.stmt.translate(ir, ctx)?;
                ir.set_top(root)?;
                if let Some(option) = dql_stmt.option {
                    option.translate(ir, ctx)?;
                }
            }
        }
        Ok(())
    }
}

impl<'q> NodeTranslator<'q> for SqlOption {
    type ResType = ();

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        for param in self.into_params() {
            let option = param.translate(ir, ctx)?;
            ir.raw_options.push(option);
        }
        Ok(())
    }
}

impl<'q> NodeTranslator<'q> for SqlOptionParameter {
    type ResType = OptionSpec<OptionParamValue>;

    fn translate(self, ir: &mut Plan, _ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        use SqlOptionParameter::{Forward, MotionRowMax, ReadPreference, VdbeOpcodeMax};
        use SqlOptionValue::{Literal, Parameter};

        let kind = match &self {
            VdbeOpcodeMax(_) => OptionKind::VdbeOpcodeMax,
            MotionRowMax(_) => OptionKind::MotionRowMax,
            ReadPreference(_) => OptionKind::ReadPreference,
            Forward(_) => OptionKind::Forward,
        };
        let val = match self {
            VdbeOpcodeMax(Literal(n)) | MotionRowMax(Literal(n)) => {
                let n = i64::try_from(n).map_err(|_| {
                    ast_err(format_smolstr!("value doesn't fit into integer range: {n}"))
                })?;
                OptionParamValue::Value {
                    val: Value::Integer(n),
                }
            }
            ReadPreference(Literal(literal)) => OptionParamValue::Value {
                val: literal.to_string().into(),
            },
            Forward(Literal(literal)) => OptionParamValue::Value {
                val: literal.to_string().into(),
            },
            VdbeOpcodeMax(Parameter(param, data_type))
            | MotionRowMax(Parameter(param, data_type))
            | ReadPreference(Parameter(param, data_type))
            | Forward(Parameter(param, data_type)) => {
                let index = usize::from(param.0).checked_sub(1).ok_or_else(|| {
                    internal_err(format_smolstr!("parameters are indexed from 1"))
                })?;
                // Bind counts parameters by the nodes in the arena, reachable or not.
                ir.add_param(param.0, data_type);
                OptionParamValue::Parameter { index }
            }
        };
        Ok(OptionSpec { kind, val })
    }
}

impl<'q> NodeTranslator<'q> for MultisetStmt<'q, Analyzed> {
    /// Root of the statement; the caller's top is left as it was.
    type ResType = NodeId;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        // The statement is translated from an empty top.
        let saved_top = ir.reset_top();

        // Split the whole statement into parts and handle them separately.
        let (ctes, inner, order_by, limit) = self.into_parts();

        // Initialize scope we are entering
        ctx.frames.push(Frame::default());

        for cte in ctes.into() {
            // Translate CTE and save its root in the actual scope.
            let cte_id = cte.translate(ir, ctx)?;
            ctx.frame_mut()?.ctes.push(cte_id);
        }

        // Handle each variant of statement inner body.
        match inner {
            MultisetInner::Select(stmt) => stmt.translate(ir, ctx)?,
            MultisetInner::Values(values) => values.translate(ir, ctx)?,
            MultisetInner::Operation(operation) => operation.translate(ir, ctx)?,
        };

        // Sort keys read the FROM of this scope.
        let names = match order_by {
            Some(order_by) => order_by.translate(ir, ctx)?,
            None => None,
        };

        // LIMIT ALL is no limit.
        if let Some(Limit::Value(limit)) = limit {
            let limit_id = ir.add_limit(ir.get_top()?, limit as u64)?;
            ir.set_top(limit_id)?;
        }

        // Hidden sort columns are cut and renamed items get their names back
        // above LIMIT: its pushdown expects the projection over ORDER BY to
        // pass every sorted column.
        if let Some(names) = names {
            let below = ir.get_top()?;
            let renames_only = ir.columns_len(below)? == names.len();
            let top = ir.add_sub_query(below, None)?;
            let output = ir.add_row_by_indices(top, (0..names.len()).collect(), true, None)?;
            let items = ir.get_row_list(output)?.to_vec();
            for (item, name) in items.into_iter().zip(names) {
                rename_alias(ir, item, name)?;
            }
            let proj_id = ir.add_projection(top, output, vec![], vec![], false)?;
            if renames_only {
                ctx.restores.insert(proj_id, below);
            }
            ir.set_top(proj_id)?;
        }

        // Drop the scope we are leaving; each of its subqueries has an owner.
        let frame = ctx.frames.pop();
        debug_assert!(frame.is_some_and(|frame| frame.subqueries.is_empty()));

        let root = ir
            .reset_top()
            .ok_or_else(|| internal_err(format_smolstr!("expected statement root")))?;
        if let Some(top) = saved_top {
            ir.set_top(top)?;
        }
        Ok(root)
    }
}

impl<'q> NodeTranslator<'q> for Cte<'q, Analyzed> {
    type ResType = NodeId;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let (name, columns, body) = self.into_parts();
        ctx.used_aliases.insert(name.as_str().into());

        // Translate CTE body
        let body_id = body.translate(ir, ctx)?;

        // Align CTE body with its output column aliases
        let cte_id = ir.transform_cte_columns(
            body_id,
            name.take(),
            columns.into_iter().map(Ident::take).collect(),
        )?;

        Ok(cte_id)
    }
}

impl<'q> NodeTranslator<'q> for OrderBy<'q, Analyzed> {
    /// Names of the body columns when the statement projects them back:
    /// hidden sort columns follow them or a duplicate name was renamed.
    type ResType = Option<Vec<SmolStr>>;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let body = ir.get_top()?;
        let names = column_names(ir, body)?;
        let renamed = rename_duplicates(ir, &ctx.restores, body, &names)?;
        let taken: HashSet<_> = column_names(ir, body)?.into_iter().collect();
        let mut free = (1..)
            .map(get_unnamed_column_alias)
            .filter(|name| !taken.contains(name));
        let sq = ir.add_sub_query(body, None)?;
        let types = ir
            .columns_of(body)?
            .map(|column| column.map(|column| column.r#type))
            .collect::<Result<Vec<_>, _>>()?;
        let mut item_pos = HashMap::new();
        let mut scanned = 0;
        let mut elems = Vec::new();
        for elem in self.into_elements() {
            let key = SortKey {
                elem,
                body,
                sq,
                types: &types,
                item_pos: &mut item_pos,
                scanned: &mut scanned,
                free: &mut free,
            };
            elems.extend(key.translate(ir, ctx)?);
        }
        check_target_count(elems.len())?;
        let (order_by_id, proj_id) = ir.add_order_by(sq, elems)?;
        ctx.attach_subqueries(ir, order_by_id)?;
        ir.set_top(proj_id)?;
        let hidden = ir.columns_len(proj_id)? > names.len();
        Ok((renamed || hidden).then_some(names))
    }
}

/// Gives a unique name to each body item whose name an earlier item has:
/// SQL reads the columns of a subquery by name, so a duplicate name reads
/// the first column. Returns whether an item was renamed.
fn rename_duplicates(
    ir: &mut Plan,
    restores: &HashMap<NodeId, NodeId>,
    body: NodeId,
    names: &[SmolStr],
) -> AstResult<bool> {
    let mut taken = HashSet::with_capacity(names.len());
    let dups: Vec<usize> = (0..names.len())
        .filter(|&pos| !taken.insert(&names[pos]))
        .collect();
    if dups.is_empty() {
        return Ok(false);
    }
    // LIMIT, a set operation and a scan take the names of their (left) child.
    let mut named = body;
    while let Relational::Limit(_)
    | Relational::Union(_)
    | Relational::UnionAll(_)
    | Relational::Except(_)
    | Relational::Intersect(_)
    | Relational::ScanSubQuery(_)
    | Relational::ScanCte(_) = ir.get_relation_node(named)?
    {
        named = ir.get_first_rel_child(named)?;
    }
    let (Relational::Projection(Projection { output, .. })
    | Relational::SelectWithoutScan(SelectWithoutScan { output, .. })) =
        ir.get_relation_node(named)?
    else {
        return Err(internal_err(format_smolstr!("expected a select list")));
    };
    let items = ir.get_row_list(*output)?.to_vec();
    let dups = dups
        .into_iter()
        .map(|pos| items.get(pos).copied())
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| internal_err(format_smolstr!("expected an item per column")))?;

    // SQL writes the items of a `*` back as `*`, so each `*` with a duplicate
    // is expanded into plain references before the renaming.
    let mut stars = HashSet::new();
    for &dup in &dups {
        if let Expression::Reference(Reference {
            asterisk_source: Some(star),
            ..
        }) = ir.get_expression_node(ir.get_child_under_alias(dup)?)?
        {
            stars.insert(star.clone());
        }
    }
    let mut sources = HashSet::new();
    for item in items {
        let ref_id = ir.get_child_under_alias(item)?;
        let Expression::Reference(Reference {
            target,
            position,
            asterisk_source: Some(star),
            ..
        }) = ir.get_expression_node(ref_id)?
        else {
            continue;
        };
        if !stars.contains(star) {
            continue;
        }
        let &source = target
            .first()
            .ok_or_else(|| internal_err(format_smolstr!("expected a wildcard source")))?;
        let mut col = RelColumn::new(source, *position);
        // Each FROM scan will have its own qualifier, including currently unnamed subqueries.
        while matches!(
            ir.get_relation_node(col.rel_id)?,
            Relational::Join(_)
                | Relational::Selection(_)
                | Relational::Having(_)
                | Relational::GroupBy(_)
        ) {
            col = ir
                .column_source(col)?
                .ok_or_else(|| internal_err(format_smolstr!("expected an input column")))?;
        }
        if sources.insert(col.rel_id) {
            // The names a restore gives back would be renamed again: read below it.
            if let Relational::ScanSubQuery(_) = ir.get_relation_node(col.rel_id)? {
                let child = ir.get_first_rel_child(col.rel_id)?;
                if let Some(&below) = restores.get(&child) {
                    ir.change_child(col.rel_id, child, below)?;
                }
            }
            let names = column_names(ir, col.rel_id)?;
            rename_duplicates(ir, restores, col.rel_id, &names)?;
        }
        if let MutExpression::Reference(Reference {
            asterisk_source, ..
        }) = ir.get_mut_expression_node(ref_id)?
        {
            *asterisk_source = None;
        }
    }

    // Use anonymous names skipping already used aliases (via `filter`).
    let mut free = (1..)
        .map(get_unnamed_column_alias)
        .filter(|name| !taken.contains(name));

    for dup in dups {
        let name = free
            .next()
            .ok_or_else(|| internal_err(format_smolstr!("expected free name")))?;
        rename_alias(ir, dup, name)?;
    }

    Ok(true)
}

fn column_names(ir: &Plan, rel: NodeId) -> AstResult<Vec<SmolStr>> {
    Ok(ir
        .columns_of(rel)?
        .map(|column| column.map(|column| SmolStr::from(column.name.as_ref())))
        .collect::<Result<Vec<_>, _>>()?)
}

fn rename_alias(ir: &mut Plan, alias_id: NodeId, new_name: SmolStr) -> AstResult<()> {
    match ir.get_mut_expression_node(alias_id)? {
        MutExpression::Alias(Alias { name, .. }) => {
            *name = new_name;
            Ok(())
        }
        _ => Err(internal_err(format_smolstr!("expected alias"))),
    }
}

/// ORDER BY element over the statement body `body`, read through `sq`.
struct SortKey<'a, 'q> {
    elem: OrderByElement<'q, Analyzed>,
    body: NodeId,
    sq: NodeId,
    /// Types of the body columns, before hidden items.
    types: &'a [DerivedType],
    /// Input column position -> position of the first item projecting it.
    item_pos: &'a mut HashMap<usize, usize>,
    /// Number of items `item_pos` has seen; earlier keys add hidden items.
    scanned: &'a mut usize,
    /// Names no body column has, for hidden items.
    free: &'a mut dyn Iterator<Item = SmolStr>,
}

impl<'q> NodeTranslator<'q> for SortKey<'_, 'q> {
    /// The element, preceded by its NULLS ordering if any.
    type ResType = Vec<IrOrderByElement>;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let Self {
            elem,
            body,
            sq,
            types,
            item_pos,
            scanned,
            free,
        } = self;
        let (key, direction, nulls) = elem.into_parts();
        let order_type = match direction {
            // The AST does not keep an omitted direction apart from ASC.
            OrderByDirection::Asc => None,
            OrderByDirection::Desc => Some(OrderByType::Desc),
        };

        let column = |ir: &mut Plan, pos, col_type| {
            ir.nodes
                .add_ref(ReferenceTarget::Single(sq), pos, col_type, None, false)
        };

        let key_type = match &key {
            OrdrByGrpByElem::Ordinal(pos) => *types
                .get(*pos)
                .ok_or_else(|| internal_err(format_smolstr!("expected a column")))?,
            OrdrByGrpByElem::Expr(expr) => expr.data_type(),
        };
        check_sort_type(key_type, "ORDER BY")?;
        let expr_id = match key {
            OrdrByGrpByElem::Ordinal(pos) if nulls == OrderByNulls::Default => {
                let entity = OrderByEntity::Index { value: pos + 1 };
                return Ok(vec![IrOrderByElement { entity, order_type }]);
            }
            // NULLS ordering sorts by an expression over the column.
            OrdrByGrpByElem::Ordinal(pos) => column(ir, pos, key_type),
            OrdrByGrpByElem::Expr(expr) => {
                // The key reads the projection input, the same node the select items read.
                let input = match ir.get_relation_node(body)? {
                    Relational::Projection(Projection {
                        child,
                        group_by,
                        having,
                        ..
                    }) => having.or(*group_by).or(*child),
                    _ => None,
                };
                // An input column is read back from the item projecting it.
                if let Some(input) = input {
                    let items = ir.get_row_list(ir.get_relational_output(body)?)?;
                    for (pos, alias_id) in items.iter().enumerate().skip(*scanned) {
                        if let Expression::Reference(Reference {
                            target: ReferenceTarget::Single(target),
                            position,
                            ..
                        }) = ir.get_expression_node(ir.get_child_under_alias(*alias_id)?)?
                        {
                            if *target == input {
                                item_pos.entry(*position).or_insert(pos);
                            }
                        }
                    }
                    *scanned = items.len();
                    ir.set_top(input)?;
                }
                let sq_cnt = ctx.frame_mut()?.subqueries.len();
                let key_id = expr.translate(ir, ctx)?;
                ir.set_top(body)?;

                // The key reads the items in place unless it needs a column
                // they do not project or an aggregate.
                let mut moves = Some(Vec::new());
                let mut has_columns = false;
                let mut windows = Vec::new();
                let mut read_sqs = Vec::new();
                let own_sqs = &ctx.frame_mut()?.subqueries[sq_cnt..];
                let input = input.map(ReferenceTarget::Single);
                let tree =
                    PostOrder::new(&ir.nodes, |node| ir.nodes.expr_iter(node, false), key_id);
                for (node_id, node) in tree.expressions() {
                    has_columns |= matches!(node, Expression::SubQueryReference(_));
                    let item = match node {
                        Expression::Over(Over { window, .. }) => {
                            windows.push(*window);
                            continue;
                        }
                        // The subquery of a definition belongs to the body.
                        Expression::SubQueryReference(SubQueryReference { rel_id, .. }) => {
                            read_sqs.push(*rel_id);
                            if own_sqs.contains(rel_id) {
                                continue;
                            }
                            None
                        }
                        Expression::Reference(Reference {
                            target, position, ..
                        }) if input.as_ref() == Some(target) => item_pos.get(position),
                        // A window function, unlike an aggregate, runs over the sorted output.
                        Expression::ScalarFunction(ScalarFunction {
                            is_window: true, ..
                        }) => continue,
                        node if node.is_aggr_fn() => None,
                        _ => continue,
                    };
                    match (item, moves.as_mut()) {
                        (Some(&pos), Some(moves)) => moves.push((node_id, pos)),
                        _ => moves = None,
                    }
                    has_columns = true;
                }

                match moves {
                    // Storage may read a key without columns as a position.
                    Some(moves) if has_columns => {
                        for (ref_id, pos) in moves {
                            if let MutExpression::Reference(Reference {
                                target, position, ..
                            }) = ir.get_mut_expression_node(ref_id)?
                            {
                                *target = ReferenceTarget::Single(sq);
                                *position = pos;
                            }
                        }
                        key_id
                    }
                    // Sort by a hidden item after the select list.
                    _ => {
                        ctx.frame_mut()?.subqueries.truncate(sq_cnt);
                        for sq_id in read_sqs {
                            let body_node = ir.get_relation_node(body)?;
                            if !body_node.subqueries().contains(&sq_id) {
                                ir.get_mut_relation_node(body)?.add_sq_child(sq_id);
                            }
                        }
                        if let MutRelational::Projection(Projection {
                            windows: body_windows,
                            ..
                        }) = ir.get_mut_relation_node(body)?
                        {
                            body_windows.extend(windows);
                        }
                        let row = ir.get_relational_output(body)?;
                        let pos = ir.get_row_list(row)?.len();
                        check_target_count(pos + 1)?;
                        let name = free
                            .next()
                            .ok_or_else(|| internal_err(format_smolstr!("expected free name")))?;
                        let alias_id = ir.nodes.add_alias(&name, key_id)?;
                        ir.get_mut_row_list(row)?.push(alias_id);
                        let col_type = ir.column_at(RelColumn::new(sq, pos))?.r#type;
                        column(ir, pos, col_type)
                    }
                }
            }
        };

        let mut elems = Vec::with_capacity(2);
        if nulls != OrderByNulls::Default {
            // `x IS NULL` sorts NULLs last.
            let mut nulls_id = ir.add_unary(Unary::IsNull, expr_id)?;
            if nulls == OrderByNulls::First {
                nulls_id = ir.add_unary(Unary::Not, nulls_id)?;
            }
            elems.push(IrOrderByElement {
                entity: OrderByEntity::Expression { expr_id: nulls_id },
                order_type: None,
            });
        }
        elems.push(IrOrderByElement {
            entity: OrderByEntity::Expression { expr_id },
            order_type,
        });
        Ok(elems)
    }
}

/// Storage cannot compare arrays.
fn check_sort_type(col_type: DerivedType, clause: &str) -> AstResult<()> {
    if matches!(col_type.get(), Some(UnrestrictedType::Array(_))) {
        return Err(SbroadError::Invalid(
            Entity::Expression,
            Some(format_smolstr!(
                "Array is not supported as a sort type for {clause}",
            )),
        )
        .into());
    }
    Ok(())
}

/// A statement nested in an expression.
struct ExprSubQuery<'q>(Box<MultisetStmt<'q, Analyzed>>);

impl<'q> NodeTranslator<'q> for ExprSubQuery<'q> {
    /// Row of references to the subquery columns.
    type ResType = NodeId;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let root = self.0.translate(ir, ctx)?;
        let sq_id = ir.add_sub_query(root, None)?;
        ctx.frame_mut()?.subqueries.push(sq_id);
        Ok(ir.add_row_from_subquery(sq_id)?)
    }
}

/// Arguments of a call whose overload Tarantool resolves by their own types.
struct FnArgs<'q>(Vec<Expr<'q, Analyzed>>);

impl<'q> NodeTranslator<'q> for FnArgs<'q> {
    /// Translated arguments and the type each is to be cast to.
    type ResType = (Vec<NodeId>, Vec<Option<CastType>>);

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let mut children = Vec::with_capacity(self.0.len());
        let mut targets = Vec::with_capacity(self.0.len());
        for arg in self.0 {
            targets.push(
                arg.data_type()
                    .get()
                    .filter(|ty| ty.is_scalar())
                    .map_or(Ok(None), |ty| CastType::try_from(&ty).map(Some))?,
            );
            children.push(arg.translate(ir, ctx)?);
        }
        Ok((children, targets))
    }
}

impl<'q> NodeTranslator<'q> for Operation<'q, Analyzed> {
    type ResType = ();

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let Operation {
            left,
            op,
            dup_elimination,
            right,
        } = self;

        let left_id = operand(*left, ir, ctx)?;
        let right_id = operand(*right, ir, ctx)?;

        let op_id = match (op, dup_elimination) {
            (OperationKind::Union, dup) => {
                ir.add_union(left_id, right_id, dup == OpDupElimination::Distinct)?
            }
            (OperationKind::Except, OpDupElimination::Distinct) => {
                ir.add_except(left_id, right_id)?
            }
            (OperationKind::Except, OpDupElimination::All) => {
                return Err(unsupported_err(format_smolstr!(
                    "EXCEPT ALL is not supported"
                )))
            }
            (OperationKind::Intersect, _) => {
                return Err(unsupported_err(format_smolstr!(
                    "INTERSECT is not supported"
                )))
            }
        };

        ir.set_top(op_id)?;
        Ok(())
    }
}

/// Root of a set operation operand. SQL applies ORDER BY and LIMIT written
/// after an operand to the whole operation, so such an operand is read as
/// `SELECT * FROM (operand)`: only `*` reads its duplicate names by position.
fn operand<'q>(
    stmt: MultisetStmt<'q, Analyzed>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let wrap = stmt.order_by.is_some() || stmt.limit.is_some();
    let root = stmt.translate(ir, ctx)?;
    if !wrap {
        return Ok(root);
    }
    let sq_id = ir.add_sub_query(root, None)?;
    ctx.unnamed_subqueries.push(sq_id);
    Ok(ir.add_proj_star(sq_id, false)?)
}

impl<'q> NodeTranslator<'q> for ValuesStmt<'q, Analyzed> {
    type ResType = ();

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let rows = self
            .into_parts()
            .into_iter()
            .map(|row| row.translate(ir, ctx))
            .collect::<AstResult<_>>()?;
        let values_id = ir.add_values(rows)?;
        ctx.attach_subqueries(ir, values_id)?;
        ir.set_top(values_id)?;
        Ok(())
    }
}

impl<'q> NodeTranslator<'q> for ValuesRow<'q, Analyzed> {
    type ResType = NodeId;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let list = self
            .into_parts()
            .into_iter()
            .map(|expr| expr.translate(ir, ctx))
            .collect::<AstResult<_>>()?;
        Ok(ir.nodes.add_row(list))
    }
}

impl<'q> NodeTranslator<'q> for SelectStmt<'q, Analyzed> {
    type ResType = ();

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let (sel_lst, tbl_expr) = self.into_parts();
        let (exprs, is_distinct) = sel_lst.into_parts();
        let mut proj_exprs: Vec<ProjExpr<'q>> = exprs.0.into_iter().map(ProjExpr::Orig).collect();
        let mut named_sqs = Vec::new();

        // Relational node the GROUP BY keys read from.
        let grby_child = match tbl_expr {
            Some(tbl_expr) => Some(translate_table_expression(
                *tbl_expr,
                &mut proj_exprs,
                &mut named_sqs,
                ir,
                ctx,
            )?),
            None => None,
        };
        let out_vars = translate_select_list(proj_exprs, grby_child, ir, ctx)?;

        let top_id = if let Ok(src_rel) = ir.get_top() {
            // Add projection node over some tuple source.
            let output = ir.nodes.add_row(out_vars);
            let frame = ctx.frame_mut()?;
            let windows = if frame.has_window_call {
                collect_projection_windows(ir, output, &mut named_sqs)
            } else {
                named_sqs.clear();
                Vec::new()
            };
            named_sqs.extend(std::mem::take(&mut frame.subqueries));
            ir.add_projection(src_rel, output, named_sqs, windows, is_distinct)?
        } else {
            // No tuple source add SelectWithoutScan
            let select_id = ir.add_select_without_scan(out_vars)?;
            ctx.attach_subqueries(ir, select_id)?;
            select_id
        };

        ir.set_top(top_id)?;
        Ok(())
    }
}

// The helpers of `SelectStmt::translate` are out of line: dev builds would
// keep their slots in its frame.

/// Collect windows in output order and keep the definition subqueries they read.
#[inline(never)]
fn collect_projection_windows(
    ir: &Plan,
    output: NodeId,
    named_sqs: &mut Vec<NodeId>,
) -> Vec<NodeId> {
    let mut windows = Vec::new();
    let mut read_sqs = Vec::new();
    let tree = PostOrder::new(&ir.nodes, |node| ir.nodes.expr_iter(node, false), output);
    for (_, node) in tree.expressions() {
        match node {
            Expression::Over(Over { window, .. }) => windows.push(*window),
            Expression::SubQueryReference(SubQueryReference { rel_id, .. }) => {
                read_sqs.push(*rel_id)
            }
            _ => {}
        }
    }
    named_sqs.retain(|sq_id| read_sqs.contains(sq_id));
    windows
}

/// Translate FROM, WHERE, GROUP BY, HAVING and WINDOW; returns the node the
/// GROUP BY keys read from. Ordinal GROUP BY keys are translated out of
/// `proj_exprs`, the subqueries of window definitions go to `named_sqs`.
#[inline(never)]
fn translate_table_expression<'q>(
    tbl_expr: TableExpression<'q, Analyzed>,
    proj_exprs: &mut Vec<ProjExpr<'q>>,
    named_sqs: &mut Vec<NodeId>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let (from, filter, grby, having, windows) = tbl_expr.into_parts();

    from.translate(ir, ctx)?;

    if let Some(filter) = filter {
        let filter_id = filter.translate(ir, ctx)?;
        let select_id = ir.add_select(ir.get_top()?, filter_id)?;
        ctx.attach_subqueries(ir, select_id)?;
        ir.set_top(select_id)?;
    }

    // Save child of GROUP BY in IR
    let grby_child = ir.get_top()?;

    // Park the select list: ordinal keys are translated out of it.
    let saved_sel_lst = std::mem::replace(&mut ctx.proj_exprs, std::mem::take(proj_exprs));
    grby.translate(ir, ctx)?;
    *proj_exprs = std::mem::replace(&mut ctx.proj_exprs, saved_sel_lst);

    if let Some(having) = having {
        let filter_id = having.translate(ir, ctx)?;
        let having_id = ir.add_having(ir.get_top()?, filter_id)?;
        ctx.attach_subqueries(ir, having_id)?;
        ir.set_top(having_id)?;
    }

    // Definitions read the same input as the select items.
    *named_sqs = windows.translate(ir, ctx)?;

    Ok(grby_child)
}

/// Translate the select list; returns the aliases of its expressions.
#[inline(never)]
fn translate_select_list<'q>(
    proj_exprs: Vec<ProjExpr<'q>>,
    grby_child: Option<NodeId>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<Vec<NodeId>> {
    // Add IR nodes for each expression in SELECT list.
    let mut out_vars = Vec::with_capacity(proj_exprs.len());

    for proj_expr in proj_exprs {
        let (expr_id, name, star) = match proj_expr {
            ProjExpr::Orig(proj) => {
                let name = proj.output_name().map(Ident::normalized);
                let star = proj.asterisk_source().cloned();
                let (expr, _) = proj.into_parts();
                (expr.translate(ir, ctx)?, name, star)
            }
            ProjExpr::Translated {
                key_id,
                name,
                star,
                subqueries,
            } => {
                // The key reads the GroupBy child; its projected copy reads the top.
                let expr_id = SubtreeCloner::clone_subtree(ir, key_id)?;
                let grby_child = grby_child.ok_or_else(|| {
                    internal_err(format_smolstr!("expected GROUP BY for translated key"))
                })?;
                let top_id = ir.get_top()?;
                ir.replace_target_in_subtree(expr_id, grby_child, top_id)?;
                // The clone still reads the subqueries of the grouping key.
                ctx.frame_mut()?.subqueries.extend(subqueries);
                (expr_id, name, star)
            }
        };

        // Every item of a marked asterisk must be a marked reference: the
        // storage SQL writes one `*` for them, which brings back any item
        // left unmarked.
        if let Some(star) = star {
            ir.set_asterisk_source(expr_id, star)?;
        }

        // The analyzer names every item.
        let name = name.ok_or_else(|| internal_err(format_smolstr!("expected item name")))?;
        out_vars.push(ir.nodes.add_alias(name.as_str(), expr_id)?);
    }
    Ok(out_vars)
}

impl<'q> NodeTranslator<'q> for NamedWindows<'q, Analyzed> {
    /// Subqueries of the definitions, which have no owner until a call reads them.
    type ResType = Vec<NodeId>;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let sq_cnt = ctx.frame_mut()?.subqueries.len();
        for window in self.0 {
            let (name, spec) = window.into_parts();
            let window_id = WindowDef { spec, named: true }.translate(ir, ctx)?;
            ctx.frame_mut()?
                .named_windows
                .push((name.take(), window_id));
        }
        Ok(ctx.frame_mut()?.subqueries.split_off(sq_cnt))
    }
}

impl<'q> NodeTranslator<'q> for WindowRef<'q, Analyzed> {
    /// `Window` node.
    type ResType = NodeId;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        match self {
            Self::Spec(spec) => WindowDef { spec, named: false }.translate(ir, ctx),
            // Each call has its own copy: the column reduction under a motion
            // rewrites a shared node once per call.
            Self::Name(name) => {
                let window_id = ctx.named_window(&name)?;
                Ok(SubtreeCloner::clone_subtree(ir, window_id)?)
            }
        }
    }
}

/// Window definition: the old pipeline builds ORDER BY of inline and named ones differently.
struct WindowDef<'q> {
    spec: WindowSpec<'q, Analyzed>,
    named: bool,
}

impl<'q> NodeTranslator<'q> for WindowDef<'q> {
    /// `Window` node.
    type ResType = NodeId;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let Self { spec, named } = self;
        let WindowSpec {
            base,
            partition_by,
            order_by,
            frame,
        } = spec;
        let partition = if partition_by.is_empty() {
            None
        } else {
            let partition = partition_by
                .into_iter()
                .map(|expr| {
                    check_sort_type(expr.data_type(), "PARTITION BY")?;
                    expr.translate(ir, ctx)
                })
                .collect::<AstResult<_>>()?;
            Some(partition)
        };

        let ordering = match order_by {
            Some(order_by) => {
                let mut elems = Vec::new();
                for elem in order_by.into_elements() {
                    let (key, direction, nulls) = elem.into_parts();
                    let OrdrByGrpByElem::Expr(key) = key else {
                        return Err(internal_err(format_smolstr!(
                            "expected no ordinal in a window ORDER BY"
                        )));
                    };
                    check_sort_type(key.data_type(), "ORDER BY")?;
                    let expr_id = key.translate(ir, ctx)?;
                    let order_type = match direction {
                        OrderByDirection::Desc => Some(OrderByType::Desc),
                        // The AST does not keep an omitted direction apart from ASC.
                        OrderByDirection::Asc if named => None,
                        OrderByDirection::Asc => Some(OrderByType::Asc),
                    };
                    if nulls != OrderByNulls::Default {
                        // Column reduction rewrites each sort key's references in place.
                        let operand = SubtreeCloner::clone_subtree(ir, expr_id)?;
                        // `x IS NULL` sorts NULLs last.
                        let mut nulls_id = ir.add_unary(Unary::IsNull, operand)?;
                        if nulls == OrderByNulls::First {
                            nulls_id = ir.add_unary(Unary::Not, nulls_id)?;
                        }
                        elems.push(IrOrderByElement {
                            entity: OrderByEntity::Expression { expr_id: nulls_id },
                            order_type: None,
                        });
                    }
                    elems.push(IrOrderByElement {
                        entity: OrderByEntity::Expression { expr_id },
                        order_type,
                    });
                }
                Some(elems)
            }
            None => None,
        };

        let frame = frame.map(|frame| frame.translate(ir, ctx)).transpose()?;

        // A copy takes the base's PARTITION BY, and ORDER BY unless it has its own;
        // the analyzer has checked they do not clash, and that the base has no frame.
        if let Some(base) = base {
            let base_id = ctx.named_window(&base)?;
            let copy_id = SubtreeCloner::clone_subtree(ir, base_id)?;
            let MutExpression::Window(copy) = ir.get_mut_expression_node(copy_id)? else {
                return Err(internal_err(format_smolstr!("expected window copy")));
            };
            if ordering.is_some() {
                copy.ordering = ordering;
            }
            copy.frame = frame;
            check_window_key_count(copy)?;
            return Ok(copy_id);
        }

        let window = Window {
            partition,
            ordering,
            frame,
        };
        check_window_key_count(&window)?;
        Ok(ir.nodes.push(window.into()))
    }
}

fn check_window_key_count(window: &Window) -> AstResult<()> {
    // Storage sorts by the inherited partition keys and the expanded order keys together.
    let partition = window.partition.as_ref().map_or(0, Vec::len);
    let ordering = window.ordering.as_ref().map_or(0, Vec::len);
    check_target_count(partition + ordering)
}

impl<'q> NodeTranslator<'q> for WindowFrame<'q, Analyzed> {
    type ResType = IrFrame;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let ty = match self.ty {
            FrameType::Rows => IrFrameType::Rows,
            FrameType::Range => IrFrameType::Range,
        };
        let mut translate_bound = |bound: FrameBound<'q, Analyzed>| {
            if self.ty == FrameType::Range
                && matches!(bound, FrameBound::Preceding(_) | FrameBound::Following(_))
            {
                return Err(unsupported_err(format_smolstr!(
                    "RANGE must use only UNBOUNDED or CURRENT ROW"
                )));
            }
            bound.translate(ir, ctx)
        };
        let bound = match self.bounds {
            FrameBounds::Single(bound) => Bound::Single(translate_bound(bound)?),
            FrameBounds::Between(from, to) => {
                Bound::Between(translate_bound(from)?, translate_bound(to)?)
            }
        };
        Ok(IrFrame { ty, bound })
    }
}

impl<'q> NodeTranslator<'q> for FrameBound<'q, Analyzed> {
    type ResType = BoundType;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        Ok(match self {
            Self::UnboundedPreceding => BoundType::PrecedingUnbounded,
            Self::Preceding(offset) => BoundType::PrecedingOffset(offset.translate(ir, ctx)?),
            Self::CurrentRow => BoundType::CurrentRow,
            Self::Following(offset) => BoundType::FollowingOffset(offset.translate(ir, ctx)?),
            Self::UnboundedFollowing => BoundType::FollowingUnbounded,
        })
    }
}

impl<'q> NodeTranslator<'q> for GroupBy<'q, Analyzed> {
    type ResType = ();

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let keys = self
            .0
            .into_iter()
            .map(|elem| elem.translate(ir, ctx))
            .collect::<AstResult<Vec<_>>>()?;
        if keys.is_empty() {
            return Ok(());
        }

        let grby_id = ir.add_groupby(ir.get_top()?, &keys)?;
        ctx.attach_subqueries(ir, grby_id)?;
        ir.set_top(grby_id)?;
        Ok(())
    }
}

impl<'q> NodeTranslator<'q> for OrdrByGrpByElem<'q, Analyzed> {
    /// Grouping key node.
    type ResType = NodeId;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let pos = match self {
            Self::Expr(expr) => return expr.translate(ir, ctx),
            Self::Ordinal(pos) => pos,
        };

        let proj_entry = ctx.proj_exprs.get_mut(pos).ok_or_else(|| {
            internal_err(format_smolstr!(
                "GROUP BY ordinal {pos} is out of the select list"
            ))
        })?;
        match std::mem::take(proj_entry) {
            ProjExpr::Orig(proj) => {
                let name = proj.output_name().map(Ident::normalized);
                let star = proj.asterisk_source().cloned();
                let (expr, _) = proj.into_parts();
                let sq_cnt = ctx.frame_mut()?.subqueries.len();
                let key_id = expr.translate(ir, ctx)?;
                let subqueries = ctx.frame_mut()?.subqueries[sq_cnt..].to_vec();
                ctx.proj_exprs[pos] = ProjExpr::Translated {
                    key_id,
                    name,
                    star,
                    subqueries,
                };
                Ok(key_id)
            }
            // Repeated ordinal: group by a copy of the key.
            translated @ ProjExpr::Translated { key_id, .. } => {
                ctx.proj_exprs[pos] = translated;
                Ok(SubtreeCloner::clone_subtree(ir, key_id)?)
            }
        }
    }
}

impl<'q> NodeTranslator<'q> for From<'q, Analyzed> {
    type ResType = ();

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        ctx.frame_mut()?.offsets.clear();
        for entry in self.into_entries() {
            entry.translate(ir, ctx)?;
        }

        Ok(())
    }
}

impl<'q> NodeTranslator<'q> for FromEntry<'q, Analyzed> {
    type ResType = ();

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        match self {
            // A bound column reference names its FROM entry by position
            // (`BoundVar { depth, entry, .. }`), so translation is free to
            // record the IR node each entry becomes — one table per statement
            // depth, indexed by entry — and resolve references against that
            // table instead of the tree. That is what lets a future
            // by-value translation consume FROM entries as it goes.
            Self::TableFactor(tbl) => {
                tbl.translate(ir, ctx)?;
                // The leading entry opens the join chain.
                ctx.frame_mut()?.offsets.push(0);
                Ok(())
            }
            Self::JoinedTable(joined) => joined.translate(ir, ctx),
        }
    }
}

impl<'q> NodeTranslator<'q> for JoinedTable<'q, Analyzed> {
    type ResType = ();

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let (tbl, kind, condition, using_cols) = self.into_parts();
        let is_cross = matches!(kind, JoinKind::Cross);
        let kind = match kind {
            JoinKind::Inner | JoinKind::Cross => IrJoinKind::Inner,
            JoinKind::Left => IrJoinKind::LeftOuter,
        };

        let left = ir.get_top()?;

        // Translate entry to be joined.
        tbl.translate(ir, ctx)?;
        let right = ir.get_top()?;

        // The condition reads the left chain through the top and the joined
        // table through `pending`.
        ir.set_top(left)?;
        ctx.frame_mut()?.pending = Some(right);

        let condition = match condition {
            Some(cond) => cond.translate(ir, ctx)?,
            // `USING (c1, c2)` is `ON l.c1 = r.c1 AND l.c2 = r.c2`.
            None => {
                let mut cond = None;
                for using in using_cols {
                    let (l, r) = using.parts();
                    // shortcut: differently typed columns need casts, lift once Cast translation lands.
                    if l.data_type() != r.data_type() {
                        return Err(unsupported_err(format_smolstr!(
                            "JOIN/USING over differently typed columns is not supported"
                        )));
                    }

                    // Translate both vars and bind them via equality.
                    let l_id = l.translate(ir, ctx)?;
                    let r_id = r.translate(ir, ctx)?;
                    let eq = ir.add_cond(l_id, Bool::Eq, r_id)?;

                    // Chain with `ON` exprs the equality with left and joined table vars.
                    cond = Some(match cond {
                        Some(cond) => ir.add_cond(cond, Bool::And, eq)?,
                        None => eq,
                    });
                }
                match cond {
                    Some(cond) => cond,
                    // `a CROSS JOIN b` is `a INNER JOIN b ON true`, as in the old pipeline.
                    None if is_cross => ir.add_const(Value::Boolean(true)),
                    None => {
                        return Err(internal_err(format_smolstr!(
                            "expected JOIN/ON or JOIN/USING"
                        )))
                    }
                }
            }
        };

        let frame = ctx.frame_mut()?;
        frame.pending = None;

        // Save the offset of joined table columns.
        frame.offsets.push(ir.columns_len(left)?);

        // All nodes we depend on have just been translated. Just add join node into IR.
        let join_id = ir.add_join(left, right, condition, kind)?;
        ctx.attach_subqueries(ir, join_id)?;

        // Now IR top is newly created join.
        ir.set_top(join_id)?;
        Ok(())
    }
}

impl<'q> NodeTranslator<'q> for TableFactor<'q, Analyzed> {
    type ResType = ();

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        if let Some(alias) = &self.alias {
            ctx.used_aliases.insert(alias.as_str().into());
        }
        match self.inner {
            TableFactorInner::CteOrTable(cte_or_tbl) => match cte_or_tbl {
                AnalyzedCteOrTable::Cte { name, cte } => {
                    let body_id = *ctx
                        .frames
                        .get(cte.depth)
                        .and_then(|frame| frame.ctes.get(cte.offset))
                        .ok_or_else(|| internal_err(format_smolstr!("expected to find CTE")))?;

                    let scan_id = ir.add_cte_scan(
                        body_id,
                        self.alias.map_or_else(|| name.take(), Ident::take),
                    )?;
                    ir.set_top(scan_id)?;
                }
                AnalyzedCteOrTable::Table(tbl) => {
                    // Need for scan node in IR
                    let tbl_name = tbl.name.clone();
                    let tbl_id = tbl.id;

                    // Add `Table` entity into IR plan
                    ir.add_rel(*tbl);

                    // Add scan node itself.
                    let scan_id = ir.add_scan(
                        tbl_name,
                        self.alias.map(Ident::take),
                        self.indexed_by
                            .as_ref()
                            .map(|idx_by| SmolStr::from(idx_by.name.as_str())),
                    )?;

                    if let Some(idx) = self.indexed_by {
                        // Add index from `indexed_by` to IR plan
                        ir.indexes
                            .insert(idx.name.take(), Index::from(tbl_id, idx.index_id));
                        std::rc::Rc::make_mut(&mut ir.index_version_map)
                            .insert([tbl_id, idx.index_id], 0);
                    }

                    // Set scan node as a top node
                    ir.set_top(scan_id)?;
                }
                AnalyzedCteOrTable::View(view) => {
                    let name = self.alias.unwrap_or(view.name).take();
                    let scan_id = ir.import_plan_as_sub_query(&view.plan, &name)?;
                    ir.set_top(scan_id)?;
                }
            },
            TableFactorInner::SubQuery(sq) => {
                let root = sq.translate(ir, ctx)?;
                let unnamed = self.alias.is_none();
                let scan_id = ir.add_sub_query(root, self.alias.map(Ident::take))?;
                if unnamed {
                    ctx.unnamed_subqueries.push(scan_id);
                }
                ir.set_top(scan_id)?;
            }
            TableFactorInner::Function(func) => {
                let TableFunction {
                    call,
                    with_ordinality,
                    columns,
                } = *func;
                // The arguments read the join chain left of the scan through the top.
                let call_id = call.translate(ir, ctx)?;
                // The scan adds the ordinality column itself.
                let len = columns.len() - usize::from(with_ordinality);
                let column_types = columns.into_iter().take(len).map(|c| c.r#type).collect();
                let scan_id = ir.add_scan_function(call_id, column_types, with_ordinality)?;
                ir.get_mut_relation_node(scan_id)?
                    .set_scan_name(self.alias.map(Ident::take))?;
                ctx.attach_subqueries(ir, scan_id)?;
                ir.set_top(scan_id)?;
            }
        }
        Ok(())
    }
}

impl<'q> NodeTranslator<'q> for BoundVar {
    type ResType = NodeId;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        if self.depth + 1 != ctx.frames.len() {
            return Err(unsupported_err(format_smolstr!(
                "correlated subqueries are not supported"
            )));
        }

        // Entries folded into the join chain are read through the top,
        // the table being joined directly.
        let frame = ctx.frame_mut()?;
        let (target, position) = match frame.offsets.get(self.entry) {
            Some(offset) => {
                let top = ir.get_top().map_err(|_| {
                    internal_err(format_smolstr!(
                        "expected tuple source for bound column reference"
                    ))
                })?;
                (top, offset + self.column_pos)
            }
            None => {
                let pending = frame.pending.ok_or_else(|| {
                    internal_err(format_smolstr!("expected the table being joined"))
                })?;
                (pending, self.column_pos)
            }
        };

        Ok(ir.nodes.add_ref(
            ReferenceTarget::Single(target),
            position,
            self.data_type(),
            None,
            false,
        ))
    }
}

impl<'q> NodeTranslator<'q> for Expr<'q, Analyzed> {
    /// Root id of just added nodes corresponding to AST expression tree.
    type ResType = NodeId;

    fn translate(self, ir: &mut Plan, ctx: &mut Ctx<'q>) -> AstResult<Self::ResType> {
        let (inner, meta) = self.into_parts();

        match inner {
            ExprInner::Nil => Err(internal_err(format_smolstr!(
                "expected no undefined expressions"
            ))),
            ExprInner::BinaryOperation(operation) => translate_binary_operation(operation, ir, ctx),
            ExprInner::UnaryOperation(operation) => translate_unary_operation(operation, ir, ctx),
            ExprInner::Var(var) => var.translate(ir, ctx),
            ExprInner::Cast(cast) => translate_cast(cast, ir, ctx),
            ExprInner::Literal(lit) => translate_literal(lit, ir),
            ExprInner::FunctionCall(call) => {
                translate_function_call(*call, meta.data_type, ir, ctx)
            }
            ExprInner::SubQuery(sq) => ExprSubQuery(sq).translate(ir, ctx),
            ExprInner::Exists(exists) => translate_exists(exists, ir, ctx),
            ExprInner::In(in_expr) => translate_in(in_expr, ir, ctx),
            ExprInner::Row(row) => row.translate(ir, ctx),
            ExprInner::Array(array) => translate_array(array, meta.data_type, ir, ctx),
            ExprInner::Index(index) => translate_index(index, meta.data_type, ir, ctx),
            ExprInner::Parameter(param) => Ok(ir.add_param(param.0, meta.data_type)),
            ExprInner::Case(case) => translate_case(case, ir, ctx),
            ExprInner::Is(is_expr) => translate_is(is_expr, ir, ctx),
            ExprInner::Between(between) => translate_between(between, ir, ctx),
            ExprInner::TimeFunction(time_fn) => translate_time_function(time_fn, ir),
            ExprInner::CurrentUser => Ok(ir.nodes.push(CurrentUser {}.into())),
            ExprInner::Like(like) => translate_like(like, ir, ctx),
            ExprInner::Substring(substring, function) => {
                translate_substring(substring, function, ir, ctx)
            }
            ExprInner::Trim(trim) => translate_trim(trim, ir, ctx),
            // Old builds LIKE, which matches differently; IR has no SIMILAR.
            ExprInner::Similar(_) => {
                Err(unsupported_err(format_smolstr!("SIMILAR is not supported")))
            }
            ExprInner::WindowFunction(call) => {
                translate_window_function(*call, meta.data_type, ir, ctx)
            }
        }
    }
}

// The `Expr::translate` arms, kept out of line: every stack slot of an inlined
// arm is part of the one frame each level of expression recursion pays.

#[inline(never)]
fn translate_binary_operation<'q>(
    operation: BinaryOperation<'q, Analyzed>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let (mut left, mut right, op) = operation.into_parts();
    if let BinaryOp::Comparison(_) = op {
        drop_numeric_coercion(&mut left);
        drop_numeric_coercion(&mut right);
    }
    let right_is_and = matches!(
        right.inner_ref(),
        ExprInner::BinaryOperation(inner) if inner.op == BinaryOp::Boolean(BooleanOp::And)
    );

    // Translate operands into IR
    let left = left.translate(ir, ctx)?;
    let right = right.translate(ir, ctx)?;

    match op {
        BinaryOp::Arithmetic(op) => Ok(ir.add_arithmetic_to_plan(left, op, right)?),
        BinaryOp::Comparison(op) => {
            let op = match op {
                CmpOp::Eq => Bool::Eq,
                CmpOp::Neq => Bool::NotEq,
                CmpOp::Lt => Bool::Lt,
                CmpOp::Gt => Bool::Gt,
                CmpOp::Lte => Bool::LtEq,
                CmpOp::Gte => Bool::GtEq,
            };
            Ok(ir.add_cond(left, op, right)?)
        }
        BinaryOp::Boolean(BooleanOp::Or) => Ok(ir.add_cond(left, Bool::Or, right)?),
        // Old pipeline parity: `l AND (rl AND rr)` becomes `(l AND rl) AND rr`.
        BinaryOp::Boolean(BooleanOp::And) if right_is_and => {
            let MutExpression::Bool(BoolExpr {
                left: right_left, ..
            }) = ir.get_mut_expression_node(right)?
            else {
                return Err(internal_err(format_smolstr!("expected AND node")));
            };
            let right_left = *right_left;
            let rotated = ir.add_cond(left, Bool::And, right_left)?;
            if let MutExpression::Bool(BoolExpr { left, .. }) = ir.get_mut_expression_node(right)? {
                *left = rotated;
            }
            Ok(right)
        }
        BinaryOp::Boolean(BooleanOp::And) => Ok(ir.add_cond(left, Bool::And, right)?),
        BinaryOp::Concat => {
            let concat_id = ir.add_concat(left, right);
            // Tarantool concats only strings.
            ir.cast_fn_args(concat_id, &[Some(CastType::String); 2])?;
            Ok(concat_id)
        }
    }
}

#[inline(never)]
fn translate_unary_operation<'q>(
    operation: UnaryOperation<'q, Analyzed>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let (operand, op) = operation.into_parts();
    match op {
        UnaryOp::Not => {
            let child = operand.translate(ir, ctx)?;
            Ok(ir.add_unary(Unary::Not, child)?)
        }
        // IR has no unary sign, the old pipeline does not parse it.
        UnaryOp::Plus | UnaryOp::Minus => Err(unsupported_err(format_smolstr!(
            "unary plus and minus are not supported"
        ))),
    }
}

#[inline(never)]
fn translate_cast<'q>(
    cast: Cast<'q, Analyzed>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    // An identity cast (the analyzer wraps a bare USING-merged column
    // in one) adds nothing to the plan.
    // shortcut: explicit identity casts are elided too, revisit with full Cast translation.
    let is_identity = cast.identity_child().is_some();
    let (child, ty, _) = cast.into_parts();
    let child_id = child.translate(ir, ctx)?;
    // Not for arrays: stored untyped, their elements still need converting.
    if is_identity && !matches!(ty, CastType::Array(_)) {
        Ok(child_id)
    } else {
        Ok(ir.add_cast(child_id, ty)?)
    }
}

/// Old pipeline parity: a compared operand loses the numeric cast the analyzer
/// coerced it with, as the storage compares numbers by value. Bucket discovery
/// then sees a bare sharding key, and the optimizer a bare operand against a
/// subquery (`ReferenceInfo::new`). A row loses it in every element.
fn drop_numeric_coercion(expr: &mut Expr<'_, Analyzed>) {
    match expr.inner_mut() {
        ExprInner::Row(row) => row.parts_mut().iter_mut().for_each(drop_numeric_coercion),
        ExprInner::Cast(cast) => {
            let (child, ty, syntax) = cast.parts_mut();
            if *syntax == CastSyntax::Implicit
                && matches!(ty, CastType::Integer | CastType::Double | CastType::Decimal)
            {
                *expr = std::mem::take(child.as_mut());
            }
        }
        _ => {}
    }
}

#[inline(never)]
fn translate_literal(lit: Literal<'_>, ir: &mut Plan) -> AstResult<NodeId> {
    let value = Value::try_from(lit)?;
    Ok(ir.add_const(value))
}

#[inline(never)]
fn translate_function_call<'q>(
    call: FunctionCall<'q, Analyzed>,
    data_type: DerivedType,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let (_, args, resolved_fn) = call.into_parts();
    let (children, targets, is_distinct) = match args {
        FunctionCallArgs::CountAsterisk => {
            let child = ir.nodes.push(CountAsterisk {}.into());
            (vec![child], vec![None], false)
        }
        FunctionCallArgs::Exprs { distinct, exprs } => {
            let (children, targets) = FnArgs(exprs).translate(ir, ctx)?;
            (children, targets, distinct)
        }
    };

    let fn_id = match resolved_fn {
        ResolvedFn::Aggregate(kind) => ir.add_aggregate_function(kind, children, is_distinct)?,
        ResolvedFn::Scalar(function) if function.is_volatile() => {
            ir.add_volatile_function(&function, children, None)?
        }
        // The parser rejects DISTINCT for a scalar function.
        ResolvedFn::Scalar(function) => ir.add_stable_function(&function, children, None)?,
        // The analyzer accepts a table function only in FROM, as a scan's call.
        ResolvedFn::Table(function) => {
            let function = Function::new_stable(function.name.into(), DerivedType::unknown(), true);
            ir.add_stable_function(&function, children, None)?
        }
    };
    if let MutExpression::ScalarFunction(ScalarFunction { func_type: ty, .. }) =
        ir.get_mut_expression_node(fn_id)?
    {
        *ty = data_type;
    }
    // After the node exists: `add_aggregate_function` inspects raw arguments.
    ir.cast_fn_args(fn_id, &targets)?;
    Ok(fn_id)
}

#[inline(never)]
fn translate_exists<'q>(
    exists: Exists<'q, Analyzed>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let (is_not, sq) = exists.into_parts();
    let row = ExprSubQuery(sq).translate(ir, ctx)?;
    let exists_id = ir.add_unary(Unary::Exists, row)?;
    negate(ir, is_not, exists_id)
}

#[inline(never)]
fn translate_in<'q>(
    in_expr: InExpr<'q, Analyzed>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let (is_not, mut left, mut rhs) = in_expr.into_parts();
    drop_numeric_coercion(&mut left);
    drop_numeric_coercion(&mut rhs);
    let left = left.translate(ir, ctx)?;
    let rhs = rhs.translate(ir, ctx)?;
    let in_id = ir.add_cond(left, Bool::In, rhs)?;
    negate(ir, is_not, in_id)
}

#[inline(never)]
fn translate_array<'q>(
    array: sql_ast_new_nodes::expr::ArrayLiteral<'q, Analyzed>,
    col_type: DerivedType,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let list = array
        .into_parts()
        .into_iter()
        .map(|expr| expr.translate(ir, ctx))
        .collect::<AstResult<_>>()?;
    let array_id = ir.nodes.add_array_literal(list);
    if let MutExpression::ArrayLiteral(ArrayLiteral { col_type: ty, .. }) =
        ir.get_mut_expression_node(array_id)?
    {
        *ty = col_type;
    }
    Ok(array_id)
}

// Keeps the bounds out of the frame of `translate_index`.
#[inline(never)]
fn translate_slice_key<'q>(
    from: Option<Box<Expr<'q, Analyzed>>>,
    to: Option<Box<Expr<'q, Analyzed>>>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<IrIndexKey> {
    let mut translate = |expr: Box<Expr<'q, Analyzed>>| expr.translate(ir, ctx);
    Ok(IrIndexKey::Slice {
        from: from.map(&mut translate).transpose()?,
        to: to.map(translate).transpose()?,
    })
}

#[inline(never)]
fn translate_index<'q>(
    index: sql_ast_new_nodes::expr::IndexExpr<'q, Analyzed>,
    cast_to: DerivedType,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    // The parser nests a node per bracket, IR keeps the whole chain in one.
    let (mut source, key) = index.into_parts();
    let mut keys = vec![key];
    while matches!(source.inner_ref(), ExprInner::Index(_)) {
        let ExprInner::Index(index) = source.into_inner() else {
            return Err(internal_err(format_smolstr!("expected index chain")));
        };
        let (child, key) = index.into_parts();
        keys.push(key);
        source = child;
    }
    let source = source.translate(ir, ctx)?;
    // A loop rather than an iterator chain: this frame is on the stack at
    // every nesting level of keys.
    let mut ir_keys = Vec::with_capacity(keys.len());
    for key in keys.into_iter().rev() {
        ir_keys.push(match key {
            IndexKey::Element(which) => IrIndexKey::Element(which.translate(ir, ctx)?),
            IndexKey::Slice { from, to } => translate_slice_key(from, to, ir, ctx)?,
        });
    }
    let index_id = ir.add_index(source, ir_keys)?;
    if let MutExpression::Index(IndexExpr { cast_to: ty, .. }) =
        ir.get_mut_expression_node(index_id)?
    {
        *ty = cast_to;
    }
    Ok(index_id)
}

#[inline(never)]
fn translate_case<'q>(
    case: Case<'q, Analyzed>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let Case {
        search,
        when_blocks,
        else_expr,
    } = case;
    let search = search.map(|expr| expr.translate(ir, ctx)).transpose()?;
    let when_blocks = when_blocks
        .into_iter()
        .map(|(cond, res)| Ok([cond.translate(ir, ctx)?, res.translate(ir, ctx)?]))
        .collect::<AstResult<_>>()?;
    let else_expr = else_expr.map(|expr| expr.translate(ir, ctx)).transpose()?;
    Ok(ir.add_case(search, when_blocks, else_expr))
}

#[inline(never)]
fn translate_is<'q>(
    is_expr: IsExpr<'q, Analyzed>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let (is_not, child, value) = is_expr.into_parts();
    let child = child.translate(ir, ctx)?;
    let op = match value {
        IsValue::Null | IsValue::Unknown => Unary::IsNull,
        IsValue::Bool(true) => Unary::IsTrue,
        IsValue::Bool(false) => Unary::IsFalse,
    };
    let is_id = ir.add_unary(op, child)?;
    negate(ir, is_not, is_id)
}

#[inline(never)]
fn translate_between<'q>(
    between: Between<'q, Analyzed>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let (is_not, mut left, mut center, mut right) = between.into_parts();
    for operand in [&mut left, &mut center, &mut right] {
        drop_numeric_coercion(operand);
    }
    let left = left.translate(ir, ctx)?;
    let center = center.translate(ir, ctx)?;
    let right = right.translate(ir, ctx)?;
    let between_id = ir.add_between(left, center, right);
    negate(ir, is_not, between_id)
}

#[inline(never)]
fn translate_time_function(time_fn: TimeFunction, ir: &mut Plan) -> AstResult<NodeId> {
    let datetime = |precision: Option<u32>, include_timezone| {
        Timestamp::DateTime(TimeParameters {
            // The default precision is also the maximum one.
            precision: precision.map_or(6, |precision| precision.min(6) as usize),
            include_timezone,
        })
    };
    let timestamp = match time_fn {
        TimeFunction::CurrentDate => Timestamp::Date,
        TimeFunction::CurrentTimestamp(precision) => datetime(precision, true),
        TimeFunction::LocalTimestamp(precision) => datetime(precision, false),
        TimeFunction::CurrentTime(_) | TimeFunction::LocalTime(_) => {
            return Err(internal_err(format_smolstr!(
                "expected the analyzer to reject time-of-day functions"
            )))
        }
    };
    Ok(ir.nodes.push(timestamp.into()))
}

#[inline(never)]
fn translate_like<'q>(
    like: Like<'q, Analyzed>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let (is_not, left, right, escape, ilike) = like.into_parts();
    let args = [Some(left), Some(right), escape].into_iter().flatten();
    let (mut children, mut targets) = FnArgs(args.map(|arg| *arg).collect()).translate(ir, ctx)?;
    if let Some(lower) = ilike {
        // ILIKE is LIKE over `lower` of both sides. `lower` takes and
        // returns text, so both casts go to the operand's own type.
        for (child, target) in children.iter_mut().zip(&targets).take(2) {
            *child = ir.add_stable_function(&lower, vec![*child], None)?;
            ir.cast_fn_args(*child, &[*target])?;
        }
    }
    // A missing ESCAPE is a `'\'` text constant added by `add_like`.
    targets.resize(3, Some(CastType::String));
    let like_id = ir.add_like(children[0], children[1], children.get(2).copied())?;
    ir.cast_fn_args(like_id, &targets)?;
    negate(ir, is_not, like_id)
}

#[inline(never)]
fn translate_substring<'q>(
    substring: Substring<'q, Analyzed>,
    function: Function,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let (form, args) = match substring {
        Substring::FromFor(s, from, len) => (IrSubstring::FromFor, vec![*s, *from, *len]),
        Substring::Regular(s, from, len) => (IrSubstring::Regular, vec![*s, *from, *len]),
        Substring::From(s, from) => (IrSubstring::From, vec![*s, *from]),
        Substring::For(s, len) => (IrSubstring::For, vec![*s, *len]),
        Substring::Similar(similar) => {
            let ExprInner::Similar(similar) = similar.into_inner() else {
                return Err(internal_err(format_smolstr!(
                    "expected SIMILAR in SUBSTRING"
                )));
            };
            let (_, left, right, escape) = similar.into_parts();
            let escape = escape.ok_or_else(|| {
                internal_err(format_smolstr!("expected ESCAPE in SUBSTRING SIMILAR"))
            })?;
            (IrSubstring::Similar, vec![*left, *right, *escape])
        }
    };
    let (mut children, mut targets) = FnArgs(args).translate(ir, ctx)?;
    if matches!(form, IrSubstring::For) {
        // `SUBSTRING(s FOR n)` is `substr(s, 1, n)`.
        children.insert(1, ir.add_const(Value::Integer(1)));
        targets.insert(1, Some(CastType::Integer));
    }
    let feature = Some(FunctionFeature::Substring(form));
    let fn_id = ir.add_stable_function(&function, children, feature)?;
    ir.cast_fn_args(fn_id, &targets)?;
    Ok(fn_id)
}

#[inline(never)]
fn translate_trim<'q>(
    trim: Trim<'q, Analyzed>,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let (kind, pattern, target) = trim.into_parts();
    // Pattern first, the order the casts index the IR node's children in.
    let args = pattern.into_iter().chain([target]).map(|arg| *arg);
    let (children, targets) = FnArgs(args.collect()).translate(ir, ctx)?;
    let (pattern, target) = match children[..] {
        [pattern, target] => (Some(pattern), target),
        [target] => (None, target),
        _ => return Err(internal_err(format_smolstr!("expected TRIM target"))),
    };
    let kind = kind.map(|kind| match kind {
        TrimKind::Leading => IrTrimKind::Leading,
        TrimKind::Trailing => IrTrimKind::Trailing,
        TrimKind::Both => IrTrimKind::Both,
    });
    let trim_id = ir.nodes.push(
        IrTrim {
            kind,
            pattern,
            target,
        }
        .into(),
    );
    ir.cast_fn_args(trim_id, &targets)?;
    Ok(trim_id)
}

#[inline(never)]
fn translate_window_function<'q>(
    call: WindowFunction<'q, Analyzed>,
    data_type: DerivedType,
    ir: &mut Plan,
    ctx: &mut Ctx<'q>,
) -> AstResult<NodeId> {
    let (name, args, filter, window) = call.into_parts();
    let (children, targets) = match args {
        WindowFunctionArgs::Asterisk => (vec![ir.nodes.push(CountAsterisk {}.into())], vec![None]),
        WindowFunctionArgs::List(exprs) => FnArgs(exprs).translate(ir, ctx)?,
    };
    let stable_func = ir.add_builtin_window_function(name.take(), children)?;
    if let MutExpression::ScalarFunction(ScalarFunction { func_type, .. }) =
        ir.get_mut_expression_node(stable_func)?
    {
        *func_type = data_type;
    }
    ir.cast_fn_args(stable_func, &targets)?;
    let filter = filter.map(|expr| expr.translate(ir, ctx)).transpose()?;
    let window = window.translate(ir, ctx)?;
    ctx.frame_mut()?.has_window_call = true;
    Ok(ir.nodes.push(
        Over {
            stable_func,
            filter,
            window,
        }
        .into(),
    ))
}

fn negate(ir: &mut Plan, is_not: bool, id: NodeId) -> AstResult<NodeId> {
    Ok(if is_not {
        ir.add_unary(Unary::Not, id)?
    } else {
        id
    })
}

#[cfg(test)]
mod tests;
