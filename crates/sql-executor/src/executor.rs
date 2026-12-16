//! Executor module.
//!
//! The executor is located on the coordinator node in the cluster.
//! It collects all the intermediate results of the plan execution
//! in memory and executes the IR plan tree in the bottom-up manner.
//! It goes like this:
//!
//! 1. The executor collects all the motion nodes from the bottom layer.
//!    In theory all the motions in the same layer can be executed in parallel
//!    (this feature is yet to come).
//! 2. For every motion the executor:
//!    - inspects the IR sub-tree and detects the buckets to execute the query for.
//!    - builds a valid SQL query from the IR sub-tree.
//!    - performs map-reduce for that SQL query (we send it to the shards deduced from the buckets).
//!    - builds a virtual table with query results that correspond to the original motion.
//! 3. Moves to the next motion layer in the IR tree.
//! 4. For every motion the executor then:
//!    - links the virtual table results of the motion from the previous layer we depend on.
//!    - inspects the IR sub-tree and detects the buckets to execute the query.
//!    - builds a valid SQL query from the IR sub-tree.
//!    - performs map-reduce for that SQL query.
//!    - builds a virtual table with query results that correspond to the original motion.
//! 5. Repeats step 3 till we are done with motion layers.
//! 6. Executes the final IR top subtree and returns the final result to the user.
use crate::errors::{Entity, SbroadError, SbroadErrorInner};
use crate::executor::engine::helpers::{dispatch_block, dispatch_impl};
use crate::executor::engine::Router;
use crate::executor::ir::ExecutionPlan;
use crate::executor::vdbe::ExecutionInsight;
use crate::ir::bucket::Buckets;
use crate::ir::node::block::BlockOwned;
use crate::ir::node::relational::Relational;
use crate::ir::node::Motion;
#[cfg(test)]
use crate::ir::node::NodeId;
use crate::ir::node::{AnonymousBlock, BlockEntries, StatementLocation};
use crate::ir::options::Forward;
use crate::ir::transformation::redistribution::MotionPolicy;
use crate::ir::types::{DerivedType, NestedType, UnrestrictedType};
use crate::ir::value::Value;
use crate::ir::PlanKind;
use crate::ir::{Plan, Slices};
use smol_str::{format_smolstr, SmolStr, ToSmolStr};
use sql_ir::ir::bucket::BucketSet;
use sql_protocol::encode;
use std::io;
use std::rc::Rc;
use tarantool::msgpack;
use tarantool::space::SpaceId;
use vdbe::{SharedStmt, SqlError};

pub mod bucket_discovery;
pub mod engine;
#[cfg(feature = "mock")]
pub mod hash;
pub mod ir;
pub mod lru;
pub mod preemption;
pub mod protocol;
pub mod result;
pub mod vdbe;
pub mod vtable;

// The optimizer pipeline (`Stage`, `optimize_before` and friends) lives in
// `sql_ir::ir::transformation`; re-export `Stage` for the executor tests.
pub use crate::ir::transformation::Stage;

pub enum PortType {
    DispatchDql,
    DispatchDml,
    DispatchExplain,
    ExecuteDql,
    ExecuteDml,
    ExecuteMiss,
}

pub trait Port<'p>: io::Write {
    fn add_mp(&mut self, data: &[u8]);

    fn process_stmt(
        &mut self,
        stmt: &SharedStmt,
        params: &[Value],
        max_vdbe: u64,
    ) -> Result<ExecutionInsight, SqlError>
    where
        Self: Sized;

    /// The caller runs as admin, see [`SharedStmt::execute_with_raw_params`].
    fn process_stmt_with_raw_params(
        &mut self,
        stmt: &SharedStmt,
        params: &[u8],
        max_vdbe: u64,
    ) -> Result<ExecutionInsight, SqlError>;

    fn iter(&self) -> impl Iterator<Item = &[u8]>
    where
        Self: Sized;

    fn set_type(&mut self, port_type: PortType);

    fn size(&self) -> u32;

    /// Execute an assembled block VDBE inside a transaction. The returned
    /// [`ExecutionInsight`] lets the caller report cache metrics (a stale or
    /// busy statement is recompiled and counts as a miss).
    fn process_txn(
        &mut self,
        stmt: &SharedStmt,
        params: &[&Value],
        vdbe_max_steps: u64,
    ) -> Result<ExecutionInsight, SbroadError>
    where
        Self: Sized;
}

/// The purpose of that structure is to persist data
/// across query execution process.
#[derive(Debug, Default)]
struct ExecutionContext {
    /// Target replicaset uuid to validate `ro_to_rw` forward option.
    target_replicaset: Option<String>,
}

/// Query to execute.
#[derive(Debug)]
pub struct ExecutingQuery<'a, C: Router> {
    /// Execution plan
    pub(crate) exec_plan: ExecutionPlan,
    /// Coordinator runtime
    coordinator: &'a C,
    exec_ctx: ExecutionContext,
    /// The vshard object of the tier of the plan: all the tables of a plan
    /// are in one tier.
    vshard: C::VshardImplementor,
}

impl<'a, C> ExecutingQuery<'a, C>
where
    C: Router,
{
    /// Create a query ready for execution from a bound plan.
    ///
    /// `CURRENT_USER` is resolved here rather than on bind, so that it
    /// returns the user that executes the query (see [`Router::get_user_name`]).
    ///
    /// # Errors
    /// - The user name can't be determined.
    pub fn from_plan(runtime: &'a C, plan: Plan) -> Result<Self, SbroadError> {
        Self::from_shared_plan(runtime, Rc::new(plan))
    }

    /// Same as [`Self::from_plan`] for a plan that is already behind an `Rc`.
    /// A plan with other holders is cloned on the first mutation.
    pub fn from_shared_plan(runtime: &'a C, mut plan: Rc<Plan>) -> Result<Self, SbroadError> {
        Rc::make_mut(&mut plan).update_current_user(C::get_user_name)?;
        let vshard = runtime.get_vshard_object_by_tier(plan.tier.as_ref())?;
        Ok(Self {
            exec_plan: ExecutionPlan::from_shared_plan(plan),
            coordinator: runtime,
            exec_ctx: ExecutionContext::default(),
            vshard,
        })
    }

    /// Writes the column metadata of a DQL or an anonymous block result to
    /// `port`. The dispatch writes the rows only, so a consumer that reads
    /// the columns from the port calls it before [`Self::dispatch`].
    ///
    /// # Errors
    /// - Failed to encode the metadata.
    pub fn write_result_metadata<'p>(&self, port: &mut impl Port<'p>) -> Result<(), SbroadError> {
        let columns = self
            .exec_plan
            .get_ir_plan()
            .result_columns()?
            .map(|column| column.map(|c| (c.name, metadata_type_name(c.r#type))));
        let mut mp = Vec::new();
        encode::write_metadata(&mut mp, columns)?;
        port.add_mp(&mp);
        Ok(())
    }

    /// Get the execution plan of the query.
    #[must_use]
    pub fn get_exec_plan(&self) -> &ExecutionPlan {
        &self.exec_plan
    }

    /// Get the mutable reference to the execution plan of the query.
    #[must_use]
    pub fn get_mut_exec_plan(&mut self) -> &mut ExecutionPlan {
        &mut self.exec_plan
    }

    /// Get the coordinator runtime of the query.
    #[must_use]
    pub fn get_coordinator(&self) -> &C {
        self.coordinator
    }

    fn materialize_subtree_impl<'p>(
        &mut self,
        slices: Slices,
        mut port: Option<&mut impl Port<'p>>,
        vtab_count: &mut usize,
    ) -> Result<(), SbroadError> {
        let coordinator = self.coordinator;
        for slice in slices.slices() {
            // TODO: make it work in parallel
            for motion_id in slice.positions() {
                if self.exec_plan.get_vtables().contains_key(motion_id) {
                    continue;
                }

                let motion = self.exec_plan.get_ir_plan().get_relation_node(*motion_id)?;
                if let Relational::Motion(Motion { policy, .. }) = motion {
                    match policy {
                        MotionPolicy::Segment(_)
                        // EXPLAIN(RAW) will be executed on the storage node
                        // We don't want to materialize VALUES on router and lose them in the execution plan.
                            if !self.exec_plan.get_ir_plan().is_raw_explain() =>
                        {
                            // If child is values, then we can materialize it
                            // on the router.
                            let plan = self.get_exec_plan().get_ir_plan();
                            let motion_child_id = plan.get_motion_child(*motion_id)?;
                            let motion_child = plan.get_relation_node(motion_child_id)?;

                            if matches!(motion_child, Relational::Values { .. }) {
                                *vtab_count += 1;
                                let virtual_table = coordinator.materialize_values(
                                    &self.vshard,
                                    &mut self.exec_plan,
                                    motion_child_id,
                                )?;

                                self.exec_plan.set_motion_vtable(
                                    motion_id,
                                    virtual_table,
                                    &self.vshard,
                                )?;
                                self.get_mut_exec_plan()
                                    .mark_motion_subtree_unlinked(*motion_id)?;
                                continue;
                            }
                        }
                        // Skip it and dispatch the query to the segments
                        // (materialization would be done on the segments). Note that we
                        // will operate with vtables for LocalSegment motions via calls like
                        // `self.exec_plan.contains_vtable_for_motion(node_id)`
                        // in order to define whether virtual table was materialized for values.
                        MotionPolicy::LocalSegment(_) => {
                            continue;
                        }
                        // Local policy should be skipped and dispatched to the segments:
                        // materialization would be done there.
                        MotionPolicy::Local => continue,
                        _ => {}
                    }
                }

                *vtab_count += 1;

                let top_id = self
                    .exec_plan
                    .get_ir_plan()
                    .get_motion_subtree_root(*motion_id)?;

                let buckets = self.bucket_discovery(top_id)?;
                self.enforce_forward_option(&buckets)?;

                let mut virtual_table = coordinator.materialize_motion(
                    &self.vshard,
                    &mut self.exec_plan,
                    motion_id,
                    &buckets,
                )?;

                if self.exec_plan.get_ir_plan().is_raw_explain() {
                    // Take the tuples from the virtual table and encode them into
                    // explain msgpack.
                    let tuples = std::mem::take(virtual_table.get_mut_tuples());
                    for tuple in tuples.into_iter() {
                        let mp = msgpack::encode(&tuple);
                        if let Some(p) = port.as_mut() {
                            p.add_mp(mp.as_slice())
                        }
                    }
                }

                self.exec_plan
                    .set_motion_vtable(motion_id, virtual_table, &self.vshard)?;
            }
        }

        Ok(())
    }

    pub fn materialize_subtree<'p>(
        &mut self,
        slices: Slices,
        port: Option<&mut impl Port<'p>>,
    ) -> Result<(), SbroadError> {
        let mut vtab_count = 0;
        self.materialize_subtree_impl(slices, port, &mut vtab_count)
            .map_err(|err| match err.kind() {
                SbroadErrorInner::ExecutionError(msg) | SbroadErrorInner::VdbeError(msg) => {
                    SbroadError::TaggedExecutionError(vtab_count, msg.clone())
                }
                _ => err,
            })
    }

    pub fn calculate_block_buckets(
        &mut self,
        block: &AnonymousBlock,
    ) -> Result<Buckets, SbroadError> {
        let mut block_buckets: Option<(StatementLocation, Buckets)> = None;
        for entry in BlockEntries::new(&block.statements) {
            let buckets = entry.with(|query_id| {
                let buckets = self.bucket_discovery(*query_id)?;
                match &buckets {
                    Buckets::All => {
                        return Err(SbroadError::Other(
                            "transaction cannot be executed on all buckets".into(),
                        ))
                    }
                    Buckets::Filtered(BucketSet::Exact(filtered)) if filtered.len() != 1 => {
                        return Err(SbroadError::Other(format_smolstr!(
                            "transaction can only be executed on a single bucket, got {buckets}"
                        )));
                    }
                    Buckets::Filtered(BucketSet::Exact(_)) | Buckets::Any => {}
                    Buckets::Filtered(_) => {
                        return Err(SbroadError::Other(
                            "buckets cannot be filtered for this statement".into(),
                        ))
                    }
                }
                Ok(buckets)
            })?;

            // Cross-statement check carries two locations, so it lives outside the closure.
            if matches!(buckets, Buckets::Filtered(_)) {
                if let Some((prev_location, prev_buckets)) = &block_buckets {
                    if prev_buckets != &buckets {
                        return Err(prev_location.wrap_error_with(
                            &entry.location,
                            SbroadError::Other(format_smolstr!(
                                "different buckets: {prev_buckets} and {buckets}"
                            )),
                        ));
                    }
                } else {
                    block_buckets = Some((entry.location, buckets));
                }
            }
        }

        let buckets = block_buckets.map(|(_, b)| b).unwrap_or(Buckets::Any);
        Ok(buckets)
    }

    /// Dispatch a distributed query from coordinator to the segments.
    ///
    /// # Errors
    /// - Failed to get a motion subtree.
    /// - Failed to discover buckets.
    /// - Failed to materialize motion result and build a virtual table.
    /// - Failed to get plan top.
    pub fn dispatch<'p>(&mut self, port: &mut impl Port<'p>) -> Result<(), SbroadError> {
        let top_id = self.exec_plan.get_ir_plan().get_top()?;
        if self.exec_plan.get_ir_plan().top_is(PlanKind::BLOCK)? {
            let block = self.exec_plan.get_ir_plan().get_owned_block_node(top_id)?;
            let BlockOwned::Anonymous(block) = block else {
                unreachable!("plan.is_block() returned true, but top is {block:?}")
            };

            let ir_plan = self.exec_plan.get_ir_plan();
            let global_txn_tables: Option<Vec<SpaceId>> = if ir_plan.block_has_global_dml(&block)? {
                Some(ir_plan.relations.tables.values().map(|t| t.id).collect())
            } else {
                None
            };
            let buckets = if global_txn_tables.is_some() {
                Buckets::Any
            } else {
                self.calculate_block_buckets(&block)?
            };
            self.enforce_forward_option(&buckets)?;

            return dispatch_block(
                &self.vshard,
                &self.exec_plan,
                block,
                &buckets,
                global_txn_tables.as_deref(),
                port,
            );
        }

        let slices = self.exec_plan.get_ir_plan().clone_slices();
        self.materialize_subtree(slices, Some(port))?;
        let ir_plan = self.exec_plan.get_ir_plan();
        if ir_plan.get_relation_node(top_id)?.is_motion() {
            let err =
                |s: &str| -> SbroadError { SbroadError::Invalid(Entity::Plan, Some(s.into())) };
            let Some(mut ref_table) = self.exec_plan.get_mut_vtables().remove(&top_id) else {
                return Err(err(&format!("no virtual table for motion id {top_id:?}")));
            };
            let Some(table) = Rc::get_mut(&mut ref_table) else {
                return Err(err("there are other references for the virtual table"));
            };

            // `EXPLAIN (RAW)` reports the dispatch of the subtree, not its rows.
            if !self.exec_plan.get_ir_plan().is_raw_explain() {
                table.dump_mp(port);
            }
            return Ok(());
        }

        let buckets = self.bucket_discovery(top_id)?;
        self.enforce_forward_option(&buckets)?;

        let plan_id_target = self.exec_plan.get_plan_id_target()?;
        if let Some(node_id) = plan_id_target {
            self.exec_plan.set_plan_id(node_id)?;
        }

        let query_num = self.exec_plan.get_vtables().len();
        dispatch_impl(&self.vshard, &mut self.exec_plan, top_id, &buckets, port).map_err(
            |err| match err.kind() {
                SbroadErrorInner::ExecutionError(msg) | SbroadErrorInner::VdbeError(msg) => {
                    SbroadError::TaggedExecutionError(query_num + 1, msg.clone())
                }
                _ => err,
            },
        )?;

        Ok(())
    }

    pub fn is_explain(&self) -> bool {
        self.exec_plan.get_ir_plan().is_explain()
    }

    #[cfg(test)]
    pub fn get_motion_id(&self, slice_id: usize, pos_idx: usize) -> NodeId {
        *self
            .exec_plan
            .get_ir_plan()
            .clone_slices()
            .slice(slice_id)
            .unwrap()
            .position(pos_idx)
            .unwrap()
    }

    /// Returns the kind of the plan, see [`Plan::top_kind`].
    ///
    /// # Errors
    /// - top node doesn't exist in the plan or is not a statement.
    pub fn top_kind(&self) -> Result<PlanKind, SbroadError> {
        self.exec_plan.get_ir_plan().top_kind()
    }

    /// Checks that the plan is of one of the `kinds`, see
    /// [`Plan::top_is`].
    ///
    /// # Errors
    /// - top node doesn't exist in the plan or is not a statement.
    pub fn top_is(&self, kinds: PlanKind) -> Result<bool, SbroadError> {
        self.exec_plan.get_ir_plan().top_is(kinds)
    }

    pub fn is_empty(&self) -> bool {
        self.exec_plan.get_ir_plan().is_empty()
    }

    /// Enforces the requested `FORWARD` option against the actual
    /// buckets for an execution step.
    ///
    /// When query contains RAW mode of EXPLAIN and FORWARD option is specified
    /// the check is skipped so that the explain output is always produced
    /// regardless of whether the requested forward level is achievable. Only
    /// RAW mode must be skipped here since other EXPLAIN modes do not trigger
    /// dispatch or motion materialization machinery.
    fn enforce_forward_option(&mut self, buckets: &Buckets) -> Result<(), SbroadError> {
        let ir_plan = self.exec_plan.get_ir_plan();
        let forward_option = ir_plan.effective_options.forward;

        // `forward = on` is the default and is always satisfiable,
        // so skip the expensive replicaset resolution.
        if matches!(forward_option, Forward::On) {
            return Ok(());
        }

        if self.get_exec_plan().get_ir_plan().is_raw_explain() {
            return Ok(());
        }

        self.coordinator.enforce_forward_option(
            forward_option,
            buckets,
            self.exec_plan.get_ir_plan().tier.as_ref(),
            &mut self.exec_ctx.target_replicaset,
        )
    }
}

#[cfg(test)]
pub mod tests;

/// Name of type `ty` in result metadata.
///
/// Type names here are part of the iproto/Lua result format that client
/// connectors consume, so `text` keeps its historical `string` spelling
/// even though SQL itself prints the type as `text`.
fn metadata_type_name(ty: DerivedType) -> SmolStr {
    match ty.get() {
        Some(UnrestrictedType::String) => SmolStr::new_static("string"),
        Some(UnrestrictedType::Array(NestedType::Text)) => SmolStr::new_static("string[]"),
        Some(t) => match t.static_name() {
            Some(name) => SmolStr::new_static(name),
            None => t.to_smolstr(),
        },
        None => SmolStr::new_static("unknown"),
    }
}
