//! Router runtime module for the clusterwide SQL.
//! Implements infrastructure to build a distributed
//! query plan and dispatch it to the storage nodes.

use arrayvec::ArrayVec;
use smol_str::{format_smolstr, SmolStr, ToSmolStr};
use sql::errors::SbroadErrorInner;
use sql::errors::{Action, Entity, SbroadError};
use sql::executor::engine::helpers::vshard::get_random_bucket;
use sql::executor::engine::helpers::{
    dispatch_impl, empty_plan_write_for_top, materialize_motion, materialize_values,
};
use sql::executor::engine::helpers::{sharding_key_from_map, sharding_key_from_tuple};
use sql::executor::engine::{
    get_builtin_functions, BlockExecData, KeyBuf, QueryCache, Router, Vshard,
};
use sql::executor::ir::ExecutionPlan;
use sql::executor::lru::{Cache, EvictFn, LRUCache, DEFAULT_CAPACITY};
use sql::executor::preemption::SchedulerOptions;
use sql::executor::vtable::VirtualTable;
use sql::frontend;
use sql::ir::bucket::{BucketSet, Buckets};
use sql::ir::helpers::RepeatableState;
use sql::ir::node::NodeId;
use sql::ir::options::Forward;
use sql::ir::value::Value;
use sql::ir::Plan;
use sql::ir::PlanKind;
use sql::utils::{to_user, MutexLike};
use tarantool::fiber::Mutex;
use tarantool::session::with_su;
use tarantool::time::Instant;

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::OnceLock;
use std::time::Duration;

use crate::audit;
use crate::catalog::pico_bucket::DEFAULT_BUCKET_ID_COLUMN_NAME;
use crate::catalog::pico_view::{ViewDef, ViewId};
use crate::catalog_cache::CatalogCacheRef;
use crate::preemption::scheduler_options;
use crate::schema::{Distribution, ShardingFn, TableDef, ADMIN_ID};
use crate::storage;

use sql::executor::engine::Metadata;
use sql::executor::Port;
use sql::ir::function::Function;
use sql::ir::relation::{space_pk_columns, Column, ColumnRole, Table};
use sql::ir::types::{DerivedType, UnrestrictedType};

use crate::sql::dispatch::replicasets_from_buckets;
use crate::sql::storage::StorageRuntime;
use crate::traft::node;

use crate::metrics::{
    record_router_cache_hit, record_router_cache_miss, record_router_cache_statement_added,
    record_router_cache_statement_evicted,
};
use tarantool::msgpack::{self, Encode};
use tarantool::space::SpaceId;
use tarantool::tuple::{FieldType, KeyDef, KeyDefPart};

use super::dispatch::plan_dispatch;
use super::port::PicoPortOwned;
use crate::sql::dispatch::block_dispatch;
use sql::executor::result::MetadataColumn;

pub type VersionMap = HashMap<u32, u64, RepeatableState>;

thread_local! {
    static PLAN_CACHE: Rc<Mutex<PicoRouterCache>> = Rc::new(
        Mutex::new(PicoRouterCache::new(DEFAULT_CAPACITY).unwrap()));

    /// The plans of the view queries by view id, see
    /// [`RouterMetadata::view_plan`]. A view is planned once and then copied
    /// into every query that references it, until the view or one of the
    /// tables, indexes or views it depends on changes.
    static VIEW_PLAN_CACHE: RefCell<LRUCache<ViewId, Rc<Plan>>> =
        RefCell::new(LRUCache::new(VIEW_PLAN_CACHE_CAPACITY, None).unwrap());
}

/// How many view plans are kept in [`VIEW_PLAN_CACHE`].
const VIEW_PLAN_CACHE_CAPACITY: usize = 128;

/// Flush the node-local router plan (IR) cache.
///
/// Returns the number of cached plans that were removed.
pub fn flush_plan_cache() -> Result<usize, SbroadError> {
    VIEW_PLAN_CACHE.with(|cache| cache.borrow_mut().clear())?;
    PLAN_CACHE.with(|cache| cache.lock().flush())
}

/// Checks that every table, index and view the plan depends on still has the
/// schema version recorded in the plan. A cached plan built for an older
/// schema must not be used.
///
/// System tables do not change and are not checked.
pub(crate) fn plan_schema_is_current(plan: &Plan) -> Result<bool, SbroadError> {
    let catalog = catalog_cache()?;
    for tbl in plan.relations.tables.values() {
        if tbl.is_system() {
            continue;
        }
        let cached_version = *plan.table_version_map.get(&tbl.id).ok_or_else(|| {
            SbroadError::NotFound(
                Entity::Table,
                format_smolstr!("in version map with name: {}", tbl.name),
            )
        })?;
        let Some(schema_version) = catalog.table(tbl.id).map(|t| t.schema_version) else {
            return Ok(false);
        };
        if cached_version != schema_version {
            return Ok(false);
        }
    }

    for index in plan.indexes.indexes.values() {
        let Some(cached_version) = plan.index_version_map.get(&[index.table_id, index.id]) else {
            return Ok(false);
        };
        // A dropped index makes the plan stale, like a changed one. The
        // lookup must not fail: a Bind reports a stale statement with its
        // own error, so that the client prepares the statement again.
        let Some(current) = catalog.index(index.table_id, index.id) else {
            return Ok(false);
        };
        if *cached_version != current.schema_version {
            return Ok(false);
        }
    }

    drop(catalog);
    plan_views_are_current(plan)
}

/// Checks that every view inlined into the plan still has the schema version
/// recorded in the plan. A storage checks the versions of the tables of a
/// request, but a view leaves no trace in the request.
pub(crate) fn plan_views_are_current(plan: &Plan) -> Result<bool, SbroadError> {
    // Each Bind and Execute of pgproto calls this, and most plans have no
    // views: do not take the catalog for them.
    if plan.view_version_map.is_empty() {
        return Ok(true);
    }

    let catalog = catalog_cache()?;
    for (view_id, cached_version) in plan.view_version_map.iter() {
        let Some(view) = catalog.view(*view_id) else {
            return Ok(false);
        };
        if *cached_version != view.schema_version {
            return Ok(false);
        }
    }

    Ok(true)
}

/// The cached plan of the view, if the plan is still current.
fn cached_view_plan(view: &ViewDef) -> Result<Option<Rc<Plan>>, SbroadError> {
    VIEW_PLAN_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        let Some(plan) = cache.get(&view.id)? else {
            return Ok(None);
        };
        if plan_schema_is_current(plan)? {
            return Ok(Some(Rc::clone(plan)));
        }
        Ok(None)
    })
}

/// Builds the plan of the view query and records the schema versions of
/// everything it depends on, so that the cache can see when it goes stale.
/// The versions of the tables and indexes are recorded by the same code as
/// for any other plan, see [`sql::record_schema_versions`].
fn build_view_plan(view: &ViewDef, metadata: &RouterMetadata) -> Result<Plan, SbroadError> {
    let mut plan =
        frontend::sql::build_view_plan(&view.name, &view.query, &view.columns, metadata)?;

    let router = RouterRuntime::new();
    sql::record_schema_versions(&mut plan, &router)?;

    // The map already holds the views this view references.
    Rc::make_mut(&mut plan.view_version_map).insert(view.id, view.schema_version);

    Ok(plan)
}

pub fn get_tier_info(tier_name: &str) -> Result<Tier, SbroadError> {
    let node = node::global().map_err(|e| {
        SbroadError::FailedTo(Action::Get, None, format_smolstr!("raft node: {}", e))
    })?;

    let topology_ref = node.catalog_cache.get();
    let tier = topology_ref.tier_by_name(tier_name).map_err(|e| {
        SbroadError::FailedTo(
            Action::Get,
            None,
            format_smolstr!("tier object by tier name: {e}"),
        )
    })?;

    Ok(Tier {
        bucket_count: tier.bucket_count,
        name: tier.name.clone(),
    })
}

fn get_current_tier_name() -> Result<&'static str, SbroadError> {
    let node = node::global().map_err(|e| {
        SbroadError::FailedTo(Action::Get, None, format_smolstr!("raft node: {}", e))
    })?;
    let tier_name = node.catalog_cache.my_tier_name();

    Ok(tier_name)
}

#[derive(Default)]
pub struct Tier {
    bucket_count: u64,
    name: SmolStr,
}

/// The catalog cache of this instance. Don't yield and don't write to the
/// catalog while holding the reference, see [`crate::catalog_cache`].
pub(crate) fn catalog_cache() -> Result<CatalogCacheRef<'static>, SbroadError> {
    let node = node::global().map_err(|e| {
        SbroadError::FailedTo(Action::Get, None, format_smolstr!("raft node: {}", e))
    })?;
    Ok(node.catalog_cache.get())
}

/// Get schema version of given index.
///
/// # Arguments:
/// * `space_id` - id of the table.
/// * `index_id` - id of the index.
///
/// # Errors:
/// - errors on access to system table
pub fn get_index_version_by_pk(space_id: u32, index_id: u32) -> Result<u64, SbroadError> {
    let cache = catalog_cache()?;
    let Some(index) = cache.index(space_id, index_id) else {
        return Err(SbroadError::NotFound(
            Entity::Index,
            format_smolstr!("with id: {}", index_id),
        ));
    };
    Ok(index.schema_version)
}

/// Get the schema version for the given table.
///
/// # Arguments:
/// * `table_name` - name of the table. The name must not
///   be enclosed in quotes as in sql. If in sql user uses
///   `"t"`, here `t` must be passed.
///
/// # Errors:
/// - errors on access to system table
/// - table with given name not found
pub fn get_table_version(table_name: &str) -> Result<u64, SbroadError> {
    let cache = catalog_cache()?;
    let Some(table_def) = cache.table_by_name(table_name) else {
        return Err(SbroadError::NotFound(
            Entity::SpaceMetadata,
            format_smolstr!("for table: {}", table_name),
        ));
    };
    Ok(table_def.schema_version)
}

/// Get the schema version for the given table.
///
/// # Arguments:
/// * `id` - id of the table
///
/// # Errors:
/// - errors on access to system table
/// - table with given id not found
pub fn get_table_version_by_id(id: SpaceId) -> Result<u64, SbroadError> {
    let cache = catalog_cache()?;
    let Some(table_def) = cache.table(id) else {
        return Err(SbroadError::NotFound(
            Entity::SpaceMetadata,
            format_smolstr!("for table: {}", id),
        ));
    };
    Ok(table_def.schema_version)
}

pub fn get_index_id(index_name: &str, table_name: &str) -> Result<u32, SbroadError> {
    let catalog = catalog_cache()?;
    let index = catalog
        .index_by_name(index_name)
        .ok_or_else(|| SbroadError::NotFound(Entity::Index, index_name.to_smolstr()))?;

    let table = catalog.table(index.table_id).ok_or_else(|| {
        SbroadError::NotFound(Entity::Table, format_smolstr!("with id {}", index.table_id))
    })?;

    if table.name != table_name {
        return Err(SbroadError::NotFound(
            Entity::Index,
            format_smolstr!("'{index_name}' for table '{table_name}'"),
        ));
    }

    Ok(index.id)
}

/// Get the name and the schema version for the given table.
///
/// # Arguments:
/// * `id` - id of the table
///
/// # Errors:
/// - errors on access to system table
/// - table with given id not found
pub fn get_table_name_and_version(id: SpaceId) -> Result<(SmolStr, u64), SbroadError> {
    let cache = catalog_cache()?;
    let Some(table_def) = cache.table(id) else {
        return Err(SbroadError::NotFound(
            Entity::SpaceMetadata,
            format_smolstr!("for table: {}", id),
        ));
    };
    Ok((table_def.name.clone(), table_def.schema_version))
}

type IsAuditEnabledFunc = fn(&Plan) -> Result<bool, SbroadError>;

#[allow(clippy::module_name_repetitions)]
pub struct RouterRuntime {
    /// Each runtime is used by one fiber only, so a `RefCell` is enough. A
    /// fiber `Mutex` would allocate a latch for each runtime.
    metadata: RefCell<RouterMetadata>,
    ir_cache: Rc<Mutex<PicoRouterCache>>,
    is_audit_enabled_func: IsAuditEnabledFunc,
}

impl RouterRuntime {
    /// Build a new router runtime.
    ///
    /// # Errors
    /// - If the cache cannot be initialized.
    #[expect(clippy::new_without_default)]
    pub fn new() -> Self {
        let metadata = RouterMetadata::default();
        let runtime = PLAN_CACHE.with(|cache| RouterRuntime {
            metadata: RefCell::new(metadata),
            ir_cache: cache.clone(),
            is_audit_enabled_func: audit::policy::is_dml_audit_enabled_for_user,
        });
        runtime
    }
}

pub type PlanCache = LRUCache<SmolStr, Rc<Plan>>;

/// Wrapper around default LRU cache, that
/// checks schema version.
pub struct PicoRouterCache {
    inner: PlanCache,
}

impl PicoRouterCache {
    pub fn new(capacity: usize) -> Result<Self, SbroadError> {
        fn evict(_key: &SmolStr, _value: &mut Rc<Plan>) -> Result<(), SbroadError> {
            record_router_cache_statement_evicted();
            Ok(())
        }

        Ok(PicoRouterCache {
            inner: PlanCache::new(capacity, Some(Box::new(evict)))?,
        })
    }

    pub fn capacity(&self) -> usize {
        self.inner.capacity()
    }

    /// Remove every cached plan, running the eviction hook on each.
    ///
    /// Returns the number of plans that were flushed.
    pub fn flush(&mut self) -> Result<usize, SbroadError> {
        let count = self.inner.len();
        self.inner.clear()?;
        Ok(count)
    }
}

impl Cache<SmolStr, Rc<Plan>> for PicoRouterCache {
    fn new(
        capacity: usize,
        evict_fn: Option<EvictFn<SmolStr, Rc<Plan>>>,
    ) -> Result<Self, SbroadError>
    where
        Self: Sized,
    {
        Ok(PicoRouterCache {
            inner: PlanCache::new(capacity, evict_fn)?,
        })
    }

    fn get(&mut self, key: &SmolStr) -> Result<Option<&Rc<Plan>>, SbroadError> {
        fn do_get<'a>(
            cache: &'a mut PlanCache,
            key: &SmolStr,
        ) -> Result<Option<&'a Rc<Plan>>, SbroadError> {
            let Some(ir) = cache.get(key)? else {
                return Ok(None);
            };
            // Check that the tables, indexes and views of the plan have an
            // up to date schema. The outdated entry will be replaced when
            // `put` is called (which is always called after cache miss).
            if !plan_schema_is_current(ir)? {
                return Ok(None);
            }

            Ok(Some(ir))
        }

        let value = do_get(&mut self.inner, key)?;

        if value.is_some() {
            record_router_cache_hit();
        } else {
            record_router_cache_miss();
        }

        Ok(value)
    }

    fn put(&mut self, key: SmolStr, value: Rc<Plan>) -> Result<Option<Rc<Plan>>, SbroadError> {
        let removed = self.inner.put(key, value)?;
        record_router_cache_statement_added();
        Ok(removed)
    }
}

impl QueryCache for RouterRuntime {
    type Cache = PicoRouterCache;
    type Mutex = Mutex<Self::Cache>;

    fn cache(&self) -> &Self::Mutex {
        &self.ir_cache
    }

    fn provides_versions(&self) -> bool {
        true
    }

    fn get_table_version(&self, table_name: &str) -> Result<u64, SbroadError> {
        get_table_version(table_name)
    }

    fn get_table_version_by_id(&self, table_id: SpaceId) -> Result<u64, SbroadError> {
        get_table_version_by_id(table_id)
    }

    fn get_index_version_by_pk(&self, space_id: u32, index_id: u32) -> Result<u64, SbroadError> {
        get_index_version_by_pk(space_id, index_id)
    }

    fn get_table_name_and_version(&self, table_id: SpaceId) -> Result<(SmolStr, u64), SbroadError> {
        get_table_name_and_version(table_id)
    }
}

impl Router for RouterRuntime {
    type MetadataProvider = RouterMetadata;
    type VshardImplementor = Tier;

    fn metadata(&self) -> &impl MutexLike<Self::MetadataProvider> {
        &self.metadata
    }

    /// The effective user, not the same as session user: they differ inside
    /// `box.session.su(user, func)`, and privileges are checked for the
    /// effective user.
    fn get_user_name() -> Result<String, SbroadError> {
        Ok(tarantool::session::effective_user_name()?)
    }

    fn new_port<'p>(&self) -> impl Port<'p> {
        PicoPortOwned::new()
    }

    fn materialize_motion(
        &self,
        plan: &mut sql::executor::ir::ExecutionPlan,
        motion_node_id: &NodeId,
        buckets: &sql::ir::bucket::Buckets,
    ) -> Result<sql::executor::vtable::VirtualTable, SbroadError> {
        materialize_motion(self, plan, *motion_node_id, buckets)
    }

    fn dispatch<'p>(
        &self,
        plan: &mut sql::executor::ir::ExecutionPlan,
        top_id: NodeId,
        buckets: &sql::ir::bucket::Buckets,
        port: &mut impl Port<'p>,
    ) -> Result<(), SbroadError> {
        dispatch_impl(self, plan, top_id, buckets, port)
    }

    fn extract_sharding_key_from_map<'rec>(
        &self,
        space: SmolStr,
        args: &'rec HashMap<SmolStr, Value>,
    ) -> Result<Vec<&'rec Value>, SbroadError> {
        sharding_key_from_map(&*self.metadata().lock(), &space, args)
    }

    fn extract_sharding_key_from_tuple<'rec>(
        &self,
        space: SmolStr,
        args: &'rec [Value],
    ) -> Result<Vec<&'rec Value>, SbroadError> {
        sharding_key_from_tuple(&*self.metadata().lock(), &space, args)
    }

    fn get_current_tier_name(&self) -> Result<Option<SmolStr>, SbroadError> {
        Ok(Some(SmolStr::new_static(get_current_tier_name()?)))
    }

    fn get_vshard_object_by_tier(
        &self,
        tier_name: Option<&SmolStr>,
    ) -> Result<Self::VshardImplementor, SbroadError> {
        if let Some(tier_name) = tier_name {
            get_tier_info(tier_name)
        } else {
            get_tier_info(get_current_tier_name()?)
        }
    }

    fn materialize_values(
        &self,
        exec_plan: &mut ExecutionPlan,
        values_id: NodeId,
    ) -> Result<VirtualTable, SbroadError> {
        materialize_values(self, exec_plan, values_id)
    }

    fn is_audit_enabled(&self, plan: &Plan) -> Result<bool, SbroadError> {
        (self.is_audit_enabled_func)(plan)
    }

    fn is_sql_log_enabled(&self, plan: &Plan) -> Result<bool, SbroadError> {
        let config_enabled = crate::config::DYNAMIC_CONFIG
            .sql_log
            .try_current_value()
            .unwrap_or(crate::config::DEFAULT_SQL_LOG);
        // Do not want to log passwords from ACL.
        Ok(config_enabled && !plan.top_is(PlanKind::ACL)?)
    }

    fn get_scheduler_options(&self) -> SchedulerOptions {
        scheduler_options()
    }

    fn enforce_forward_option(
        &self,
        forward_option: Forward,
        buckets: &Buckets,
        target_replicaset: &mut Option<String>,
    ) -> Result<(), SbroadError> {
        let option = self.get_possible_forward_option(buckets, target_replicaset)?;
        if option > forward_option {
            let reason = match forward_option {
                Forward::RoToRw => "buckets span multiple nodes",
                Forward::Off if matches!(option, Forward::RoToRw) => {
                    "buckets are not present on the current node"
                }
                Forward::Off => {
                    "buckets span multiple nodes and are not present on the current node"
                }
                Forward::On => panic!("it is always possible to specify \"forward = on\""),
            };

            return Err(SbroadError::Invalid(
                Entity::Option,
                Some(format_smolstr!(
                    "cannot satisfy \"forward = {forward_option}\": {reason}, try using \"forward = {option}\" instead"
                )),
            ));
        }

        Ok(())
    }

    fn get_possible_forward_option(
        &self,
        buckets: &Buckets,
        target_replicaset: &mut Option<String>,
    ) -> Result<Forward, SbroadError> {
        match buckets {
            Buckets::All => Ok(Forward::On),
            Buckets::Any => Ok(Forward::Off),
            Buckets::Filtered(_) => {
                let tier = get_current_tier_name()?;
                let timeout = DEFAULT_QUERY_TIMEOUT;
                let deadline = Instant::now_fiber().saturating_add(timeout);
                let replicasets = replicasets_from_buckets(buckets, tier, deadline)?;

                let Some(replicaset) = replicasets.first() else {
                    return Ok(Forward::Off);
                };

                if replicasets.len() != 1 {
                    return Ok(Forward::On);
                }

                if let Some(target_replicaset) = target_replicaset {
                    if replicaset != target_replicaset {
                        return Ok(Forward::On);
                    }
                }

                let node = node::global().expect("raft node must be initialized");
                let my_replicaset_name = node.catalog_cache.my_replicaset_uuid();

                if my_replicaset_name != replicaset {
                    return Ok(Forward::RoToRw);
                }

                if node.is_readonly() {
                    return Ok(Forward::RoToRw);
                }

                Ok(Forward::Off)
            }
        }
    }
}

/// Get the number of replicasets in the given tier, or the current tier if unset.
pub(crate) fn get_tier_replicasets_num(tier: Option<&str>) -> usize {
    let node = node::global().expect("raft node must be initialized");
    let tier = tier.unwrap_or_else(|| node.catalog_cache.my_tier_name());
    let topology_ref = node.catalog_cache.get();
    let replicasets_iter = topology_ref.all_replicasets();
    replicasets_iter
        .filter(|replicaset| replicaset.tier == tier)
        .count()
}

pub fn replicasets_by_buckets(
    buckets: &Buckets,
    tier: Option<&str>,
) -> Result<Vec<String>, SbroadError> {
    let tier = match tier {
        Some(tier) => tier,
        None => get_current_tier_name()?,
    };

    if let Buckets::All = buckets {
        let node = node::global().expect("raft node must be initialized");
        let topology_ref = node.catalog_cache.get();
        let replicasets_iter = topology_ref.all_replicasets();
        let replicasets = replicasets_iter
            .filter(|replicaset| replicaset.tier == tier)
            .map(|replicaset| replicaset.name.0.to_string())
            .collect();

        Ok(replicasets)
    } else {
        let timeout = DEFAULT_QUERY_TIMEOUT;
        let deadline = Instant::now_fiber().saturating_add(timeout);
        replicasets_from_buckets(buckets, tier, deadline)
    }
}

thread_local! {
    /// The last key definitions used to calculate bucket ids, with the number
    /// of parts each was built for. A statement mixes keys of different lengths
    /// (e.g. an UPDATE by a one-column key and an INSERT into a table with a
    /// composite key), so one cached key def would be built again each time.
    static KEY_DEFS: RefCell<ArrayVec<(usize, KeyDef), KEY_DEFS_MAX>> =
        const { RefCell::new(ArrayVec::new_const()) };
}

/// The maximum number of cached key defs. A lookup scans the cache for each
/// row, and the number of different sharding key lengths has no limit. 16 is
/// not measured: it is more than the key lengths of a usual workload.
const KEY_DEFS_MAX: usize = 16;

/// Calculate the bucket id for the given sharding key.
///
/// The sharding key is encoded into `buf`, which is reset beforehand: pass the
/// same buffer for every tuple to avoid an allocation per tuple.
pub(crate) fn calculate_bucket_id(
    tuple: &[&Value],
    bucket_count: u64,
    buf: &mut KeyBuf,
) -> Result<u64, SbroadError> {
    if bucket_count == 0 {
        return Err(SbroadError::FailedTo(
            Action::Create,
            Some(Entity::Tuple),
            "cannot calculate bucket id: tier has bucket_count=0 (no sharded data)".to_smolstr(),
        ));
    }

    KEY_DEFS.with_borrow_mut(|cached| {
        // Key def creation is expensive, while the bucket id is calculated for
        // every row of a virtual table. `key_hash` reads only the number of key
        // parts and their collations, so the types of the key fields don't matter,
        // and they can differ between rows, e.g. because of NULLs.
        // So one key def is kept for each recent number of parts.
        let pos = cached
            .iter()
            .position(|(part_count, _)| *part_count == tuple.len());
        let pos = if let Some(pos) = pos {
            pos
        } else {
            let mut key_parts = Vec::with_capacity(tuple.len());
            for pos in 0..tuple.len() {
                let field_no = u32::try_from(pos).map_err(|_| {
                    SbroadError::FailedTo(
                        Action::Create,
                        Some(Entity::KeyDef),
                        "Tuple is too long".to_smolstr(),
                    )
                })?;
                key_parts.push(KeyDefPart {
                    field_no,
                    field_type: FieldType::Any,
                    is_nullable: true,
                    ..Default::default()
                });
            }
            let key_def = KeyDef::new(key_parts.as_slice()).map_err(|e| {
                SbroadError::FailedTo(
                    Action::Create,
                    Some(Entity::KeyDef),
                    format_smolstr!("{e:?}"),
                )
            })?;
            // The key def that was added first goes out.
            if cached.len() == KEY_DEFS_MAX {
                cached.remove(0);
            }
            cached.push((tuple.len(), key_def));
            cached.len() - 1
        };
        let (_, key_def) = &cached[pos];

        // The key is hashed as is, without building a tuple from it.
        buf.clear();
        for value in tuple {
            let start = buf.len();
            value.encode(buf, &msgpack::Context::DEFAULT).map_err(|e| {
                SbroadError::FailedTo(
                    Action::Encode,
                    Some(Entity::Tuple),
                    format_smolstr!("{e:?}"),
                )
            })?;
            // Input limits keep strings below this size, but not arrays: they
            // can be motion keys and may grow when encoded.
            let field_len = buf.len() - start;
            if field_len >= i32::MAX as usize {
                return Err(SbroadError::FailedTo(
                    Action::Encode,
                    Some(Entity::Tuple),
                    format_smolstr!("key field of {field_len} bytes is too long to hash"),
                ));
            }
        }
        // SAFETY: `buf` holds one MsgPack field per key part, and the loop above
        // checked that each of them is shorter than `i32::MAX` bytes.
        let hash = unsafe { key_def.hash_key_raw(buf.as_slice()) };

        Ok(u64::from(hash) % bucket_count + 1)
    })
}

impl Vshard for Tier {
    fn exec_ir_on_buckets<'p>(
        &self,
        sub_plan: Rc<ExecutionPlan>,
        top_id: NodeId,
        buckets: &Buckets,
        port: &mut impl Port<'p>,
    ) -> Result<(), SbroadError> {
        bucket_dispatch(port, self, sub_plan, top_id, buckets)
    }

    fn bucket_count(&self) -> u64 {
        self.bucket_count
    }

    fn get_random_bucket(&self) -> Buckets {
        get_random_bucket(self)
    }

    fn determine_bucket_id_with_buf(
        &self,
        s: &[&Value],
        buf: &mut KeyBuf,
    ) -> Result<u64, SbroadError> {
        calculate_bucket_id(s, self.bucket_count(), buf)
    }

    fn exec_ir_on_any_node<'p>(
        &self,
        sub_plan: Rc<ExecutionPlan>,
        top_id: NodeId,
        buckets: &Buckets,
        port: &mut impl Port<'p>,
    ) -> Result<(), SbroadError> {
        let runtime = StorageRuntime::new();
        runtime.exec_ir_on_any_node(sub_plan, top_id, buckets, port)?;
        Ok(())
    }

    fn exec_block_on_buckets<'p>(
        &self,
        metadata: Vec<MetadataColumn>,
        write_metadata: bool,
        block: BlockExecData,
        buckets: &Buckets,
        request_id: &str,
        port: &mut impl Port<'p>,
    ) -> Result<(), SbroadError> {
        block_dispatch(
            port,
            metadata,
            write_metadata,
            block,
            buckets,
            request_id,
            &self.name,
        )
    }
}

/// Router runtime configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(clippy::module_name_repetitions)]
pub struct RouterMetadata {
    /// Execute response waiting timeout.
    pub waiting_timeout: Duration,

    /// Query cache capacity.
    pub cache_capacity: usize,

    /// Bucket column name.
    pub sharding_column: &'static str,
}

impl Default for RouterMetadata {
    fn default() -> Self {
        Self::new()
    }
}

pub const DEFAULT_QUERY_TIMEOUT: Duration = Duration::from_secs(360);

impl RouterMetadata {
    #[must_use]
    pub fn new() -> Self {
        RouterMetadata {
            waiting_timeout: DEFAULT_QUERY_TIMEOUT,
            cache_capacity: DEFAULT_CAPACITY,
            sharding_column: DEFAULT_BUCKET_ID_COLUMN_NAME,
        }
    }
}

/// Map of the builtin SQL functions by name. It does not change, so it is
/// built once and not for each [`RouterMetadata`].
fn builtin_functions() -> &'static HashMap<SmolStr, Function> {
    static FUNCTIONS: OnceLock<HashMap<SmolStr, Function>> = OnceLock::new();
    FUNCTIONS.get_or_init(|| {
        get_builtin_functions()
            .iter()
            .map(|f| (f.name.clone(), f.clone()))
            .collect()
    })
}

impl Metadata for RouterMetadata {
    #[allow(dead_code)]
    fn table(&self, table_name: &str) -> Result<Table, SbroadError> {
        let catalog = catalog_cache()?;
        let table = catalog
            .table_by_name(table_name)
            .ok_or_else(|| SbroadError::NotFound(Entity::Space, table_name.to_smolstr()))?;
        table_from_def(table)
    }

    /// Whether the name is an operable view. A view that is being created
    /// or dropped is not visible, as in [`Self::view_plan`].
    fn is_view(&self, name: &str) -> Result<bool, SbroadError> {
        Ok(catalog_cache()?
            .view_by_name(name)
            .is_some_and(|view| view.operable))
    }

    /// The plan of the view query, from [`VIEW_PLAN_CACHE`] or built from
    /// the text of the query. A view that is being created or dropped is
    /// not visible.
    fn view_plan(&self, view_name: &str) -> Result<Option<Rc<Plan>>, SbroadError> {
        // A copy: building the plan reads the catalog cache again, and the
        // reference to it must not live that long.
        let view = catalog_cache()?.view_by_name(view_name).cloned();
        let Some(view) = view else {
            return Ok(None);
        };
        if !view.operable {
            return Ok(None);
        }

        if let Some(plan) = cached_view_plan(&view)? {
            return Ok(Some(plan));
        }

        let plan = Rc::new(build_view_plan(&view, self).map_err(|e| match e.kind() {
            // The error of a view this view references names that view.
            SbroadErrorInner::Invalid(Entity::View, _) => e,
            _ => SbroadError::Invalid(
                Entity::View,
                Some(format_smolstr!(
                    "cannot plan the query of view {}: {e}",
                    to_user(&view.name)
                )),
            ),
        })?);

        VIEW_PLAN_CACHE.with(|cache| cache.borrow_mut().put(view.id, Rc::clone(&plan)))?;
        Ok(Some(plan))
    }

    fn get_index_id(&self, index_name: &str, table_name: &str) -> Result<u32, SbroadError> {
        get_index_id(index_name, table_name)
    }

    fn function(&self, fn_name: &str) -> Result<&Function, SbroadError> {
        match builtin_functions().get(fn_name) {
            Some(v) => Ok(v),
            None => Err(SbroadError::NotFound(
                Entity::SQLFunction,
                SmolStr::new(fn_name),
            )),
        }
    }

    /// Get response waiting timeout for executor.
    fn waiting_timeout(&self) -> Duration {
        self.waiting_timeout
    }

    fn sharding_column(&self) -> &str {
        self.sharding_column
    }

    /// Get sharding key's column names by a space name
    fn sharding_key_by_space(&self, space: &str) -> Result<Vec<SmolStr>, SbroadError> {
        let table = self.table(space)?;
        table.get_sharding_column_names()
    }

    fn sharding_positions_by_space(&self, space: &str) -> Result<Vec<usize>, SbroadError> {
        let table = self.table(space)?;
        Ok(table.get_sk()?.to_vec())
    }
}

pub(crate) fn table_by_id(table_id: SpaceId) -> Result<Table, SbroadError> {
    let catalog = catalog_cache()?;
    let table = catalog.table(table_id).ok_or_else(|| {
        SbroadError::NotFound(
            Entity::SpaceMetadata,
            format_smolstr!("for table: {table_id}"),
        )
    })?;
    table_from_def(table)
}

#[allow(clippy::too_many_lines)]
fn table_from_def(table: &TableDef) -> Result<Table, SbroadError> {
    let name = table.name.clone();
    let engine = table.engine;
    let is_sharded = matches!(table.distribution, Distribution::ShardedImplicitly { .. });
    let mut columns: Vec<Column> = Vec::with_capacity(table.format.len());
    for column_meta in &table.format {
        let col_name = &column_meta.name;
        let is_nullable = column_meta.is_nullable;
        let col_type = UnrestrictedType::try_from(column_meta.field_type)?;
        let role = if is_sharded && col_name == DEFAULT_BUCKET_ID_COLUMN_NAME {
            ColumnRole::Sharding
        } else {
            ColumnRole::User
        };
        let column = Column {
            name: col_name.to_smolstr(),
            r#type: DerivedType::new(col_type),
            role,
            is_nullable,
        };
        columns.push(column);
    }

    let pk_cols = primary_key_columns(table, &columns)?;
    let pk_cols_str: &[&str] = &pk_cols.iter().map(SmolStr::as_str).collect::<Vec<_>>();

    let is_system_table = storage::SYSTEM_TABLES_ID_RANGE.contains(&table.id);
    if is_system_table {
        return Table::new_system(table.id, &name, columns, pk_cols_str);
    }

    // Try to find the sharding columns of the space in "_pico_table".
    // If nothing found then the space is local and we can't query it with
    // distributed SQL.
    match &table.distribution {
        Distribution::Global => Table::new_global(table.id, &name, columns, pk_cols_str),
        Distribution::ShardedImplicitly {
            sharding_key,
            sharding_fn,
            tier: tier_name,
        } => {
            if !matches!(*sharding_fn, ShardingFn::Murmur3) {
                return Err(SbroadError::NotImplemented(
                    Entity::Distribution,
                    format_smolstr!("by hash function {sharding_fn}"),
                ));
            }

            let tier = Some(tier_name.to_smolstr());
            let sharding_key_cols = sharding_key
                .iter()
                .map(|field| field.to_smolstr())
                .collect::<Vec<_>>();

            let sharding_key_cols = sharding_key_cols
                .iter()
                .map(SmolStr::as_str)
                .collect::<Vec<_>>();

            Table::new_sharded_in_tier(
                table.id,
                &name,
                columns,
                &sharding_key_cols,
                pk_cols_str,
                engine.into(),
                tier,
            )
        }
        Distribution::ShardedByField { field, .. } => Err(SbroadError::NotImplemented(
            Entity::Distribution,
            format_smolstr!("explicitly by field '{field}'"),
        )),
    }
}

/// Primary key columns from the catalog cache. Without the primary index in the
/// cache (e.g. after `_pico_index` is truncated) falls back to tarantool.
fn primary_key_columns(table: &TableDef, columns: &[Column]) -> Result<Vec<SmolStr>, SbroadError> {
    if let Some(pk) = catalog_cache()?.index(table.id, 0) {
        return Ok(pk
            .parts
            .iter()
            .map(|part| part.field.to_smolstr())
            .collect());
    }
    // Reading `_space` and `_index` needs privileges.
    with_su(ADMIN_ID, || space_pk_columns(&table.name, columns))
        .map_err(|e| SbroadError::FailedTo(Action::Get, None, format_smolstr!("with_su: {e}")))?
}

fn bucket_dispatch<'p>(
    port: &mut impl Port<'p>,
    tier: &Tier,
    ex_plan: Rc<ExecutionPlan>,
    top_id: NodeId,
    buckets: &Buckets,
) -> Result<(), SbroadError> {
    let flags = ex_plan.subtree_dispatch_flags_at(top_id)?;

    if let Buckets::Filtered(BucketSet::Exact(bucket_set)) = buckets {
        if bucket_set.is_empty() {
            // No bucket matches, so no row exists anywhere in the cluster.
            return if flags.emits_row_from_empty_input {
                tier.exec_ir_on_any_node(ex_plan, top_id, buckets, port)
            } else {
                empty_plan_write_for_top(port, &ex_plan, top_id)
            };
        }
    }

    let custom = flags.has_segmented_tables || flags.has_customization_opcodes;
    plan_dispatch(
        port,
        tier.bucket_count(),
        &tier.name,
        ex_plan,
        top_id,
        buckets,
        custom,
    )
}

mod tests {
    use super::*;
    use crate::schema::{IndexDef, TableDef};
    use crate::storage::SystemTable as _;
    use sql::ir::value::MsgPackValue;
    use tarantool::datetime::Datetime;
    use tarantool::decimal::Decimal;
    use tarantool::tuple::{ToTupleBuffer, Tuple};
    use tarantool::uuid::Uuid;

    /// The router reads the catalog cache of the node, so tests write through it.
    fn node() -> &'static node::Node {
        let node = node::Node::for_tests();
        // Metrics of the router cache need the tier and the replicaset of this
        // instance.
        _ = node.catalog_cache.my_tier_name.set("default".into());
        _ = node.catalog_cache.my_replicaset_name.set("r1".into());
        node
    }

    #[::tarantool::test]
    fn versions_follow_catalog() {
        let node = node();
        let (storage, cache) = (&node.storage, &node.catalog_cache);
        let table = TableDef::for_tests();
        let index = IndexDef::for_tests();
        storage.pico_table.put(&table, cache).unwrap();
        storage.indexes.put(&index, cache).unwrap();
        assert_eq!(get_table_version(&table.name).unwrap(), 420);

        storage
            .pico_table
            .update_schema_version(table.id, 421, cache)
            .unwrap();
        storage
            .indexes
            .update_schema_version(index.table_id, index.id, 422, cache)
            .unwrap();
        assert_eq!(get_table_version(&table.name).unwrap(), 421);
        assert_eq!(get_table_version_by_id(table.id).unwrap(), 421);
        assert_eq!(
            get_table_name_and_version(table.id).unwrap(),
            (table.name.clone(), 421)
        );
        assert_eq!(
            get_index_version_by_pk(index.table_id, index.id).unwrap(),
            422
        );
    }

    #[::tarantool::test]
    fn plan_cache_misses_on_index_version() {
        use sql::ir::index::Index;
        use sql::ir::Plan;

        let node = node();
        let (storage, catalog_cache) = (&node.storage, &node.catalog_cache);
        let index = IndexDef::for_tests();
        storage.indexes.put(&index, catalog_cache).unwrap();

        // A plan using only the index, so the table versions can't hide the
        // index version check.
        let mut plan = Plan::new();
        plan.indexes
            .insert(index.name.clone(), Index::from(index.table_id, index.id));
        Rc::make_mut(&mut plan.index_version_map)
            .insert([index.table_id, index.id], index.schema_version);

        let mut cache = PicoRouterCache::new(10).unwrap();
        let key = SmolStr::from("query");
        cache.put(key.clone(), Rc::new(plan)).unwrap();
        assert!(cache.get(&key).unwrap().is_some());

        storage
            .indexes
            .update_schema_version(
                index.table_id,
                index.id,
                index.schema_version + 1,
                catalog_cache,
            )
            .unwrap();
        assert!(cache.get(&key).unwrap().is_none());
    }

    #[::tarantool::test]
    fn primary_key_from_catalog_cache() {
        let node = node();
        let pk_names = |table: &Table| -> Vec<SmolStr> {
            (table.primary_key.positions.iter())
                .map(|&i| table.columns[i].name.clone())
                .collect()
        };

        for (def, _) in crate::schema::system_table_definitions() {
            let table = table_by_id(def.id).unwrap();
            let expected = space_pk_columns(&def.name, &table.columns).unwrap();
            assert_eq!(pk_names(&table), expected, "{}", def.name);
        }

        // Without the primary index in the cache the key comes from tarantool.
        let id = storage::Properties::TABLE_ID;
        (node.storage.indexes.delete(id, 0, &node.catalog_cache)).unwrap();
        let table = table_by_id(id).unwrap();
        assert_eq!(pk_names(&table), ["key"]);
    }

    /// The key hash as it was calculated before `key_hash`: through a tuple
    /// encoded with serde and a key def typed by the values.
    fn tuple_hash(key: &[&Value]) -> u32 {
        let parts: Vec<_> = (0..)
            .zip(key)
            .map(|(field_no, value)| KeyDefPart {
                field_no,
                field_type: match value {
                    Value::Boolean(_) => FieldType::Boolean,
                    Value::Integer(_) => FieldType::Integer,
                    Value::Datetime(_) => FieldType::Datetime,
                    Value::Decimal(_) => FieldType::Decimal,
                    Value::Double(_) => FieldType::Double,
                    Value::String(_) => FieldType::String,
                    Value::Tuple(_) => FieldType::Array,
                    Value::Uuid(_) => FieldType::Uuid,
                    Value::Json(_) => FieldType::Json,
                    Value::Null => FieldType::Any,
                },
                is_nullable: true,
                ..Default::default()
            })
            .collect();
        let key_def = KeyDef::new(&parts).unwrap();
        let wrapped: Vec<_> = key.iter().map(|v| MsgPackValue::from(*v)).collect();
        let mut data = Vec::new();
        wrapped.as_slice().write_tuple_data(&mut data).unwrap();
        key_def.hash(&Tuple::try_from_slice(&data).unwrap())
    }

    #[::tarantool::test]
    fn bucket_id_matches_tuple_hash() {
        let mut values = vec![Value::Null, Value::from(true), Value::from(false)];
        for i in [
            i64::MIN,
            -(1 << 31) - 1,
            -(1 << 31),
            -32769,
            -32768,
            -129,
            -128,
            -33,
            -32,
            -1,
            0,
            1,
            127,
            128,
            255,
            256,
            65535,
            65536,
            (1 << 32) - 1,
            1 << 32,
            i64::MAX,
        ] {
            values.push(Value::from(i));
        }
        for d in [
            0.0,
            -0.0,
            1.0,
            -1.0,
            1.5,
            -1.5,
            2f64.powi(53),
            2f64.powi(63),
            -(2f64.powi(63)),
            2f64.powi(64),
            1e300,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ] {
            values.push(Value::Double(d.into()));
        }
        for len in [0, 1, 2, 3, 31, 32, 255, 256, 65536] {
            values.push(Value::from("x".repeat(len)));
        }
        values.push(Value::from("тест"));
        for d in [
            "0",
            "1.5",
            "1.50",
            "-0.001",
            "12345678901234567890.123456789",
        ] {
            values.push(Value::from(d.parse::<Decimal>().unwrap()));
        }
        values.push(Value::from(Uuid::nil()));
        values.push(Value::from(
            Uuid::parse_str("6f2ba4c4-0a4c-4d79-86ae-43d4f84b70e1").unwrap(),
        ));
        values.push(Value::from(Datetime::from_inner(time::macros::datetime!(
            2024-01-02 03:04:05.123456789 +03:00
        ))));
        values.push(Value::from(vec![Value::from(1), Value::from("a")]));
        // The array header changes its width at 16 and 65536 elements.
        for len in [0, 15, 16, 65535, 65536] {
            values.push(Value::from(vec![Value::from(1); len]));
        }
        values.push(Value::from(vec![
            Value::Double(2.0.into()),
            Value::from(vec![Value::Null, Value::from(true)]),
            Value::from("1.50".parse::<Decimal>().unwrap()),
            Value::from(Uuid::nil()),
            Value::from(Datetime::from_inner(time::macros::datetime!(
                2024-01-02 03:04:05 UTC
            ))),
        ]));

        let mut buf = KeyBuf::new();
        // Neighbour fields of different lengths share 4-byte murmur blocks.
        for len in 1..=3 {
            for window in values.windows(len) {
                let key: Vec<&Value> = window.iter().collect();
                // Keys of one length share a key def in `calculate_bucket_id`,
                // while `tuple_hash` builds one for the types of each key.
                // With the maximal bucket count the bucket id is the hash plus one.
                let bucket_id = calculate_bucket_id(&key, u64::MAX, &mut buf).unwrap();
                assert_eq!(bucket_id - 1, u64::from(tuple_hash(&key)), "key: {key:?}");
            }
        }
    }

    #[::tarantool::test]
    fn bucket_id_with_evicted_key_def() {
        fn cached_lens() -> Vec<usize> {
            KEY_DEFS.with_borrow(|cached| cached.iter().map(|(len, _)| *len).collect())
        }

        let mut buf = KeyBuf::new();
        let value = Value::from(1);
        let mut check_bucket_id = |len: usize| {
            let key = vec![&value; len];
            let bucket_id = calculate_bucket_id(&key, u64::MAX, &mut buf).unwrap();
            assert_eq!(bucket_id - 1, u64::from(tuple_hash(&key)), "key: {key:?}");
        };
        KEY_DEFS.with_borrow_mut(|cached| cached.clear());

        // Two lengths more than the cache keeps: the first two go out.
        for len in 1..=KEY_DEFS_MAX + 2 {
            check_bucket_id(len);
        }
        let full: Vec<usize> = (3..=KEY_DEFS_MAX + 2).collect();
        assert_eq!(cached_lens(), full);

        // A hit on the oldest key def neither builds nor evicts one.
        check_bucket_id(3);
        assert_eq!(cached_lens(), full);

        // An evicted length is built again in place of the oldest one.
        check_bucket_id(1);
        let mut expected: Vec<usize> = (4..=KEY_DEFS_MAX + 2).collect();
        expected.push(1);
        assert_eq!(cached_lens(), expected);
    }

    /// Stored rows live in these buckets: a change here moves existing data.
    #[::tarantool::test]
    fn bucket_id_is_stable() {
        let cases = [
            // The same as in the Python tests.
            (vec![Value::from(1)], 1934),
            // An integral double is hashed as an integer.
            (vec![Value::Double(2.0.into())], 1410),
            (vec![Value::from(true)], 2131),
            (vec![Value::Double(1.5.into())], 510),
            (vec![Value::from("a")], 714),
            (vec![Value::from("1.5".parse::<Decimal>().unwrap())], 1753),
            (
                vec![Value::from(
                    Uuid::parse_str("6f2ba4c4-0a4c-4d79-86ae-43d4f84b70e1").unwrap(),
                )],
                1905,
            ),
            // Datetime is encoded in 8 bytes without nanoseconds and offset.
            (
                vec![Value::from(Datetime::from_inner(time::macros::datetime!(
                    2024-01-02 03:04:05 UTC
                )))],
                565,
            ),
            (
                vec![Value::from(Datetime::from_inner(time::macros::datetime!(
                    2024-01-02 03:04:05.123456789 +03:00
                )))],
                2370,
            ),
            (vec![Value::Null, Value::from("a"), Value::from(1)], 2116),
            // An integer is hashed with its MsgPack header, so the width of the
            // encoding matters.
            (vec![Value::from(-1)], 2286),
            (vec![Value::from(-33)], 1728),
            (vec![Value::from(-129)], 344),
            (vec![Value::from(-32769)], 2910),
            (vec![Value::from(128)], 1089),
            (vec![Value::from(256)], 1052),
            (vec![Value::from(65536)], 108),
            (vec![Value::from(1_i64 << 32)], 2356),
            (vec![Value::from(i64::MIN)], 413),
            (vec![Value::from(i64::MAX)], 246),
            // Trailing zeros of a decimal stay in its encoding.
            (vec![Value::from("1.50".parse::<Decimal>().unwrap())], 288),
            (vec![Value::from(Vec::<Value>::new())], 628),
            (
                vec![Value::from(vec![Value::from(1), Value::from("a")])],
                656,
            ),
            // A double inside an array is not hashed as an integer.
            (vec![Value::from(vec![Value::from(2)])], 2373),
            (vec![Value::from(vec![Value::Double(2.0.into())])], 338),
        ];
        let mut buf = KeyBuf::new();
        for (key, expected) in cases {
            let key: Vec<&Value> = key.iter().collect();
            let bucket_id = calculate_bucket_id(&key, 3000, &mut buf).unwrap();
            assert_eq!(bucket_id, expected, "key: {key:?}");
        }
    }
}
