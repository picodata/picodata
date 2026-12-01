#![allow(unused_parens)]
use super::change::CatalogChange;
use super::index::IndexCache;
use super::table::TableCache;
use super::view::ViewCache;
use crate::catalog::pico_bucket::BucketRecord;
use crate::catalog::pico_resharding_state::ReshardingStateRecord;
use crate::catalog::pico_table::PicoTable;
use crate::catalog::pico_view::ViewDef;
use crate::catalog::pico_view::ViewId;
use crate::instance::Instance;
use crate::instance::State;
use crate::replicaset::Replicaset;
use crate::schema::IndexDef;
use crate::schema::ServiceRouteItem;
use crate::schema::TableDef;
use crate::sharding::BucketsInfo;
use crate::sharding::TierBucketsInfo;
use crate::storage::Catalog;
use crate::storage::SystemTable as _;
use crate::storage::ToEntryIter;
use crate::tier::Tier;
#[allow(unused_imports)]
use crate::tlog;
use crate::traft::error::Error;
use crate::traft::error::IdOfInstance;
#[allow(unused_imports)]
use crate::traft::node::NodeImpl;
use crate::traft::RaftId;
use crate::traft::Result;
use smol_str::SmolStr;
use std::cell::OnceCell;
use std::collections::HashMap;
use tarantool::fiber::safety::NoYieldsRef;
use tarantool::fiber::safety::NoYieldsRefCell;
use tarantool::index::IndexId;
use tarantool::space::SpaceId;
use tarantool::tuple::Tuple;

////////////////////////////////////////////////////////////////////////////////
// CatalogCache
////////////////////////////////////////////////////////////////////////////////

/// Stores deserialized info from system table like _pico_instance,
/// _pico_replicaset, etc. The data in this struct is automatically kept up to
/// date in [`NodeImpl::advance`]: whenever new raft entries or raft snapshots
/// are handled, the data is updated correspondingly.
///
/// The definitions from _pico_table and _pico_index are also changed by the
/// code which writes these tables, see the module documentation.
///
/// Doesn't implement `Clone` by design, must be wrapped in an `Rc`.
pub struct CatalogCache {
    /// Stores topology data which may change during run time.
    ///
    /// This data is volatile, so must be guarded by `NoYieldsRefCell`. Other
    /// data in this struct is immutable, so it's safe to hold references to it
    /// across yields.
    inner: NoYieldsRefCell<CatalogCacheMutable>,

    /// Cluster name is always known and never changes, so it can be cached here.
    pub cluster_name: &'static str,

    /// Cluster uuid is always known and never changes, so it can be cached here.
    pub cluster_uuid: &'static str,

    /// Raft id is always known and never changes, so it can be cached here.
    pub my_raft_id: RaftId,

    /// Instance name never changes on running instance after it's determined, so it can be cached here.
    pub my_instance_name: OnceCell<SmolStr>,

    /// Instance uuid never changes on running instance after it's determined, so it can be cached here.
    pub my_instance_uuid: OnceCell<SmolStr>,

    /// Replicaset name never changes on running instance after it's determined, so it can be cached here.
    pub my_replicaset_name: OnceCell<SmolStr>,

    /// Replicaset uuid never changes on running instance after it's determined, so it can be cached here.
    pub my_replicaset_uuid: OnceCell<SmolStr>,

    /// Tier name never changes on running instance after it's determined, so it can be cached here.
    pub my_tier_name: OnceCell<SmolStr>,
}

impl CatalogCache {
    /// Initializes the cache by loading all of the contents from _pico_instance,
    /// underlying system tables (_pico_*).
    pub fn load(
        storage: &Catalog,
        my_raft_id: RaftId,
        cluster_name: &'static str,
        cluster_uuid: &'static str,
    ) -> Result<Self> {
        let inner = CatalogCacheMutable::load(storage, my_raft_id)?;

        let my_instance_name = OnceCell::new();
        let my_instance_uuid = OnceCell::new();
        let my_replicaset_name = OnceCell::new();
        let my_replicaset_uuid = OnceCell::new();
        let my_tier_name = OnceCell::new();
        if let Some(this_instance) = inner.this_instance.get() {
            // If at this point we know this instance's info, we cache it immediately.
            // Otherwise this info will be set in `update_instance` bellow as soon as it's known.
            my_instance_name
                .set(this_instance.name.0.clone())
                .expect("was empty");
            my_instance_uuid
                .set(this_instance.uuid.clone())
                .expect("was empty");
            my_replicaset_name
                .set(this_instance.replicaset_name.0.clone())
                .expect("was empty");
            my_replicaset_uuid
                .set(this_instance.replicaset_uuid.clone())
                .expect("was empty");
            my_tier_name
                .set(this_instance.tier.clone())
                .expect("was empty");
        }

        Ok(Self {
            cluster_name,
            cluster_uuid,
            my_raft_id,
            my_instance_name,
            my_instance_uuid,
            my_replicaset_name,
            my_replicaset_uuid,
            my_tier_name,
            inner: NoYieldsRefCell::new(inner),
        })
    }

    /// Drop all cached data and load it all again from the storage.
    ///
    /// This is called from [`NodeImpl::advance`] in the transaction which
    /// applies a snapshot, and after a rolled back transaction which wrote to
    /// `_pico_table` or `_pico_index` outside raft.
    pub fn full_reload(&self, storage: &Catalog) -> Result<()> {
        let mut inner = self.inner.borrow_mut();
        // Drop the old data and replace it with new loaded from the storage
        *inner = CatalogCacheMutable::load(storage, self.my_raft_id)?;
        Ok(())
    }

    /// A row of `_pico_table` returned by tarantool after a write.
    pub fn put_table(&self, tuple: &Tuple) {
        self.inner.borrow_mut().table.put(tuple);
    }

    /// The row with `id` was deleted from `_pico_table`.
    pub fn remove_table(&self, id: SpaceId) {
        self.inner.borrow_mut().table.set(id, None);
    }

    /// A row of `_pico_index` returned by tarantool after a write.
    pub fn put_index(&self, tuple: &Tuple) {
        self.inner.borrow_mut().index.put(tuple);
    }

    /// The row with key `(table_id, id)` was deleted from `_pico_index`.
    pub fn remove_index(&self, table_id: SpaceId, id: IndexId) {
        self.inner.borrow_mut().index.set((table_id, id), None);
    }

    /// A row of `_pico_view` returned by tarantool after a write.
    pub fn put_view(&self, tuple: &Tuple) {
        self.inner.borrow_mut().view.put(tuple);
    }

    /// The row with `id` was deleted from `_pico_view`.
    pub fn remove_view(&self, id: ViewId) {
        self.inner.borrow_mut().view.set(id, None);
    }

    /// Returns a description of the first difference between the definitions
    /// in the cache and `_pico_table`, `_pico_index`, `_pico_view` of `storage`,
    /// if any.
    pub fn find_mismatch(&self, storage: &Catalog) -> Result<Option<String>> {
        let table = TableCache::load(storage)?;
        let index = IndexCache::load(storage)?;
        let view = ViewCache::load(storage)?;
        let inner = self.inner.borrow();
        Ok(inner
            .table
            .diff(&table)
            .or_else(|| inner.index.diff(&index))
            .or_else(|| inner.view.diff(&view)))
    }

    /// Panics if the definitions in the cache differ from the tables. Used in
    /// debug builds.
    pub fn assert_consistent(&self, storage: &Catalog) {
        let mismatch = self.find_mismatch(storage);
        if let Some(mismatch) = mismatch.expect("reading the catalog shouldn't fail") {
            panic!("{mismatch}");
        }
    }

    /// Returns an instance of the struct for use in tests, with the table and
    /// index definitions of `storage`. Needs tarantool, unlike
    /// [`Self::for_tests`].
    pub fn for_tests_from(storage: &Catalog) -> Self {
        let res = Self::for_tests();
        {
            let mut inner = res.inner.borrow_mut();
            inner.table = TableCache::load(storage).expect("storage shouldn't fail");
            inner.index = IndexCache::load(storage).expect("storage shouldn't fail");
            inner.view = ViewCache::load(storage).expect("storage shouldn't fail");
        }
        res
    }

    /// Returns an instance of the struct for use in tests.
    pub fn for_tests() -> Self {
        let instance = Instance::for_tests();
        let inner = CatalogCacheMutable::for_tests(instance.raft_id);
        Self {
            cluster_name: "test",
            cluster_uuid: "d345edf8-4bbf-45eb-b067-f52f8659f074",
            my_raft_id: instance.raft_id,
            my_instance_name: once_cell(instance.name.0),
            my_instance_uuid: once_cell(instance.uuid),
            my_replicaset_name: once_cell(instance.replicaset_name.0),
            my_replicaset_uuid: once_cell(instance.replicaset_uuid),
            my_tier_name: once_cell(instance.tier),
            inner: NoYieldsRefCell::new(inner),
        }
    }

    /// Get access to the volatile topology info, i.e. info which may change
    /// during execution.
    ///
    /// Returns a reference object which **MUST NOT** be held across yields.
    /// Use this if you want to avoid redundant copies.
    ///
    /// Use [`Self::clone_instance_by_name`], [`Self::clone_replicaset_by_uuid`]
    /// if you need the copies anyway.
    ///
    /// Use [`Self::my_instance_name`], [`Self::my_tier_name`], etc. if you need
    /// access to the immutable info of current instance.
    #[inline(always)]
    #[track_caller]
    pub fn get(&self) -> NoYieldsRef<'_, CatalogCacheMutable> {
        self.inner.borrow()
    }

    /// Similar to get, but keeps reference lifetime as short as needed. For example when you write code like:
    /// ```ignore
    /// let topology_ref = cache.get()
    /// ```
    /// `topology_ref` will be alive till the end of the block. Which may have yields and cache
    /// reference cant be hold across yields.
    pub fn with<R>(&self, f: impl FnOnce(NoYieldsRef<'_, CatalogCacheMutable>) -> R) -> R {
        f(self.inner.borrow())
    }

    #[inline(always)]
    pub fn clone_this_instance(&self) -> Instance {
        self.get()
            .this_instance
            .get()
            .expect("don't call this until it's known")
            .clone()
    }

    #[inline(always)]
    pub fn my_current_state(&self) -> State {
        self.get()
            .this_instance
            .get()
            .expect("don't call this until it's known")
            .current_state
    }

    #[inline(always)]
    pub fn my_target_state(&self) -> State {
        self.get()
            .this_instance
            .get()
            .expect("don't call this until it's known")
            .target_state
    }

    #[inline(always)]
    pub fn my_instance_name(&self) -> &str {
        self.my_instance_name
            .get()
            .expect("don't call this until it's known")
    }

    #[inline(always)]
    pub fn my_instance_uuid(&self) -> &str {
        self.my_instance_uuid
            .get()
            .expect("don't call this until it's known")
    }

    #[inline(always)]
    pub fn my_replicaset_name(&self) -> &str {
        self.my_replicaset_name
            .get()
            .expect("don't call this until it's known")
    }

    #[inline(always)]
    pub fn my_replicaset_uuid(&self) -> &str {
        self.my_replicaset_uuid
            .get()
            .expect("don't call this until it's known")
    }

    #[inline(always)]
    pub fn my_tier_name(&self) -> &str {
        self.my_tier_name
            .get()
            .expect("don't call this until it's known")
    }

    #[inline(always)]
    pub fn clone_instance_by_name(&self, name: &str) -> Result<Instance> {
        self.get().instance_by_name(name).cloned()
    }

    #[inline(always)]
    pub fn clone_instance_by_uuid(&self, uuid: &str) -> Result<Instance> {
        self.get().instance_by_uuid(uuid).cloned()
    }

    #[inline(always)]
    pub fn clone_replicaset_by_name(&self, name: &str) -> Result<Replicaset> {
        self.get().replicaset_by_name(name).cloned()
    }

    #[inline(always)]
    pub fn clone_replicaset_by_uuid(&self, uuid: &str) -> Result<Replicaset> {
        self.get().replicaset_by_uuid(uuid).cloned()
    }

    pub fn i_am_replicaset_master(&self) -> bool {
        self.get()
            .this_replicaset()
            .effective_master_name()
            .map(|x| &**x)
            == Some(self.my_instance_name())
    }

    /// Updates the cached records to reflect a committed DML entry.
    ///
    /// This function should only be called from [`NodeImpl::handle_dml_entry`].
    ///
    /// [`NodeImpl::handle_dml_entry`]: crate::traft::node::NodeImpl::handle_dml_entry
    pub(crate) fn update(&self, change: CatalogChange) {
        match change {
            CatalogChange::Instance { old, new } => self.update_instance(old, new),
            CatalogChange::Replicaset { old, new } => self.update_replicaset(old, new),
            CatalogChange::Tier { old, new } => self.update_tier(old, new),
            CatalogChange::ServiceRoute { old, new } => self.update_service_route(old, new),
            CatalogChange::BucketRecord { old, new } => self.update_bucket_record(old, new),
            CatalogChange::ReshardingStateRecord { old, new } => {
                self.update_resharding_state_record(old, new)
            }
            CatalogChange::Table { id, new } => self.inner.borrow_mut().table.set(id, new),
            CatalogChange::Index { key, new } => self.inner.borrow_mut().index.set(key, new),
            CatalogChange::View { id, new } => self.inner.borrow_mut().view.set(id, new),
        }
    }

    /// Updates the instance record.
    ///
    /// This function should only be called from [`Self::update`].
    #[inline(always)]
    pub(crate) fn update_instance(&self, old: Option<Instance>, new: Option<Instance>) {
        if let Some(new) = &new {
            if self.my_instance_name.get().is_none() && new.raft_id == self.my_raft_id {
                self.my_instance_name
                    .set(new.name.0.clone())
                    .expect("was empty");
                self.my_instance_uuid
                    .set(new.uuid.clone())
                    .expect("was empty");
                self.my_replicaset_name
                    .set(new.replicaset_name.0.clone())
                    .expect("was empty");
                self.my_replicaset_uuid
                    .set(new.replicaset_uuid.clone())
                    .expect("was empty");
                self.my_tier_name.set(new.tier.clone()).expect("was empty");
            }
        }

        self.inner.borrow_mut().update_instance(old, new)
    }

    /// Updates the replicaset record.
    ///
    /// This function should only be called from [`Self::update`].
    #[inline(always)]
    pub(crate) fn update_replicaset(&self, old: Option<Replicaset>, new: Option<Replicaset>) {
        self.inner.borrow_mut().update_replicaset(old, new)
    }

    /// Updates the tier record.
    ///
    /// This function should only be called from [`Self::update`].
    #[inline(always)]
    pub(crate) fn update_tier(&self, old: Option<Tier>, new: Option<Tier>) {
        self.inner.borrow_mut().update_tier(old, new)
    }

    /// Updates the service route record.
    ///
    /// This function should only be called from [`Self::update`].
    #[inline(always)]
    pub(crate) fn update_service_route(
        &self,
        old: Option<ServiceRouteItem>,
        new: Option<ServiceRouteItem>,
    ) {
        self.inner.borrow_mut().update_service_route(old, new)
    }

    /// Updates the `_pico_bucket` record
    ///
    /// This function should only be called from [`Self::update`].
    #[inline(always)]
    pub(crate) fn update_bucket_record(
        &self,
        old: Option<BucketRecord>,
        new: Option<BucketRecord>,
    ) {
        self.inner
            .borrow_mut()
            .buckets
            .handle_distribution_change(old, new);
    }

    /// Updates the `_pico_bucket` record
    ///
    /// This function should only be called from [`Self::update`].
    #[inline(always)]
    pub(crate) fn update_resharding_state_record(
        &self,
        old: Option<ReshardingStateRecord>,
        new: Option<ReshardingStateRecord>,
    ) {
        // TODO:
        _ = old;
        _ = new;
    }
}

impl std::fmt::Debug for CatalogCache {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let mut t = f.debug_struct("CatalogCache");
        t.field("cluster_name", &self.cluster_name)
            .field("cluster_uuid", &self.cluster_uuid)
            .field("my_raft_id", &self.my_raft_id);
        if let Some(v) = self.my_instance_name.get() {
            t.field("my_instance_name", v);
        }
        if let Some(v) = self.my_instance_uuid.get() {
            t.field("my_instance_uuid", v);
        }
        if let Some(v) = self.my_replicaset_name.get() {
            t.field("my_replicaset_name", v);
        }
        if let Some(v) = self.my_replicaset_uuid.get() {
            t.field("my_replicaset_uuid", v);
        }
        if let Some(v) = self.my_tier_name.get() {
            t.field("my_tier_name", v);
        }

        t.finish_non_exhaustive()
    }
}

////////////////////////////////////////////////////////////////////////////////
// CatalogCacheMutable
////////////////////////////////////////////////////////////////////////////////

/// Stores topology info and table and index definitions which may change
/// during execution. Because the data is volatile, access to it from separate
/// fibers must be guarded by a [`NoYieldsRefCell`].
/// `fiber::Mutex` also works, but may lead to deadlocks and it's better to
/// just never hold such references across yields, which is enforced by NoYieldsRefCell.
#[derive(Default)]
pub struct CatalogCacheMutable {
    /// Raft id is always known and never changes.
    my_raft_id: RaftId,

    /// Info about the current instance.
    ///
    /// This may not be known for a short moment when the instance bootstraps a
    /// cluster after it initialized the raft node and before it handled the
    /// bootstrap entries.
    this_instance: OnceCell<Instance>,

    /// Info about the current instance's replicaset.
    ///
    /// This may not be known for a short moment when the instance joins the
    /// cluster after it initialied it's raft node and before it received the
    /// raft log entry/snapshot with the replicaset info. After that point this
    /// will never be `None` again.
    this_replicaset: OnceCell<Replicaset>,

    /// Info about the current instance's tier.
    ///
    /// It may not be known for a short moment but once it's known it's always known.
    this_tier: OnceCell<Tier>,

    /// Name of the cluster's default tier.
    default_tier_name: Option<SmolStr>,

    /// FIXME: there's space for optimization here. We use `String` as key which
    /// requires additional memory allocation + cache misses. This would be
    /// improved if we used a `Uuid` type, but there's a problem with that,
    /// because we don't use `Uuid` type anywhere else which means we'll need to
    /// add conversions from String to Uuid, which cancels out some of the
    /// performance gain. We can't use `SmolStr` because it only stores up to
    /// 23 bytes in-place, while a stringified `Uuid` is 36 bytes. There's no
    /// good reason, why a small string can't store 36 bytes in-place but we'll
    /// have to implement our own. Thankfully it's going to be super fricken ez,
    /// we just have to do it..
    instances_by_name: HashMap<SmolStr, Instance>,
    instance_name_by_uuid: HashMap<SmolStr, SmolStr>,

    /// We store replicasets by uuid because in some places we need bucket_id
    /// based routing which only works via vshard at the moment, which only
    /// knows about replicaset uuid, so we must optimize the lookup via uuid.
    /// For instances there's no such need and we don't have any APIs which
    /// operate on instance uuids at the moment, so we optimize for lookup based
    /// on instance name.
    replicasets_by_uuid: HashMap<SmolStr, Replicaset>,
    replicaset_uuid_by_name: HashMap<SmolStr, SmolStr>,

    tiers_by_name: HashMap<SmolStr, Tier>,

    /// The meaning of the data is such:
    /// ```ignore
    /// HashMap<PluginName, HashMap<PluginVersion, HashMap<ServiceName, HashMap<InstanceName, IsPoisoned>>>>
    /// ```
    ///
    /// XXX: This monstrosity exists, because rust is such a great language.
    /// What we want is to have HashMap<(SmolStr, SmolStr, SmolStr, SmolStr), T>,
    /// but this would mean that when HashMap::get will have to take a
    /// &(SmolStr, SmolStr, SmolStr, SmolStr), which means we need to construct 4 strings
    /// every time we want to read the data. And passing a (&str, &str, &str, &str)
    /// will not compile. We need this code to be blazingly fast though, so we
    /// do this...
    #[allow(clippy::type_complexity)]
    service_routes: HashMap<SmolStr, HashMap<SmolStr, HashMap<SmolStr, HashMap<SmolStr, bool>>>>,

    /// Sharding buckets distribution info.
    buckets: BucketsInfo,

    /// Definitions from _pico_table.
    table: TableCache,

    /// Definitions from _pico_index.
    index: IndexCache,

    /// Definitions from _pico_view.
    view: ViewCache,
}

impl CatalogCacheMutable {
    pub fn load(storage: &Catalog, my_raft_id: RaftId) -> Result<Self> {
        let mut this_instance = None;
        let mut this_replicaset = None;
        let mut this_tier = None;
        let mut default_tier_name = None;

        let mut instances_by_name = HashMap::default();
        let mut instance_name_by_uuid = HashMap::default();
        let mut replicasets_by_uuid = HashMap::default();
        let mut replicaset_uuid_by_name = HashMap::default();
        let mut tiers_by_name = HashMap::default();
        let mut service_routes = HashMap::default();
        let mut buckets = BucketsInfo::default();

        //
        // _pico_instance
        //

        let instances = storage.instances.all_instances()?;
        for instance in instances {
            let instance_name = instance.name.0.clone();

            if instance.raft_id == my_raft_id {
                this_instance = Some(instance.clone());
            }

            instance_name_by_uuid.insert(instance.uuid.clone(), instance_name.clone());
            instances_by_name.insert(instance_name, instance);
        }

        //
        // _pico_replicaset
        //

        let replicasets = storage.replicasets.iter()?;
        for replicaset in replicasets {
            let replicaset = replicaset?;
            let replicaset_uuid = replicaset.uuid.clone();
            if let Some(instance) = &this_instance {
                if replicaset_uuid == instance.replicaset_uuid {
                    this_replicaset = Some(replicaset.clone());
                }
            }

            buckets.handle_new_replicaset(&replicaset);

            let replicaset_name = replicaset.name.0.clone();
            replicaset_uuid_by_name.insert(replicaset_name, replicaset_uuid.clone());
            replicasets_by_uuid.insert(replicaset_uuid, replicaset);
        }

        //
        // _pico_tier
        //

        let tiers = storage.tiers.iter()?;
        for tier in tiers {
            let tier = tier?;
            if let Some(instance) = &this_instance {
                if tier.name == instance.tier {
                    this_tier = Some(tier.clone());
                }
            }
            if tier.is_default == Some(true) {
                default_tier_name = Some(tier.name.clone());
            }

            buckets.set_total_bucket_count(&tier.name, tier.bucket_count);
            tiers_by_name.insert(tier.name.clone(), tier);
        }

        //
        // _pico_service_route
        //

        let items = storage.service_route_table.iter()?;
        for item in items {
            let item = item?;
            service_routes
                .entry(item.plugin_name)
                .or_insert_with(HashMap::default)
                .entry(item.plugin_version)
                .or_insert_with(HashMap::default)
                .entry(item.service_name)
                .or_insert_with(HashMap::default)
                .insert(item.instance_name.into(), item.poison);
        }

        //
        // _pico_bucket
        //

        let items = storage.pico_bucket.iter()?;
        for item in items {
            buckets.handle_distribution_change(None, Some(item?));
        }

        //
        // _pico_resharding_state
        //

        // TODO

        //
        // end
        //

        Ok(Self {
            my_raft_id,
            this_instance: once_cell_from_option(this_instance),
            this_replicaset: once_cell_from_option(this_replicaset),
            this_tier: once_cell_from_option(this_tier),
            instances_by_name,
            instance_name_by_uuid,
            replicasets_by_uuid,
            replicaset_uuid_by_name,
            tiers_by_name,
            default_tier_name,
            service_routes,
            buckets,
            table: TableCache::load(storage)?,
            index: IndexCache::load(storage)?,
            view: ViewCache::load(storage)?,
        })
    }

    /// Returns an instance of the struct for use in tests.
    pub fn for_tests(my_raft_id: RaftId) -> Self {
        let mut res = Self::default();
        res.my_raft_id = my_raft_id;
        res
    }

    #[inline]
    pub fn table(&self, id: SpaceId) -> Option<&TableDef> {
        self.table.get(id)
    }

    #[inline]
    pub fn table_by_name(&self, name: &str) -> Option<&TableDef> {
        self.table.get_by_name(name)
    }

    #[inline]
    pub fn index(&self, table_id: SpaceId, id: IndexId) -> Option<&IndexDef> {
        self.index.get(table_id, id)
    }

    /// All definitions from `_pico_table`, in no particular order.
    #[inline]
    pub fn tables(&self) -> impl Iterator<Item = &TableDef> {
        self.table.by_id.values()
    }

    #[inline]
    pub fn index_by_name(&self, name: &str) -> Option<&IndexDef> {
        self.index.get_by_name(name)
    }

    #[inline]
    pub fn view(&self, id: ViewId) -> Option<&ViewDef> {
        self.view.get(id)
    }

    #[inline]
    pub fn view_by_name(&self, name: &str) -> Option<&ViewDef> {
        self.view.get_by_name(name)
    }

    /// Indexes of table `table_id` ordered by index id.
    #[inline]
    pub fn indexes_of(&self, table_id: SpaceId) -> impl Iterator<Item = &IndexDef> {
        self.index.of_table(table_id)
    }

    /// Return info about the currently running instance.
    ///
    /// This value should almost always be available. It may be `None` for a
    /// short period of time when an instance is booting up before it had time
    /// to apply the corresponding raft log entries.
    #[inline(always)]
    pub fn try_this_instance(&self) -> Option<&Instance> {
        self.this_instance.get()
    }

    #[inline(always)]
    pub fn this_instance(&self) -> &Instance {
        self.this_instance
            .get()
            .expect("should be known at this point")
    }

    #[inline(always)]
    pub fn all_instances(&self) -> impl Iterator<Item = &Instance> {
        self.instances_by_name.values()
    }

    pub fn instance_by_name(&self, name: &str) -> Result<&Instance> {
        let this_instance = self
            .this_instance
            .get()
            .expect("should be known at this point");
        if this_instance.name == name {
            return Ok(this_instance);
        }

        let Some(instance) = self.instances_by_name.get(name) else {
            return Err(Error::NoSuchInstance(IdOfInstance::Name(name.into())));
        };

        Ok(instance)
    }

    pub fn instance_by_uuid(&self, uuid: &str) -> Result<&Instance> {
        let this_instance = self
            .this_instance
            .get()
            .expect("should be known at this point");
        if this_instance.uuid == uuid {
            return Ok(this_instance);
        }

        let Some(name) = self.instance_name_by_uuid.get(uuid) else {
            return Err(Error::NoSuchInstance(IdOfInstance::Uuid(uuid.into())));
        };

        self.instance_by_name(name)
    }

    /// Return info about the replicaset of the currently running instance.
    ///
    /// This value should almost always be available. It may be `None` for a
    /// short period of time when an instance is booting up before it had time
    /// to apply the corresponding raft log entries.
    #[inline(always)]
    pub fn try_this_replicaset(&self) -> Option<&Replicaset> {
        self.this_replicaset.get()
    }

    #[inline(always)]
    pub fn this_replicaset(&self) -> &Replicaset {
        self.this_replicaset
            .get()
            .expect("should be known at this point")
    }

    #[inline(always)]
    pub fn all_replicasets(&self) -> impl Iterator<Item = &Replicaset> {
        self.replicasets_by_uuid.values()
    }

    #[inline]
    pub fn tier_replicasets<'a>(
        &'a self,
        tier_name: &'a str,
    ) -> impl Iterator<Item = &'a Replicaset> + use<'a> {
        self.all_replicasets()
            .filter(move |replicaset| replicaset.tier == tier_name)
    }

    pub fn replicaset_by_name(&self, name: &str) -> Result<&Replicaset> {
        if let Some(this_replicaset) = self.this_replicaset.get() {
            if this_replicaset.name == name {
                return Ok(this_replicaset);
            }
        }

        let Some(uuid) = self.replicaset_uuid_by_name.get(name) else {
            return Err(Error::NoSuchReplicaset {
                name: name.into(),
                id_is_uuid: false,
            });
        };

        self.replicaset_by_uuid(uuid)
    }

    pub fn replicaset_by_uuid(&self, uuid: &str) -> Result<&Replicaset> {
        if let Some(this_replicaset) = self.this_replicaset.get() {
            if this_replicaset.uuid == uuid {
                return Ok(this_replicaset);
            }
        }

        let Some(replicaset) = self.replicasets_by_uuid.get(uuid) else {
            return Err(Error::NoSuchReplicaset {
                name: uuid.into(),
                id_is_uuid: true,
            });
        };

        Ok(replicaset)
    }

    pub fn replicaset_uuid_by_name(&self, name: &str) -> Option<&SmolStr> {
        self.replicaset_uuid_by_name.get(name)
    }

    #[inline(always)]
    pub fn try_this_tier(&self) -> Option<&Tier> {
        self.this_tier.get()
    }

    #[inline(always)]
    pub fn this_tier(&self) -> &Tier {
        self.this_tier.get().expect("should be known at this point")
    }

    #[inline(always)]
    pub fn all_tiers(&self) -> impl Iterator<Item = &Tier> {
        self.tiers_by_name.values()
    }

    /// Default cluster tier.
    ///
    /// Picodata tries to ensure that the default tier is always known, but DML to `_pico_tier` can break this invariant.
    /// This function returns an `Option` to account for that situation
    #[inline(always)]
    pub fn default_tier_name(&self) -> Option<&SmolStr> {
        self.default_tier_name.as_ref()
    }

    pub fn tier_by_name(&self, name: &str) -> Result<&Tier> {
        if let Some(this_tier) = self.this_tier.get() {
            if this_tier.name == name {
                return Ok(this_tier);
            }
        }

        let Some(tier) = self.tiers_by_name.get(name) else {
            return Err(Error::NoSuchTier(name.into()));
        };

        Ok(tier)
    }

    #[inline]
    pub fn all_buckets_infos(&self) -> impl Iterator<Item = &TierBucketsInfo> {
        self.buckets.iter()
    }

    #[inline]
    pub fn buckets_info(&self, tier_name: &str) -> Result<&TierBucketsInfo> {
        let Some(info) = self.buckets.get(tier_name) else {
            return Err(Error::NoSuchTier(tier_name.into()));
        };

        Ok(info)
    }

    pub fn check_service_route(
        &self,
        plugin: &str,
        version: &str,
        service: &str,
        instance_name: &str,
    ) -> ServiceRouteCheck {
        let Some(is_poisoned) = self
            .service_routes
            .get(plugin)
            .and_then(|m| m.get(version))
            .and_then(|m| m.get(service))
            .and_then(|m| m.get(instance_name))
        else {
            return ServiceRouteCheck::ServiceNotEnabled;
        };

        if *is_poisoned {
            ServiceRouteCheck::RoutePoisoned
        } else {
            ServiceRouteCheck::Ok
        }
    }

    pub fn instances_running_service(
        &self,
        plugin: &str,
        version: &str,
        service: &str,
    ) -> impl Iterator<Item = &str> {
        // Is this code readable? Asking for a friend
        self.service_routes
            .get(plugin)
            .and_then(|m| m.get(version))
            .and_then(|m| m.get(service))
            .map(|m| m.iter())
            .into_iter()
            .flatten()
            .filter(|(_, &is_poisoned)| !is_poisoned)
            .map(|(i, _)| i.as_str())
    }

    fn update_instance(&mut self, old: Option<Instance>, new: Option<Instance>) {
        if let Some(new) = &new {
            if new.raft_id == self.my_raft_id {
                once_cell_replace(&mut self.this_instance, new.clone());
            }
        }

        match (old, new) {
            // Create new instance
            (None, Some(new)) => {
                let new_uuid = new.uuid.clone();
                let new_name = new.name.0.clone();

                let old_cached_name = self
                    .instance_name_by_uuid
                    .insert(new_uuid, new_name.clone());
                debug_assert_eq!(old_cached_name, None);

                let old_cached = self.instances_by_name.insert(new_name, new);
                debug_assert_eq!(old_cached, None);
            }

            // Update instance
            (Some(old), Some(new)) => {
                // XXX: if the primary key changes, this logic must be updated
                debug_assert_eq!(old.name, new.name, "instance name is the primary key");

                if old != new {
                    let new_uuid = new.uuid.clone();
                    let new_name = new.name.0.clone();

                    let same_uuid = (old.uuid == new_uuid);
                    if !same_uuid {
                        let old_cached_name = self
                            .instance_name_by_uuid
                            .insert(new_uuid, new_name.clone());
                        debug_assert!(old_cached_name.is_none());

                        // The new instance replaces the old one, so the old
                        // uuid -> name mapping should be removed
                        let old_cached = self.instance_name_by_uuid.remove(&old.uuid);
                        debug_assert!(old_cached.is_some());
                    }

                    let old_cached = self.instances_by_name.insert(new_name, new);
                    debug_assert_eq!(old_cached, Some(old));
                }
            }

            // Delete instance
            (Some(old), None) => {
                let old_cached_name = self.instance_name_by_uuid.remove(&old.uuid);
                debug_assert_eq!(old_cached_name.as_deref(), Some(&*old.name));

                let old_cached = self.instances_by_name.remove(&*old.name);
                debug_assert_eq!(old_cached, Some(old));
            }

            (None, None) => unreachable!(),
        }
    }

    fn update_replicaset(&mut self, old: Option<Replicaset>, new: Option<Replicaset>) {
        match (&new, self.this_instance.get()) {
            (Some(new), Some(this_instance)) if new.name == this_instance.replicaset_name => {
                once_cell_replace(&mut self.this_replicaset, new.clone());
            }
            _ => {}
        }

        match (old, new) {
            // Create new replicaset
            (None, Some(new)) => {
                let new_uuid = new.uuid.clone();
                let new_name = new.name.0.clone();

                self.buckets.handle_new_replicaset(&new);

                let old_cached_uuid = self
                    .replicaset_uuid_by_name
                    .insert(new_name, new_uuid.clone());
                debug_assert!(old_cached_uuid.is_none());

                let old_cached = self.replicasets_by_uuid.insert(new_uuid, new);
                debug_assert!(old_cached.is_none());
            }

            // Update replicaset
            (Some(old), Some(new)) => {
                // XXX: if the primary key changes, this logic must be updated
                debug_assert_eq!(old.name, new.name, "replicaset name is the primary key");

                if old != new {
                    let new_uuid = new.uuid.clone();
                    let new_name = new.name.0.clone();

                    let same_uuid = (old.uuid == new_uuid);
                    if !same_uuid {
                        let old_cached_uuid = self
                            .replicaset_uuid_by_name
                            .insert(new_name, new_uuid.clone());
                        debug_assert_eq!(old_cached_uuid.as_ref(), Some(&old.uuid));

                        // The new replicaset replaces the old one, so that one
                        // should be removed. This is needed because our cache
                        // stores replicasets by `uuid` (primary key of sorts),
                        // while in storage the primary key is `name`. Maybe we
                        // should change the primary key in storage to `uuid` as well
                        let old_cached = self.replicasets_by_uuid.remove(&old.uuid);
                        debug_assert!(old_cached.is_some());
                    }

                    let old_cached = self.replicasets_by_uuid.insert(new_uuid, new);
                    debug_assert_eq!(old_cached, same_uuid.then_some(old));
                }
            }

            // Delete replicaset
            (Some(old), None) => {
                let old_cached_uuid = self.replicaset_uuid_by_name.remove(&*old.name);
                debug_assert_eq!(old_cached_uuid.as_ref(), Some(&old.uuid));

                let old_cached = self.replicasets_by_uuid.remove(&old.uuid);
                debug_assert_eq!(old_cached, Some(old));
            }

            (None, None) => unreachable!(),
        }
    }

    fn update_tier(&mut self, old: Option<Tier>, new: Option<Tier>) {
        if let Some(new) = new {
            let new_name = new.name.clone();

            self.buckets
                .set_total_bucket_count(&new_name, new.bucket_count);

            if let Some(this_instance) = self.this_instance.get() {
                if new_name == this_instance.tier {
                    once_cell_replace(&mut self.this_tier, new.clone());
                }
            }

            if new.is_default == Some(true) {
                self.default_tier_name = Some(new.name.clone());
            }

            // Create new tier or update old tier
            let old_cached = self.tiers_by_name.insert(new_name, new);
            debug_assert_eq!(old_cached, old);
        } else if let Some(old) = old {
            // Delete tier
            if old.is_default == Some(true) {
                self.default_tier_name = None;
                crate::warn_or_panic!("default tier '{}' was removed", old.name);
            }

            let old_cached = self.tiers_by_name.remove(&old.name);
            debug_assert_eq!(old_cached.as_ref(), Some(&old));
        } else {
            unreachable!()
        }
    }

    fn update_service_route(
        &mut self,
        old: Option<ServiceRouteItem>,
        new: Option<ServiceRouteItem>,
    ) {
        if let Some(new) = new {
            // Create service route record or update an old one
            self.service_routes
                .entry(new.plugin_name)
                .or_default()
                .entry(new.plugin_version)
                .or_default()
                .entry(new.service_name)
                .or_default()
                .insert(new.instance_name.into(), new.poison);
        } else if let Some(old) = old {
            // Delete a service route record
            let _: Option<bool> = self
                .service_routes
                .get_mut(&old.plugin_name)
                .and_then(|m| m.get_mut(&old.plugin_version))
                .and_then(|m| m.get_mut(&old.service_name))
                .and_then(|m| m.remove(&*old.instance_name));
        } else {
            unreachable!()
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// miscellaneous
////////////////////////////////////////////////////////////////////////////////

/// Value of this type is returned from [`CatalogCacheMutable::check_service_route`].
pub enum ServiceRouteCheck {
    Ok,
    RoutePoisoned,
    ServiceNotEnabled,
}

#[inline(always)]
fn once_cell_from_option<T>(v: Option<T>) -> OnceCell<T>
where
    T: std::fmt::Debug,
{
    let res = OnceCell::new();
    if let Some(v) = v {
        res.set(v).expect("was empty");
    }
    res
}

fn once_cell<T>(v: T) -> OnceCell<T>
where
    T: std::fmt::Debug,
{
    once_cell_from_option(Some(v))
}

#[inline(always)]
fn once_cell_replace<T>(cell: &mut OnceCell<T>, new: T)
where
    T: std::fmt::Debug,
{
    if let Some(cell) = cell.get_mut() {
        *cell = new;
    } else {
        cell.set(new).expect("was empty");
    }
}

////////////////////////////////////////////////////////////////////////////////
// tests
////////////////////////////////////////////////////////////////////////////////

mod tests {
    use super::*;
    use crate::plugin::PluginIdentifier;
    use tarantool::tuple::RawBytes;

    #[::tarantool::test]
    fn test_check_route_to_instance() {
        let storage = Catalog::for_tests();
        let plugin = PluginIdentifier::new("plugin".into(), "version".into());
        let service = SmolStr::new("service");
        let instance = SmolStr::new("instance");
        let routing_item = ServiceRouteItem::new_healthy(instance.into(), &plugin, service);
        let _ = storage.service_route_table.put(&routing_item);

        let catalog_cache = CatalogCache::load(&storage, 1, "name", "uuid").unwrap();
        let topology_ref = catalog_cache.get();

        let actual_res = topology_ref.check_service_route(
            &plugin.name,
            &plugin.version,
            &routing_item.service_name,
            &routing_item.instance_name,
        );
        assert!(matches!(actual_res, ServiceRouteCheck::Ok));
    }
    fn table(id: SpaceId, name: &str, schema_version: u64) -> TableDef {
        TableDef {
            id,
            name: name.into(),
            schema_version,
            ..TableDef::for_tests()
        }
    }

    fn index(table_id: SpaceId, id: IndexId, name: &str) -> IndexDef {
        IndexDef {
            table_id,
            id,
            name: name.into(),
            ..IndexDef::for_tests()
        }
    }

    #[::tarantool::test]
    fn load_contains_system_tables() {
        let storage = Catalog::for_tests();
        let cache = CatalogCache::for_tests_from(&storage);

        let cached = cache.get();
        for (table, indexes) in crate::schema::system_table_definitions() {
            assert_eq!(cached.table(table.id), Some(&table));
            assert_eq!(cached.table_by_name(&table.name), Some(&table));
            for index in indexes {
                assert_eq!(cached.index(index.table_id, index.id), Some(&index));
                assert_eq!(cached.index_by_name(&index.name), Some(&index));
            }
        }
        drop(cached);
        assert_eq!(cache.find_mismatch(&storage).unwrap(), None);
    }

    /// Each instance of the cache is changed only by the writes passed to it,
    /// e.g. each pretend instance of the simulation has its own.
    #[::tarantool::test]
    fn caches_are_independent() {
        let storage = Catalog::for_tests();
        let written = CatalogCache::for_tests_from(&storage);
        let other = CatalogCache::for_tests_from(&storage);
        let id = 70006;

        let encoded = tarantool::msgpack::encode(&table(id, "catalog_cache_own", 1));
        let tuple = storage
            .pico_table
            .space
            .insert(RawBytes::new(&encoded))
            .unwrap();
        written.put_table(&tuple);
        assert!(written.get().table(id).is_some());
        assert!(other.get().table(id).is_none());
        assert_eq!(written.find_mismatch(&storage).unwrap(), None);

        storage.pico_table.space.delete(&[id]).unwrap();
        written.remove_table(id);
        assert_eq!(written.find_mismatch(&storage).unwrap(), None);
        assert_eq!(other.find_mismatch(&storage).unwrap(), None);
    }

    #[::tarantool::test]
    fn write_methods_update_cache() {
        use crate::traft::op::RenameMappingBuilder;
        use tarantool::index::{Part, SortOrder};
        use tarantool::space::{Field, FieldType};

        let storage = Catalog::for_tests();
        let cache = CatalogCache::for_tests_from(&storage);
        let cached_table = |id| cache.get().table(id).cloned();
        let id = 70001;
        let def = table(id, "catalog_cache_methods", 1);

        storage.pico_table.insert(&def, &cache).unwrap();
        assert_eq!(cached_table(id), Some(def.clone()));
        cache.assert_consistent(&storage);

        storage
            .pico_table
            .update_operable(id, false, &cache)
            .unwrap();
        assert!(!cached_table(id).unwrap().operable);
        cache.assert_consistent(&storage);

        (storage.pico_table.update_schema_version(id, 2, &cache)).unwrap();
        assert_eq!(cached_table(id).unwrap().schema_version, 2);
        cache.assert_consistent(&storage);

        (storage
            .pico_table
            .rename(id, "catalog_cache_renamed", &cache))
        .unwrap();
        assert!(cache.get().table_by_name("catalog_cache_methods").is_none());
        let renamed = cache
            .get()
            .table_by_name("catalog_cache_renamed")
            .map(|t| t.id);
        assert_eq!(renamed, Some(id));
        cache.assert_consistent(&storage);

        let format = vec![Field::from(("a", FieldType::Unsigned))];
        let renames = RenameMappingBuilder::new().build();
        (storage
            .pico_table
            .update_format(id, &format, &renames, &cache))
        .unwrap();
        assert_eq!(cached_table(id).unwrap().format, format);
        cache.assert_consistent(&storage);

        storage.pico_table.put(&def, &cache).unwrap();
        assert_eq!(cached_table(id), Some(def));
        cache.assert_consistent(&storage);

        // The ascending order is dropped when the row is encoded, so the stored
        // definition differs from the one passed in.
        let mut pk = index(id, 0, "catalog_cache_methods_pk");
        pk.parts = vec![Part {
            sort_order: Some(SortOrder::Asc),
            ..Part::field("a")
        }];
        storage.indexes.insert(&pk, &cache).unwrap();
        cache.assert_consistent(&storage);

        (storage.indexes.update_operable(id, 0, false, &cache)).unwrap();
        assert!(!cache.get().index(id, 0).unwrap().operable);
        cache.assert_consistent(&storage);

        (storage.indexes.update_schema_version(id, 0, 2, &cache)).unwrap();
        assert_eq!(cache.get().index(id, 0).unwrap().schema_version, 2);
        cache.assert_consistent(&storage);

        (storage
            .indexes
            .rename(id, 0, "catalog_cache_pk_renamed", &cache))
        .unwrap();
        assert!(cache
            .get()
            .index_by_name("catalog_cache_methods_pk")
            .is_none());
        assert!(cache
            .get()
            .index_by_name("catalog_cache_pk_renamed")
            .is_some());
        cache.assert_consistent(&storage);

        storage.indexes.put(&pk, &cache).unwrap();
        assert!(cache
            .get()
            .index_by_name("catalog_cache_methods_pk")
            .is_some());
        cache.assert_consistent(&storage);

        storage.indexes.delete(id, 0, &cache).unwrap();
        assert!(cache.get().index(id, 0).is_none());
        storage.pico_table.delete(id, &cache).unwrap();
        assert_eq!(cached_table(id), None);
        cache.assert_consistent(&storage);
    }

    #[::tarantool::test]
    fn writes_in_transaction() {
        use tarantool::transaction::transaction;

        let storage = Catalog::for_tests();
        let cache = CatalogCache::for_tests_from(&storage);
        let cached_table = |id| cache.get().table(id).cloned();
        let id = 70002;
        let taken_id = 70003;
        let missing_id = 70004;
        let def = table(id, "catalog_cache_txn", 1);
        storage.pico_table.insert(&def, &cache).unwrap();

        // The cache changes together with the table, before the commit.
        transaction(|| -> tarantool::Result<()> {
            storage.pico_table.update_operable(id, false, &cache)?;
            assert!(!cached_table(id).unwrap().operable);
            Ok(())
        })
        .unwrap();
        cache.assert_consistent(&storage);

        // A rejected write changes nothing, an earlier one stays.
        transaction(|| -> tarantool::Result<()> {
            storage.pico_table.update_schema_version(id, 7, &cache)?;
            let taken = table(taken_id, PicoTable::TABLE_NAME, 1);
            assert!(storage.pico_table.insert(&taken, &cache).is_err());
            Ok(())
        })
        .unwrap();
        assert_eq!(cached_table(id).unwrap().schema_version, 7);
        assert_eq!(cached_table(taken_id), None);
        cache.assert_consistent(&storage);

        // An update of a missing row changes nothing.
        (storage
            .pico_table
            .update_operable(missing_id, false, &cache))
        .unwrap();
        assert_eq!(cached_table(missing_id), None);

        storage.pico_table.delete(id, &cache).unwrap();
        cache.assert_consistent(&storage);
    }
}
