use crate::catalog_cache::CatalogCacheRef;
use crate::config::AlterSystemParameters;
use crate::config::PicodataConfig;
use crate::instance::InstanceName;
use crate::luamod::{lua_function, luamod};
use crate::pico_service::pico_service_password;
use crate::replicaset::{ReplicasetState, Weight};
use crate::rpc::ddl_apply::Response;
use crate::schema::PICO_SERVICE_USER_NAME;
use crate::sql::router;
use crate::storage::ToEntryIter as _;
use crate::storage::{SPACE_ID_INTERNAL_MAX, TABLE_ID_BUCKET};
use crate::tarantool::ListenConfig;
use crate::traft::error::Error as TraftError;
use crate::traft::error::Error;
use crate::traft::node;
use crate::traft::RaftId;
use crate::traft::Result;
use crate::traft::SystemConnectionType;
use ::tarantool::msgpack::ViaMsgpack;
use picodata_plugin::util::DisplayAsHexBytesLimitted;
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;
use sql::executor::engine::Sharding;
use std::cell::UnsafeCell;
use std::collections::HashMap;
use std::time::Duration;
use tarantool::define_str_enum;
use tarantool::error::BoxError;
use tarantool::index::Index;
use tarantool::space::Space;
use tarantool::space::SpaceId;
use tarantool::tlua;
use tarantool::tlua::Call;
use tarantool::tuple::Encode;
use tarantool::tuple::ToTupleBuffer;
use tarantool::tuple::Tuple;
use tlua::LuaTable;
use tlua::PushGuard;

/// Makes the `_bucket` system space "sync" if it's not already so.
pub fn make_bucket_space_sync() -> Result<()> {
    // `pico._make_bucket_space_sync` is defined in `src/vshard_helpers.lua`
    let f: tlua::LuaFunction<_> = lua_function("_make_bucket_space_sync")?;
    f.into_call::<()>()
        .map_err(|e| Error::Other(format!("pico._make_bucket_space_sync() failed: {e}").into()))?;

    Ok(())
}

/// Returns `true` if `vshard.storage.cfg` hasn't been called on this instance,
/// which means the whole `vshard.storage.*` API is unusable here: it raises a
/// `STORAGE_IS_DISABLED` lua error instead of doing anything.
///
/// Note that checking the `vshard` global alone is not enough:
/// `vshard.storage.cfg` is only called for the instance's own tier and only if
/// that tier has buckets, so on an instance of a tier with `bucket_count == 0`
/// (an arbiter tier) the `vshard` global is set while the storage is not
/// configured.
fn is_vshard_storage_not_configured() -> crate::traft::Result<bool> {
    crate::tarantool::eval("return vshard == nil or not vshard.storage.internal.is_configured")
        .map_err(TraftError::from)
}

fn is_rebalancing_in_progress() -> crate::traft::Result<bool> {
    crate::tarantool::eval("return vshard.storage.rebalancing_is_in_progress()")
        .map_err(TraftError::from)
}

fn enable_vshard_rebalancer() -> crate::traft::Result<()> {
    crate::tarantool::exec("vshard.storage.rebalancer_enable()").map_err(TraftError::from)
}

fn disable_vshard_rebalancer() -> crate::traft::Result<()> {
    crate::tarantool::exec("vshard.storage.rebalancer_disable()").map_err(TraftError::from)
}

fn is_rebalancer_here() -> crate::traft::Result<bool> {
    crate::tarantool::eval("return vshard.storage.internal.rebalancer_fiber ~= nil")
        .map_err(TraftError::from)
}

/// Enable the rebalancer if it's active on this instance.
pub(crate) fn enable_rebalancer() -> crate::traft::Result<()> {
    if is_vshard_storage_not_configured()? {
        return Ok(());
    }

    // There’s no need to verify the rebalancer fiber’s
    // presence — rebalancer_enable() is a no-op if the fiber isn’t active here.
    enable_vshard_rebalancer()?;

    Ok(())
}

/// Disable the rebalancer if it's active on this instance.
///
/// Return error if rebalancing is in progress or instance is not a replicaset leader.
pub(crate) fn disable_rebalancer() -> crate::traft::Result<()> {
    if is_vshard_storage_not_configured()? {
        return Ok(());
    }

    // Here we must check if the rebalancing fiber exists — the 'rebalancing in progress'
    // flag is only relevant for instances with an active rebalancer.
    if is_rebalancer_here()? {
        if is_rebalancing_in_progress()? {
            return Err(TraftError::other("Rebalancing is in progress"));
        }

        disable_vshard_rebalancer()?;
    }

    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DdlMapCallRwRes {
    pub uuid: SmolStr,
    pub response: Response,
}

/// This function **yields**
pub fn ddl_map_callrw<T>(
    tier: &str,
    function_name: &str,
    rpc_timeout: Duration,
    req: &T,
) -> Result<Vec<DdlMapCallRwRes>, Error>
where
    T: ToTupleBuffer + ?Sized,
{
    // `pico._ddl_map_callrw` is defined in `src/vshard_helpers.lua`
    let func = lua_function("_ddl_map_callrw")?;
    let args = Tuple::new(req)?;

    let res_raw = func
        .call_with_args::<HashMap<SmolStr, [ViaMsgpack<Response>; 1]>, _>((
            tier,
            rpc_timeout.as_secs_f64(),
            function_name,
            args,
        ))
        .map_err(|e| Error::from(tlua::LuaError::from(e)))?;
    let res = res_raw
        .into_iter()
        .map(|(uuid, response_arr)| {
            let [ViaMsgpack(response)] = response_arr;
            DdlMapCallRwRes { uuid, response }
        })
        .collect();
    Ok(res)
}

/// This function **never yields**
pub fn get_replicaset_priority_list(
    tier: &str,
    replicaset_uuid: &str,
) -> Result<Vec<InstanceName>, Error> {
    #[cfg(debug_assertions)]
    let _guard = tarantool::fiber::safety::NoYieldsGuard::new();

    // `pico._replicaset_priority_list` is defined in `src/vshard_helpers.lua`
    let func = lua_function("_replicaset_priority_list")?;
    let res = func.call_with_args((tier, replicaset_uuid));
    if res.is_err() {
        // Check if tier exists, return corresponding error in that case
        node::global()
            .expect("initilized by this point")
            .catalog_cache
            .get()
            .tier_by_name(tier)?;
    }
    res.map_err(|e| tlua::LuaError::from(e).into())
}

/// Returns the replicaset uuid and an array of replicas in descending priority
/// order.
///
/// This function **may yield** if vshard needs to update it's bucket mapping.
pub fn get_replicaset_uuid_by_bucket_id(tier: &str, bucket_id: u64) -> Result<SmolStr, Error> {
    let info = router::get_tier_info(tier)?;

    let max_bucket_id = info.bucket_count();
    if bucket_id < 1 || bucket_id > max_bucket_id {
        #[rustfmt::skip]
        return Err(Error::other(format!("invalid bucket id: must be within 1..{max_bucket_id}, got {bucket_id}")));
    }

    // `pico._replicaset_uuid_by_bucket_id` is defined in `src/vshard_helpers.lua`
    let func = lua_function("_replicaset_uuid_by_bucket_id")?;
    let res = func.call_with_args((tier, bucket_id));
    if res.is_err() {
        // Check if tier exists, return corresponding error in that case
        node::global()
            .expect("initilized by this point")
            .catalog_cache
            .get()
            .tier_by_name(tier)?;
    }
    res.map_err(|e| tlua::LuaError::from(e).into())
}

////////////////////////////////////////////////////////////////////////////////
// VshardConfig
////////////////////////////////////////////////////////////////////////////////

/// See `cfg_template` in `vshard/vshard/cfg.lua`
#[rustfmt::skip]
#[derive(serde::Serialize, serde::Deserialize)]
#[derive(Default, Clone, Debug, PartialEq, tlua::PushInto, tlua::Push, tlua::LuaRead)]
pub struct VshardConfig {
    pub sharding: HashMap<SmolStr, ReplicasetSpec>,

    /// Mode of operation for the vshard discovery fiber.
    discovery_mode: DiscoveryMode,

    /// Mode of operation for the vshard rebalancer fiber.
    rebalancer_mode: RebalancerMode,

    /// Id of system table `_bucket`.
    space_bucket_id: SpaceId,

    /// Total number of virtual buckets on each tier.
    bucket_count: u64,

    /// Timeout value used when sending health check RPCs between replicas.
    ///
    /// Default in vshard is `5` seconds.
    failover_ping_timeout: f64,

    /// The period in seconds with which replicas are sending each other health checks.
    ///
    /// Default in vshard is `1` second.
    failover_interval: f64,

    /// If set to `manual` vshard will not call box.cfg when being reconfigured,
    /// which is what we want.
    box_cfg_mode: BoxCfgMode,

    /// Passed to net.box. If `true` then net.box will fetch the schema upon
    /// connection. We don't need that.
    connection_fetch_schema: bool,

    /// This field is different for each instance, so we don't set it when
    /// generating the common config.
    #[serde(skip_serializing_if="Option::is_none")]
    #[serde(default)]
    pub listen: Option<ListenConfig>,

    /// When this is enabled, the vshard can use primary key as shard index
    /// in addition to the "shard_index" parameter.
    #[serde(skip_serializing_if="Option::is_none")]
    #[serde(default)]
    pub use_pk_as_shard_index: Option<bool>,

    /// Upper limit for internal space IDs - prevents internal spaces
    /// from being sharded when numeric shard_index used.
    #[serde(skip_serializing_if="Option::is_none")]
    #[serde(default)]
    pub max_internal_space_id: Option<u32>,
}

const VSHARD_FAILOVER_INTERVAL: f64 = 10.0;

define_str_enum! {
    #[derive(Default)]
    pub enum BoxCfgMode {
        #[default]
        Auto = "auto",
        Manual = "manual",
    }
}

#[rustfmt::skip]
#[derive(serde::Serialize, serde::Deserialize)]
#[derive(Default, Clone, Debug, PartialEq, tlua::PushInto, tlua::Push, tlua::LuaRead)]
pub struct ReplicasetSpec {
    name: SmolStr,
    replicas: HashMap<SmolStr, ReplicaSpec>,
    weight: Option<Weight>,
}

#[rustfmt::skip]
#[derive(serde::Serialize, serde::Deserialize)]
#[derive(Default, Clone, Debug, PartialEq, tlua::PushInto, tlua::Push, tlua::LuaRead)]
pub struct ReplicaSpec {
    uri: ListenConfig,
    name: SmolStr,
    master: bool,
}

tarantool::define_str_enum! {
    /// Specifies the mode of operation for the bucket discovery fiber of vshard
    /// router.
    ///
    /// See [`vshard.router.discovery_set`] for more details.
    ///
    /// [`vshard.router.discovery_set`]: https://www.tarantool.io/en/doc/latest/reference/reference_rock/vshard/vshard_router/#router-api-discovery-set
    #[derive(Default)]
    pub enum DiscoveryMode {
        Off = "off",
        #[default]
        On = "on",
        Once = "once",
    }
}

tarantool::define_str_enum! {
    /// Specifies the mode of operation for the bucket rebalancer fiber of vshard storage.
    ///
    /// See also code in "vshard/cfg.lua".
    #[derive(Default)]
    pub enum RebalancerMode {
        /// Means that the rebalancer service location is chosen automatically
        /// among all master instances in the cluster. Excluding those which
        /// have `rebalancer = false` on them or on their replicaset. If there
        /// are any `rebalancer = true`, then this mode works the same as
        /// `'manual'`.
        #[default]
        Auto = "auto",

        /// The rebalancer will run only if there is at least one `rebalancer =
        /// true` in the config. And only on the given instance / replicaset
        /// (depending on at which level the flag was specified - for a specific
        /// instance or for a whole replicaset).
        Manual = "manual",

        /// The rebalancer will not run anywhere, regardless of all
        /// the `rebalancer = true/false` specified in the config.
        Off = "off",
    }
}

impl VshardConfig {
    pub fn from_storage(
        node: &node::Node,
        tier_name: &str,
        bucket_count: u64,
    ) -> Result<Self, Error> {
        let topology = node.catalog_cache.get();
        let db_config = node.alter_system_parameters.borrow();
        let mut peer_addresses = HashMap::new();
        for peer in node.storage.peer_addresses.iter()? {
            let peer = peer?;
            if peer.connection_type.as_system() != Some(SystemConnectionType::Iproto) {
                continue;
            }

            peer_addresses.insert(peer.raft_id, peer.address);
        }

        let result = Self::new(
            topology,
            &db_config,
            &peer_addresses,
            tier_name,
            bucket_count,
        );
        Ok(result)
    }

    pub fn new(
        topology: CatalogCacheRef,
        db_config: &AlterSystemParameters,
        peer_addresses: &HashMap<RaftId, SmolStr>,
        tier_name: &str,
        bucket_count: u64,
    ) -> Self {
        let mut sharding: HashMap<SmolStr, ReplicasetSpec> = HashMap::new();
        for peer in topology.all_instances() {
            if !peer.may_respond() || peer.tier != tier_name {
                continue;
            }
            let Some(address) = peer_addresses.get(&peer.raft_id) else {
                crate::tlog!(Warning, "skipping instance: address not found for peer";
                    "raft_id" => peer.raft_id,
                );
                continue;
            };
            let Ok(r) = topology.replicaset_by_name(&peer.replicaset_name) else {
                crate::tlog!(Debug, "skipping instance: replicaset not initialized yet";
                    "instance_name" => %peer.name,
                );
                continue;
            };

            // In a sync tier a replicaset which hasn't gathered its replication
            // factor may have no synchro quorum, see `synchro_quorum`. Its
            // master can't configure the vshard storage then: that runs vshard
            // DDL (creation of `_bucket`), which waits for the quorum forever,
            // because the system spaces are synchronous. So it has no master
            // in the config until it's Ready. A replicaset being expelled keeps
            // its master: its buckets are sent away from it.
            //
            // In an async tier the quorum is the majority of the members the
            // replicaset has, so it's never out of reach because of that.
            let synchronous_replication = db_config.replication_mode(&r.tier).is_sync();
            let is_master = (!synchronous_replication
                || r.state == ReplicasetState::Ready
                || r.state == ReplicasetState::ToBeExpelled)
                && Some(&peer.name) == r.effective_master_name();

            let replicaset = sharding
                .entry(peer.replicaset_uuid.clone())
                .or_insert_with(|| ReplicasetSpec {
                    name: r.name.clone().into(),
                    weight: Some(r.weight),
                    ..Default::default()
                });

            let tls_config = &PicodataConfig::get().instance.iproto.tls;
            replicaset.replicas.insert(
                peer.uuid.clone(),
                ReplicaSpec {
                    uri: ListenConfig::new(
                        format!("{PICO_SERVICE_USER_NAME}@{address}"),
                        tls_config,
                    ),
                    master: is_master,
                    name: peer.name.clone().into(),
                },
            );
        }

        let rebalancer_mode = if db_config.experimental_sharding_implementation(tier_name) {
            // This tier is managed via a different sharding implementation
            RebalancerMode::Off
        } else {
            RebalancerMode::Auto
        };

        Self {
            listen: None,
            sharding,
            discovery_mode: DiscoveryMode::On,
            rebalancer_mode,
            space_bucket_id: TABLE_ID_BUCKET,
            failover_ping_timeout: VSHARD_FAILOVER_INTERVAL,
            failover_interval: VSHARD_FAILOVER_INTERVAL,
            // We don't need vshard to be calling box.cfg() for us,
            // governor always calls proc_replication before proc_sharding.
            box_cfg_mode: BoxCfgMode::Manual,
            // We don't need vshard net.box connections to have up-to-date schema definitions
            connection_fetch_schema: false,
            bucket_count,
            use_pk_as_shard_index: Some(true),
            max_internal_space_id: Some(SPACE_ID_INTERNAL_MAX),
        }
    }

    /// Set the `pico_service` password in the uris of all the replicas in this
    /// config. This is needed, because currently we store this config in a
    /// global table, but we don't want to store the passwords in plain text, so
    /// we only set them after the config is deserialized and before the config
    /// is applied.
    pub fn set_password_in_uris(&mut self) {
        let password = pico_service_password();

        for replicaset in self.sharding.values_mut() {
            for replica in replicaset.replicas.values_mut() {
                // FIXME: this is kinda stupid, we could as easily store the
                // username and address in separate fields, or even not store
                // the username at all, because it's always `pico_service`,
                // but this also works... for now.
                let Some((username, address)) = replica.uri.uri.split_once('@') else {
                    continue;
                };
                if username != PICO_SERVICE_USER_NAME {
                    continue;
                }
                replica.uri.uri = format!("{username}:{password}@{address}");
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// space _bucket handling
////////////////////////////////////////////////////////////////////////////////

pub const SPACE_BUCKET: Space = unsafe { Space::from_id_unchecked(TABLE_ID_BUCKET) };

/// The non-unique `status` index of `_bucket`, see `vshard/storage/schema.lua`.
pub const INDEX_BUCKET_STATUS: Index = unsafe { Index::from_ids_unchecked(TABLE_ID_BUCKET, 1) };

////////////////////////////////////////////////////////////////////////////////
// VshardBucketRecord
////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct VshardBucketRecord {
    pub bucket_id: u64,
    pub state: VshardBucketState,
    /// Vshard doesn't store the last field in case `peer` is not needed.
    /// serde(default) allows us to deserialize tuples with just 2 first fields.
    #[serde(default)]
    pub peer: Option<SmolStr>,
}

impl Encode for VshardBucketRecord {}

impl VshardBucketRecord {
    pub fn new(bucket_id: u64, state: VshardBucketState, peer: Option<SmolStr>) -> Self {
        Self {
            bucket_id,
            state,
            peer,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// VshardBucketState
////////////////////////////////////////////////////////////////////////////////

tarantool::define_str_enum! {
    pub enum VshardBucketState {
        Active = "active",
        Pinned = "pinned",
        Sending = "sending",
        Sent = "sent",
        Receiving = "receiving",
        Garbage = "garbage",
    }
}

impl VshardBucketState {
    /// Ported from `vshard/storage/init.lua` `bucket_status_is_writable`
    pub fn is_writable(&self) -> bool {
        matches!(self, Self::Active | Self::Pinned)
    }

    /// Ported from `vshard/storage/init.lua` `bucket_status_is_readable`
    pub fn is_readable(&self) -> bool {
        self.is_writable() || self == &Self::Sending
    }

    /// Ported from `vshard/storage/init.lua` `bucket_status_is_transfer_in_progress`
    pub fn is_transfer_in_progress(&self) -> bool {
        matches!(self, Self::Sending | Self::Receiving)
    }
}

////////////////////////////////////////////////////////////////////////////////
// VshardErrorCode
////////////////////////////////////////////////////////////////////////////////

/// Copied from `vshard/vshard/error.lua`
pub enum VshardErrorCode {
    /// msg = 'Cannot perform action with bucket %d, reason: %s'
    WrongBucket = 1,
    /// msg = 'Replica %s is not a master for replicaset %s anymore'
    NonMaster = 2,
    /// msg = 'Bucket %d already exists'
    BucketAlreadyExists = 3,
    /// msg = 'Replicaset %s not found'
    NoSuchReplicaset = 4,
    /// msg = 'Cannot move: bucket %d is already on replicaset %s'
    MoveToSelf = 5,
    /// msg = 'Master is not configured for replicaset %s'
    MissingMaster = 6,
    /// msg = 'Bucket %d is transferring to replicaset %s'
    TransferIsInProgress = 7,
    /// msg = 'There is no active replicas in replicaset %s'
    UnreachableReplicaset = 8,
    /// msg = 'Bucket %d cannot be found. Is rebalancing in progress?'
    NoRouteToBucket = 9,
    /// msg = 'Cluster is already bootstrapped'
    NonEmpty = 10,
    /// msg = 'Master of replicaset %s is unreachable: %s'
    UnreachableMaster = 11,
    /// msg = 'Replica is out of sync'
    OutOfSync = 12,
    /// msg = 'High replication lag: %f'
    HighReplicationLag = 13,
    /// msg = "Replica %s isn't active"
    UnreachableReplica = 14,
    /// msg = 'Only one replica is active'
    LowRedundancy = 15,
    /// msg = 'Sending and receiving buckets at same time is not allowed'
    InvalidRebalancing = 16,
    /// msg = 'A current read replica in replicaset %s is not optimal'
    SuboptimalReplica = 17,
    /// msg = '%d buckets are not discovered'
    UnknownBuckets = 18,
    /// msg = 'Replicaset is locked'
    ReplicasetIsLocked = 19,
    /// msg = 'Object is outdated after module reload/reconfigure. Use new instance.'
    ObjectIsOutdated = 20,
    /// msg = 'Router with name %s already exists'
    RouterAlreadyExists = 21,
    /// msg = 'Bucket %d is locked'
    BucketIsLocked = 22,
    /// msg = 'Invalid configuration: %s'
    InvalidCfg = 23,
    /// msg = 'Bucket %d is pinned'
    BucketIsPinned = 24,
    /// msg = 'Too many receiving buckets at once, please, throttle'
    TooManyReceiving = 25,
    /// msg = 'Storage is referenced'
    StorageIsReferenced = 26,
    /// msg = 'Can not add a storage ref: %s'
    StorageRefAdd = 27,
    /// msg = 'Can not use a storage ref: %s'
    StorageRefUse = 28,
    /// msg = 'Can not delete a storage ref: %s'
    StorageRefDel = 29,
    /// msg = 'Can not receive the bucket %s data in space "%s" at tuple %s: %s'
    BucketRecvDataError = 30,
    /// msg = 'Replicaset %s is in backoff, can\'t take requests right now. Last error was %s'
    ReplicasetInBackoff = 32,
    /// msg = 'Storage is disabled: %s'
    StorageIsDisabled = 33,
    /// msg = 'Bucket %d is corrupted: %s'
    /// -- That is similar to WRONG_BUCKET, but the latter is not critical. It
    /// -- usually can be retried. Corruption is a critical error, it requires
    /// -- more attention.
    BucketIsCorrupted = 34,
    /// msg = 'Router is disabled: %s'
    RouterIsDisabled = 35,
    /// msg = 'Error during bucket GC: %s'
    BucketGcError = 36,
    /// msg = 'Configuration of the storage is in progress'
    StorageCfgIsInProgress = 37,
    /// msg = 'Configuration of the router with name %s is in progress'
    RouterCfgIsInProgress = 38,
    /// msg = 'Bucket %s update is invalid: %s'
    BucketInvalidUpdate = 39,
    /// msg = 'Handshake with %s have not been completed yet'
    VhandshakeNotComplete = 40,
    /// msg = 'Mismatch server name: expected "%s", but got "%s"'
    InstanceNameMismatch = 41,
}

////////////////////////////////////////////////////////////////////////////////
// lua helpers
////////////////////////////////////////////////////////////////////////////////

pub fn init_lua_helpers() {
    let lua = tarantool::lua_state();

    () = tlua::LuaFunction::load_file_contents(
        &lua,
        include_str!("vshard_helpers.lua"),
        "src/vshard_helpers.lua",
    )
    .expect("loading a file known at compile time")
    .into_call()
    .expect("loading a file known at compile time");

    // Must be called after vshard storage module is loaded
    init_bucket_ref_ctypeid();

    let default_sched_move_quota: u32 = lua
        .eval("return require('vshard.consts').DEFAULT_SCHED_MOVE_QUOTA")
        .unwrap();
    if default_sched_move_quota != 1 {
        // We rely on this assumtion in sched_is_move_started
        crate::warn_or_panic!(
            "vshard.consts.DEFAULT_SCHED_MOVE_QUOTA is not 1, rebalancing is likely broken!"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////
// bucket_ref handling
////////////////////////////////////////////////////////////////////////////////

pub type LuaBucketRefsTable =
    LuaTable<PushGuard<LuaTable<PushGuard<LuaTable<PushGuard<tlua::LuaThread>>>>>>;

pub fn get_bucket_refs() -> Result<LuaBucketRefsTable, Error> {
    let pico = luamod()?;

    // `pico._vshard_storage_internal` is defined in `src/vshard_helpers.lua`
    let Ok(t) = pico.into_get("_vshard_storage_internal") else {
        return Err(Error::other(
            "cannot find vshard.storage.internal.bucket_refs",
        ));
    };
    let lstorage: tlua::LuaTable<_> = t;

    let Ok(t) = lstorage.into_get("bucket_refs") else {
        return Err(Error::other(
            "cannot find vshard.storage.internal.bucket_refs",
        ));
    };
    let bucket_refs: tlua::LuaTable<_> = t;

    Ok(bucket_refs)
}

pub fn get_bucket_ref(bucket_refs: &LuaBucketRefsTable, bucket_id: u64) -> Option<BucketRef> {
    let Some(t) = bucket_refs.get(bucket_id) else {
        // No bucket_ref for this bucket_id
        return None;
    };

    let cdata: tlua::CDataOnStack<_> = t;
    let Some(v) = cdata.try_downcast() else {
        let expected = <BucketRef as tlua::AsCData>::ctypeid();
        let actual = cdata.ctypeid();
        let data = DisplayAsHexBytesLimitted(cdata.data());
        panic!("ctypeid mismatch {expected} expected, got {actual} ({data})");
    };
    let bucket_ref: BucketRef = *v;

    Some(bucket_ref)
}

pub fn bucket_generation_wait(timeout: Duration) -> Result<()> {
    let pico = luamod()?;

    // `pico._vshard_storage_internal` is defined in `src/vshard_helpers.lua`
    let Ok(t) = pico.into_get("_vshard_storage_internal") else {
        return Err(Error::other("cannot find vshard.storage.internal"));
    };
    let lstorage: tlua::LuaTable<_> = t;

    let Ok(t) = lstorage.into_get("bucket_generation_wait") else {
        return Err(Error::other(
            "cannot find vshard.storage.internal.bucket_generation_wait",
        ));
    };
    let bucket_generation_wait: tlua::Callable<_> = t;

    if let Err(e) = bucket_generation_wait.call_with::<_, ()>(timeout.as_secs_f64()) {
        return Err(Error::other(format!(
            "failed to call `vshard.storage.internal.bucket_generation_wait()`: {e}"
        )));
    }

    Ok(())
}

////////////////////////////////////////////////////////////////////////////////
// BucketRef
////////////////////////////////////////////////////////////////////////////////

/// This is a copy of `struct bucket_ref` definition from `vshard/storage/init.lua`.
#[repr(C)]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BucketRef {
    pub ro: u32,
    pub rw: u32,
    pub rw_lock: bool,
    pub ro_lock: bool,
}

impl BucketRef {
    /// Check if bucket can transition into the new `state` if it has references
    /// described by `self`.
    ///
    /// Logic is taken from `bucket_prepare_update` from `vshard/storage/init.lua`.
    pub fn allows_state(&self, state: VshardBucketState) -> bool {
        match state {
            VshardBucketState::Active | VshardBucketState::Pinned => true,
            VshardBucketState::Sending | VshardBucketState::Sent => self.rw == 0,
            VshardBucketState::Receiving | VshardBucketState::Garbage => {
                self.rw == 0 && self.ro == 0
            }
        }
    }
}

static mut BUCKET_REF_CTYPEID: Option<u32> = None;

pub fn init_bucket_ref_ctypeid() {
    use tlua::AsLua;
    let lua = tarantool::lua_state();
    // SAFETY: safe because lua state is valid
    let bucket_ref_ctypeid =
        unsafe { tlua::ffi::luaL_ctypeid(lua.as_lua(), c"struct bucket_ref".as_ptr()) };

    // SAFETY: safe because we only call this from tx thread
    unsafe {
        BUCKET_REF_CTYPEID = Some(bucket_ref_ctypeid);
    }
}

unsafe impl tlua::AsCData for BucketRef {
    // SAFETY: safe because we only call this from tx thread
    fn ctypeid() -> tlua::ffi::CTypeID {
        let res = unsafe { BUCKET_REF_CTYPEID };
        res.expect("must be initialized before this is called")
    }
}

////////////////////////////////////////////////////////////////////////////////
// vshard move_ref handling
////////////////////////////////////////////////////////////////////////////////

/// Where we stand in vshard's bucket move scheduler, which shares the storage's
/// time between moves and storage refs (`vshard/storage/sched.lua`).
///
/// The middle state is what makes the loop's dealings with the scheduler
/// state driven like everything else it does. Waiting for a move's turn can
/// take as long as the longest outstanding storage ref, and the loop cannot sit
/// inside one blocking call for that; so it waits in slices, and between them it
/// is [`MoveState::Enqueued`] — still in the queue, not yet moving, free to
/// re-decide whether it still wants to move at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MoveState {
    /// Not moving and not waiting to.
    None,
    /// Waiting for a turn: the storage refs which were out when we asked have
    /// not all been dropped yet.
    Enqueued,
    /// Moving. Storage refs are blocked until [`sched_move_end`].
    Started,
}

pub fn sched_move_state() -> Result<MoveState> {
    let lua = tarantool::lua_state();
    let pico: tlua::LuaTable<_> = lua
        .get("pico")
        .ok_or_else(|| Error::other("pico lua module disappeared"))?;

    // `pico._sched_move_state` is defined in `src/vshard_helpers.lua`
    let func: tlua::LuaFunction<_> = pico.try_get("_sched_move_state")?;
    let res = func.call();
    let (res, e): (String, Option<BoxError>) = res.map_err(Error::from)?;
    if let Some(e) = e {
        return Err(e.into());
    }

    match &*res {
        "none" => Ok(MoveState::None),
        "enqueued" => Ok(MoveState::Enqueued),
        "started" => Ok(MoveState::Started),
        other => Err(Error::other(format!("unknown vshard move state {other:?}"))),
    }
}

static mut BUCKET_SEND_STARTED: bool = false;

/// Enqueue for vshard's move_ref and wait for our turn.
///
/// Returns an error if `timeout` is exceeded before our turn. Note that in that
/// case we are still in the queue and the caller must later call
/// [`sched_move_dequeue`].
pub fn sched_move_enqueue_and_wait(timeout: Duration) -> Result<()> {
    // `pico._sched_move_enqueue` is defined in `src/vshard_helpers.lua`
    let func = lua_function("_sched_move_enqueue")?;
    let res: std::result::Result<(), tlua::LuaError> = func.call();
    res.map_err(Error::from)?;

    // `pico._sched_move_wait` is defined in `src/vshard_helpers.lua`
    let func = lua_function("_sched_move_wait")?;
    let res = func.call_with_args(timeout.as_secs_f32());
    let move_count: i32 = res.map_err(|e| Error::from(tlua::LuaError::from(e)))?;

    if move_count == 0 {
        // Our turn didn't come in time. The caller should reassess.
        return Err(Error::timeout());
    }

    crate::tlog!(Info, "resharding move start");
    debug_assert_eq!(move_count, 1, "{move_count}");

    // SAFETY: only called from tx thread
    unsafe { debug_assert!(!BUCKET_SEND_STARTED) };
    // SAFETY: only called from tx thread
    unsafe { BUCKET_SEND_STARTED = true };

    Ok(())
}

/// Give up a place in the move queue without having moved anything. The
/// counterpart of [`sched_move_end`] for a move which never started.
pub fn sched_move_dequeue() -> Result<()> {
    crate::tlog!(Info, "resharding move dequeue");

    // `pico._sched_move_dequeue` is defined in `src/vshard_helpers.lua`
    let func = lua_function("_sched_move_dequeue")?;
    let res = func.call();
    let move_count: u64 = res.map_err(Error::from)?;

    assert_eq!(move_count, 0);

    // SAFETY: only called from tx thread
    unsafe { debug_assert!(!BUCKET_SEND_STARTED) };

    Ok(())
}

/// End the successfully acquired move turn.
pub fn sched_move_end() -> Result<()> {
    crate::tlog!(Info, "resharding move end");

    // `pico._sched_move_end` is defined in `src/vshard_helpers.lua`
    let func = lua_function("_sched_move_end")?;
    let res = func.call();
    let (move_count, e): (u64, Option<BoxError>) = res.map_err(Error::from)?;
    if let Some(e) = e {
        return Err(e.into());
    }

    assert_eq!(move_count, 0);

    // SAFETY: only called from tx thread
    unsafe { debug_assert!(BUCKET_SEND_STARTED) };
    // SAFETY: only called from tx thread
    unsafe { BUCKET_SEND_STARTED = false };

    Ok(())
}

////////////////////////////////////////////////////////////////////////////////
// SchedState
////////////////////////////////////////////////////////////////////////////////

/// The numbers of the vshard storage scheduler, which decides whether storage
/// refs or bucket moves go now.
///
/// vshard keeps them in this struct instead of a Lua table, so that SQL takes
/// and releases a storage ref without calling Lua. This is a copy of `struct
/// vshard_sched_state` from `vshard/storage/sched.lua`, the fields are
/// described there. `sched_state_is_shared_with_vshard` checks that both agree.
#[repr(C)]
#[derive(Debug)]
pub struct SchedState {
    pub ref_count: f64,
    pub ref_queue: f64,
    pub ref_strike: f64,
    pub ref_quota: f64,
    pub move_count: f64,
    pub move_queue: f64,
    pub move_strike: f64,
    pub move_quota: f64,
    /// Whether all the buckets of the storage are writable: 1 yes, 0 no,
    /// -1 unknown.
    pub all_rw: f64,
}

struct SchedStateCell(UnsafeCell<SchedState>);

// SAFETY: the state is used only in the TX thread.
unsafe impl Sync for SchedStateCell {}

static SCHED_STATE: SchedStateCell = SchedStateCell(UnsafeCell::new(SchedState {
    ref_count: 0.0,
    ref_queue: 0.0,
    ref_strike: 0.0,
    ref_quota: 0.0,
    move_count: 0.0,
    move_queue: 0.0,
    move_strike: 0.0,
    move_quota: 0.0,
    all_rw: -1.0,
}));

/// The scheduler state shared with vshard. Lua writes it too, so access the
/// fields one at a time through the pointer, in the TX thread, and never keep
/// a reference to the struct across a call into Lua.
#[inline(always)]
pub fn sched_state() -> *mut SchedState {
    SCHED_STATE.0.get()
}

/// `vshard/storage/sched.lua` takes its state from here.
#[no_mangle]
pub extern "C" fn pico_vshard_sched_state() -> *mut SchedState {
    sched_state()
}

#[no_mangle]
pub extern "C" fn pico_vshard_sched_state_size() -> usize {
    std::mem::size_of::<SchedState>()
}

////////////////////////////////////////////////////////////////////////////////
// vshard discovery handling
////////////////////////////////////////////////////////////////////////////////

/// Wait for vshard router discovery to complete on the local instance.
/// This ensures route_map is up-to-date before bumping the bucket state version.
pub fn wait_router_discovery_complete(tier_name: &str, timeout: Duration) -> Result<()> {
    // `pico.wait_router_discovery_complete` is defined in `src/vshard_helpers.lua`
    let f: tlua::LuaFunction<_> = lua_function("wait_router_discovery_complete")?;
    let finished: bool = f
        .into_call_with((tier_name, timeout.as_secs_f64()))
        .map_err(|e| Error::Other(format!("discovery wait failed: {e}").into()))?;

    if !finished {
        return Err(Error::timeout());
    }

    Ok(())
}

mod tarantool_tests {
    use super::*;
    use std::mem::offset_of;

    #[tarantool::test]
    fn sched_state_is_shared_with_vshard() {
        crate::preload_vshard();
        // Without the exports vshard would make a struct of its own, and every
        // SQL query would take the storage ref through Lua.
        let (address, size): (f64, f64) = crate::tarantool::eval(
            "local ffi = require('ffi')
            local sched = require('vshard.storage.sched')
            return tonumber(ffi.cast('uintptr_t', sched.state)),
                ffi.sizeof('struct vshard_sched_state')",
        )
        .unwrap();
        assert_eq!(address as usize, sched_state() as usize);
        assert_eq!(size as usize, std::mem::size_of::<SchedState>());

        // The same size could still hide two swapped fields.
        let offsets: Vec<f64> = crate::tarantool::eval(
            "local ffi = require('ffi')
            local offsets = {}
            for _, field in ipairs({'ref_count', 'ref_queue', 'ref_strike',
                    'ref_quota', 'move_count', 'move_queue', 'move_strike',
                    'move_quota', 'all_rw'}) do
                table.insert(offsets, ffi.offsetof('struct vshard_sched_state', field))
            end
            return offsets",
        )
        .unwrap();
        let expected = [
            offset_of!(SchedState, ref_count),
            offset_of!(SchedState, ref_queue),
            offset_of!(SchedState, ref_strike),
            offset_of!(SchedState, ref_quota),
            offset_of!(SchedState, move_count),
            offset_of!(SchedState, move_queue),
            offset_of!(SchedState, move_strike),
            offset_of!(SchedState, move_quota),
            offset_of!(SchedState, all_rw),
        ];
        let offsets: Vec<usize> = offsets.into_iter().map(|o| o as usize).collect();
        assert_eq!(offsets, expected);
    }
}
