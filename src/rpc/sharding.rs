use crate::catalog::pico_bucket::BucketIdRange;
use crate::config::PicodataConfig;
use crate::governor::plan::get_first_ready_replicaset_in_tier;
use crate::resharder::receiver::proc_resharding_confirm_active_impl;
use crate::resharder::receiver::proc_resharding_confirm_no_read_refs_impl;
use crate::resharder::ReshardingStatus;
use crate::storage::ToEntryIter;
use crate::storage::TABLE_ID_BUCKET;
use crate::tlog;
use crate::traft::error::Error;
use crate::traft::Result;
use crate::traft::{node, RaftIndex, RaftTerm};
use crate::vshard::VshardErrorCode;
use crate::vshard::{ReplicasetSpec, VshardConfig};
use smol_str::SmolStr;
use std::cell::Cell;
use std::collections::HashMap;
use std::time::Duration;
use tarantool::error::BoxError;
use tarantool::fiber;
use tarantool::index::IteratorType;
use tarantool::space::Space;
use tarantool::tlua;

thread_local! {
    static VSHARD_CONFIGURED: Cell<bool> = Cell::default();
    static VSHARD_CONFIGURED_COND: fiber::Cond = fiber::Cond::new();
}

/// Wait until `proc_sharding` has configured vshard storage.
/// Returns `true` if configured, `false` on timeout.
/// After the first `proc_sharding` call, this is a single `Cell` read.
pub fn wait_vshard_configured(timeout: Duration) -> bool {
    if VSHARD_CONFIGURED.get() {
        return true;
    }
    VSHARD_CONFIGURED_COND.with(|cond| {
        let deadline = fiber::clock().saturating_add(timeout);
        loop {
            if VSHARD_CONFIGURED.get() {
                return true;
            }
            if !cond.wait_deadline(deadline) {
                return VSHARD_CONFIGURED.get();
            }
        }
    })
}

fn notify_vshard_configured() {
    VSHARD_CONFIGURED.set(true);
    VSHARD_CONFIGURED_COND.with(|cond| {
        cond.broadcast();
    });
}

////////////////////////////////////////////////////////////////////////////////
// proc_sharding
////////////////////////////////////////////////////////////////////////////////

crate::define_rpc_request! {
    /// (Re)configures sharding. Sets up the vshard storage and vshard router
    /// components on the target instance. The configuration for them is taken
    /// from local storage.
    ///
    /// Returns errors in the following cases:
    /// 1. Raft node on a receiving instance is not yet initialized
    /// 2. Storage failure
    /// 3. Timeout while waiting for an index from the request
    /// 4. Request has an incorrect term - leader changed
    /// 5. Lua error during vshard setup
    fn proc_sharding(req: Request) -> Result<Response> {
        let node = node::global()?;
        node.wait_index(req.applied, req.timeout)?;
        node.status().check_term(req.term)?;
        let storage = &node.storage;

        crate::error_injection!("PROC_SHARDING_RANDOM_FAILURE" => {
            fiber::sleep(Duration::from_secs_f64(rand::random_range(0.0..3.0)));

            if rand::random_bool(0.05) {
                return Err(Error::other("injected error"));
            }
        });

        let lua = ::tarantool::lua_state();
        let current_instance_tier = node.raft_storage.tier()?.expect("tier for instance should exists");

        let instances = storage
            .instances
            .all_instances()
            .expect("storage should never fail");

        let replicasets: Vec<_> = storage
            .replicasets
            .iter()
            .expect("storage should never fail")
            .collect::<Result<_>>()?;
        let replicasets: HashMap<_, _> = replicasets
            .iter()
            .map(|rs| (&rs.name, rs))
            .collect();

        crate::error_injection!(block "BLOCK_BEFORE_VSHARD_RECONFIGURATION");

        for tier in node.storage.tiers.iter().expect("tiers shouldn't fail, at least one tier always exists") {
            let tier = tier?;
            // Skip vshard configuration for tiers with no buckets (arbiter tiers)
            if !tier.has_buckets() {
                continue;
            }
            let first_ready_replicaset = get_first_ready_replicaset_in_tier(&instances, &replicasets, &tier.name);
            let ok_to_configure_vshard = tier.vshard_bootstrapped || first_ready_replicaset.is_some();

            // Note: the following is a hack stemming from the fact that we have to work around vshard's weird quirks.
            // Everything having to deal with bootstrapping vshard should be removed completely once we migrate to our custom sharding solution.
            //
            // Vshard will fail if we configure it with all replicaset weights set to 0.
            // But we don't set a replicaset's weight until it's filled up to the replication factor.
            // So we wait until at least one replicaset is filled (i.e. `first_ready_replicaset.is_some()`).
            //
            // Also if vshard has already been bootstrapped, the user can mess this up by setting all replicasets' weights to 0,
            // which will break vshard configuration, but this will be the user's fault probably, not sure we can do something about it
            if !ok_to_configure_vshard {
                continue;
            }

            let mut config = VshardConfig::from_storage(node, &tier.name, tier.bucket_count)?;

            let pico_config = PicodataConfig::get();
            let tls_config = &pico_config.instance.iproto.tls;
            let listen_config = crate::tarantool::ListenConfig::new(
                pico_config.instance.iproto.listen().to_host_port().into(),
                tls_config);
            config.listen = Some(listen_config);
            if !tls_config.enabled() {
                config.set_password_in_uris();
            }

            crate::error_injection!("BROKEN_REPLICATION" => { config.sharding.clear(); });

            // We do not want to configure the vshard router and storage each time
            // because these actions call box.cfg internally.
            // Therefore, we check for differences between the current and
            // new configurations before calling router:cfg() or storage:cfg().

            if current_instance_tier == tier.name {
                VSHARD_CONFIGURED.set(false);

                let current_sharding_param: Option<HashMap<SmolStr, ReplicasetSpec>> = lua.eval(
                    "vshard = require('vshard')
                    if vshard.storage.internal.current_cfg ~= nil then
                        return vshard.storage.internal.current_cfg.sharding
                    else
                        return nil
                    end",
                )?;
                // `vshard.storage.cfg` updates `current_cfg` before it finishes
                // creating the storage spaces. In particular, the call may fail
                // with ER_READONLY while the replicaset is electing its master.
                // Treat a missing `_bucket` as an incomplete
                // configuration so the governor can safely retry the RPC after
                // the master becomes writable.
                let storage_is_initialized = Space::find("_bucket").is_some();
                if current_sharding_param.as_ref() != Some(&config.sharding)
                    || !storage_is_initialized
                {
                    lua.exec_with(
                        "vshard = require('vshard')
                        vshard.storage.cfg(..., box.info.uuid)",
                        &config,
                    )
                    .map_err(tlua::LuaError::from)?;

                    // `_bucket` may still be missing here, see above. The next call creates it.
                    if let Some(sys_bucket) = Space::find("_bucket") {
                        //  We explicitly pass TABLE_ID_BUCKET as id of space
                        //  _bucket in the `config` above, but just to
                        // make it explicit here we add an assert.
                        assert_eq!(sys_bucket.id(), TABLE_ID_BUCKET);
                        if !space_is_sync(sys_bucket)? {
                            crate::vshard::make_bucket_space_sync()?;
                        }
                    }
                }
            }

            let current_sharding_param: Option<HashMap<SmolStr, ReplicasetSpec>> = lua.eval_with(
                "vshard = require('vshard')
                local tier_name, cfg = ...
                local router = pico.router[tier_name]
                if router ~= nil then
                    return router.current_cfg.sharding
                else
                    pico.router[tier_name] = vshard.router.new(tier_name, cfg)
                    return nil
                end",
                (&tier.name, &config),
            )
            .map_err(tlua::LuaError::from)?;

            if let Some(param) = current_sharding_param {
                if param != config.sharding {
                    lua.exec_with(
                        "vshard = require('vshard')
                        local tier_name, cfg = ...
                        pico.router[tier_name]:cfg(cfg)",
                        (&tier.name, &config),
                    )
                    .map_err(tlua::LuaError::from)?;
                }
            }
        }

        crate::error_injection!(block "BLOCK_BEFORE_NOTIFY_VSHARD_CONFIGURED");

        notify_vshard_configured();

        // After reconfiguring vshard leaves behind net.box.connection objects,
        // which try reconnecting every 0.5 seconds. Garbage collecting them helps
        lua.exec("collectgarbage()")?;

        crate::error_injection!("PROC_SHARDING_SPURIOUS_FAILURE" => return Err(Error::other("injected error")));

        Ok(Response {})
    }

    /// Request to configure vshard.
    #[derive(Default)]
    pub struct Request {
        /// Current term of the sender.
        pub term: RaftTerm,
        /// Current applied index of the sender.
        pub applied: RaftIndex,
        pub timeout: Duration,
    }

    /// Response to [`sharding::Request`].
    ///
    /// [`sharding::Request`]: Request
    pub struct Response {}
}

fn space_is_sync(space: Space) -> Result<bool> {
    let metadata = space.meta()?;
    let Some(v) = metadata.flags.get("is_sync") else {
        return Ok(false);
    };

    let tarantool::util::Value::Bool(v) = v else {
        unreachable!("is_sync is always bool");
    };

    Ok(*v)
}

////////////////////////////////////////////////////////////////////////////////
// proc_sharding_bootstrap
////////////////////////////////////////////////////////////////////////////////

// TODO remove the inner module, just rename the Request & Response structs
pub mod bootstrap {
    use super::*;

    crate::define_rpc_request! {
        /// Bootstraps the bucket distribution of the specified tier via its router on the target instance.
        /// Works like `vshard.router.bootstrap()`, but skips a replicaset which has no master
        /// yet, see `pico._sharding_bootstrap` in `src/vshard_helpers.lua`.
        /// See [tarantool documentaion](https://www.tarantool.io/en/doc/latest/reference/reference_rock/vshard/vshard_router/#lua-function.vshard.router.bootstrap)
        /// for more information on vshard router bootstrap process.
        ///
        /// Returns errors in the following cases:
        /// 1. Raft node on a receiving instance is not yet initialized
        /// 2. Timeout while waiting for an index from the request
        /// 3. Request has an incorrect term - leader changed
        /// 4. Lua error during vshard router bootstrap
        fn proc_sharding_bootstrap(req: Request) -> Result<Response> {
            let node = node::global()?;
            node.wait_index(req.applied, req.timeout)?;
            node.status().check_term(req.term)?;
            let tier_name = &req.tier;

            #[cfg(debug_assertions)]
            {
                let current_instance_tier = node.raft_storage.tier()?.expect("tier for instance should exists");
                assert_eq!(current_instance_tier, req.tier);
            }

            // `pico._sharding_bootstrap` is defined in `src/vshard_helpers.lua`
            let func = crate::luamod::lua_function("_sharding_bootstrap")?;
            let (ok, err): (Option<tlua::True>, Option<BoxError>) =
                func.into_call_with_args(tier_name.as_str())?;

            match (ok, err) {
                (Some(tlua::True), None) => {}
                (None, Some(e)) if e.error_code() == VshardErrorCode::NonEmpty as u32 => {}
                (None, Some(e)) => {
                    return Err(Error::other(format!(
                        "pico._sharding_bootstrap({tier_name}) failed: {e}"
                    )));
                }
                res => unreachable!("{res:?}"),
            }

            // We return error after successful bootstrap to check error handling logic in lua above
            crate::error_injection!("SHARDING_BOOTSTRAP_SPURIOUS_FAILURE" => return Err(Error::other("error injection")));

            Ok(Response {})
        }

        /// Request to bootstrap bucket distribution on specified tier.
        #[derive(Default)]
        pub struct Request {
            pub term: RaftTerm,
            pub applied: RaftIndex,
            pub timeout: Duration,
            pub tier: SmolStr,
        }

        /// Response to [`sharding::bootstrap::Request`].
        ///
        /// [`sharding::bootstrap::Request`]: Request
        pub struct Response {}
    }
}

////////////////////////////////////////////////////////////////////////////////
// proc_wait_bucket_count
////////////////////////////////////////////////////////////////////////////////

crate::define_rpc_request! {
    /// Waits until there's no buckets on this replicaset.
    fn proc_wait_bucket_count(req: WaitBucketCountRequest) -> Result<WaitBucketCountResponse> {
        let deadline = fiber::clock().saturating_add(req.timeout);
        let node = node::global()?;
        node.wait_index(req.applied, req.timeout)?;
        node.status().check_term(req.term)?;

        let Some(space_bucket) = Space::find("_bucket") else {
            return Err(Error::other("vshard is not yet initialized"));
        };

        let index_status = space_bucket.index("status").expect("space _bucket should have a 'status' index");

        crate::error_injection!("TIMEOUT_IN_PROC_WAIT_BUCKET_COUNT" => return Err(Error::timeout()));

        loop {
            let total_count = space_bucket.len()?;
            // After sending a bucket to another instance vshard first marks the
            // buckets as 'sent', and afterwards attempts to asynchronously
            // clean up (remove) such buckets. It will fail to remove them in
            // some cases, for example when a replica stopped responding.
            // (probably because it can't make sure that the bucket is removed from that replica).
            // To be honest it kinda looks like a bug in vshard, because when changing the
            // replicaset weight we also remove the non-responsive instances from the vhsard config
            // but vshard still thinks that it should sync up with that replica.
            //
            // Anyway, in our case we only call this procedure when expelling a
            // replicaset, which means all replica instances are expelled as well.
            // This means we can safely ignore buckets marked as 'sent' when
            // counting up the total amount of buckets currently stored on this
            // instance.
            let garbage_count = index_status.count(IteratorType::Eq, &("sent",))?;
            let effective_count = total_count - garbage_count;

            let expected_count = req.expected_bucket_count;
            if effective_count == expected_count as usize {
                #[rustfmt::skip]
                tlog!(Debug, "done waiting for bucket count 0");
                break;
            }

            if fiber::clock() < deadline {
                fiber::sleep(crate::traft::node::MainLoop::TICK);
            } else {
                #[rustfmt::skip]
                tlog!(Debug, "failed waiting for bucket count {expected_count}, current is {effective_count}");
                return Err(Error::timeout());
            }
        }

        Ok(WaitBucketCountResponse {})
    }

    /// Request to configure vshard.
    #[derive(Default)]
    pub struct WaitBucketCountRequest {
        /// Current term of the sender.
        pub term: RaftTerm,
        /// Current applied index of the sender.
        pub applied: RaftIndex,
        pub timeout: Duration,
        pub expected_bucket_count: u32,
    }

    /// Response to [`WaitBucketCountRequest`].
    pub struct WaitBucketCountResponse {}
}

////////////////////////////////////////////////////////////////////////////////
// proc_resharding
////////////////////////////////////////////////////////////////////////////////

crate::define_rpc_request! {
    fn proc_resharding(req: ReshardingRequest) -> Result<ReshardingResponse> {
        let deadline = fiber::clock().saturating_add(req.timeout);
        let node = node::global()?;
        node.wait_index(req.applied, req.timeout)?;
        node.status().check_term(req.term)?;

        let status = match req.kind {
            ReshardingRequestKind::Initialize => {
                ReshardingStatus::Initialize
            }
            ReshardingRequestKind::Resharding => {
                ReshardingStatus::Resharding
            }
            ReshardingRequestKind::Unknown(unknown) => {
                return Err(Error::other(format!("unknown request type: {unknown}")));
            }
        };

        fiber::block_on(node.resharder_loop.do_resharding(deadline, status))?;

        Ok(ReshardingResponse {})
    }

    pub struct ReshardingRequest {
        /// Current term of the sender.
        pub term: RaftTerm,
        /// Current applied index of the sender.
        pub applied: RaftIndex,
        /// Request handling should not take longer than this duration.
        pub timeout: Duration,
        pub kind: ReshardingRequestKind,
    }

    /// Response to [`ReshardingRequest`].
    pub struct ReshardingResponse {
    }
}

////////////////////////////////////////////////////////////////////////////////
// ReshardingRequestKind
////////////////////////////////////////////////////////////////////////////////

crate::define_str_enum_or_smol_str! {
    pub enum ReshardingRequestKind {
        /// Receiving instance should initialize their local state according to
        /// the initial _pico_bucket distribution.
        Initialize = "initialize",

        /// Receiver should update their local state according to the
        /// pending _pico_bucket distribution changes.
        Resharding = "resharding",

        @unknown
        /// For future compatibility
        Unknown(SmolStr),
    }
}

impl Default for ReshardingRequestKind {
    fn default() -> ReshardingRequestKind {
        Self::Unknown(SmolStr::default())
    }
}

////////////////////////////////////////////////////////////////////////////////
// proc_resharding_confirm_active
////////////////////////////////////////////////////////////////////////////////

crate::define_rpc_request! {
    fn proc_resharding_confirm_active(req: ConfirmActiveBucketsRequest) -> Result<ConfirmActiveBucketsResponse> {
        let node = node::global()?;

        // TODO: check request came from current replicaset master, but how do
        // we do that? Could check _pico_replicaset.current_config_version, but
        // doesn't just update when we change master but also when we add new
        // replicas. So should we also keep track of _pico_replicaset.term?
        //
        // UPDATE: gotta check _pico_replicaset.master_change_counter!

        let topology_ref = node.catalog_cache.get();
        let this_replicaset = topology_ref.this_replicaset();
        if this_replicaset.name != req.replicaset_name {
            tlog!(Error, "request for replicaset {} arrived to replicaset {}", req.replicaset_name, this_replicaset.name);
            return Err(Error::other(format!("request for replicaset {} arrived to replicaset {}", req.replicaset_name, this_replicaset.name)));
        }
        // Must be dropped before yielding
        drop(topology_ref);

        // TODO: what happens when we get another concurrent request?
        let resp = proc_resharding_confirm_active_impl(node, &req)?;

        Ok(resp)
    }

    pub struct ConfirmActiveBucketsRequest {
        pub target_bucket_state_version: u64,
        /// Just for sanity checking
        pub replicaset_name: SmolStr,
        // TODO add master_change_counter
        pub range: BucketIdRange,
        pub timeout: Duration,
    }

    /// Response to [`ConfirmActiveBucketsRequest`].
    pub struct ConfirmActiveBucketsResponse {
    }
}

////////////////////////////////////////////////////////////////////////////////
// proc_resharding_confirm_no_read_refs
////////////////////////////////////////////////////////////////////////////////

crate::define_rpc_request! {
    fn proc_resharding_confirm_no_read_refs(req: ConfirmNoReadRefsRequest) -> Result<ConfirmNoReadRefsResponse> {
        let node = node::global()?;
        let resp = proc_resharding_confirm_no_read_refs_impl(node, &req)?;

        Ok(resp)
    }

    pub struct ConfirmNoReadRefsRequest {
        /// The `current_bucket_state_version` of the replicaset as of the
        /// bump which precedes this request, i.e. the version at which the
        /// range was marked "sent" in the local `_bucket`.
        pub current_bucket_state_version: u64,
        pub range: BucketIdRange,
        pub timeout: Duration,
    }

    /// Response to [`ConfirmNoReadRefsRequest`].
    pub struct ConfirmNoReadRefsResponse {
        pub still_refed: Vec<u64>,
    }
}
