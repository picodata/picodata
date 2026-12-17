use super::auth::auth_middleware;
use super::{as_admin, ApiResult, DEFAULT_TIMEOUT};
use crate::info::{RuntimeInfo, VersionInfo};
use crate::instance::{Instance, InstanceName, StateVariant};
use crate::replicaset::{Replicaset, ReplicasetName, ReplicasetState};
use crate::storage::Catalog;
use crate::storage::ToEntryIter as _;
use crate::traft::network::ConnectionPool;
use crate::traft::{self, node};
use crate::util::Uppercase;
use crate::{has_states, tlog};
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use smol_str::{format_smolstr, SmolStr};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use tarantool::fiber;

/// Response from instances:
/// - `raft_id`: instance raft_id to find Instance to store data
/// - `httpd_address`: host:port of hhtpd on instance if exists or empty string
/// - `mem_usable`: quota_size from box.slab.info
/// - `mem_used`: quota_used from box.slab.info
#[derive(Deserialize)]
struct InstanceDataResponse {
    mem_usable: u64,
    mem_used: u64,
}

#[derive(Default)]
struct InstanceAddresses {
    iproto: SmolStr,
    pgproto: SmolStr,
    http: SmolStr,
    plugin_addresses: BTreeMap<SmolStr, SmolStr>,
}

/// Memory info struct for server responces
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct MemoryInfo {
    usable: u64,
    used: u64,
}

// From the Lua version:
//
// --[[
//     export interface InstanceType {
//     name: string;
//     targetState: string;
//     currentState: string;
//     failureDomain: Record<string, string>;
//     version: string;
//     isLeader: boolean;
//     binaryAddress: string;
//     httpAddress: string;
// }
// ]]
//
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct InstanceInfo {
    uuid: SmolStr,
    http_address: SmolStr,
    version: SmolStr,
    failure_domain: HashMap<Uppercase, Uppercase>,
    is_leader: bool,
    is_voter: bool,
    is_raft_leader: bool,
    current_state: StateVariant,
    target_state: StateVariant,
    name: InstanceName,
    binary_address: SmolStr,
    pg_address: SmolStr,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    plugin_addresses: BTreeMap<SmolStr, SmolStr>,
}

// From the Lua version:
//
// --[[
// export interface ReplicasetType {
//     name: string;
//     instanceCount: number;
//     instances: InstanceType[];
//     version: string;
//     state: string;
//     capacity: number;
// }
// ]]
//
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct ReplicasetInfo {
    version: SmolStr,
    // TECHDEBT: This field is misnamed — it actually represents the current state of the
    // replicaset's leader instance (i.e. `StateVariant`), not the replicaset itself.
    // It is kept as `state` in the response for backward API compatibility.
    // The actual replicaset state from `_pico_replicaset` is exposed as `replicasetState`.
    state: StateVariant,
    // The actual replicaset state from the `_pico_replicaset` system table.
    // This cannot be named `state` due to the existing field above (see comment there).
    replicaset_state: ReplicasetState,
    instance_count: usize,
    uuid: SmolStr,
    instances: Vec<InstanceInfo>,
    capacity_usage: f64,
    memory: MemoryInfo,
    name: ReplicasetName,
    #[serde(skip)]
    tier: SmolStr,
}

// From the Lua version:
//
// [[ the expected response:
// export type TierType = {
//     id: string;
//     plugins: string[];
//     replicasetCount: number;
//     instanceCount: number;
//     rf: number;
//     canVoter: boolean;
//     replicasets: ReplicasetType[];
// };
// ]]
//
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TierInfo {
    replicasets: Vec<ReplicasetInfo>,
    replicaset_count: usize,
    rf: u8,
    bucket_count: u64,
    instance_count: usize,
    #[serde(rename = "can_vote")] // for compatibility with lua version
    can_vote: bool,
    name: SmolStr,
    services: Vec<SmolStr>,
    memory: MemoryInfo,
    capacity_usage: f64,
}

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct ReplicasetStateCounts {
    ready: usize,
    not_ready: usize,
    expelled: usize,
    to_be_expelled: usize,
}

// From the Lua version:
//
// -- the expected response:
// -- --------------------------------------------------
// -- export interface ClusterInfoType {
// --     capacityUsage: string;
// --     memory: {
// --      used: string;
// --      usable: string;
// --     };
// --     replicasetsCount: number;
// --     instancesCurrentStateOnline: number;
// --     instancesCurrentStateOffline: number;
// --     currentInstaceVersion: string;
// -- }
// -- --------------------------------------------------
//
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ClusterInfo {
    capacity_usage: f64,
    cluster_name: &'static str,
    cluster_version: SmolStr,
    #[serde(skip_serializing_if = "Option::is_none")]
    leader_uuid: Option<SmolStr>,
    #[serde(rename = "currentInstaceVersion")] // for compatibility with lua version
    current_instance_version: SmolStr,
    replicasets_count: usize,
    replicasets_state: ReplicasetStateCounts,
    instances_current_state_offline: usize,
    memory: MemoryInfo,
    instances_current_state_online: usize,
    // list of serialized plugin identifiers - "<plugin_name> <plugin_version>"
    plugins: Vec<String>,
}

fn get_replicasets(storage: &Catalog) -> traft::Result<HashMap<ReplicasetName, Replicaset>> {
    let i = storage.replicasets.iter()?;
    i.map(|item| item.map(|item| (item.name.clone(), item)))
        .collect()
}

/// Reads instance addresses from `_pico_peer_address`.
///
/// When `only_leaders` is true, addresses are only returned for replicaset leaders.
/// When false, addresses are returned for all instances.
fn get_peer_addresses(
    storage: &Catalog,
    replicasets: &HashMap<ReplicasetName, Replicaset>,
    instances: &[Instance],
    only_leaders: bool,
) -> traft::Result<HashMap<u64, InstanceAddresses>> {
    let targets: HashMap<_, _> = instances
        .iter()
        .filter(|item| {
            !only_leaders
                || replicasets
                    .get(&item.replicaset_name)
                    .is_some_and(|r| r.current_master_name == item.name)
        })
        .map(|item| (item.raft_id, true))
        .collect();
    use crate::traft::{ConnectionType, SystemConnectionType};
    let mut peer_addresses = HashMap::<u64, InstanceAddresses>::new();
    for peer in storage.peer_addresses.iter()? {
        let peer = peer?;
        if !targets.contains_key(&peer.raft_id) {
            continue;
        }

        let addrs = peer_addresses.entry(peer.raft_id).or_default();
        match peer.connection_type {
            ConnectionType::System(SystemConnectionType::Iproto) => {
                addrs.iproto = peer.address;
            }
            ConnectionType::System(SystemConnectionType::Pgproto) => {
                addrs.pgproto = peer.address;
            }
            ConnectionType::System(SystemConnectionType::Http) => {
                addrs.http = peer.address;
            }
            ConnectionType::Plugin { plugin, service } => {
                let key = format_smolstr!("{plugin}.{service}");
                addrs.plugin_addresses.insert(key, peer.address);
            }
        };
    }
    Ok(peer_addresses)
}

/// Get memory info from replicaset leaders via RPC.
///
/// Only queries the specified leader instances to minimize RPC calls.
async fn get_instances_data(
    pool: &ConnectionPool,
    instances: &[Instance],
    leaders: &HashSet<InstanceName>,
) -> HashMap<u64, InstanceDataResponse> {
    let mut fs = vec![];
    for instance in instances {
        if has_states!(instance, Expelled -> *) {
            continue;
        }
        if !leaders.contains(&instance.name) {
            continue;
        }

        let future = pool.call_raw(
            &instance.name,
            ".proc_runtime_info_v2",
            &(),
            DEFAULT_TIMEOUT,
        );
        fs.push({
            async move {
                let mut data = InstanceDataResponse {
                    mem_usable: 0u64,
                    mem_used: 0u64,
                };
                match future.await {
                    Ok(info) => {
                        let info: RuntimeInfo = info;
                        data.mem_usable = info.slab_info.quota_size;
                        data.mem_used = info.slab_info.quota_used;
                    }
                    Err(e) => {
                        tlog!(
                            Error,
                            "webui: error on calling .proc_runtime_info_v2 on instance {}: {e}",
                            instance.name,
                        );
                    }
                }
                (instance.raft_id, data)
            }
        })
    }
    join_all(fs)
        .await
        .into_iter()
        .collect::<HashMap<u64, InstanceDataResponse>>()
}

// Collect detailed information from replicasets and instances
//
fn get_replicasets_info(
    storage: &Catalog,
    only_leaders: bool,
) -> traft::Result<Vec<ReplicasetInfo>> {
    let node = crate::traft::node::global()?;
    let instances = storage.instances.all_instances()?;
    let replicasets = get_replicasets(storage)?;

    let voters: HashSet<u64> = node
        .raft_storage
        .voters()
        .unwrap_or_default()
        .into_iter()
        .collect();
    let raft_leader_id = node.status().leader_id;

    // Compute leaders set for RPC filtering
    let leaders: HashSet<InstanceName> = replicasets
        .values()
        .map(|r| r.current_master_name.clone())
        .collect();

    // RPC only to leaders for memory info
    let instances_props = fiber::block_on(get_instances_data(&node.pool, &instances, &leaders));
    let mut addresses = get_peer_addresses(storage, &replicasets, &instances, only_leaders)?;

    let mut res: HashMap<ReplicasetName, ReplicasetInfo> =
        HashMap::with_capacity(replicasets.len());

    for instance in instances {
        let instance_addrs = addresses.remove(&instance.raft_id).unwrap_or_default();

        let replicaset_name = instance.replicaset_name;
        let mut is_leader = false;
        let mut replicaset_uuid = SmolStr::default();
        let mut tier = instance.tier.clone();
        let mut replicaset_state = ReplicasetState::default();
        if let Some(replicaset) = replicasets.get(&replicaset_name) {
            is_leader = replicaset.current_master_name == instance.name;
            replicaset_uuid = replicaset.uuid.clone();
            debug_assert_eq!(replicaset.tier, instance.tier);
            tier.clone_from(&replicaset.tier);
            replicaset_state = replicaset.state;
        }

        // Memory info from RPC (only available for leaders)
        let mut mem_usable: u64 = 0u64;
        let mut mem_used: u64 = 0u64;
        if let Some(rpc_data) = instances_props.get(&instance.raft_id) {
            mem_usable = rpc_data.mem_usable;
            mem_used = rpc_data.mem_used;
        }

        let is_voter = voters.contains(&instance.raft_id);
        let is_raft_leader = raft_leader_id == Some(instance.raft_id);

        let instance_info = InstanceInfo {
            uuid: instance.uuid.clone(),
            http_address: instance_addrs.http,
            version: instance.picodata_version.clone(),
            failure_domain: instance.failure_domain.data,
            is_leader,
            is_voter,
            is_raft_leader,
            current_state: instance.current_state.variant,
            target_state: instance.target_state.variant,
            name: instance.name.clone(),
            binary_address: instance_addrs.iproto,
            pg_address: instance_addrs.pgproto,
            plugin_addresses: instance_addrs.plugin_addresses,
        };

        let replicaset_info = res
            .entry(replicaset_name)
            .or_insert_with_key(|replicaset_name| ReplicasetInfo {
                version: instance_info.version.clone(),
                state: instance_info.current_state,
                replicaset_state,
                instance_count: 0,
                uuid: replicaset_uuid,
                capacity_usage: 0_f64,
                instances: Vec::new(),
                memory: MemoryInfo { usable: 0, used: 0 },
                name: replicaset_name.clone(),
                tier,
            });

        if is_leader {
            replicaset_info.capacity_usage = get_capacity_usage(mem_usable, mem_used);
            replicaset_info.memory.usable = mem_usable;
            replicaset_info.memory.used = mem_used;

            replicaset_info.state = instance_info.current_state;

            replicaset_info.version = instance_info.version.clone();
        }
        replicaset_info.instances.push(instance_info);
        replicaset_info.instance_count += 1;
    }

    Ok(res.into_values().collect())
}

fn get_capacity_usage(mem_usable: u64, mem_used: u64) -> f64 {
    if mem_usable == 0 {
        0_f64
    } else {
        ((mem_used as f64) / (mem_usable as f64) * 10000_f64).round() / 100_f64
    }
}

fn http_api_cluster() -> traft::Result<ClusterInfo> {
    let version = VersionInfo::current().picodata_version.clone();

    let storage = Catalog::get();
    let replicasets = get_replicasets_info(storage, true)?;

    let plugins = storage
        .plugins
        .get_all()
        .expect("storage shouldn't fail")
        .iter()
        .map(|plugin| format!("{} {}", plugin.name, plugin.version))
        .collect();

    let cluster_version = storage.properties.cluster_version()?;

    let mut instances_online = 0;
    let mut instances_offline = 0;
    let replicasets_count = replicasets.len();
    let mut replicasets_state = ReplicasetStateCounts::default();
    let mut mem_info = MemoryInfo { usable: 0, used: 0 };

    for replicaset in replicasets {
        match replicaset.replicaset_state {
            ReplicasetState::Ready => replicasets_state.ready += 1,
            ReplicasetState::NotReady => replicasets_state.not_ready += 1,
            ReplicasetState::Expelled => replicasets_state.expelled += 1,
            ReplicasetState::ToBeExpelled => replicasets_state.to_be_expelled += 1,
        }
        mem_info.usable += replicaset.memory.usable;
        mem_info.used += replicaset.memory.used;
        replicaset
            .instances
            .iter()
            .for_each(|i| match i.current_state {
                StateVariant::Online => instances_online += 1,
                StateVariant::Offline => instances_offline += 1,
                StateVariant::Expelled => {}
            });
    }

    let node = node::global()?;
    let cluster_name = node.catalog_cache.cluster_name;
    let leader_uuid = match node.status().leader_id {
        Some(leader_id) => storage.instances.try_get(&leader_id)?.map(|i| i.uuid),
        None => None,
    };

    let res = ClusterInfo {
        capacity_usage: get_capacity_usage(mem_info.usable, mem_info.used),
        cluster_name,
        cluster_version,
        leader_uuid,
        current_instance_version: version,
        replicasets_count,
        replicasets_state,
        instances_current_state_offline: instances_offline,
        memory: mem_info,
        instances_current_state_online: instances_online,
        plugins,
    };

    Ok(res)
}

#[derive(Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
struct ReplicasetMemoryInfo {
    name: ReplicasetName,
    usable: u64,
    used: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TierMemoryInfo {
    name: SmolStr,
    usable: u64,
    used: u64,
    replicasets: BTreeSet<ReplicasetMemoryInfo>,
}

fn http_api_memory() -> traft::Result<Vec<TierMemoryInfo>> {
    let storage = Catalog::get();
    let replicasets = get_replicasets_info(storage, true)?;

    let mut resp = HashMap::new();
    for tier in storage.tiers.iter()? {
        let tier = tier?;

        resp.insert(
            tier.name.clone(),
            TierMemoryInfo {
                name: tier.name,
                usable: 0,
                used: 0,
                replicasets: BTreeSet::new(),
            },
        );
    }

    for replicaset in replicasets {
        let Some(tier) = resp.get_mut(&replicaset.tier) else {
            tlog!(
                Warning,
                "replicaset `{}` is assigned tier `{}`, which is not found in _pico_tier",
                replicaset.name,
                replicaset.tier,
            );
            continue;
        };

        tier.usable += replicaset.memory.usable;
        tier.used += replicaset.memory.used;
        tier.replicasets.insert(ReplicasetMemoryInfo {
            name: replicaset.name,
            usable: replicaset.memory.usable,
            used: replicaset.memory.used,
        });
    }

    Ok(resp.into_values().collect())
}

fn http_api_tiers() -> traft::Result<Vec<TierInfo>> {
    let storage = Catalog::get();
    let replicasets = get_replicasets_info(storage, false)?;

    let mut res = HashMap::new();
    for tier in storage.tiers.iter()? {
        let tier = tier?;

        let services = storage
            .services
            .get_by_tier(&tier.name)
            .expect("storage shouldn't fail")
            .iter()
            .map(|service| service.name.clone())
            .collect();
        res.insert(
            tier.name.clone(),
            TierInfo {
                replicasets: Vec::new(),
                replicaset_count: 0,
                rf: tier.replication_factor,
                bucket_count: tier.bucket_count,
                instance_count: 0,
                can_vote: tier.can_vote,
                name: tier.name,
                memory: MemoryInfo { usable: 0, used: 0 },
                capacity_usage: 0_f64,
                services,
            },
        );
    }

    for replicaset in replicasets {
        let Some(tier) = res.get_mut(&replicaset.tier) else {
            tlog!(
                Warning,
                "replicaset `{}` is assigned tier `{}`, which is not found in _pico_tier",
                replicaset.name,
                replicaset.tier,
            );
            continue;
        };

        tier.replicaset_count += 1;
        tier.instance_count += replicaset.instances.len();

        tier.memory.usable += replicaset.memory.usable;
        tier.memory.used += replicaset.memory.used;

        tier.replicasets.push(replicaset);
    }

    res.iter_mut().for_each(|(_, tier)| {
        tier.replicasets.sort_by_key(|rs| rs.name.clone());
        tier.capacity_usage = get_capacity_usage(tier.memory.usable, tier.memory.used);
    });

    Ok(res.into_values().collect())
}

pub(crate) fn http_api_tiers_with_auth(auth_header: String) -> ApiResult<Vec<TierInfo>> {
    as_admin(|| auth_middleware(auth_header, http_api_tiers))
}

pub(crate) fn http_api_cluster_with_auth(auth_header: String) -> ApiResult<ClusterInfo> {
    as_admin(|| auth_middleware(auth_header, http_api_cluster))
}

pub(crate) fn http_api_memory_with_auth(auth_header: String) -> ApiResult<Vec<TierMemoryInfo>> {
    as_admin(|| auth_middleware(auth_header, http_api_memory))
}
