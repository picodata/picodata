use crate::config::{PicodataConfig, PluginConfig};
use crate::http_server::HealthStatus;
use crate::instance::InstanceName;
use crate::instance::State;
use crate::replicaset::ReplicasetName;
use crate::sentinel::ActionKind;
use crate::sentinel::FailStreakInfo;
use crate::tlog;
use crate::traft;
use crate::traft::error::Error;
use crate::traft::error::IdOfInstance;
use crate::traft::node;
use crate::traft::RaftId;
use crate::traft::RaftIndex;
use crate::traft::RaftTerm;
use crate::vshard::VshardConfig;
use smol_str::{format_smolstr, SmolStr};
use std::borrow::Cow;
use std::cell::OnceCell;
use std::collections::HashMap;
use std::time::Duration;
use tarantool::error::BoxError;
use tarantool::fiber;
use tarantool::proc;
use tarantool::tlua::{self, Index as _};
use tarantool::tuple::RawByteBuf;

pub const PICODATA_VERSION: &'static str = std::env!("GIT_DESCRIBE");
pub const RPC_API_VERSION: &'static str = "1.0.0";
const REDIRECT_RPC_TIMEOUT: Duration = Duration::from_secs(10);

/// Render a message for `picodata -v`.
pub fn render_version() -> String {
    format!(
        "picodata {version}, {linkage}, {profile}\n\
         tarantool {tarantool_version}, {tarantool_profile}\n\
         allocator {allocator}\n",
        version = PICODATA_VERSION,
        linkage = env!("PICO_LINKAGE"),
        profile = env!("PICO_BUILD_PROFILE"),
        tarantool_version = crate::tarantool::version(),
        tarantool_profile = env!("TNT_BUILD_PROFILE"),
        allocator = allocator(),
    )
}

/// Log the picodata version and the memory allocator at startup.
pub fn log_version() {
    let info = VersionInfo::current();
    let version = &info.picodata_version;
    let build_type = &info.build_type;
    let build_profile = &info.build_profile;
    let allocator = allocator();
    // slog reads `name = value` arguments as key-value pairs, not as named
    // format arguments, thus the format string uses the local variables.
    tlog!(
        Info,
        "Picodata {version} {build_type} {build_profile}, allocator {allocator}"
    );
}

/// Describe the memory allocators of the process, e.g.
/// `jemalloc 5.3.0 (libjemalloc.so.2)` or `glibc 2.39 (libc.so.6)`.
pub fn allocator() -> String {
    let malloc = malloc_allocator();
    // The built-in jemalloc replaces `malloc` only on Linux.
    if cfg!(feature = "jemalloc") && !malloc.starts_with("jemalloc") {
        return format!("{malloc}, Rust jemalloc");
    }
    malloc
}

/// Describe the allocator which serves `malloc` for the whole process.
///
/// The check is done at run time because `LD_PRELOAD` can replace
/// the allocator which was chosen at build time.
fn malloc_allocator() -> String {
    let symbol = |name: &std::ffi::CStr| unsafe { libc::dlsym(libc::RTLD_DEFAULT, name.as_ptr()) };
    let provider = object_name(symbol(c"malloc"));

    // Each allocator is recognized by a function which only it exports.
    // ASan exports `__asan_init` from the executable (see build.rs).
    if !symbol(c"__asan_init").is_null() {
        return format!("asan ({provider})");
    }

    let mallctl = symbol(c"mallctl");
    if !mallctl.is_null() {
        type Mallctl = unsafe extern "C" fn(
            *const libc::c_char,
            *mut libc::c_void,
            *mut libc::size_t,
            *mut libc::c_void,
            libc::size_t,
        ) -> libc::c_int;
        // SAFETY: `mallctl` is exported by jemalloc, with this signature.
        let mallctl: Mallctl = unsafe { std::mem::transmute(mallctl) };
        let mut version: *const libc::c_char = std::ptr::null();
        let mut len = std::mem::size_of_val(&version);
        let rc = unsafe {
            mallctl(
                c"version".as_ptr(),
                (&raw mut version).cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc == 0 && !version.is_null() {
            let version = unsafe { std::ffi::CStr::from_ptr(version) }.to_string_lossy();
            // jemalloc reports e.g. "5.3.0-0-g54eaed1d8b56b1aa528be3bdd1877e59c56fa90c".
            let version = version.split('-').next().unwrap_or_default();
            return format!("jemalloc {version} ({provider})");
        }
        return format!("jemalloc ({provider})");
    }

    let mi_version = symbol(c"mi_version");
    if !mi_version.is_null() {
        // SAFETY: `mi_version` is exported by mimalloc, with this signature.
        let mi_version: unsafe extern "C" fn() -> libc::c_int =
            unsafe { std::mem::transmute(mi_version) };
        // mimalloc encodes version 2.1.2 as 212, but 3.3.2 as 30302
        // (since 2.2.x and 3.x the minor and patch have two digits).
        let v = unsafe { mi_version() };
        let (major, minor, patch) = if v >= 10000 {
            (v / 10000, v / 100 % 100, v % 100)
        } else {
            (v / 100, v / 10 % 10, v % 10)
        };
        return format!("mimalloc {major}.{minor}.{patch} ({provider})");
    }

    let tc_version = symbol(c"tc_version");
    if !tc_version.is_null() {
        type TcVersion = unsafe extern "C" fn(
            *mut libc::c_int,
            *mut libc::c_int,
            *mut *const libc::c_char,
        ) -> *const libc::c_char;
        // SAFETY: `tc_version` is exported by gperftools tcmalloc, with this
        // signature. It accepts null output pointers.
        let tc_version: TcVersion = unsafe { std::mem::transmute(tc_version) };
        let version = unsafe {
            std::ffi::CStr::from_ptr(tc_version(
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            ))
        };
        // gperftools reports e.g. "gperftools 2.15".
        let version = version.to_string_lossy();
        let version = version.strip_prefix("gperftools ").unwrap_or(&version);
        return format!("tcmalloc {version} ({provider})");
    }

    if !symbol(c"scalable_malloc").is_null() {
        return format!("tbbmalloc ({provider})");
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    if provider.starts_with("libc.") {
        let version = unsafe { std::ffi::CStr::from_ptr(libc::gnu_get_libc_version()) };
        return format!("glibc {} ({provider})", version.to_string_lossy());
    }

    provider
}

/// Return the file name of the loaded object which contains `addr`,
/// or `static` if it is the picodata executable itself.
fn object_name(addr: *const libc::c_void) -> String {
    fn dl_info(addr: *const libc::c_void) -> Option<libc::Dl_info> {
        let mut info: libc::Dl_info = unsafe { std::mem::zeroed() };
        if addr.is_null() || unsafe { libc::dladdr(addr, &mut info) } == 0 {
            return None;
        }
        Some(info)
    }

    let Some(info) = dl_info(addr) else {
        return "unknown".into();
    };
    let this = dl_info(object_name as *const libc::c_void);
    if this.is_some_and(|this| this.dli_fbase == info.dli_fbase) {
        return "static".into();
    }
    if info.dli_fname.is_null() {
        return "unknown".into();
    }
    let path = unsafe { std::ffi::CStr::from_ptr(info.dli_fname) }.to_string_lossy();
    match path.rsplit_once('/') {
        Some((_, name)) => name.into(),
        None => path.into(),
    }
}

/// Render a message for `picodata -VV`.
pub fn render_long_version() -> String {
    // XXX: explicit type lets us define the order of fields.
    #[derive(serde::Serialize)]
    struct Info {
        cargo_cfg: serde_json::Value,
        cargo_features: serde_json::Value,
        rustflags: serde_json::Value,
        linkage: &'static str,
        allocator: String,
        tarantool: serde_json::Value,
        picodata: serde_json::Value,
    }

    let info = Info {
        cargo_cfg: serde_json::from_str(include_str!(env!("CARGO_CFG_FILE")))
            .expect("file contents controlled in build.rs"),
        cargo_features: parse_cargo_features(include_str!(env!("CARGO_FEATURE_FILE"))),
        rustflags: serde_json::from_str(include_str!(env!("RUSTFLAGS_FILE")))
            .expect("file contents controlled in build.rs"),
        linkage: env!("PICO_LINKAGE"),
        allocator: allocator(),
        tarantool: serde_json::json!({
            "build_profile": env!("TNT_BUILD_PROFILE"),
            "version": crate::tarantool::version(),
        }),
        picodata: serde_json::json!({
            "build_profile": env!("PICO_BUILD_PROFILE"),
            "version": PICODATA_VERSION.to_string(),
        }),
    };

    serde_yaml::to_string(&info).expect("cannot fail serializing to string")
}

fn parse_cargo_features(cargo_feature_file: &str) -> serde_json::Value {
    let cargo_feature_raw: HashMap<String, String> =
        serde_json::from_str(cargo_feature_file).expect("file contents controlled in build.rs");

    let mut cargo_features = vec![];
    for (env, value) in &cargo_feature_raw {
        if value != "1" {
            // Something changed in CARGO_FEATURE_* format, fallback to unparsed output
            return serde_json::to_value(cargo_feature_raw)
                .expect("cannot fail for HashMap<String, String>");
        }

        let Some(feature) = env.strip_prefix("CARGO_FEATURE_") else {
            // Something changed in CARGO_FEATURE_* format, fallback to unparsed output
            return serde_json::to_value(cargo_feature_raw)
                .expect("cannot fail for HashMap<String, String>");
        };

        cargo_features.push(feature.to_lowercase());
    }

    serde_json::to_value(cargo_features).expect("cannot fail for Vec<String>")
}

////////////////////////////////////////////////////////////////////////////////
// VersionInfo
////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize)]
pub struct VersionInfo {
    pub picodata_version: SmolStr,
    pub rpc_api_version: SmolStr,
    pub build_type: SmolStr,
    pub build_profile: SmolStr,
    pub tarantool_version: SmolStr,
}

impl tarantool::tuple::Encode for VersionInfo {}

impl tarantool::proc::Return for &'static VersionInfo {
    #[inline(always)]
    fn ret(self, ctx: tarantool::tuple::FunctionCtx) -> std::os::raw::c_int {
        tarantool::proc::ReturnMsgpack(self).ret(ctx)
    }
}

impl VersionInfo {
    #[inline(always)]
    #[allow(static_mut_refs)]
    pub fn current() -> &'static Self {
        static mut GLOBAL: OnceCell<VersionInfo> = OnceCell::new();

        // SAFETY:
        // - only called from tx thread
        // - mutated only once during initialization
        unsafe {
            GLOBAL.get_or_init(|| Self {
                picodata_version: SmolStr::new_static(PICODATA_VERSION),
                rpc_api_version: SmolStr::new_static(RPC_API_VERSION),
                build_type: SmolStr::new_static(env!("PICO_LINKAGE")),
                build_profile: SmolStr::new_static(env!("PICO_BUILD_PROFILE")),
                tarantool_version: SmolStr::new_static(crate::tarantool::version()),
            })
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// .proc_picodata_version
////////////////////////////////////////////////////////////////////////////////

#[proc]
pub fn proc_picodata_version() -> SmolStr {
    format_smolstr!("picodata {}", PICODATA_VERSION,)
}

////////////////////////////////////////////////////////////////////////////////
// .proc_version_info
////////////////////////////////////////////////////////////////////////////////

#[proc]
pub fn proc_version_info() -> &'static VersionInfo {
    VersionInfo::current()
}

////////////////////////////////////////////////////////////////////////////////
// InstanceInfo
////////////////////////////////////////////////////////////////////////////////

/// Info returned from [`.proc_instance_info`].
///
/// [`.proc_instance_info`]: proc_instance_info
#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize)]
pub struct InstanceInfo {
    pub raft_id: RaftId,
    pub iproto_advertise: SmolStr,
    pub name: InstanceName,
    pub uuid: SmolStr,
    pub replicaset_name: ReplicasetName,
    pub replicaset_uuid: SmolStr,
    pub cluster_name: SmolStr,
    pub current_state: State,
    pub target_state: State,
    pub tier: SmolStr,
    pub picodata_version: SmolStr,
    pub cluster_uuid: SmolStr,
}

impl tarantool::tuple::Encode for InstanceInfo {}

impl InstanceInfo {
    pub fn try_get(node: &node::Node, instance_name: Option<&InstanceName>) -> Result<Self, Error> {
        let instance;
        match instance_name {
            None => {
                // Instance names are reused: `choose_instance_name` gives the
                // name of an expelled instance to the next one joining, and
                // _pico_instance is keyed by name. While an instance replays
                // the raft log its own record is transiently replaced by its
                // predecessor's, so resolving self by name may describe a
                // different instance. `CatalogCache` tracks the current
                // instance by raft_id, which is never reused.
                //
                // Reading from the cache performs no access check. That is
                // intentional: the same record is readable by any
                // authenticated user through _pico_instance, on which the
                // `public` role holds read.
                let topology_ref = node.catalog_cache.get();
                let Some(this_instance) = topology_ref.try_this_instance() else {
                    return Err(Error::NoSuchInstance(IdOfInstance::RaftId(
                        node.catalog_cache.my_raft_id,
                    )));
                };
                instance = this_instance.clone();
            }
            Some(instance_name) => {
                instance = node.storage.instances.get(instance_name)?;
            }
        }

        let peer_address = node
            .storage
            .peer_addresses
            .get(
                instance.raft_id,
                &traft::ConnectionType::System(traft::SystemConnectionType::Iproto),
            )?
            .unwrap_or_else(|| "<unknown>".into());

        let cluster_name = node.catalog_cache.cluster_name.into();
        let cluster_uuid = node.catalog_cache.cluster_uuid.into();

        Ok(InstanceInfo {
            raft_id: instance.raft_id,
            iproto_advertise: peer_address,
            name: instance.name,
            uuid: instance.uuid,
            replicaset_name: instance.replicaset_name,
            replicaset_uuid: instance.replicaset_uuid,
            cluster_name,
            cluster_uuid,
            current_state: instance.current_state,
            target_state: instance.target_state,
            tier: instance.tier,
            picodata_version: instance.picodata_version,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////
// .proc_instance_info
////////////////////////////////////////////////////////////////////////////////

#[proc(packed_args)]
pub fn proc_instance_info(request: InstanceInfoRequest) -> Result<InstanceInfo, Error> {
    let node = node::global()?;

    let instance_name = match &request {
        InstanceInfoRequest::OneArgument([Some(instance_name)]) => Some(instance_name),
        _ => None,
    };
    InstanceInfo::try_get(node, instance_name)
}

#[derive(Debug, ::serde::Deserialize, ::serde::Serialize)]
#[serde(untagged)]
pub(crate) enum InstanceInfoRequest {
    // FIXME: this is the simplest way I found to support a single optional
    // parameter to the stored procedure. We should probably do something about
    // it in our custom `Encode`/`Decode` traits.
    /// For example in lua:
    /// ```lua
    /// net_box:call('.proc_instance_info') -- current instance
    /// ```
    /// or in python:
    /// ```python
    /// instance.call('.proc_instance_info') # current instance
    /// ```
    NoArguments([(); 0]),

    /// For example in lua:
    /// ```lua
    /// net_box:call('.proc_instance_info', {instance_name}) -- given instance
    /// net_box:call('.proc_instance_info', {box.NULL})      -- current instance
    /// ```
    /// or in python:
    /// ```python
    /// instance.call('.proc_instance_info', instance_name) # given instance
    /// instance.call('.proc_instance_info', None)          # current instance
    /// ```
    OneArgument([Option<InstanceName>; 1]),
}

impl ::tarantool::tuple::Encode for InstanceInfoRequest {}

impl crate::rpc::RequestArgs for InstanceInfoRequest {
    const PROC_NAME: &'static str = crate::proc_name!(proc_instance_info);
    type Response = InstanceInfo;
}

////////////////////////////////////////////////////////////////////////////////
// RaftInfo
////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize)]
pub struct RaftInfo {
    pub id: RaftId,
    pub term: RaftTerm,
    pub applied: RaftIndex,
    pub leader_id: RaftId,
    pub state: node::RaftState,
}

impl tarantool::tuple::Encode for RaftInfo {}

impl RaftInfo {
    #[inline]
    pub fn get(node: &node::Node) -> Self {
        let raft_status = node.status();
        RaftInfo {
            id: raft_status.id,
            term: raft_status.term,
            applied: node.get_index(),
            leader_id: raft_status.leader_id.unwrap_or(0),
            state: raft_status.raft_state,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// .proc_raft_info
////////////////////////////////////////////////////////////////////////////////

#[proc]
pub fn proc_raft_info() -> Result<RaftInfo, Error> {
    let node = node::global()?;

    Ok(RaftInfo::get(node))
}

////////////////////////////////////////////////////////////////////////////////
// .proc_raft_leader_id
////////////////////////////////////////////////////////////////////////////////

#[proc]
pub fn proc_raft_leader_id() -> Result<u64, Error> {
    let node = node::global()?;
    let raft = RaftInfo::get(node);

    Ok(raft.leader_id)
}

////////////////////////////////////////////////////////////////////////////////
// .proc_raft_leader_uuid
////////////////////////////////////////////////////////////////////////////////

#[proc]
pub fn proc_raft_leader_uuid() -> Result<SmolStr, Error> {
    let node = node::global()?;
    let raft = RaftInfo::get(node);

    let storage = &node.storage.instances;
    let leader = storage.get(&raft.leader_id)?;
    Ok(leader.uuid)
}

////////////////////////////////////////////////////////////////////////////////
// .proc_instance_uuid
////////////////////////////////////////////////////////////////////////////////

#[proc]
pub fn proc_instance_uuid() -> Result<SmolStr, Error> {
    let node = node::global()?;
    Ok(node.catalog_cache.my_instance_uuid().into())
}

////////////////////////////////////////////////////////////////////////////////
// .proc_instance_name
////////////////////////////////////////////////////////////////////////////////

#[proc]
fn proc_instance_name(uuid: SmolStr) -> Result<Option<SmolStr>, Error> {
    let node = node::global()?;
    let cache = node.catalog_cache.get();
    match cache.instance_by_uuid(&uuid) {
        Ok(instance) => Ok(Some(instance.name.clone().into())),
        Err(traft::error::Error::NoSuchInstance(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

////////////////////////////////////////////////////////////////////////////////
// .proc_replicaset_name
////////////////////////////////////////////////////////////////////////////////

#[proc]
fn proc_replicaset_name(uuid: SmolStr) -> Result<Option<SmolStr>, Error> {
    let node = node::global()?;
    let cache = node.catalog_cache.get();
    match cache.instance_by_uuid(&uuid) {
        Ok(instance) => Ok(Some(instance.replicaset_name.clone().into())),
        Err(traft::error::Error::NoSuchInstance(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

////////////////////////////////////////////////////////////////////////////////
// .proc_tier_name
////////////////////////////////////////////////////////////////////////////////

#[proc]
fn proc_tier_name(uuid: SmolStr) -> Result<Option<SmolStr>, Error> {
    let node = node::global()?;
    let cache = node.catalog_cache.get();
    match cache.instance_by_uuid(&uuid) {
        Ok(instance) => Ok(Some(instance.tier.clone())),
        Err(traft::error::Error::NoSuchInstance(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

////////////////////////////////////////////////////////////////////////////////
// .proc_instance_dir
////////////////////////////////////////////////////////////////////////////////

fn impl_proc_instance_dir() -> Result<Option<String>, Error> {
    let picodata_config = crate::config::PicodataConfig::get();
    let instance_config = &picodata_config.instance;

    if let Some(working_path) = &instance_config.instance_dir {
        if working_path.is_absolute() {
            Ok(Some(working_path.display().to_string()))
        } else {
            // NOTE(kbezuglyi): `std::path::absolute` does not resolve symlinks,
            // and may succeed even if the path does not exist. Symlink
            // resolution is avoided by occasion, meanwhile path existence
            // confirmation is done intentionally, because if the cluster
            // started without explicit specification of a config file path, we
            // should return `null`, that's why we can't return `null` (the path
            // does not exist anymore), to avoid confusing the end user.
            let absolute_path = std::path::absolute(working_path)?;
            Ok(Some(absolute_path.display().to_string()))
        }
    } else {
        Ok(None)
    }
}

#[proc]
fn proc_instance_dir(uuid: SmolStr) -> Result<Option<String>, Error> {
    let node = node::global()?;
    let requested_uuid = uuid.to_string();
    let my_uuid = node.catalog_cache.my_instance_uuid();

    let is_local = requested_uuid == my_uuid;
    if is_local {
        return impl_proc_instance_dir();
    }

    let Some(instance_name) = remote_instance_name(node, &requested_uuid) else {
        return Ok(None);
    };
    let future = async {
        node.pool
            .call_raw(
                &instance_name,
                crate::proc_name!(proc_instance_dir),
                &(uuid,),
                REDIRECT_RPC_TIMEOUT,
            )
            .await
    };
    fiber::block_on(future)
}

/// The name of the instance to redirect the request to. The catalog cache
/// must not stay borrowed while the fiber waits for the reply: applying a raft
/// entry in the meantime would fail to update the cache.
fn remote_instance_name(node: &node::Node, uuid: &str) -> Option<InstanceName> {
    let cache = node.catalog_cache.get();
    let instance = cache.instance_by_uuid(uuid).ok()?;
    Some(instance.name.clone())
}

////////////////////////////////////////////////////////////////////////////////
// .proc_config_file
////////////////////////////////////////////////////////////////////////////////

fn impl_proc_config_file() -> Result<Option<String>, Error> {
    let picodata_config = crate::config::PicodataConfig::get();
    let instance_config = &picodata_config.instance;

    if let Some(config_path) = &instance_config.config_file {
        if config_path.is_absolute() {
            return Ok(Some(config_path.display().to_string()));
        } else {
            // NOTE(kbezuglyi): `std::path::absolute` does not resolve symlinks,
            // and may succeed even if the path does not exist. Symlink
            // resolution is avoided by occasion, meanwhile path existence
            // confirmation is done intentionally, because if the cluster
            // started without explicit specification of a config file path, we
            // should return `null`, that's why we can't return `null` (the path
            // does not exist anymore), to avoid confusing the end user.
            let absolute_path = std::path::absolute(config_path)?;
            return Ok(Some(absolute_path.display().to_string()));
        }
    } else {
        return Ok(None);
    }
}

#[proc]
fn proc_config_file(uuid: SmolStr) -> Result<Option<String>, Error> {
    let node = node::global()?;
    let requested_uuid = uuid.to_string();
    let my_uuid = node.catalog_cache.my_instance_uuid();

    let is_local = requested_uuid == my_uuid;
    if is_local {
        return impl_proc_config_file();
    }

    let Some(instance_name) = remote_instance_name(node, &requested_uuid) else {
        return Ok(None);
    };
    let future = async {
        node.pool
            .call_raw(
                &instance_name,
                crate::proc_name!(proc_config_file),
                &(uuid,),
                REDIRECT_RPC_TIMEOUT,
            )
            .await
    };
    fiber::block_on(future)
}

////////////////////////////////////////////////////////////////////////////////
// InternalInfo
////////////////////////////////////////////////////////////////////////////////

#[derive(Default, Clone, Debug, ::serde::Serialize, ::serde::Deserialize)]
pub struct InternalInfo<'a> {
    pub main_loop_status: Cow<'a, str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub main_loop_last_entry: Option<RaftEntryInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub main_loop_last_error: Option<SerializableErrorInfo>,

    pub governor_loop_status: Cow<'a, str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub governor_loop_last_error: Option<SerializableErrorInfo>,
    pub governor_step_counter: u64,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub sentinel_last_action: Option<ActionKind>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub sentinel_last_action_reason: Option<SmolStr>,

    /// Raft index at the moment when the last successful auto-online attempt by
    /// sentinel was made.
    ///
    /// The raft index is one of:
    /// - index of the raft entry corresponding to the last instance update we
    ///   requested
    /// - our applied index + 1 at the moment of our last request
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sentinel_index_of_last_success: Option<RaftIndex>,

    /// Number of seconds elapsed since the last successful action.
    /// Note that we return the duration since instead of a timestamp because
    /// we only store the monotonic timestamp which is not very human-friendly
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sentinel_time_since_last_success: Option<f64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub sentinel_fail_streak: Option<SerializableFailStreakInfo>,
}

impl tarantool::tuple::Encode for InternalInfo<'_> {}

impl InternalInfo<'static> {
    pub fn get(node: &node::Node) -> Self {
        let governor = node.governor_loop.status.borrow();

        let mut info = InternalInfo {
            main_loop_status: node.status().main_loop_status.into(),
            governor_loop_status: governor.governor_loop_status.into(),
            governor_step_counter: governor.step_counter,
            ..Default::default()
        };

        let main_loop_info = node.main_loop_info.borrow();
        if let Some(last_entry) = &main_loop_info.last_entry {
            info.main_loop_last_entry = Some(RaftEntryInfo::new(last_entry));
        }
        if let Some(last_error) = &main_loop_info.last_error {
            info.main_loop_last_error = Some(SerializableErrorInfo::new(&last_error.error));
        }

        if let Some(error) = &governor.last_error {
            info.governor_loop_last_error = Some(SerializableErrorInfo::new(error));
        }

        let sentinel = node.sentinel_loop.stats.borrow();
        info.sentinel_last_action = sentinel.last_action_kind;
        info.sentinel_last_action_reason = sentinel.last_action_reason.clone();

        if let Some(time) = sentinel.last_successful_attempt {
            let elapsed = fiber::clock().duration_since(time).as_secs_f64();
            info.sentinel_time_since_last_success = Some(elapsed);
        }

        if let Some(index) = sentinel.next_auto_online_after {
            info.sentinel_index_of_last_success = Some(index);
        }

        if let Some(fail_streak) = &sentinel.fail_streak {
            info.sentinel_fail_streak = Some(SerializableFailStreakInfo::new(fail_streak));
        }

        info
    }
}

#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize)]
pub struct SerializableFailStreakInfo {
    /// Number of consequitive failures with the same error.
    pub count: u32,
    /// Seconds since the first failure in the fail streak.
    pub time_since_start: f64,
    /// Seconds since the last failure in the fail streak.
    pub time_since_last_try: f64,
    /// The error value of the fail streak.
    /// If the error code changes the fail streak is reset.
    pub error: SerializableErrorInfo,
}

impl SerializableFailStreakInfo {
    #[inline(always)]
    fn new(info: &FailStreakInfo) -> Self {
        let now = fiber::clock();
        Self {
            count: info.count,
            time_since_start: now.duration_since(info.start).as_secs_f64(),
            time_since_last_try: now.duration_since(info.last_try).as_secs_f64(),
            error: SerializableErrorInfo::new(&info.error),
        }
    }
}

#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize)]
pub struct SerializableErrorInfo {
    code: u32,
    message: String,
    file: Option<String>,
    line: Option<u32>,
}

impl SerializableErrorInfo {
    #[inline(always)]
    fn new(e: &BoxError) -> Self {
        Self {
            code: e.error_code(),
            message: e.message().into(),
            file: e.file().map(String::from),
            line: e.line(),
        }
    }
}

#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize)]
pub struct RaftEntryInfo {
    term: RaftTerm,
    index: RaftIndex,
    payload: String,
}

impl RaftEntryInfo {
    fn new(entry: &crate::traft::Entry) -> Self {
        Self {
            term: entry.term,
            index: entry.index,
            payload: entry.payload().to_string(),
        }
    }
}

#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize)]
pub struct HttpServerInfo {
    pub host: SmolStr,
    pub port: u16,
}

impl tarantool::tuple::Encode for HttpServerInfo {}

#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize, tlua::LuaRead)]
pub struct SlabInfo {
    #[allow(dead_code)]
    pub items_size: u64,
    #[allow(dead_code)]
    pub items_used_ratio: SmolStr,
    pub quota_size: u64,
    #[allow(dead_code)]
    pub quota_used_ratio: SmolStr,
    #[allow(dead_code)]
    pub arena_used_ratio: SmolStr,
    #[allow(dead_code)]
    pub items_used: u64,
    pub quota_used: u64,
    #[allow(dead_code)]
    pub arena_size: u64,
    #[allow(dead_code)]
    pub arena_used: u64,
}

impl tarantool::tuple::Encode for SlabInfo {}

/// Info returned from [`.proc_runtime_info_v2`].
///
/// [`.proc_runtime_info_v2`]: proc_runtime_info_v2
#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize)]
pub struct RuntimeInfo<'a> {
    pub raft: RaftInfo,
    pub internal: InternalInfo<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpServerInfo>,
    pub version_info: VersionInfo,
    pub slab_info: SlabInfo,
    pub slab_system_info: SlabInfo,
}

impl tarantool::tuple::Encode for RuntimeInfo<'_> {}

impl RuntimeInfo<'static> {
    pub fn try_get(node: &node::Node) -> Result<Self, Error> {
        let lua = tarantool::lua_state();
        let host_port: Option<(SmolStr, SmolStr)> = lua.eval(
            "if pico.httpd ~= nil then
                return pico.httpd.host, pico.httpd.port
            else
                return nil
            end",
        )?;
        let mut http = None;
        if let Some((host, port)) = host_port {
            let port = port.parse::<u16>().map_err(Error::other)?;
            http = Some(HttpServerInfo { host, port });
        }
        let slab_info = lua.eval("return box.slab.info();")?;
        let slab_system_info = lua.eval("return box.slab.system_info();")?;

        Ok(RuntimeInfo {
            raft: RaftInfo::get(node),
            internal: InternalInfo::get(node),
            http,
            version_info: VersionInfo::current().clone(),
            slab_info,
            slab_system_info,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////
// .proc_runtime_info_v2
////////////////////////////////////////////////////////////////////////////////

#[proc]
pub fn proc_runtime_info_v2() -> Result<RuntimeInfo<'static>, Error> {
    let node = node::global()?;

    RuntimeInfo::try_get(node)
}

////////////////////////////////////////////////////////////////////////////////
// .proc_get_config
////////////////////////////////////////////////////////////////////////////////

#[proc]
pub fn proc_get_config() -> Result<rmpv::Value, Error> {
    Ok(PicodataConfig::get().parameters_with_sources_as_rmpv())
}

////////////////////////////////////////////////////////////////////////////////
// .proc_get_vshard_config
////////////////////////////////////////////////////////////////////////////////

#[proc]
pub fn proc_get_vshard_config(tier_name: Option<SmolStr>) -> Result<RawByteBuf, Error> {
    let node = node::global()?;
    let tier_name = if let Some(tier_name) = tier_name {
        tier_name
    } else {
        node.catalog_cache.my_tier_name().into()
    };
    let Some(tier) = node.storage.tiers.by_name(&tier_name)? else {
        return Err(Error::NoSuchTier(tier_name));
    };

    let config = VshardConfig::from_storage(node, &tier.name, tier.bucket_count)?;
    let data = rmp_serde::to_vec_named(&config).map_err(Error::other)?;
    Ok(RawByteBuf::from(data))
}

////////////////////////////////////////////////////////////////////////////////
// .proc_instance_health_status
////////////////////////////////////////////////////////////////////////////////

#[proc]
pub fn proc_instance_health_status(uuid: SmolStr) -> Result<Option<HealthStatus>, Error> {
    let node = node::global()?;
    if uuid == node.catalog_cache.my_instance_uuid() {
        let status = crate::http_server::http_api_health_status()?;
        return Ok(Some(status));
    }

    let Some(instance_name) = remote_instance_name(node, &uuid) else {
        return Ok(None);
    };
    let future = async {
        node.pool
            .call_raw(
                &instance_name,
                crate::proc_name!(proc_instance_health_status),
                &(uuid,),
                REDIRECT_RPC_TIMEOUT,
            )
            .await
    };
    fiber::block_on(future)
}

////////////////////////////////////////////////////////////////////////////////
// .proc_instance_details
////////////////////////////////////////////////////////////////////////////////

/// Upstream replication info for [ReplicationDetails].
#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize, tlua::LuaRead)]
#[serde(rename_all = "camelCase")]
pub struct ReplicationUpstream {
    pub status: String,
    pub idle: f64,
    pub peer: Option<String>,
    pub lag: f64,
}

/// Downstream replication info for [ReplicationDetails].
#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize, tlua::LuaRead)]
#[serde(rename_all = "camelCase")]
pub struct ReplicationDownstream {
    pub status: String,
    pub idle: Option<f64>,
    pub vclock: Option<HashMap<u64, u64>>,
    pub lag: Option<f64>,
}

/// Per-replica entry from `box.info.replication`.
#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize, tlua::LuaRead)]
#[serde(rename_all = "camelCase")]
pub struct ReplicationDetails {
    pub id: u64,
    pub uuid: String,
    pub lsn: u64,
    pub upstream: Option<ReplicationUpstream>,
    pub downstream: Option<ReplicationDownstream>,
}

/// Log configuration info for [InstanceDetails].
#[derive(Clone, Debug, Default, PartialEq, ::serde::Serialize, ::serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogDetails {
    pub level: Option<String>,
    pub destination: Option<String>,
    pub format: Option<String>,
}

/// Memtx configuration info for [InstanceDetails].
#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemtxDetails {
    pub memory: String,
    pub system_memory: String,
    pub max_tuple_size: String,
}

/// Vinyl configuration info for [InstanceDetails].
#[derive(Clone, Debug, Default, PartialEq, ::serde::Serialize, ::serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VinylDetails {
    pub memory: Option<String>,
    pub cache: Option<String>,
    pub bloom_fpr: Option<f32>,
    pub max_tuple_size: Option<String>,
    pub page_size: Option<String>,
    pub range_size: Option<String>,
    pub run_count_per_level: Option<i32>,
    pub run_size_ratio: Option<f32>,
    pub read_threads: Option<i32>,
    pub write_threads: Option<i32>,
    pub timeout: Option<f32>,
}

impl LogDetails {
    pub fn into_option(self) -> Option<Self> {
        (self != Self::default()).then_some(self)
    }
}

impl VinylDetails {
    pub fn into_option(self) -> Option<Self> {
        (self != Self::default()).then_some(self)
    }
}

/// Instance-local info (config + box.info) returned from [proc_instance_details].
#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize)]
pub struct InstanceDetails {
    pub instance_dir: String,
    pub backup_dir: String,
    pub admin_socket: String,
    pub share_dir: String,
    pub audit: Option<String>,
    pub log: LogDetails,
    pub memtx: MemtxDetails,
    pub vinyl: VinylDetails,
    pub replication: HashMap<u64, ReplicationDetails>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin: Option<HashMap<String, PluginConfig>>,
}

impl tarantool::tuple::Encode for InstanceDetails {}

fn get_replication() -> Result<HashMap<u64, ReplicationDetails>, tlua::LuaError> {
    let lua = tarantool::lua_state();
    let the_box: tlua::LuaTable<_> = lua.get("box").ok_or_else(tlua::WrongType::default)?;
    let info: tlua::Indexable<_> = the_box.try_get("info")?;
    info.try_get("replication")
}

pub fn impl_proc_instance_details() -> Result<InstanceDetails, Error> {
    let picodata_config = PicodataConfig::get();
    let instance = &picodata_config.instance;
    let vinyl = &instance.vinyl;
    let memtx = &instance.memtx;
    let log = &instance.log;

    let replication = get_replication()?;

    Ok(InstanceDetails {
        instance_dir: instance.instance_dir().display().to_string(),
        backup_dir: instance.backup_dir().display().to_string(),
        admin_socket: instance.admin_socket().display().to_string(),
        share_dir: instance.share_dir().display().to_string(),
        audit: instance.audit.clone(),
        log: LogDetails {
            level: log.level.map(|l| l.to_string()),
            destination: log.destination.clone(),
            format: log.format.map(|f| f.to_string()),
        },
        memtx: MemtxDetails {
            memory: memtx
                .memory
                .as_ref()
                .expect("is set in PicodataConfig::set_defaults_explicitly")
                .to_string(),
            system_memory: memtx
                .system_memory
                .as_ref()
                .expect("is set in PicodataConfig::set_defaults_explicitly")
                .to_string(),
            max_tuple_size: memtx
                .max_tuple_size
                .as_ref()
                .expect("is set in PicodataConfig::set_defaults_explicitly")
                .to_string(),
        },
        vinyl: VinylDetails {
            memory: vinyl.memory.as_ref().map(|b| b.to_string()),
            cache: vinyl.cache.as_ref().map(|b| b.to_string()),
            bloom_fpr: vinyl.bloom_fpr,
            max_tuple_size: vinyl.max_tuple_size.as_ref().map(|b| b.to_string()),
            page_size: vinyl.page_size.as_ref().map(|b| b.to_string()),
            range_size: vinyl.range_size.as_ref().map(|b| b.to_string()),
            run_count_per_level: vinyl.run_count_per_level,
            run_size_ratio: vinyl.run_size_ratio,
            read_threads: vinyl.read_threads,
            write_threads: vinyl.write_threads,
            timeout: vinyl.timeout,
        },
        replication,
        plugin: instance.plugin.clone(),
    })
}

#[proc]
pub fn proc_instance_details() -> Result<InstanceDetails, Error> {
    impl_proc_instance_details()
}
