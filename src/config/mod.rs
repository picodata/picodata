pub mod ldap;
mod legacy;
pub mod listener;
pub mod local_dynamic;
pub mod observer;
pub mod tls;

use crate::access_control::validate_password;
use crate::address::{
    AddressConflict, AddressConflictChecker, HttpAddress, IprotoAddress, PluginAddress,
};
use crate::cli::args;
use crate::cli::args::{LogLevel, CONFIG_PARAMETERS_ENV};
use crate::failure_domain::FailureDomain;
use crate::instance::InstanceName;
use crate::introspection::leaf_field_paths;
use crate::introspection::FieldInfo;
use crate::introspection::Introspection;
use crate::replicaset::ReplicasetName;
use crate::schema::ADMIN_ID;
use crate::schema::ADMIN_NAME;
use crate::sql::storage::STATEMENT_CACHE;
use crate::sql::value_type_str;
use crate::storage::{self, DbConfig, SystemTable};
use crate::system_parameter_name;
use crate::tarantool::{set_cfg_field_from_rmpv, set_vdbe_opcode_yield_count};
use crate::tier::default_can_vote;
use crate::tier::Tier;
use crate::tier::TierConfig;
use crate::tier::DEFAULT_TIER;
use crate::tlog;
use crate::traft;
use crate::traft::error::Error;
use crate::traft::op::Dml;
use crate::traft::RaftSpaceAccess;
use crate::traft::Result;
use crate::util::file_exists;
use crate::util::NoYieldsRefCell;
use crate::util::{cast_and_encode, edit_distance};
use crate::{column_name, static_ref};
use crate::{config_parameter_path, sql};
use ::sql::ir::options;
use ::sql::ir::value::{EncodedValue, Value};
use observer::AtomicObserverProvider;
use rand::TryRng;
use serde_yaml::Value as YamlValue;
use smol_str::SmolStr;
use std::collections::HashMap;
use std::collections::HashSet;
use std::convert::{From, Into};
use std::fmt::{Display, Formatter};
use std::io::Write;
use std::path::PathBuf;
use std::path::{Component, Path};
use std::rc::Rc;
use std::str::FromStr;
use std::{env, fs};
use tarantool::auth::{AuthData, AuthDef, AuthMethod};
use tarantool::tuple::Tuple;

pub use crate::address::{
    DEFAULT_IPROTO_PORT, DEFAULT_LISTEN_HOST, DEFAULT_PGPROTO_PORT, DEFAULT_USERNAME,
};

pub use listener::{
    HttpConfig, IprotoConfig, PgprotoConfig, PluginConfig, PluginListenerConfig,
    PluginServiceConfig,
};

pub const DEFAULT_CONFIG_FILE_NAME: &str = "picodata.yaml";
pub(crate) const DEFAULT_SQL_PREEMPTION: bool = false;
pub(crate) const DEFAULT_SQL_PREDICATE_PROPAGATION: bool = true;
pub(crate) const DEFAULT_SQL_PREEMPTION_INTERVAL_US: u64 = 500;
pub(crate) const DEFAULT_SQL_PREEMPTION_OPCODE_MAX: u64 = 1024;
pub(crate) const DEFAULT_SQL_LOG: bool = false;
pub(crate) const DEFAULT_SQL_RUNTIME_CONCURRENCY_MAX: u64 = 50;
pub(crate) const DEFAULT_SQL_PARSE_STEP_MAX: u64 = ::sql::frontend::sql::DEFAULT_STEP_MAX as u64;
pub const DEFAULT_EXPERIMENTAL_SHARDING_IMPLEMENTATION: bool = false;
pub const DEFAULT_REPLICATION_MODE: ReplicationMode = ReplicationMode::Async;
pub(crate) const DEFAULT_RAFT_WAL_MODE: &str = "write";
pub const DEFAULT_GOVERNOR_DDL_RPC_TIMEOUT: f64 = 30.0;
pub const DEFAULT_GOVERNOR_COMMON_RPC_TIMEOUT: f64 = 7.0;
/// 30 minutes.
pub const DEFAULT_JWT_AUTH_TOKEN_LIFETIME: u64 = 30 * 60;
/// 120 hours.
pub const DEFAULT_JWT_REFRESH_TOKEN_LIFETIME: u64 = 120 * 60 * 60;

pub use ::sql::ir::types::DomainType as SbroadType;
pub use tls::{TlsClientMethod, TlsClientSettings, TlsListenerSettings};

////////////////////////////////////////////////////////////////////////////////
// ReplicationMode
////////////////////////////////////////////////////////////////////////////////

::tarantool::define_str_enum! {
    /// Replication mode of a tier.
    ///
    /// In [`Async`](Self::Async) mode (the default) writes are confirmed by the
    /// master without waiting for replicas. In [`Sync`](Self::Sync) mode sharded
    /// tables created in the tier use Tarantool's `is_sync` flag and a quorum of
    /// replicas must confirm a write before it returns success.
    #[derive(Default)]
    pub enum ReplicationMode {
        #[default]
        Async = "async",
        Sync = "sync",
    }
}

impl ReplicationMode {
    /// Returns `true` if this is the [`Sync`](Self::Sync) mode.
    #[inline(always)]
    pub fn is_sync(&self) -> bool {
        matches!(self, ReplicationMode::Sync)
    }
}

////////////////////////////////////////////////////////////////////////////////
// RaftWalMode
////////////////////////////////////////////////////////////////////////////////

::tarantool::define_str_enum! {
    /// Which part of the raft state must survive a host crash.
    ///
    /// [`Write`](Self::Write), the default: the term, the vote, the snapshots,
    /// the topology changes are made durable, while the log entries and the
    /// commit/apply indexes follow the tier's `wal_mode`.
    /// [`Sync`](Self::Sync) fsyncs the log entries as well, so an ack means
    /// the entry is on disk.
    #[derive(Default)]
    pub enum RaftWalMode {
        #[default]
        Write = "write",
        Sync = "sync",
    }
}

impl RaftWalMode {
    /// Returns `true` if this is the [`Sync`](Self::Sync) mode.
    #[inline(always)]
    pub fn is_sync(&self) -> bool {
        matches!(self, RaftWalMode::Sync)
    }
}

////////////////////////////////////////////////////////////////////////////////
// PicodataConfig
////////////////////////////////////////////////////////////////////////////////

#[derive(PartialEq, Default, Debug, Clone, serde::Deserialize, serde::Serialize, Introspection)]
pub struct PicodataConfig {
    #[serde(default)]
    #[introspection(nested)]
    pub cluster: ClusterConfig,

    #[serde(default)]
    #[introspection(nested)]
    pub instance: InstanceConfig,

    #[serde(flatten)]
    #[introspection(ignore)]
    pub unknown_sections: HashMap<String, YamlValue>,

    #[serde(skip)]
    #[introspection(ignore)]
    pub parameter_sources: ParameterSourcesMap,
}

fn validate_args(args: &args::Run) -> Result<(), Error> {
    if args.init_replication_factor.is_some() && args.config.is_some() {
        return Err(Error::other("error: option `--init-replication-factor` cannot be used with `--config` simultaneously"));
    }

    Ok(())
}

pub static mut GLOBAL_CONFIG: Option<Box<PicodataConfig>> = None;

fn to_absolute_path(path: &PathBuf) -> PathBuf {
    let normalize_path = |path: &PathBuf| {
        let mut parts = Vec::new();

        for comp in path.components() {
            match comp {
                Component::CurDir => {
                    // skip "."
                }
                Component::ParentDir => {
                    if let Some(last) = parts.last() {
                        if *last != Component::RootDir {
                            parts.pop();
                        }
                    }
                }
                _ => parts.push(comp),
            }
        }

        let mut normalized = PathBuf::new();
        for comp in parts {
            normalized.push(comp.as_os_str());
        }
        normalized
    };

    if path.exists() {
        // Path exists -> use builtin fs function (otherwise it throws error).
        fs::canonicalize(path).expect("fs canonicalization should succeed on existing path")
    } else {
        // Path doesn’t exist -> join with cwd and normalize syntactically.
        let joined = if path.is_absolute() {
            path
        } else {
            &env::current_dir()
                .expect("cwd should be retrieved")
                .join(path)
        };
        normalize_path(joined)
    }
}

impl PicodataConfig {
    pub fn init(args: args::Run) -> Result<&'static Self, Error> {
        validate_args(&args)?;

        let cwd = std::env::current_dir();
        let cwd = cwd.as_deref().unwrap_or_else(|_| Path::new("."));
        let default_path = cwd.join(DEFAULT_CONFIG_FILE_NAME);
        let args_path = args.config.clone().map(|path| {
            if path.is_absolute() {
                path
            } else {
                cwd.join(path)
            }
        });

        let mut config_path = None;
        let mut config_from_file = None;
        if let Some(args_path) = &args_path {
            config_path = Some(args_path);
            config_from_file = Some(Self::read_yaml_file(args_path)?);
        } else if file_exists(&default_path) {
            #[rustfmt::skip]
            tlog!(Info, "Reading configuration file '{DEFAULT_CONFIG_FILE_NAME}' in the current working directory '{}'.", cwd.display());
            config_path = Some(&default_path);
            config_from_file = Some(Self::read_yaml_file(&default_path)?);
        }

        let mut parameter_sources = ParameterSourcesMap::default();
        // Initialize the logger as soon as possible so that as many messages as possible
        // go into the destination expected by user.
        init_core_logger(
            args.log.as_deref(),
            args.log_level,
            config_from_file.as_deref(),
            &mut parameter_sources,
        )?;

        if let Some(args_path) = &args_path {
            if args_path != &default_path && file_exists(&default_path) {
                let cwd = cwd.display();
                let args_path = args_path.display();
                #[rustfmt::skip]
                tlog!(Warning, "A path to configuration file '{args_path}' was provided explicitly,
but a '{DEFAULT_CONFIG_FILE_NAME}' file in the current working directory '{cwd}' also exists.
Using configuration file '{args_path}'.");
            }
        }

        let mut config = if let Some(mut config) = config_from_file {
            config.validate_from_file()?;
            #[rustfmt::skip]
            mark_non_none_field_sources(&mut parameter_sources, &config, ParameterSource::ConfigFile);

            if args.config.is_some() {
                #[rustfmt::skip]
                parameter_sources.insert("instance.config_file".into(), ParameterSource::CommandlineOrEnvironment);
            }

            assert!(config_path.is_some());
            config.instance.config_file = config_path.cloned();

            // Make the backup_dir an absolute path.
            config.instance.backup_dir = config.instance.backup_dir.as_ref().map(to_absolute_path);

            config
        } else {
            Default::default()
        };

        config.set_from_args_and_env(args, &mut parameter_sources)?;

        config.handle_deprecated_parameters(&mut parameter_sources)?;

        config.set_defaults_explicitly(&parameter_sources);

        config.validate_common()?;

        config.parameter_sources = parameter_sources;

        // Safe, because we only initialize config once in a single thread.
        let config_ref = unsafe {
            assert!(static_ref!(const GLOBAL_CONFIG).is_none());
            static_ref!(mut GLOBAL_CONFIG).insert(config)
        };

        Ok(config_ref)
    }

    /// Fulfill the unset config fields which have defaults
    ///
    /// # Errors:
    /// - Invalid `Self`
    pub fn populate_restore_defaults(&mut self) -> Result<(), Error> {
        self.validate_from_file()?;
        let mut parameter_sources = ParameterSourcesMap::default();

        #[rustfmt::skip]
		mark_non_none_field_sources(&mut parameter_sources, self, ParameterSource::ConfigFile);

        self.set_defaults_explicitly(&parameter_sources);

        Ok(())
    }

    #[inline(always)]
    pub fn try_get() -> Option<&'static Self> {
        // SAFETY:
        // - only called from main thread
        // - never mutated after initialization
        unsafe { static_ref!(const GLOBAL_CONFIG).as_deref() }
    }

    #[inline(always)]
    pub fn get() -> &'static Self {
        // SAFETY:
        // - only called from main thread
        // - never mutated after initialization
        unsafe {
            static_ref!(const GLOBAL_CONFIG)
                .as_ref()
                .expect("shouldn't be called before config is initialized")
        }
    }

    /// Generates the configuration with parameters set to the default values
    /// where applicable.
    ///
    /// Note that this is different from [`Self::default`], which returns an
    /// "empty" instance of `Self`, because we need to distinguish between
    /// parameters being unspecified and parameters being set to the default
    /// value explicitly.
    pub fn with_defaults() -> Self {
        let mut config = Self::default();
        config.set_defaults_explicitly(&Default::default());

        // This isn't set by set_defaults_explicitly, because we expect the
        // tiers to be specified explicitly when the config file is provided.
        let tier = vec![(
            DEFAULT_TIER.to_string(),
            TierConfig {
                replication_factor: Some(1),
                can_vote: true,
                bucket_count: Some(sql::DEFAULT_BUCKET_COUNT),
                ..Default::default()
            },
        )];
        config.cluster.tier = Some(tier);

        // Same story as with `cluster.tier`, the cluster name must be provided
        // in the config file.
        config.cluster.name = Some("demo".into());

        // Same story as with `cluster.tier`: instance.tier must be specified
        // explicitly in the config file but for `picodata config default` we
        // provide the default value.
        config.instance.tier = Some(DEFAULT_TIER.to_string());

        config
    }

    #[inline]
    pub fn read_yaml_file(path: impl AsRef<Path>) -> Result<Box<Self>, Error> {
        let contents = std::fs::read_to_string(path.as_ref()).map_err(|e| {
            Error::other(format!(
                "can't read from '{}': {e}",
                path.as_ref().display()
            ))
        })?;
        Self::read_yaml_contents(&contents)
    }

    #[inline]
    pub fn read_yaml_contents(contents: &str) -> Result<Box<Self>, Error> {
        let config = serde_yaml::from_str(contents).map_err(Error::invalid_configuration)?;
        Ok(config)
    }

    /// Sets parameters of `self` to values from `args` as well as current
    /// environment variables. Updates `parameter_sources` specifying the source
    /// for each parameter which is updated by this function.
    pub fn set_from_args_and_env(
        &mut self,
        args: args::Run,
        parameter_sources: &mut ParameterSourcesMap,
    ) -> Result<(), Error> {
        let mut config_from_args = Self::default();

        // TODO: add forbid_conflicts_with_args so that it's considered an error
        // if a parameter is specified both in the config and in the command line
        // arguments

        // We have to parse the environment variable explicitly, because clap
        // will ignore it for us in case the -c option was also provided.
        //
        // Also we do this before copying other fields from `args`, so that
        // parameters provided on command line have higher priority. But there's
        // a problem here, because as a result PICODATA_CONFIG_PARAMETERS env
        // var has lower priority then other PICODATA_* env vars, while
        // --config-parameters parameter has higher priority then other cli args.
        if let Ok(env) = std::env::var(CONFIG_PARAMETERS_ENV) {
            for (path, yaml) in parse_picodata_config_parameters_env(&env)? {
                config_from_args
                    .set_field_from_yaml(path, yaml)
                    .map_err(Error::invalid_configuration)?;
            }
        }

        if let Some(instance_dir) = args.instance_dir {
            config_from_args.instance.instance_dir = Some(instance_dir);
        }

        if let Some(backup_dir) = args.backup_dir {
            config_from_args.instance.backup_dir = Some(to_absolute_path(&backup_dir));
        }

        if let Some(cluster_name) = args.cluster_name {
            config_from_args.cluster.name = Some(cluster_name);
        }

        if args.shredding {
            config_from_args.cluster.shredding = Some(true);
        }

        if let Some(instance_name) = args.instance_name {
            config_from_args.instance.name = Some(instance_name);
        }

        if let Some(replicaset_name) = args.replicaset_name {
            config_from_args.instance.replicaset_name = Some(replicaset_name);
        }

        if let Some(tier) = args.tier {
            config_from_args.instance.tier = Some(tier);
        }

        if let Some(init_replication_factor) = args.init_replication_factor {
            config_from_args.cluster.default_replication_factor = Some(init_replication_factor);
        }

        if !args.failure_domain.is_empty() {
            let map = args.failure_domain.into_iter();
            config_from_args.instance.failure_domain = Some(FailureDomain::from(map));
        }

        // We change the lowering of the CLI argument depending on whether the deprecated non-unified options are used.
        // This is necessary to prevent a conflict check between ununified and unified config options from firing.
        let have_old_iproto_options;
        #[expect(deprecated)]
        {
            have_old_iproto_options = [
                config_parameter_path!(instance.listen),
                config_parameter_path!(instance.iproto_listen),
                config_parameter_path!(instance.iproto_advertise),
                config_parameter_path!(instance.iproto_tls.enabled),
                config_parameter_path!(instance.iproto_tls.cert_file),
                config_parameter_path!(instance.iproto_tls.key_file),
                config_parameter_path!(instance.iproto_tls.ca_file),
            ]
            .into_iter()
            .any(|key| parameter_sources.contains_key(key));
        }

        #[expect(deprecated)]
        if let Some(address) = args.iproto_advertise {
            if have_old_iproto_options {
                config_from_args.instance.iproto_advertise = Some(address)
            } else {
                config_from_args.instance.iproto.advertise = Some(address);
            }
        }

        if let Some(iproto_listen) = args.iproto_listen {
            #[expect(deprecated)]
            if have_old_iproto_options {
                config_from_args.instance.iproto_listen = Some(iproto_listen);
            } else {
                config_from_args.instance.iproto.listen = Some(iproto_listen);
            }
        }

        #[allow(deprecated)]
        if let Some(listen) = args.listen {
            config_from_args.instance.listen = Some(listen);
        }

        // same as for iproto, lower it to "old" or "new" config keys depending on already set keys.
        let have_old_http_options;
        #[expect(deprecated)]
        {
            have_old_http_options = [
                config_parameter_path!(instance.http_listen),
                config_parameter_path!(instance.https.enabled),
                config_parameter_path!(instance.https.cert_file),
                config_parameter_path!(instance.https.key_file),
                config_parameter_path!(instance.https.ca_file),
                config_parameter_path!(instance.https.password_file),
            ]
            .into_iter()
            .any(|key| parameter_sources.contains_key(key));
        }

        #[expect(deprecated)]
        if let Some(http_listen) = args.http_listen {
            if have_old_http_options {
                config_from_args.instance.http_listen = Some(http_listen);
            } else {
                config_from_args.instance.http.listen = Some(http_listen);
            }
        }

        if let Some(pg_advertise) = args.pg_advertise {
            config_from_args.instance.pgproto.advertise = Some(pg_advertise);
        }

        if let Some(pg_listen) = args.pg_listen {
            config_from_args.instance.pgproto.listen = Some(pg_listen);
        }

        if !args.peers.is_empty() {
            config_from_args.instance.peer = Some(args.peers);
        }

        if let Some(log_level) = args.log_level {
            config_from_args.instance.log.level = Some(log_level);
        }

        if let Some(log_destination) = args.log {
            config_from_args.instance.log.destination = Some(log_destination);
        }

        if let Some(audit_destination) = args.audit {
            config_from_args.instance.audit = Some(audit_destination);
        }

        config_from_args.instance.share_dir = args.share_dir;

        if let Some(admin_socket) = args.admin_sock {
            config_from_args.instance.admin_socket = Some(admin_socket);
        }

        if let Some(script) = args.script {
            config_from_args.instance.deprecated_script = Some(script);
        }

        if let Some(memtx_memory) = args.memtx_memory {
            config_from_args.instance.memtx.memory = Some(memtx_memory);
        }

        if let Some(memtx_system_memory) = args.memtx_system_memory {
            config_from_args.instance.memtx.system_memory = Some(memtx_system_memory);
        }

        if let Some(memtx_max_tuple_size) = args.memtx_max_tuple_size {
            config_from_args.instance.memtx.max_tuple_size = Some(memtx_max_tuple_size);
        }

        if let Some(present_legacy_vars) = ldap::LdapSection::check_for_legacy_env() {
            let have_ldap_configuration = leaf_field_paths::<PicodataConfig>()
                .iter()
                .filter(|v| v.starts_with(config_parameter_path!(instance.ldap)))
                .into_iter()
                .any(|key| parameter_sources.contains_key(key));

            if have_ldap_configuration {
                return Err(Error::InvalidConfiguration(format!(
                    "LDAP cannot be configured both via the legacy environment variables \
                        (TT_LDAP_*) and via the yaml file. Offending variables: {:?}",
                    present_legacy_vars
                )));
            }

            tlog!(
                Warning,
                "Configuring LDAP via TT_LDAP_* environment variables is deprecated. \
                Migrate to using the yaml file or other regular means.\
                Offending variables: {:?}",
                present_legacy_vars
            );

            config_from_args.instance.ldap = ldap::LdapSection::migrate_from_legacy_env()
                .map_err(Error::InvalidConfiguration)?;
        }

        // --config-parameter has higher priority than other command line
        // arguments as a side effect of the fact that clap doesn't tell us
        // where the value came from: cli or env. Because we want
        // --config-parameter to have higher priority then other ENV
        // parameters, it must also be higher priority then other cli args.
        // Very sad...
        for item in args.config_parameter {
            let Some((path, yaml)) = item.split_once('=') else {
                return Err(Error::InvalidConfiguration(format!(
                    "failed parsing --config-parameter value: expected '=' after '{item}'"
                )));
            };
            config_from_args
                .set_field_from_yaml(path.trim(), yaml.trim())
                .map_err(Error::invalid_configuration)?;
        }

        // All of the parameters set above came from CommandlineOrEnvironment
        #[rustfmt::skip]
        mark_non_none_field_sources(parameter_sources, &config_from_args, ParameterSource::CommandlineOrEnvironment);

        // Only now after sources are marked we can move the actual values into
        // our resulting config.
        self.move_non_none_fields_from(config_from_args);

        Ok(())
    }

    fn set_defaults_explicitly(&mut self, parameter_sources: &ParameterSourcesMap) {
        for path in &leaf_field_paths::<Self>() {
            if !matches!(
                parameter_sources.get(path),
                None | Some(ParameterSource::Default)
            ) {
                // Parameter value was already set from a config file, or arugments, etc.
                continue;
            }

            let Some(default) = self
                // This function will use the already specified parameters for
                // generating defaults for other dependent parameters. However
                // it doesn't do any sort of topological sorting, so it may
                // result in a panic if `#[introspection(config_default = ...)]`
                // expressions contain any unwraps. So we must sort the
                // parameters manually now
                .get_field_default_value_as_rmpv(path)
                .expect("paths are correct")
            else {
                continue;
            };

            self.set_field_from_rmpv(path, &default)
                .expect("same type, path is correct");
            // Could do this, but if parameter source is not set, it's implied to be ParameterSource::Default, so...
            // mark_non_none_field_sources(&mut parameter_sources, &config, ParameterSource::Default);
        }

        // `memtx.dir` and `vinyl.dir` default to `instance_dir`, but the
        // `Introspection` derive can't express that: `config_default`
        // expressions are evaluated with `self` scoped to the struct that
        // owns the field (`MemtxSection`/`VinylSection`), which don't have
        // access to `instance_dir`. So the fallback is applied here instead.
        if self.instance.memtx.dir.is_none() {
            self.instance.memtx.dir = Some(self.instance.instance_dir().clone());
        }
        if self.instance.vinyl.dir.is_none() {
            self.instance.vinyl.dir = Some(self.instance.instance_dir().clone());
        }
    }

    /// Does checks which are applicable to configuration loaded from a file.
    fn validate_from_file(&self) -> Result<(), Error> {
        // XXX: This is kind of a hack. If a config file is provided we require
        // it to define the list of initial tiers. However if config file wasn't
        // specified, there's no way to define tiers, so we just ignore that
        // case and create a dummy "default" tier.
        if let Some(tiers) = &self.cluster.tier {
            if tiers.is_empty() {
                return Err(Error::invalid_configuration(
                    "empty `cluster.tier` section which is required to define the initial tiers",
                ));
            }
        }

        if self.cluster.name.is_none() {
            return Err(Error::invalid_configuration(
                "empty `cluster.name` parameter which is required to define instance membership",
            ));
        }

        let mut unknown_parameters = vec![];
        if !self.unknown_sections.is_empty() {
            report_unknown_fields(
                "",
                &self.unknown_sections,
                PicodataConfig::FIELD_INFOS,
                &mut unknown_parameters,
            )
        }

        // TODO: for future compatibility this is a very bad approach. Image if
        // you will this scenario, picodata 69.3 has added a new parameter
        // "maximum_security" and now we want to add it to the config file.
        // But we have a picodata.yaml file for picodata 42.8 which is already deployed,
        // we add the new parameter to that config and then we try to start the
        // old picodata with the new config, and what we get? Error. Now you
        // have to go and copy-paste all of your config files and have at least
        // one for each picodata version. You probably want to this anyway, but
        // it's going to be incredibly annoying to deal with this when you're
        // just trying to tinker with stuff. For that reason we're gonna have a
        // parameter "strictness" or preferrably a better named one.
        if !self.cluster.unknown_parameters.is_empty() {
            report_unknown_fields(
                "cluster.",
                &self.cluster.unknown_parameters,
                ClusterConfig::FIELD_INFOS,
                &mut unknown_parameters,
            );
        }

        if !self.instance.unknown_parameters.is_empty() {
            report_unknown_fields(
                "instance.",
                &self.instance.unknown_parameters,
                InstanceConfig::FIELD_INFOS,
                &mut unknown_parameters,
            );
        }

        if !unknown_parameters.is_empty() {
            let mut buffer = Vec::with_capacity(512);
            _ = write!(&mut buffer, "unknown parameters: ");
            for (param, i) in unknown_parameters.iter().zip(1..) {
                _ = write!(&mut buffer, "`{}{}`", param.prefix, param.name);

                // TODO: this is a temporary help message implied only for 24.6 version
                if param.name == "instance_id"
                    || param.name == "cluster_id"
                    || param.name == "replicased_id"
                {
                    _ = write!(&mut buffer, " (did you mean `name`?)");
                    continue;
                } else if let Some(best_match) = param.best_match {
                    _ = write!(&mut buffer, " (did you mean `{best_match}`?)");
                }

                if i != unknown_parameters.len() {
                    _ = write!(&mut buffer, ", ");
                }
            }
            let msg = String::from_utf8_lossy(&buffer);
            return Err(Error::InvalidConfiguration(msg.into()));
        }

        Ok(())
    }

    /// This function handles the usage of deprecated parameters:
    ///
    /// - Logs a warning message if deprecated parameter is used instead of replacement
    ///
    /// - Returns error in case deprecated parameter and it's replacement are
    ///   specified at the same time
    ///
    /// - Moves the value of the deprecated parameter to it's replacement field
    ///
    /// Only stuff related to deprecated parameters goes here.
    ///
    /// Must be called before [`Self::set_defaults_explicitly`]!.
    #[expect(deprecated)]
    fn handle_deprecated_parameters(
        &mut self,
        parameter_sources: &mut ParameterSourcesMap,
    ) -> Result<(), Error> {
        // Before applying renames check that there are no conflicts between "old" and "new" socket options
        // As per the socket options ADR, we don't allow specifying "old" and "new" options piecewise
        // They should be either all "new", or all "old".
        self.check_deprecated_socket_parameters_conflicts()?;

        // In the future when renaming configuration file parameters just
        // add a pair of names into this array.
        let renamed_parameters = &[
            // (deprecated, use_instead)
            (
                config_parameter_path!(instance.listen),
                config_parameter_path!(instance.iproto_listen),
            ),
            // "new" iproto section
            (
                config_parameter_path!(instance.iproto_listen),
                config_parameter_path!(instance.iproto.listen),
            ),
            (
                config_parameter_path!(instance.iproto_advertise),
                config_parameter_path!(instance.iproto.advertise),
            ),
            (
                config_parameter_path!(instance.iproto_tls.enabled),
                config_parameter_path!(instance.iproto.tls.enabled),
            ),
            (
                config_parameter_path!(instance.iproto_tls.cert_file),
                config_parameter_path!(instance.iproto.tls.cert_file),
            ),
            (
                config_parameter_path!(instance.iproto_tls.key_file),
                config_parameter_path!(instance.iproto.tls.key_file),
            ),
            (
                config_parameter_path!(instance.iproto_tls.ca_file),
                config_parameter_path!(instance.iproto.tls.ca_file),
            ),
            // "new" pgproto section
            (
                config_parameter_path!(instance.pg.listen),
                config_parameter_path!(instance.pgproto.listen),
            ),
            (
                config_parameter_path!(instance.pg.advertise),
                config_parameter_path!(instance.pgproto.advertise),
            ),
            (
                config_parameter_path!(instance.pg.ssl),
                config_parameter_path!(instance.pgproto.tls.enabled),
            ),
            (
                config_parameter_path!(instance.pg.cert_file),
                config_parameter_path!(instance.pgproto.tls.cert_file),
            ),
            (
                config_parameter_path!(instance.pg.key_file),
                config_parameter_path!(instance.pgproto.tls.key_file),
            ),
            (
                config_parameter_path!(instance.pg.ca_file),
                config_parameter_path!(instance.pgproto.tls.ca_file),
            ),
            // "new" http section
            (
                config_parameter_path!(instance.http_listen),
                config_parameter_path!(instance.http.listen),
            ),
            (
                config_parameter_path!(instance.https.enabled),
                config_parameter_path!(instance.http.tls.enabled),
            ),
            (
                config_parameter_path!(instance.https.cert_file),
                config_parameter_path!(instance.http.tls.cert_file),
            ),
            (
                config_parameter_path!(instance.https.key_file),
                config_parameter_path!(instance.http.tls.key_file),
            ),
            (
                config_parameter_path!(instance.https.ca_file),
                config_parameter_path!(instance.http.tls.ca_file),
            ),
            (
                config_parameter_path!(instance.https.password_file),
                config_parameter_path!(instance.http.tls.password_file),
            ),
        ];

        // Handle renamed parameters
        for &(deprecated, use_instead) in renamed_parameters {
            let value = self
                .get_field_as_rmpv(deprecated)
                .expect("this should be tested thoroughly");

            if !value_is_specified(deprecated, &value) {
                continue;
            }

            let deprecated_source = parameter_sources.get(deprecated);
            let deprecated_source =
                *deprecated_source.expect("the parameter was specified, so source must be set");

            let conflicting_value = self
                .get_field_as_rmpv(use_instead)
                .expect("this should be tested thoroughly");

            if value_is_specified(use_instead, &conflicting_value) {
                let conflicting_source = parameter_sources.get(use_instead);
                let conflicting_source = *conflicting_source
                    .expect("the parameter was specified, so source must be set");
                #[rustfmt::skip]
                tlog!(Info, "{deprecated} is set to {value} via {deprecated_source}");
                #[rustfmt::skip]
                tlog!(Info, "{use_instead} is set to {conflicting_value} via {conflicting_source}");

                #[rustfmt::skip]
                return Err(Error::invalid_configuration(format!("{deprecated} is deprecated, use {use_instead} instead (cannot use both at the same time)")));
            }

            #[rustfmt::skip]
            tlog!(Warning, "{deprecated} is deprecated, use {use_instead} instead");

            // Copy the value from the deprecated parameter to the one that should be used instead
            self.set_field_from_rmpv(use_instead, &value)
                .expect("these fields have the same type");

            // Copy the parameter source info as well, so that other parts of the system work correclty.
            // For example set_defaults_explicitly relies on this.
            parameter_sources.insert(use_instead.into(), deprecated_source);
        }

        // TODO: we will likely have more complicated cases of deprecation, not
        // just renamings of parameters. For example some parameter may be
        // deprecated because the feature is replaced with a different feature,
        // for example we don't want users to specify the instance_name directly
        // or something like this. In this case we would just need to log a
        // warning if the parameter is specified. Or even more complex cases can
        // happen like one parameter is replaced with 2 or even more. These
        // kinds of cases are not covered by the above code unfortunately.

        Ok(())
    }

    #[expect(deprecated)]
    fn check_deprecated_socket_parameters_conflicts(&self) -> Result<(), Error> {
        let instance = &self.instance;

        let has_old_iproto = instance.listen.is_some()
            || instance.iproto_listen.is_some()
            || instance.iproto_advertise.is_some()
            || instance.iproto_tls.enabled.is_some()
            || instance.iproto_tls.cert_file.is_some()
            || instance.iproto_tls.key_file.is_some()
            || instance.iproto_tls.ca_file.is_some();

        if instance.iproto.has_any_setting() {
            if has_old_iproto {
                return Err(Error::invalid_configuration(
                    "cannot use both old iproto settings (iproto_listen, iproto_advertise, iproto_tls) \
                     and new `iproto` section simultaneously; please use only one configuration style",
                ));
            }

            // iproto.enabled defaults to true if not specified
            if instance.iproto.enabled == Some(false) {
                return Err(Error::invalid_configuration(
                    "iproto cannot be disabled as it is required for picodata operation",
                ));
            }
        }

        // Check HTTP conflicts
        // Note: we check https.enabled == Some(true) instead of is_some() because
        // the default value is Some(false) which shouldn't trigger conflict detection
        let has_old_http = instance.http_listen.is_some()
            || instance.https.enabled == Some(true)
            || instance.https.cert_file.is_some()
            || instance.https.key_file.is_some()
            || instance.https.ca_file.is_some()
            || instance.https.password_file.is_some();

        if instance.http.has_any_setting() {
            if has_old_http {
                return Err(Error::invalid_configuration(
                    "cannot use both old http settings (http_listen, https) \
                     and new `http` section simultaneously; please use only one configuration style",
                ));
            }
        }

        let has_old_pg = instance.pg.listen.is_some()
            || instance.pg.advertise.is_some()
            || instance.pg.ssl.is_some()
            || instance.pg.cert_file.is_some()
            || instance.pg.key_file.is_some()
            || instance.pg.ca_file.is_some();

        if instance.pgproto.has_any_setting() {
            if has_old_pg {
                return Err(Error::invalid_configuration(
                    "cannot use both old pg settings (pg.listen, pg.advertise, pg.ssl, etc.) \
                     and new `pgproto` section simultaneously; please use only one configuration style",
                ));
            }
        }

        Ok(())
    }

    /// Does basic config validation. This function checks constraints
    /// applicable for all configuration updates.
    ///
    /// Does *NOT* set default values, that is the responsibility of getter
    /// methods.
    ///
    /// Checks specific to reloading a config file on an initialized istance are
    /// done in [`Self::validate_reload`].
    fn validate_common(&self) -> Result<(), Error> {
        self.validate_tiers()?;

        self.validate_plugin_listeners_configuration()?;
        self.validate_listener_conflicts()?;

        self.validate_ldap()?;

        Ok(())
    }

    /// Validates tiers configuration for consistency
    fn validate_tiers(&self) -> Result<(), Error> {
        let Some(tiers) = &self.cluster.tier else {
            return Ok(());
        };

        let mut has_votable_tier = false;
        for (name, info) in tiers {
            if info.can_vote {
                has_votable_tier = true;
            }

            // `WalMode::None` is still used internally to speed up the throw-away
            // storage in `Cfg::for_instance_pre_join`, but exposing `none` to users
            // would break replication for their real, lasting configuration.
            //
            // In addition, WAL mode is effectively a tier-level setting rather than
            // an instance-level one, so allowing `none` to be configured per instance
            // would not be meaningful. Therefore, `none` is not accepted or supported.
            if info.wal_mode == Some(WalMode::None) {
                return Err(Error::InvalidConfiguration(format!(
                    "tier '{name}' has `wal_mode = none`, which is not supported; \
                     use 'write' or 'fsync'"
                )));
            }
        }

        if !has_votable_tier {
            return Err(Error::InvalidConfiguration(
                "at least one tier must be allowed to vote (`can_vote = true`)".into(),
            ));
        }

        Ok(())
    }

    /// Validates for all plugin listeners:
    ///
    /// 1. If the listener is enabled, the listen address should be present.
    /// 2. If TLS is enabled, the certificate and key files should be valid.
    fn validate_plugin_listeners_configuration(&self) -> Result<(), Error> {
        for (plugin, service, cfg) in self.instance.iter_plugin_services() {
            let listener = &cfg.listener;

            let config_path = format!("instance.plugin.{plugin}.service.{service}.listener");

            if listener.enabled() && listener.listen.is_none() {
                return Err(Error::InvalidConfiguration(format!(
                    "{config_path}: `listen` must be specified when listener is enabled"
                )));
            }

            if let Err(err) = crate::tls::load_listener_tls_config_from_files(
                &crate::tls::TlsListenerConfigurationSource::Plugin { plugin, service },
                &listener.tls,
                crate::tls::ListenerConfigLoadOptions {
                    allow_missing_ca: false,
                    // plugin will call `load_listener_tls_config_from_files` once more when creating the listener,
                    // so don't want to log anything here
                    should_log: false,
                },
            ) {
                return Err(Error::InvalidConfiguration(format!(
                    "{config_path}.tls: loading TLS config failed: {err}"
                )));
            };
        }

        Ok(())
    }

    /// Validates that various listen addresses don't conflict
    fn validate_listener_conflicts(&self) -> Result<(), Error> {
        let mut checker = AddressConflictChecker::new();

        if let Some(ref listen) = self.instance.iproto.listen {
            checker.push("iproto.listen", listen);
        }

        if self.instance.http.enabled() {
            if let Some(ref listen) = self.instance.http.listen {
                checker.push("http.listen", listen);
            }
        }
        if let Some(ref listen) = self.instance.pgproto.listen {
            checker.push("pgproto.listen", listen);
        }
        // Plugin listener addresses.
        for (plugin, service, address) in self.instance.iter_plugin_listen_addresses() {
            checker.push(
                format!("plugin.{plugin}.service.{service}.listener.listen"),
                address,
            );
        }

        if let Some(AddressConflict {
            source_a,
            source_b,
            host_a,
            host_b,
            port_a,
            port_b,
        }) = checker.check()
        {
            return Err(Error::InvalidConfiguration(format!(
                "`instance.{source_a}` ({host_a}:{port_a}) conflicts with \
                         `instance.{source_b}` ({host_b}:{port_b}): both bind to the same address"
            )));
        }

        Ok(())
    }

    /// Validates LDAP configuration.
    ///
    /// Returns an error if:
    /// - LDAP is enabled, but `dn_format` or `connect` is not specified
    /// - the TLS config cannot be loaded
    fn validate_ldap(&self) -> Result<(), Error> {
        crate::auth::methods::ldap::LdapRuntimeConfiguration::from_config_section(
            &self.instance.ldap,
            false,
        )
        .map_err(Error::invalid_configuration)?;

        Ok(())
    }

    #[allow(unused)]
    fn validate_reload(&self) -> Result<(), Error> {
        todo!()
    }

    /// Does validation of configuration parameters which are persisted in the storage.
    pub fn validate_storage(
        &self,
        storage: &storage::Catalog,
        raft_storage: &RaftSpaceAccess,
    ) -> Result<(), Error> {
        // Cluster name
        match (raft_storage.cluster_name()?, self.cluster_name()) {
            (from_storage, from_config) if from_storage != from_config => {
                return Err(Error::InvalidConfiguration(format!(
                    "instance restarted with a different `cluster_name`, \
                     which is not allowed, was: '{from_storage}' became: '{from_config}'"
                )));
            }
            _ => {}
        }

        // Instance name
        let mut instance_name = None;
        match (raft_storage.instance_name()?, &self.instance.name) {
            (Some(from_storage), Some(from_config)) if from_storage != from_config => {
                return Err(Error::InvalidConfiguration(format!(
                    "instance restarted with a different `instance_name`, \
                     which is not allowed, was: '{from_storage}' became: '{from_config}'"
                )));
            }
            (Some(from_storage), _) => {
                instance_name = Some(from_storage);
            }
            _ => {}
        }

        // Replicaset name
        if let Some(instance_name) = &instance_name {
            if let Ok(instance_info) = storage.instances.get(instance_name) {
                match (
                    &instance_info.replicaset_name,
                    &self.instance.replicaset_name,
                ) {
                    (from_storage, Some(from_config)) if from_storage != from_config => {
                        return Err(Error::InvalidConfiguration(format!(
                            "instance restarted with a different `replicaset_name`, \
                             which is not allowed, was: '{from_storage}' became: '{from_config}'"
                        )));
                    }
                    _ => {}
                }
            }
        }

        // Tier
        match (&raft_storage.tier()?, &self.instance.tier) {
            (Some(from_storage), Some(from_config)) if from_storage != from_config => {
                return Err(Error::InvalidConfiguration(format!(
                    "instance restarted with a different `tier`, \
                     which is not allowed, was: '{from_storage}' became: '{from_config}'"
                )));
            }
            _ => {}
        }

        // Tiers
        self.validate_tiers_against_storage(storage)?;

        // Advertise addresses
        if let Some(raft_id) = raft_storage.raft_id()? {
            let iproto_advertise = self.instance.iproto.advertise().to_host_port();
            match (
                storage.peer_addresses.get(
                    raft_id,
                    &traft::ConnectionType::System(traft::SystemConnectionType::Iproto),
                )?,
                iproto_advertise,
            ) {
                (Some(from_storage), from_config) if from_storage != from_config => {
                    return Err(Error::InvalidConfiguration(format!(
                        "instance restarted with a different iproto advertise address, \
                         which is not allowed, was: '{from_storage}' became: '{from_config}'"
                    )));
                }
                _ => {}
            }

            let pgproto_advertise = self.instance.pgproto.advertise().to_host_port();
            match (
                storage.peer_addresses.get(
                    raft_id,
                    &traft::ConnectionType::System(traft::SystemConnectionType::Pgproto),
                )?,
                pgproto_advertise,
            ) {
                (Some(from_storage), from_config) if from_storage != from_config => {
                    return Err(Error::InvalidConfiguration(format!(
                        "instance restarted with a different pgproto advertise address, \
                         which is not allowed, was: '{from_storage}' became: '{from_config}'"
                    )));
                }
                _ => {}
            }

            let http_advertise = self.instance.http.advertise();
            match (
                storage.peer_addresses.get(
                    raft_id,
                    &traft::ConnectionType::System(traft::SystemConnectionType::Http),
                )?,
                http_advertise.to_host_port(),
            ) {
                (Some(from_storage), from_config) if from_storage != from_config => {
                    return Err(Error::InvalidConfiguration(format!(
                        "instance restarted with a different `http.advertise`, \
                         which is not allowed, was: '{from_storage}' became: '{from_config}'"
                    )));
                }
                _ => {}
            }

            for (plugin, service, advertise) in self.instance.iter_plugin_advertise_addresses() {
                let conn_type = traft::ConnectionType::plugin(plugin, service);
                let from_storage = storage.peer_addresses.get(raft_id, &conn_type)?;

                if let Some(from_storage) = from_storage {
                    let advertise_str = advertise.to_host_port();
                    if from_storage != advertise_str {
                        return Err(Error::InvalidConfiguration(format!(
                            "instance restarted with a different `plugin.{plugin}.service.{service}.listener.advertise`, \
                                     which is not allowed, was: '{from_storage}' became: '{advertise_str}'"
                        )));
                    }
                }
            }
        }

        Ok(())
    }

    /// Validates the tiers' configuration from the file matches that persisted in the system tables.
    fn validate_tiers_against_storage(&self, storage: &storage::Catalog) -> Result<()> {
        let from_storage = storage.tiers.all_tiers()?;

        let Some(from_config) = &self.cluster.tier else {
            // Empty tier configuration implies the default tier,
            // this is a special legacy case, in all production setups the
            // config file will specify the tiers explicitly, so it's ok to
            // ignore the validation for this case
            return Ok(());
        };

        let mut extra_in_storage = vec![];
        let mut seen = HashSet::new();

        //
        // Validate each tier from _pico_tier against ones in configuration file
        //
        for tier_storage in &from_storage {
            let tier_config = from_config
                .iter()
                .find(|(tier_name, _)| tier_name == tier_storage.name);
            let Some((tier_name, tier_config)) = tier_config else {
                extra_in_storage.push(&*tier_storage.name);
                continue;
            };
            let tier_name = tier_name.as_ref();

            debug_assert_eq!(&*tier_storage.name, tier_name);
            self.validate_tier(tier_name, tier_config, tier_storage, storage)?;
            seen.insert(tier_name);
        }

        if !extra_in_storage.is_empty() {
            // Some tiers from _pico_tier were not found in the configuration file
            return Err(invalid_tier_set_not_found(
                &extra_in_storage,
                "tiers not found in configuration",
            ));
        }

        let extra_in_config: Vec<_> = from_config
            .iter()
            .map(|(tier_name, _)| tier_name.as_ref())
            .filter(|tier_name| !seen.contains(tier_name))
            .collect();
        if !extra_in_config.is_empty() {
            // Some tiers from the configuration file were not found in _pico_tier
            return Err(invalid_tier_set_not_found(
                &extra_in_config,
                "tiers previously not seen",
            ));
        }

        Ok(())
    }

    /// Validates that given tier's configuration from the file matches one
    /// persisted in the system tables.
    fn validate_tier(
        &self,
        tier_name: &str,
        tier_config: &TierConfig,
        tier_storage: &Tier,
        storage: &storage::Catalog,
    ) -> Result<()> {
        debug_assert_eq!(tier_name, &*tier_storage.name);

        let replication_factor = tier_config
            .replication_factor
            .unwrap_or_else(|| self.cluster.default_replication_factor());
        if replication_factor != tier_storage.replication_factor {
            return Err(invalid_tier_parameter(
                tier_name,
                column_name!(Tier, replication_factor),
                replication_factor,
                tier_storage.replication_factor,
            ));
        }

        let bucket_count = tier_config
            .bucket_count
            .unwrap_or_else(|| self.cluster.default_bucket_count());
        if bucket_count != tier_storage.bucket_count {
            return Err(invalid_tier_parameter(
                tier_name,
                column_name!(Tier, bucket_count),
                bucket_count,
                tier_storage.bucket_count,
            ));
        }

        if tier_config.can_vote != tier_storage.can_vote {
            return Err(invalid_tier_parameter(
                tier_name,
                column_name!(Tier, can_vote),
                tier_config.can_vote,
                tier_storage.can_vote,
            ));
        }

        let flag_from_storage = storage
            .db_config
            .get(
                system_parameter_name!(experimental_sharding_implementation),
                tier_name,
            )?
            .unwrap_or(false);
        let flag_from_config = tier_config
            .experimental_sharding_implementation
            .unwrap_or(DEFAULT_EXPERIMENTAL_SHARDING_IMPLEMENTATION);
        if flag_from_config != flag_from_storage {
            return Err(invalid_tier_parameter(
                tier_name,
                system_parameter_name!(experimental_sharding_implementation),
                flag_from_config,
                flag_from_storage,
            ));
        }

        let replication_mode_from_storage = storage
            .db_config
            .get(system_parameter_name!(replication_mode), tier_name)?
            .unwrap_or(DEFAULT_REPLICATION_MODE);
        let replication_mode_from_config = tier_config.replication_mode;
        if replication_mode_from_config != replication_mode_from_storage {
            return Err(invalid_tier_parameter(
                tier_name,
                system_parameter_name!(replication_mode),
                replication_mode_from_config,
                replication_mode_from_storage,
            ));
        }

        let wal_mode_from_storage = tier_config.wal_mode.unwrap_or_default();
        let wal_mode_from_config = storage
            .db_config
            .get(system_parameter_name!(wal_mode), tier_name)?
            .unwrap_or_default();
        if wal_mode_from_storage != wal_mode_from_config {
            return Err(invalid_tier_parameter(
                tier_name,
                system_parameter_name!(wal_mode),
                wal_mode_from_config,
                wal_mode_from_storage,
            ));
        }

        Ok(())
    }

    #[inline]
    pub fn cluster_name(&self) -> &str {
        self.cluster.name.as_deref().unwrap_or("demo")
    }

    #[inline]
    pub fn effective_instance_tier(&self) -> &str {
        self.instance
            .tier
            .as_deref()
            .unwrap_or_else(|| self.cluster.default_tier())
    }

    // TODO: just derive a move_non_default_fields function,
    // it should be much simpler
    fn move_non_none_fields_from(&mut self, donor: Self) {
        for path in &leaf_field_paths::<PicodataConfig>() {
            let value = donor
                .get_field_as_rmpv(path)
                .expect("this should be tested thoroughly");

            if !value_is_specified(path, &value) {
                continue;
            }

            self.set_field_from_rmpv(path, &value)
                .expect("these fields have the same type")
        }
    }

    pub fn parameters_with_sources_as_rmpv(&self) -> rmpv::Value {
        return recursive_helper(self, "", Self::FIELD_INFOS);

        fn recursive_helper(
            config: &PicodataConfig,
            prefix: &str,
            nested_fields: &[FieldInfo],
        ) -> rmpv::Value {
            use rmpv::Value;
            assert!(!nested_fields.is_empty());

            let mut fields = Vec::with_capacity(nested_fields.len());
            for field in nested_fields {
                let name = field.name;

                let node;
                if !field.nested_fields.is_empty() {
                    let sub_section =
                        recursive_helper(config, &format!("{prefix}{name}."), field.nested_fields);
                    if matches!(&sub_section, Value::Map(m) if m.is_empty()) {
                        // Hide empty sub sections
                        continue;
                    }
                    node = sub_section;
                } else {
                    let path = format!("{prefix}{name}");

                    let value = config
                        .get_field_as_rmpv(&path)
                        .expect("nested fields should have valid field names");
                    if value.is_nil() {
                        // TODO: show default values
                        continue;
                    }

                    #[rustfmt::skip]
                    let source = config.parameter_sources.get(&path).copied().unwrap_or_default();

                    node = Value::Map(vec![
                        (Value::from("value"), value),
                        (Value::from("source"), Value::from(source.as_str())),
                    ]);
                };

                fields.push((Value::from(name), node));
            }

            Value::Map(fields)
        }
    }

    pub fn log_config_params(&self) {
        for path in &leaf_field_paths::<PicodataConfig>() {
            let value = self
                .get_field_as_rmpv(path)
                .expect("this should be tested thoroughly");

            if value_is_specified(path, &value) {
                tlog!(Info, "'{}': {}", path, value);
            }
        }
    }

    /// Tier configuration of the current instance.
    ///
    /// Uses effective name of the instance's tier, which means that
    /// if the instance's tier name is not set, default one is used.
    pub fn this_instance_tier_config(&self) -> Option<&TierConfig> {
        let this_tier_name = self.effective_instance_tier();
        self.cluster
            .tier
            .as_ref()?
            .iter()
            .find_map(|(name, config)| (name == this_tier_name).then_some(config))
    }

    /// WAL mode of the current instance.
    ///
    /// Uses instance's tier configuration to retrieve this information.
    pub fn this_instance_wal_mode(&self) -> WalMode {
        self.this_instance_tier_config()
            .map(|tier_cfg| tier_cfg.wal_mode)
            .unwrap_or_default() // Tier was not set.
            .unwrap_or_default() // Mode was not set.
    }

    // For the tests
    pub(crate) fn init_for_tests(modify: impl FnOnce(&mut PicodataConfig)) {
        let mut config = Box::new(Self::with_defaults());

        modify(&mut config);

        // Safe, because we only initialize config once in a single thread.
        unsafe {
            assert!(static_ref!(const GLOBAL_CONFIG).is_none());
            GLOBAL_CONFIG = Some(config);
        };
    }
}

fn invalid_tier_set_not_found(unexpected_tiers: &[&str], context: &str) -> Error {
    let extra = unexpected_tiers
        .iter()
        .copied()
        .map(|tier_name| format!("'{tier_name}'"))
        .collect::<Vec<_>>()
        .join(", ");

    Error::InvalidConfiguration(format!(
        "instance restarted with a different set of tiers in configuration file, which is not allowed: {context}: {extra}"
    ))
}

fn invalid_tier_parameter(
    tier_name: &str,
    parameter: &str,
    from_config: impl Display,
    from_storage: impl Display,
) -> Error {
    Error::InvalidConfiguration(format!(
        "instance restarted with a different tier configuration, which is not allowed: tier '{tier_name}' `{parameter}` was persisted as `{from_storage}`, but became `{from_config}`"
    ))
}

/// Gets the logging configuration from all possible sources and initializes the core logger.
///
/// Note that this function is an exception to the rule of how we do parameter
/// handling. This is needed because the logger must be set up as soon as
/// possible so that logging messages during handling of other parameters go
/// into the destination expected by user. All other parameter handling is done
/// elsewhere in [`PicodataConfig::set_from_args_and_env`].
fn init_core_logger(
    args_destination: Option<&str>,
    args_level: Option<args::LogLevel>,
    config: Option<&PicodataConfig>,
    sources: &mut ParameterSourcesMap,
) -> Result<(), Error> {
    let mut destination = None;
    let mut level = DEFAULT_LOG_LEVEL;
    let mut format = DEFAULT_LOG_FORMAT;

    let mut destination_source = ParameterSource::Default;
    let mut level_source = ParameterSource::Default;
    let mut format_source = ParameterSource::Default;

    // Config has the lowest priority
    if let Some(config) = config {
        if let Some(config_destination) = &config.instance.log.destination {
            destination_source = ParameterSource::ConfigFile;
            destination = Some(&**config_destination);
        }

        if let Some(config_level) = config.instance.log.level {
            level_source = ParameterSource::ConfigFile;
            level = config_level;
        }

        if let Some(config_format) = config.instance.log.format {
            format_source = ParameterSource::ConfigFile;
            format = config_format;
        }
    }

    // Env is middle priority
    let env = std::env::var(CONFIG_PARAMETERS_ENV);
    if let Ok(env) = &env {
        for (path, value) in parse_picodata_config_parameters_env(env)? {
            if path == config_parameter_path!(instance.log.destination) {
                destination_source = ParameterSource::CommandlineOrEnvironment;
                destination =
                    Some(serde_yaml::from_str(value).map_err(Error::invalid_configuration)?)
            } else if path == config_parameter_path!(instance.log.level) {
                level_source = ParameterSource::CommandlineOrEnvironment;
                level = serde_yaml::from_str(value).map_err(Error::invalid_configuration)?
            } else if path == config_parameter_path!(instance.log.format) {
                format_source = ParameterSource::CommandlineOrEnvironment;
                format = serde_yaml::from_str(value).map_err(Error::invalid_configuration)?
            } else {
                // Skip for now, it will be checked in `set_from_args_and_env`
                // when everything else other than logger configuration is processed.
            }
        }
    }

    // Arguments have higher priority than env.
    if let Some(dest) = args_destination {
        destination_source = ParameterSource::CommandlineOrEnvironment;
        destination = Some(dest);
    }

    if let Some(lvl) = args_level {
        level_source = ParameterSource::CommandlineOrEnvironment;
        level = lvl;
    }

    // Format is not configurable from commandline options

    tlog::init_core_logger(destination, level.into(), format);

    let path = config_parameter_path!(instance.log.destination);
    sources.insert(path.into(), destination_source);

    let path = config_parameter_path!(instance.log.level);
    sources.insert(path.into(), level_source);

    let path = config_parameter_path!(instance.log.format);
    sources.insert(path.into(), format_source);

    Ok(())
}

fn parse_picodata_config_parameters_env(value: &str) -> Result<Vec<(&str, &str)>, Error> {
    let mut result = Vec::new();
    for item in value.split(';') {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        let Some((path, yaml)) = item.split_once('=') else {
            return Err(Error::InvalidConfiguration(format!(
                "error when parsing {CONFIG_PARAMETERS_ENV} environment variable: expected '=' after '{item}'",
            )));
        };
        result.push((path.trim(), yaml.trim()));
    }
    Ok(result)
}

////////////////////////////////////////////////////////////////////////////////
// ParameterSource
////////////////////////////////////////////////////////////////////////////////

type ParameterSourcesMap = HashMap<String, ParameterSource>;

tarantool::define_str_enum! {
    #[derive(Default)]
    pub enum ParameterSource {
        #[default]
        Default = "default",
        ConfigFile = "config_file",
        // TODO: split into 2 sepparate variants
        CommandlineOrEnvironment = "commandline_or_environment",
    }
}

fn mark_non_none_field_sources(
    parameter_sources: &mut ParameterSourcesMap,
    config: &PicodataConfig,
    source: ParameterSource,
) {
    for path in leaf_field_paths::<PicodataConfig>() {
        let value = config
            .get_field_as_rmpv(&path)
            .expect("this should be tested thoroughly");

        if !value_is_specified(&path, &value) {
            continue;
        }

        parameter_sources.insert(path, source);
    }
}

#[inline]
fn value_is_specified(path: &str, value: &rmpv::Value) -> bool {
    if value.is_nil() {
        // Not specified
        return false;
    }

    if path == "cluster.tier" && matches!(&value, rmpv::Value::Map(m) if m.is_empty()) {
        // Special case: config.tier has type HashMap
        // and it must be set explicitly in the config file
        return false;
    }

    return true;
}

////////////////////////////////////////////////////////////////////////////////
// UnknownFieldInfo
////////////////////////////////////////////////////////////////////////////////

struct UnknownFieldInfo<'a> {
    name: &'a str,
    prefix: &'static str,
    best_match: Option<&'static str>,
}

fn report_unknown_fields<'a>(
    prefix: &'static str,
    unknown_fields: &'a HashMap<String, YamlValue>,
    known_fields: &[FieldInfo],
    report: &mut Vec<UnknownFieldInfo<'a>>,
) {
    for name in unknown_fields.keys() {
        debug_assert!(!known_fields.is_empty());
        let mut min_distance = usize::MAX;
        let mut maybe_best_match = None;
        for known_field in known_fields {
            let distance = edit_distance(name, known_field.name);
            if distance < min_distance {
                maybe_best_match = Some(known_field.name);
                min_distance = distance;
            }
        }

        let mut msg_postfix = String::new();
        if let Some(best_match) = maybe_best_match {
            let name_len = name.chars().count();
            let match_len = best_match.chars().count();
            if (min_distance as f64) / (usize::max(name_len, match_len) as f64) < 0.5 {
                msg_postfix = format!(", did you mean `{best_match}`?");
            } else {
                maybe_best_match = None;
            }
        }

        #[rustfmt::skip]
        tlog!(Warning, "Ignoring unknown parameter `{prefix}{name}`{msg_postfix}");
        report.push(UnknownFieldInfo {
            name,
            prefix,
            best_match: maybe_best_match,
        });
    }
}

////////////////////////////////////////////////////////////////////////////////
// ClusterConfig
////////////////////////////////////////////////////////////////////////////////

#[derive(PartialEq, Default, Debug, Clone, serde::Deserialize, serde::Serialize, Introspection)]
pub struct ClusterConfig {
    pub name: Option<String>,

    // Option is needed to distinguish between the following cases:
    // when the config was specified and tier section was not
    // AND
    // when configuration file was not specified and tiers map is empty
    #[serde(
        with = "tuple_vec_map_forbid_duplicate_keys",
        skip_serializing_if = "Option::is_none",
        default
    )]
    pub tier: Option<Vec<(String, TierConfig)>>,

    /// Replication factor which is used for tiers which didn't specify one
    /// explicitly. For default value see [`Self::default_replication_factor()`].
    #[introspection(config_default = 1)]
    pub default_replication_factor: Option<u8>,

    /// Bucket count which is used for tiers which didn't specify one
    /// explicitly. For default value see [`Self::default_bucket_count()`].
    #[introspection(config_default = sql::DEFAULT_BUCKET_COUNT)]
    pub default_bucket_count: Option<u64>,

    /// Determines wether the .xlog & .snap files should be shredded when
    /// deleting.
    #[introspection(config_default = false)]
    pub shredding: Option<bool>,

    #[serde(flatten)]
    #[introspection(ignore)]
    pub unknown_parameters: HashMap<String, YamlValue>,
}

impl ClusterConfig {
    // this method used only from bootstraping to persist tiers information
    pub fn tiers(&self) -> HashMap<&str, Tier> {
        let Some(tiers) = &self.tier else {
            return HashMap::from([(
                DEFAULT_TIER,
                Tier {
                    name: DEFAULT_TIER.into(),
                    replication_factor: self.default_replication_factor(),
                    bucket_count: self.default_bucket_count(),
                    can_vote: default_can_vote(),
                    is_default: Some(true),
                    ..Default::default()
                },
            )]);
        };

        let mut tier_defs = HashMap::with_capacity(tiers.len());
        let mut is_first_tier = true;
        for (name, info) in tiers {
            let replication_factor = info
                .replication_factor
                .unwrap_or_else(|| self.default_replication_factor());

            let bucket_count = info
                .bucket_count
                .unwrap_or_else(|| self.default_bucket_count());

            let mut tier_def = Tier {
                name: name.into(),
                replication_factor,
                can_vote: info.can_vote,
                bucket_count,
                is_default: Some(false),
                ..Default::default()
            };
            if is_first_tier {
                tier_def.is_default = Some(true);
                is_first_tier = false;
            }
            tier_defs.insert(name.as_str(), tier_def);
        }
        tier_defs
    }

    fn default_tier(&self) -> &str {
        self.tiers()
            .into_iter()
            .find(|(_, tier)| tier.is_default.is_some_and(|v| v))
            .expect(
                "If at least one tier specified, ClusterConfig::tiers has to mark it as default",
            )
            .0
    }

    pub fn shredding(&self) -> bool {
        self.shredding.unwrap_or(false)
    }

    /// These parameters are defined once at cluster bootstrap
    /// and they cannot be modified afterwards
    pub fn bootstrap_read_only_parameters(&self) -> Result<Vec<Dml>> {
        // This function called when persisting bootstrap entries - `start_boot`, where initiator is ADMIN.
        let initiator = ADMIN_ID;

        let mut dmls = vec![];

        //
        // Global read-only parameters (currently just "shredding")
        //

        dmls.push(Dml::insert(
            DbConfig::TABLE_ID,
            &(
                SHREDDING_PARAM_NAME,
                DbConfig::GLOBAL_SCOPE,
                self.shredding(),
            ),
            initiator,
        )?);

        //
        // Per tier read-only parameters
        //

        if let Some(tiers) = &self.tier {
            for (tier_name, tier_config) in tiers {
                if tier_config.experimental_sharding_implementation == Some(true) {
                    dmls.push(Dml::replace(
                        DbConfig::TABLE_ID,
                        &(
                            system_parameter_name!(experimental_sharding_implementation),
                            &tier_name,
                            true,
                        ),
                        initiator,
                    )?);
                }
                dmls.push(Dml::replace(
                    DbConfig::TABLE_ID,
                    &(
                        system_parameter_name!(replication_mode),
                        &tier_name,
                        tier_config.replication_mode.to_string(),
                    ),
                    initiator,
                )?);
                if tier_config.wal_mode != Some(Default::default()) {
                    dmls.push(Dml::replace(
                        DbConfig::TABLE_ID,
                        &(
                            system_parameter_name!(wal_mode),
                            &tier_name,
                            tier_config.wal_mode.unwrap_or_default(),
                        ),
                        initiator,
                    )?);
                }
            }
        }

        Ok(dmls)
    }

    #[inline]
    pub fn default_replication_factor(&self) -> u8 {
        self.default_replication_factor
            .expect("is set in PicodataConfig::set_defaults_explicitly")
    }

    #[inline]
    pub fn default_bucket_count(&self) -> u64 {
        self.default_bucket_count
            .expect("is set in PicodataConfig::set_defaults_explicitly")
    }
}

////////////////////////////////////////////////////////////////////////////////
// InstanceConfig
////////////////////////////////////////////////////////////////////////////////

#[derive(PartialEq, Default, Debug, Clone, serde::Deserialize, serde::Serialize, Introspection)]
pub struct InstanceConfig {
    #[introspection(config_default = PathBuf::from("."))]
    pub instance_dir: Option<PathBuf>,

    #[introspection(config_default = self.instance_dir.as_ref().map(|dir| dir.join("backup")))]
    pub backup_dir: Option<PathBuf>,

    // Skip serializing, so that default config doesn't contain this option,
    // which isn't allowed to be set from file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config_file: Option<PathBuf>,

    pub name: Option<String>,
    pub replicaset_name: Option<String>,

    pub tier: Option<String>,

    #[introspection(config_default = FailureDomain::default())]
    pub failure_domain: Option<FailureDomain>,

    #[deprecated = "use iproto.listen instead"]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listen: Option<IprotoAddress>,

    #[deprecated = "use iproto.listen instead"]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub iproto_listen: Option<IprotoAddress>,

    #[deprecated = "use iproto.advertise instead"]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub iproto_advertise: Option<IprotoAddress>,

    #[deprecated = "use http.listen instead"]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_listen: Option<HttpAddress>,

    #[deprecated = "use http.tls instead"]
    #[serde(default, skip_serializing_if = "legacy::LegacyHttpsConfig::is_default")]
    #[introspection(nested)]
    pub https: legacy::LegacyHttpsConfig,

    #[introspection(config_default = self.instance_dir.as_ref().map(|dir| dir.join("admin.sock")))]
    pub admin_socket: Option<PathBuf>,

    #[introspection(config_default = "/usr/share/picodata/")]
    pub share_dir: Option<PathBuf>,

    // Skip serializing, so that default config doesn't contain this option,
    // because it's deprecated.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deprecated_script: Option<PathBuf>,

    pub audit: Option<String>,

    #[serde(default)]
    #[introspection(nested)]
    pub log: LogSection,

    #[serde(default)]
    #[introspection(nested)]
    pub memtx: MemtxSection,

    #[serde(default)]
    #[introspection(nested)]
    pub vinyl: VinylSection,

    #[deprecated = "use pgproto instead"]
    #[serde(default, skip_serializing_if = "legacy::LegacyPgConfig::is_default")]
    #[introspection(nested)]
    pub pg: legacy::LegacyPgConfig,

    #[deprecated = "use iproto.tls instead"]
    #[serde(
        default,
        skip_serializing_if = "legacy::LegacyIprotoTlsConfig::is_default"
    )]
    #[introspection(nested)]
    pub iproto_tls: legacy::LegacyIprotoTlsConfig,

    #[introspection(config_default = 2 * 60 * 60)]
    pub boot_timeout: Option<u64>,

    /// HTTP listener configuration.
    ///
    /// When present, replaces `http_listen` and `https` settings.
    #[serde(default, skip_serializing_if = "listener::HttpConfig::is_default")]
    #[introspection(nested)]
    pub http: listener::HttpConfig,

    /// Iproto listener configuration.
    ///
    /// When present, replaces `iproto_listen`, `iproto_advertise`, and `iproto_tls` settings.
    #[serde(default, skip_serializing_if = "listener::IprotoConfig::is_default")]
    #[introspection(nested)]
    pub iproto: listener::IprotoConfig,

    /// Pgproto listener configuration.
    ///
    /// When present, replaces the `pg` section.
    #[serde(default, skip_serializing_if = "listener::PgprotoConfig::is_default")]
    #[introspection(nested)]
    pub pgproto: listener::PgprotoConfig,

    // NB: this parameter has to be defined after the `iproto` section. Its default value may depend on
    // the default value for `iproto.advertise`, and default evaluation order is defined by definition order.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[introspection(config_default = vec![self.iproto.advertise()])]
    pub peer: Option<Vec<IprotoAddress>>,

    #[serde(default)]
    #[introspection(nested)]
    pub ldap: ldap::LdapSection,

    /// Plugin listener configurations.
    /// Maps plugin names to their configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[introspection(ignore)]
    pub plugin: Option<HashMap<String, listener::PluginConfig>>,

    // A directory where WAL files are stored. Defaults to `instance_dir`.
    #[introspection(config_default = self.instance_dir.clone())]
    pub wal_dir: Option<PathBuf>,

    /// Special catch-all field which will be filled by serde with all unknown
    /// fields from the yaml file.
    #[serde(flatten)]
    #[introspection(ignore)]
    pub unknown_parameters: HashMap<String, YamlValue>,
}

impl InstanceConfig {
    #[inline]
    pub fn backup_dir(&self) -> &PathBuf {
        self.backup_dir
            .as_ref()
            .expect("is set in PicodataConfig::set_defaults_explicitly")
    }

    #[inline]
    pub fn instance_dir(&self) -> &PathBuf {
        self.instance_dir
            .as_ref()
            .expect("is set in PicodataConfig::set_defaults_explicitly")
    }

    #[inline]
    pub fn wal_dir(&self) -> &PathBuf {
        self.wal_dir
            .as_ref()
            .expect("is set in PicodataConfig::set_defaults_explicitly")
    }

    #[inline]
    pub fn memtx_dir(&self) -> &PathBuf {
        self.memtx
            .dir
            .as_ref()
            .expect("is set in PicodataConfig::set_defaults_explicitly")
    }

    #[inline]
    pub fn vinyl_dir(&self) -> &PathBuf {
        self.vinyl
            .dir
            .as_ref()
            .expect("is set in PicodataConfig::set_defaults_explicitly")
    }

    #[inline]
    pub fn name(&self) -> Option<InstanceName> {
        self.name.as_deref().map(InstanceName::from)
    }

    #[inline]
    pub fn replicaset_name(&self) -> Option<ReplicasetName> {
        self.replicaset_name.as_deref().map(ReplicasetName::from)
    }

    #[inline]
    pub fn failure_domain(&self) -> &FailureDomain {
        self.failure_domain
            .as_ref()
            .expect("is set in PicodataConfig::set_defaults_explicitly")
    }

    #[inline]
    pub fn peers(&self) -> &Vec<IprotoAddress> {
        self.peer
            .as_ref()
            .expect("is set in PicodataConfig::set_defaults_explicitly")
    }

    #[inline]
    pub fn admin_socket(&self) -> &PathBuf {
        self.admin_socket
            .as_ref()
            .expect("is set in PicodataConfig::set_defaults_explicitly")
    }

    #[inline]
    pub fn log_level(&self) -> LogLevel {
        self.log
            .level
            .expect("is set in PicodataConfig::set_defaults_explicitly")
    }

    #[inline]
    pub fn share_dir(&self) -> &Path {
        self.share_dir
            .as_deref()
            .expect("is set in PicodataConfig::set_defaults_explicitly")
    }

    pub fn boot_timeout(&self) -> u64 {
        self.boot_timeout
            .expect("is set in PicodataConfig::set_defaults_explicitly")
    }

    /// Get all all configured plugin service sections.
    ///
    /// Iterates over `(plugin_name, service_name, service)` tuples.
    #[inline]
    pub fn iter_plugin_services(&self) -> impl Iterator<Item = (&str, &str, &PluginServiceConfig)> {
        self.plugin.iter().flatten().flat_map(|(plugin, cfg)| {
            cfg.service
                .iter()
                .map(move |(service, cfg)| (plugin.as_str(), service.as_str(), cfg))
        })
    }

    /// Get all enabled plugin listeners from the configuration.
    ///
    /// Iterates over `(plugin_name, service_name, listener)` tuples.
    /// Only includes listeners that are enabled.
    #[inline]
    fn iter_enabled_plugin_listeners(
        &self,
    ) -> impl Iterator<Item = (&str, &str, &PluginListenerConfig)> {
        self.iter_plugin_services()
            .filter_map(|(plugin, service, cfg)| {
                cfg.listener
                    .enabled()
                    .then_some((plugin, service, &cfg.listener))
            })
    }

    /// Get all enabled plugin listener listen addresses from the configuration.
    ///
    /// Iterates over `(plugin_name, service_name, listen_address)` tuples.
    /// Only includes listeners that are enabled and have a listen address.
    #[inline]
    pub fn iter_plugin_listen_addresses(
        &self,
    ) -> impl Iterator<Item = (&str, &str, &PluginAddress)> {
        self.iter_enabled_plugin_listeners()
            .filter_map(|(plugin, service, listener)| {
                listener
                    .listen
                    .as_ref()
                    .map(|advertise| (plugin, service, advertise))
            })
    }

    /// Get all enabled plugin listener advertise addresses from the configuration.
    ///
    /// Iterates over `(plugin_name, service_name, advertise_address)` tuples.
    /// Only includes listeners that are enabled and have an advertise address.
    #[inline]
    pub fn iter_plugin_advertise_addresses(
        &self,
    ) -> impl Iterator<Item = (&str, &str, &PluginAddress)> {
        self.iter_enabled_plugin_listeners()
            .filter_map(|(plugin, service, listener)| {
                listener
                    .advertise()
                    .map(|advertise| (plugin, service, advertise))
            })
    }
}

////////////////////////////////////////////////////////////////////////////////
// ByteSize
////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize, Introspection)]
#[serde(try_from = "String", into = "String")]
pub struct ByteSize {
    amount: u64,
    scale: Scale,
}

impl ByteSize {
    fn as_u64(&self) -> Option<u64> {
        const UNIT: u64 = 1024;
        let multiplier = match self.scale {
            Scale::Bytes => 1,
            Scale::Kilobytes => UNIT,
            Scale::Megabytes => UNIT.pow(2),
            Scale::Gigabytes => UNIT.pow(3),
            Scale::Terabytes => UNIT.pow(4),
        };

        self.amount.checked_mul(multiplier)
    }
}

tarantool::define_str_enum! {
    #[derive(Default)]
   pub enum Scale {
        #[default]
        Bytes = "B",
        Kilobytes = "K",
        Megabytes = "M",
        Gigabytes = "G",
        Terabytes = "T",
   }
}

impl Scale {
    fn from_char(value: char) -> Option<Self> {
        value.to_string().parse().ok()
    }
}

impl TryFrom<String> for ByteSize {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl FromStr for ByteSize {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (s, scale) = if let Some(scale) = s.chars().last().and_then(Scale::from_char) {
            (&s[..s.len() - 1], scale)
        } else {
            (s, Scale::Bytes)
        };

        let size = ByteSize {
            amount: s
                .parse::<u64>()
                .map_err(|err: std::num::ParseIntError| err.to_string())?,
            scale,
        };

        if size.as_u64().is_none() {
            return Err("Value is too large".to_string());
        }

        Ok(size)
    }
}

impl From<&ByteSize> for u64 {
    fn from(memory: &ByteSize) -> Self {
        memory.as_u64().expect("should be valid ByteSize")
    }
}

impl From<ByteSize> for String {
    fn from(memory: ByteSize) -> Self {
        memory.to_string()
    }
}

impl Display for ByteSize {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}{}", self.amount, self.scale)
    }
}

////////////////////////////////////////////////////////////////////////////////
// MemtxSection
////////////////////////////////////////////////////////////////////////////////

#[derive(PartialEq, Default, Debug, Clone, serde::Deserialize, serde::Serialize, Introspection)]
#[serde(deny_unknown_fields)]
pub struct MemtxSection {
    /// How much memory is allocated to store tuples. When the limit is
    /// reached, INSERT or UPDATE requests begin failing with error
    /// ER_MEMORY_ISSUE. The server does not go beyond the memtx_memory limit to
    /// allocate tuples, but there is additional memory used to store indexes
    /// and connection information.
    ///
    /// Minimum is 32MB (32 * 1024 * 1024).
    ///
    /// Corresponds to `box.cfg.memtx_memory`.
    #[introspection(config_default = "64M")]
    pub memory: Option<ByteSize>,

    /// How much memory is allocated to store tuples and indexes
    /// for system spaces. When the limit is reached, All operations on system
    /// spaces begin failing with error ER_MEMORY_ISSUE.
    /// The server does not go beyond the system_memtx_memory.
    ///
    /// Minimum is 32MB (32 * 1024 * 1024).
    /// Default is 256MB (256 * 1024 * 1024)
    ///
    /// Corresponds to `box.cfg.memtx_system_memory`.
    #[introspection(config_default = "256M")]
    pub system_memory: Option<ByteSize>,

    /// Memory limit for one tuple.
    ///
    /// Corresponds to `box.cfg.memtx_max_tuple_size`.
    #[introspection(config_default = "1M")]
    pub max_tuple_size: Option<ByteSize>,

    /// A directory where memtx snapshot files are stored. Defaults to
    /// `instance.instance_dir`.
    ///
    /// Corresponds to `box.cfg.memtx_dir`.
    pub dir: Option<PathBuf>,
}

impl MemtxSection {
    /// See [`Self::max_tuple_size`].
    ///
    /// # Panics
    ///
    /// - `max_tuple_size` is not set for the requested engine
    ///   (should be guaranteed by config validation prior to this call, see
    ///   [`PicodataConfig`] -> [`InstanceConfig`] -> [`MemtxSection`])
    /// - [`ByteSize`] does not fit into [`u64`], or the resulting
    ///   [`u64`] does not fit into [`usize`] on the target platform
    pub fn max_tuple_size(&self) -> usize {
        self.max_tuple_size
            .as_ref()
            .unwrap_or_else(|| panic!("max_tuple_size for memtx should be set"))
            .as_u64()
            .expect("ByteSize should represent a valid range")
            .try_into()
            .expect("u64 should fit into usize")
    }
}

tarantool::define_str_enum! {
    #[derive(Default)]
    pub enum MemtxAllocator {
        #[default]
        Small = "small",
        System = "system",
    }
}

////////////////////////////////////////////////////////////////////////////////
// VinylSection
////////////////////////////////////////////////////////////////////////////////

#[derive(PartialEq, Default, Debug, Clone, serde::Deserialize, serde::Serialize, Introspection)]
#[serde(deny_unknown_fields)]
pub struct VinylSection {
    /// The maximum number of in-memory bytes that vinyl uses.
    ///
    /// Corresponds to `box.cfg.vinyl_memory`
    #[introspection(config_default = "128M")]
    pub memory: Option<ByteSize>,

    /// The cache size for the vinyl storage engine.
    ///
    /// Corresponds to `box.cfg.vinyl_cache`
    #[introspection(config_default = "128M")]
    pub cache: Option<ByteSize>,

    /// Bloom filter false positive rate.
    ///
    /// Corresponds to `box.cfg.vinyl_bloom_fpr`
    #[introspection(config_default = 0.05)]
    pub bloom_fpr: Option<f32>,

    /// Size of the largest allocation unit.
    ///
    /// Corresponds to `box.cfg.vinyl_max_tuple_size`
    #[introspection(config_default = "1M")]
    pub max_tuple_size: Option<ByteSize>,

    /// Read and write unit size for disk operations.
    ///
    /// Corresponds to `box.cfg.vinyl_page_size`
    #[introspection(config_default = "8K")]
    pub page_size: Option<ByteSize>,

    /// The default maximum range size for an index.
    ///
    /// Corresponds to `box.cfg.vinyl_range_size`
    #[introspection(config_default = "1G")]
    pub range_size: Option<ByteSize>,

    /// The maximal number of runs per level in LSM tree.
    ///
    /// Corresponds to `box.cfg.vinyl_run_count_per_level`
    #[introspection(config_default = 2)]
    pub run_count_per_level: Option<i32>,

    /// Ratio between the sizes of different levels in the LSM tree.
    ///
    /// Corresponds to `box.cfg.vinyl_run_size_ratio`
    #[introspection(config_default = 3.5)]
    pub run_size_ratio: Option<f32>,

    /// The maximum number of read threads can be used for concurrent operations.
    ///
    /// Corresponds to `box.cfg.vinyl_read_threads`
    #[introspection(config_default = 1)]
    pub read_threads: Option<i32>,

    /// The maximum number of write threads can be used for concurrent operations.
    ///
    /// Corresponds to `box.cfg.vinyl_write_threads`
    #[introspection(config_default = 4)]
    pub write_threads: Option<i32>,

    /// Timeout for queries in the compression scheduler when available memory is low.
    ///
    /// Corresponds to `box.cfg.vinyl_timeout`
    #[introspection(config_default = 60.)]
    pub timeout: Option<f32>,

    /// A directory where vinyl files are stored. Defaults to
    /// `instance.instance_dir`.
    ///
    /// Corresponds to `box.cfg.vinyl_dir`.
    pub dir: Option<PathBuf>,
}

impl VinylSection {
    /// See [`Self::max_tuple_size`].
    ///
    /// # Panics
    ///
    /// - `max_tuple_size` is not set for the requested engine
    ///   (should be guaranteed by config validation prior to this call, see
    ///   [`PicodataConfig`] -> [`InstanceConfig`] -> [`MemtxSection`])
    /// - [`ByteSize`] does not fit into [`u64`], or the resulting
    ///   [`u64`] does not fit into [`usize`] on the target platform
    pub fn max_tuple_size(&self) -> usize {
        self.max_tuple_size
            .as_ref()
            .unwrap_or_else(|| panic!("max_tuple_size for vinyl should be set"))
            .as_u64()
            .expect("ByteSize should represent a valid range")
            .try_into()
            .expect("u64 should fit into usize")
    }
}

////////////////////////////////////////////////////////////////////////////////
// LogSection
////////////////////////////////////////////////////////////////////////////////

const DEFAULT_LOG_LEVEL: args::LogLevel = args::LogLevel::Info;
const DEFAULT_LOG_FORMAT: LogFormat = LogFormat::Plain;

#[derive(PartialEq, Default, Debug, Clone, serde::Deserialize, serde::Serialize, Introspection)]
#[serde(deny_unknown_fields)]
pub struct LogSection {
    #[introspection(config_default = DEFAULT_LOG_LEVEL)]
    pub level: Option<args::LogLevel>,

    /// By default, Picodata sends the log to the standard error stream
    /// (stderr). If `log.destination` is specified, Picodata can send the log to a:
    /// - file
    /// - pipe
    /// - system logger
    pub destination: Option<String>,

    #[introspection(config_default = DEFAULT_LOG_FORMAT)]
    pub format: Option<LogFormat>,
}

tarantool::define_str_enum! {
    #[derive(Default)]
    pub enum LogFormat {
        #[default]
        Plain = "plain",
        Json = "json",
    }
}

////////////////////////////////////////////////////////////////////////////////
// AlterSystemParameters
////////////////////////////////////////////////////////////////////////////////

/// A struct which represents system parameters persisted in the
/// `_pico_db_config` system table.
///
/// Note that most of these parameters are modifiable via ALTER SYSTEM, but
/// there are some exceptions. All of them are stored in `_pico_db_config`
/// though.
///
/// TODO: should probably rename this struct.
///
/// This struct uses the `Introspection` trait to associate with each paramater
/// a `SbroadType` and a default value.
#[derive(PartialEq, Default, Debug, Clone, serde::Deserialize, serde::Serialize, Introspection)]
#[serde(deny_unknown_fields)]
pub struct AlterSystemParameters {
    /// Password should contain at least this many characters.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 8)]
    pub auth_password_length_min: u64,

    /// Password should contain at least one uppercase letter.
    #[introspection(sbroad_type = SbroadType::Boolean)]
    #[introspection(config_default = true)]
    pub auth_password_enforce_uppercase: bool,

    /// Password should contain at least one lowercase letter.
    #[introspection(sbroad_type = SbroadType::Boolean)]
    #[introspection(config_default = true)]
    pub auth_password_enforce_lowercase: bool,

    /// Password should contain at least one digit.
    #[introspection(sbroad_type = SbroadType::Boolean)]
    #[introspection(config_default = true)]
    pub auth_password_enforce_digits: bool,

    /// Password should contain at least one special symbol.
    /// Special symbols - &, |, ?, !, $, @
    #[introspection(sbroad_type = SbroadType::Boolean)]
    #[introspection(config_default = false)]
    pub auth_password_enforce_specialchars: bool,

    /// Maximum number of login attempts.
    /// Each failed login attempt increases a local per user counter of failed attempts.
    /// When the counter reaches the value of this property any subsequent logins
    /// of this user will be denied.
    /// Local counter for a user is reset on successful login.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 4)]
    pub auth_login_attempt_max: u64,

    /// PG statement storage size.
    /// Value of `0` indicates that this limit is disabled.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 100000)]
    pub pg_statement_max: u64,

    /// PG portal storage size.
    /// Value of `0` indicates that this limit is disabled.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 100000)]
    pub pg_portal_max: u64,

    /// Maximum number of SQL runtime requests that can execute concurrently
    /// on a single instance.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = DEFAULT_SQL_RUNTIME_CONCURRENCY_MAX)]
    pub sql_runtime_concurrency_max: u64,

    /// Raft snapshot will be sent out in chunks not bigger than this threshold.
    /// Note: actual snapshot size may exceed this threshold. In most cases
    /// it will just add a couple of dozen metadata bytes. But in extreme
    /// cases if there's a tuple larger than this threshold, it will be sent
    /// in one piece whatever size it has. Please don't store tuples of size
    /// greater than this.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 16 * 1024 * 1024)]
    pub raft_snapshot_chunk_size_max: u64,

    /// Snapshot read views with live reference counts will be forcefully
    /// closed after this number of seconds. This is necessary if followers
    /// do not properly finalize the snapshot application.
    // NOTE: maybe we should instead track the instance/raft ids of
    // followers which requested the snapshots and automatically close the
    // read views if the corresponding instances are *deteremined* to not
    // need them anymore. Or maybe timeouts is the better way.
    #[introspection(sbroad_type = SbroadType::Double)]
    #[introspection(config_default = (24 * 3600))]
    pub raft_snapshot_read_view_close_timeout: f64,

    /// Maximum size in bytes `_raft_log` system space is allowed to grow to
    /// before it gets automatically compacted.
    ///
    /// NOTE: The size is computed from the tuple storage only. Some memory will
    /// also be allocated for the index, and there's no way to control this.
    /// The option only controls the memory allocated for tuples.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 64 * 1024 * 1024)]
    pub raft_wal_size_max: u64,

    /// Maximum number of tuples `_raft_log` system space is allowed to grow to
    /// before it gets automatically compacted.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 16 * 1024)]
    pub raft_wal_count_max: u64,

    /// Which raft state must survive a host crash.
    /// Allowed values: "write", "sync".
    /// Default value: "write".
    ///
    /// The `write` mode (the default) keeps the term, the vote, the
    /// snapshots and the topology changes durable. The `sync` mode
    /// additionally fsyncs the transaction which persists raft log
    /// entries, so an acknowledgement of an entry means it is on the
    /// disk. See [`RaftWalMode`].
    #[introspection(sbroad_type = SbroadType::String)]
    #[introspection(config_default = DEFAULT_RAFT_WAL_MODE)]
    pub raft_wal_mode: String,

    /// When doing bucket rebalancing the table data will be transferred between
    /// replicasets in chunks. This parameter controls the maximum size (give or
    /// take) of the chunk.
    ///
    /// **NOT IMPLEMENTED YET**
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 16 * 1024 * 1024)]
    pub resharder_chunk_size_max: u64,

    /// The number of buckets of sharded data which are allowed to be
    /// transferred at the same time during bucket rebalancing.
    ///
    /// **NOT IMPLEMENTED YET**
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 100)]
    pub resharder_bucket_count_max: u64,

    /// Number of seconds to wait before automatically changing an
    /// unresponsive instance's state to Offline.
    #[introspection(sbroad_type = SbroadType::Double)]
    #[introspection(config_default = 30.0)]
    pub governor_auto_offline_timeout: f64,

    /// Governor proposes operations to raft log and waits for them to be
    /// applied to the local raft machine.
    /// Governor will only wait for this many seconds before going to the new loop iteration.
    #[introspection(sbroad_type = SbroadType::Double)]
    #[introspection(config_default = 3.0)]
    pub governor_raft_op_timeout: f64,

    /// Governor sets up replication and configuration in the cluster as well as
    /// applying global schema changes. It is doing so by making RPC requests to
    /// other instances.
    /// Governor will only wait for the RPC responses for this many seconds before going to the new loop iteration.
    #[introspection(sbroad_type = SbroadType::Double)]
    #[introspection(config_default = DEFAULT_GOVERNOR_COMMON_RPC_TIMEOUT)]
    pub governor_common_rpc_timeout: f64,

    /// Governor sets up the plugin system by making RPC requests to other instances.
    /// Governor will only wait for the RPC responses for this many seconds before going to the new loop iteration.
    #[introspection(sbroad_type = SbroadType::Double)]
    #[introspection(config_default = 10.0)]
    pub governor_plugin_rpc_timeout: f64,

    /// Governor applies global schema changes (CREATE TABLE, CREATE INDEX,
    /// TRUNCATE, BACKUP) by making RPC requests to replicaset masters. A single
    /// schema change (for example creating a vinyl table, which writes the
    /// `.vylog`, or building a large index) can take far longer than an ordinary
    /// governor RPC. Timing it out only restarts the work behind a backoff, so
    /// these RPCs get their own timeout.
    ///
    /// Note this is deliberately separate from
    /// [`governor_common_rpc_timeout`](field@Self::governor_common_rpc_timeout),
    /// which also bounds raft message delivery and therefore drives
    /// unreachability detection.
    #[introspection(sbroad_type = SbroadType::Double)]
    #[introspection(config_default = DEFAULT_GOVERNOR_DDL_RPC_TIMEOUT)]
    pub governor_ddl_rpc_timeout: f64,

    /// Maximum number of RPCs governor will send at once during one governor
    /// step.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 200)]
    pub governor_rpc_batch_size: usize,

    /// Value of `0` indicates that this limit is disabled.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 45000)]
    pub sql_vdbe_opcode_max: u64,

    /// Maximum size of the virtual table that
    /// this query can produce or use during query execution.
    /// Value of `0` indicates that this limit is disabled.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 5000)]
    pub sql_motion_row_max: u64,

    /// Maximum number of parser steps for the text of an SQL query, whatever
    /// its length. A step is an attempt of a rule of the grammar. The parser
    /// cannot yield, so the limit bounds the time a query keeps the tx thread.
    /// Value of `0` disables this limit, but not the limit of 350 steps per
    /// byte of the query.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = DEFAULT_SQL_PARSE_STEP_MAX)]
    pub sql_parse_step_max: u64,

    /// Whether the planner derives conditions from the equalities of a query
    /// and moves conditions down the plan, below joins and Motions. Off, every
    /// condition stays where the query states it.
    #[introspection(sbroad_type = SbroadType::Boolean)]
    #[introspection(config_default = DEFAULT_SQL_PREDICATE_PROPAGATION)]
    pub sql_predicate_propagation: bool,

    /// DQL replicaset data reading strategy.
    /// Allowed values: "leader", "replica", "any".
    /// Default value: "leader".
    #[introspection(sbroad_type = SbroadType::String)]
    #[introspection(config_default = options::ReadPreference::default().to_string())]
    pub read_preference: String,

    /// Enables non-blocking SQL execution.
    #[introspection(sbroad_type = SbroadType::Boolean)]
    #[introspection(config_default = DEFAULT_SQL_PREEMPTION)]
    pub sql_preemption: bool,

    /// Fiber yield interval in microseconds for non-blocking
    /// SQL execution.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = DEFAULT_SQL_PREEMPTION_INTERVAL_US)]
    pub sql_preemption_interval_us: u64,

    /// Fiber yield interval in VDBE opcodes for non-blocking
    /// SQL execution.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = DEFAULT_SQL_PREEMPTION_OPCODE_MAX)]
    pub sql_preemption_opcode_max: u64,

    /// Picodata statement cache size capacity in bytes.
    ///
    /// Corresponds to `box.cfg.sql_cache_size`.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 5242880)]
    pub sql_storage_cache_size_max: u64,

    /// The maximum number of statements that Picodata
    /// stores in LRU cache.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 50)]
    pub sql_storage_cache_count_max: u64,

    /// The maximum number of snapshots that are stored in the memtx_dir
    /// directory. If the number of snapshots after creating a new one exceeds
    /// this value, the Tarantool garbage collector deletes old snapshots. If
    /// the option is set to zero, the garbage collector does not delete old
    /// snapshots.
    ///
    /// Unlike Tarantool, Picodata's default is 1 checkpoint,
    /// since Picodata supports BACKUP command, and the user can
    /// take extra checkpoints with it.  An extra checkpoint has
    /// significant cost in space amplification, especially for
    /// vinyl engine, which would keep old runs around after
    /// compaction for as long as the checkpoint alive.
    ///
    /// Corresponds to `box.cfg.checkpoint_count`.
    #[introspection(sbroad_type = SbroadType::Integer)]
    #[introspection(config_default = 1)]
    #[introspection(scope = tier)]
    pub memtx_checkpoint_count: i32,

    /// The interval in seconds between actions by the checkpoint daemon. If the
    /// option is set to a value greater than zero, and there is activity that
    /// causes change to a database, then the checkpoint daemon calls
    /// box.snapshot() every checkpoint_interval seconds, creating a new
    /// snapshot file each time. If the option is set to zero, the checkpoint
    /// daemon is disabled.
    ///
    /// Corresponds to `box.cfg.checkpoint_interval`.
    #[introspection(config_default = 3600)]
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(scope = tier)]
    pub memtx_checkpoint_interval: u64,

    /// To handle messages, Tarantool allocates fibers. To prevent fiber
    /// overhead from affecting the whole system, Tarantool restricts how many
    /// messages the fibers handle, so that some pending requests are blocked.
    ///
    /// On powerful systems, increase net_msg_max and the scheduler will
    /// immediately start processing pending requests.
    ///
    /// On weaker systems, decrease net_msg_max and the overhead may decrease
    /// although this may take some time because the scheduler must wait until
    /// already-running requests finish.
    ///
    /// When net_msg_max is reached, Tarantool suspends processing of incoming
    /// packages until it has processed earlier messages. This is not a direct
    /// restriction of the number of fibers that handle network messages, rather
    /// it is a system-wide restriction of channel bandwidth. This in turn
    /// causes restriction of the number of incoming network messages that the
    /// transaction processor thread handles, and therefore indirectly affects
    /// the fibers that handle network messages. (The number of fibers is
    /// smaller than the number of messages because messages can be released as
    /// soon as they are delivered, while incoming requests might not be
    /// processed until some time after delivery.)
    ///
    /// On typical systems, the default value (768) is correct.
    ///
    /// Corresponds to `box.cfg.net_msg_max`.
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = 768)]
    #[introspection(scope = tier)]
    pub iproto_net_msg_max: u64,

    #[introspection(sbroad_type = SbroadType::Boolean)]
    #[introspection(config_default = true)]
    #[introspection(scope = global)]
    pub plugin_check_migration_hash: bool,

    /// If this is `true`, instance will be automatically made Offline if
    /// governor detects that it has encountered a replication error.
    ///
    /// This will make it so such instances don't affect the liveliness of the
    /// cluster as a whole.
    #[introspection(sbroad_type = SbroadType::Boolean)]
    #[introspection(config_default = true)]
    #[introspection(scope = global)]
    pub governor_check_replication_error: bool,

    #[introspection(sbroad_type = SbroadType::String)]
    #[introspection(config_default = generate_secure_token())]
    pub jwt_secret: String,

    /// Lifetime in seconds of the HTTP API `auth` token.
    ///
    /// Must be less than [`jwt_refresh_token_lifetime`](field@Self::jwt_refresh_token_lifetime).
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = DEFAULT_JWT_AUTH_TOKEN_LIFETIME)]
    pub jwt_auth_token_lifetime: u64,

    /// Lifetime in seconds of the HTTP API `refresh` token. Each session
    /// renewal issues a new `refresh` token, so this is effectively the
    /// maximum duration of an inactive session.
    ///
    /// Must be greater than [`jwt_auth_token_lifetime`](field@Self::jwt_auth_token_lifetime).
    #[introspection(sbroad_type = SbroadType::Unsigned)]
    #[introspection(config_default = DEFAULT_JWT_REFRESH_TOKEN_LIFETIME)]
    pub jwt_refresh_token_lifetime: u64,

    /// Enables logging of SQL statements.
    #[introspection(sbroad_type = SbroadType::Boolean)]
    #[introspection(config_default = DEFAULT_SQL_LOG)]
    pub sql_log: bool,

    /// Default timeout in seconds for DDL and ACL statements
    /// (CREATE TABLE, ALTER TABLE, GRANT, etc.) when no explicit
    /// OPTION(TIMEOUT = N) is specified in the SQL statement.
    /// Accepts fractional seconds (e.g. 3.5).
    /// Stored internally as microseconds (u64).
    #[introspection(sbroad_type = SbroadType::Double)]
    #[introspection(config_default = 86400.0)]
    pub sql_ddl_timeout: f64,

    /// Enables the new experimental implementation for the sharding subsystem.
    ///
    /// **Not recommended for production.**
    ///
    /// Note that at the moment this parameter is duplicated in the `per_tier`
    /// field, where we store a value of this parameter for each tier. This
    /// field will always store the value for the current instance's tier.
    /// TODO: this field should probably extracted into a separate struct for
    /// all `scope = tier` parameters.
    #[introspection(sbroad_type = SbroadType::Boolean)]
    #[introspection(config_default = DEFAULT_EXPERIMENTAL_SHARDING_IMPLEMENTATION)]
    #[introspection(scope = tier)]
    pub experimental_sharding_implementation: bool,

    /// Replication mode of a tier: `"async"` (the default) or `"sync"`. When
    /// set to `"sync"`, sharded tables created in the tier use Tarantool's
    /// `is_sync` flag.
    ///
    /// Elections and the synchronous system spaces don't depend on it: every
    /// tier has them, see
    /// [`crate::sync_replication::ELECTIONS_ON_EVERY_TIER_SINCE`]. But the mode
    /// changes:
    /// - the synchro quorum, see [`crate::sync_replication::synchro_quorum`]
    ///   and [`crate::sync_replication::synchro_quorum_breaking_tie`]. In a
    ///   sync tier a replicaset which hasn't gathered its replication factor
    ///   may have no quorum, so until it's Ready it has no master in the
    ///   vshard configuration and rejects schema changes;
    /// - the master switchover: in an async tier the new master first catches
    ///   up with the old one if it's alive, see
    ///   `handle_replicaset_master_election_promote` in the governor.
    #[introspection(sbroad_type = SbroadType::String)]
    #[introspection(config_default = DEFAULT_REPLICATION_MODE.to_string())]
    #[introspection(scope = tier)]
    pub replication_mode: String,

    /// Durability mode of the tarantool write-ahead log, see [`WalMode`].
    ///
    /// The raft log does not fully follow this setting: raft state needs
    /// durability semantics of its own, regardless of configured wal_mode.
    /// The split is implemented by the raft persist helpers, see
    /// `traft::transaction_raft` and `traft::transaction_raft_replayable`.
    #[introspection(sbroad_type = SbroadType::String)]
    #[introspection(config_default = WalMode::Write)]
    #[introspection(scope = tier)]
    pub wal_mode: WalMode,

    // TODO: factor out all `scope = tier` parameters into a separate struct
    // and store them in this map, instead of simple the TierConfig.
    #[introspection(ignore)]
    pub per_tier: HashMap<SmolStr, TierConfig>,
}

/// These parameters can only be set during cluster bootstrap and cannot be
/// changed afterwards.
pub const READ_ONLY_ALTER_SYSTEM_PARAMETERS: &'static [&'static str] = &[
    SHREDDING_PARAM_NAME,
    system_parameter_name!(experimental_sharding_implementation),
    system_parameter_name!(replication_mode),
    system_parameter_name!(wal_mode),
];

fn generate_secure_token() -> String {
    use rand::rngs::SysRng;

    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut rng = SysRng;
    let mut bytes = [0u8; 16];

    rng.try_fill_bytes(&mut bytes)
        .expect("failed to generate random out of OS random source");

    bytes
        .iter()
        .map(|&byte| CHARSET[(byte as usize) % CHARSET.len()] as char)
        .collect()
}

pub type AlterSystemParametersRef = Rc<NoYieldsRefCell<AlterSystemParameters>>;

impl AlterSystemParameters {
    pub const FIELD_NAME: u32 = 0;
    pub const FIELD_SCOPE: u32 = 1;
    pub const FIELD_VALUE: u32 = 2;

    pub fn set_defaults_explicitly(&mut self) {
        for path in &leaf_field_paths::<Self>() {
            let Some(default) = self
                // This function will use the already specified parameters for
                // generating defaults for other dependent parameters. However
                // it doesn't do any sort of topological sorting, so it may
                // result in a panic if `#[introspection(config_default = ...)]`
                // expressions contain any unwraps. So we must sort the
                // parameters manually now
                .get_field_default_value_as_rmpv(path)
                .expect("paths are correct")
            else {
                continue;
            };

            self.set_field_from_rmpv(path, &default)
                .expect("same type, path is correct");
        }
    }

    /// Returns an instance of the struct which can be used in tests.
    pub fn for_tests() -> AlterSystemParametersRef {
        let res = AlterSystemParametersRef::default();
        res.borrow_mut().set_defaults_explicitly();
        res
    }

    /// Returns error in case of `parameter_name` not in existing parameters.
    fn has_scope(parameter_name: &str, scope: &str) -> Result<bool, Error> {
        for field_info in Self::FIELD_INFOS {
            if field_info.name == parameter_name {
                let scope_value = field_info.scope.unwrap_or(DbConfig::GLOBAL_SCOPE);
                return Ok(scope_value == scope);
            }
        }

        Err(Error::other(format!(
            "No such parameter with name '{parameter_name}'",
        )))
    }

    pub fn has_scope_global(parameter_name: &str) -> Result<bool, Error> {
        Self::has_scope(parameter_name, "")
    }

    pub fn has_scope_tier(parameter_name: &str) -> Result<bool, Error> {
        Self::has_scope(parameter_name, "tier")
    }

    pub fn is_read_only(parameter_name: &str) -> bool {
        READ_ONLY_ALTER_SYSTEM_PARAMETERS.contains(&parameter_name)
    }

    /// See [`governor_auto_offline_timeout`](field@Self::governor_auto_offline_timeout).
    #[inline]
    pub fn governor_auto_offline_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs_f64(self.governor_auto_offline_timeout)
    }

    /// See [`governor_raft_op_timeout`](field@Self::governor_raft_op_timeout).
    #[inline]
    pub fn governor_raft_op_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs_f64(self.governor_raft_op_timeout)
    }

    /// See [`governor_common_rpc_timeout`](field@Self::governor_common_rpc_timeout).
    #[inline]
    pub fn governor_common_rpc_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs_f64(self.governor_common_rpc_timeout)
    }

    /// See [`governor_plugin_rpc_timeout`](field@Self::governor_plugin_rpc_timeout).
    #[inline]
    pub fn governor_plugin_rpc_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs_f64(self.governor_plugin_rpc_timeout)
    }

    /// See [`governor_ddl_rpc_timeout`](field@Self::governor_ddl_rpc_timeout).
    #[inline]
    pub fn governor_ddl_rpc_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs_f64(self.governor_ddl_rpc_timeout)
    }

    /// See [`jwt_auth_token_lifetime`](field@Self::jwt_auth_token_lifetime).
    #[inline]
    pub fn jwt_auth_token_lifetime(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.jwt_auth_token_lifetime)
    }

    /// See [`jwt_refresh_token_lifetime`](field@Self::jwt_refresh_token_lifetime).
    #[inline]
    pub fn jwt_refresh_token_lifetime(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.jwt_refresh_token_lifetime)
    }

    /// See [`raft_snapshot_read_view_close_timeout`](field@Self::raft_snapshot_read_view_close_timeout).
    #[inline]
    pub fn raft_snapshot_read_view_close_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs_f64(self.raft_snapshot_read_view_close_timeout)
    }

    pub fn experimental_sharding_implementation(&self, tier_name: &str) -> bool {
        let Some(tier_config) = self.per_tier.get(tier_name) else {
            // This is possible during upgrade
            return DEFAULT_EXPERIMENTAL_SHARDING_IMPLEMENTATION;
        };

        tier_config.experimental_sharding_implementation()
    }

    /// Returns the [`ReplicationMode`] configured for the given tier.
    pub fn replication_mode(&self, tier_name: &str) -> ReplicationMode {
        self.per_tier
            .get(tier_name)
            .map(|t| t.replication_mode)
            .unwrap_or(DEFAULT_REPLICATION_MODE)
    }
}

/// A special macro helper for referring to alter system parameters thoroughout
/// the codebase. It makes sure the parameter with this name exists and returns
/// it's name.
///
/// You also get goto definition and other LSP goodness for the parameter with this macro.
#[macro_export]
macro_rules! system_parameter_name {
    ($name:ident) => {{
        #[allow(dead_code)]
        /// A helper which makes sure that the struct has a field with the given name.
        /// BTW we use the macro from `tarantool` and not from `std::mem`
        /// because rust-analyzer works with our macro but not with the builtin one ¯\_(ツ)_/¯.
        const DUMMY: usize = ::tarantool::offset_of!($crate::config::AlterSystemParameters, $name);
        ::std::stringify!($name)
    }};
}

////////////////////////////////////////////////////////////////////////////////
// ...
////////////////////////////////////////////////////////////////////////////////

pub const SHREDDING_PARAM_NAME: &str = "shredding";

/// Stores atomic observer providers for some frequently-accessed config options
#[derive(Default)]
pub struct DynamicConfigProviders {
    pub pg_statement_max: AtomicObserverProvider<usize>,
    pub pg_portal_max: AtomicObserverProvider<usize>,
    pub sql_runtime_concurrency_max: AtomicObserverProvider<u64>,
    pub sql_vdbe_opcode_max: AtomicObserverProvider<i64>,
    pub sql_motion_row_max: AtomicObserverProvider<i64>,
    pub read_preference: AtomicObserverProvider<u8>,
    pub sql_preemption: AtomicObserverProvider<bool>,
    pub sql_preemption_interval_us: AtomicObserverProvider<u64>,
    pub sql_preemption_opcode_max: AtomicObserverProvider<u64>,
    pub sql_log: AtomicObserverProvider<bool>,
    pub sql_ddl_timeout_us: AtomicObserverProvider<u64>,
    pub forward: AtomicObserverProvider<u8>,
    /// `raft_wal_mode` cached as the [`RaftWalMode`] discriminant, so that the
    /// raft loop does not have to parse the parameter string on every `Ready`.
    pub raft_wal_mode: AtomicObserverProvider<u8>,
}

impl DynamicConfigProviders {
    pub const fn new() -> Self {
        Self {
            pg_statement_max: AtomicObserverProvider::new(),
            pg_portal_max: AtomicObserverProvider::new(),
            sql_runtime_concurrency_max: AtomicObserverProvider::new(),
            sql_vdbe_opcode_max: AtomicObserverProvider::new(),
            sql_motion_row_max: AtomicObserverProvider::new(),
            read_preference: AtomicObserverProvider::new(),
            sql_preemption: AtomicObserverProvider::new(),
            sql_preemption_interval_us: AtomicObserverProvider::new(),
            sql_preemption_opcode_max: AtomicObserverProvider::new(),
            sql_log: AtomicObserverProvider::new(),
            sql_ddl_timeout_us: AtomicObserverProvider::new(),
            forward: AtomicObserverProvider::new(),
            raft_wal_mode: AtomicObserverProvider::new(),
        }
    }

    pub fn current_sql_options(&self) -> Option<options::Options> {
        Some(options::Options {
            sql_motion_row_max: self.sql_motion_row_max.try_current_value()?,
            sql_vdbe_opcode_max: self.sql_vdbe_opcode_max.try_current_value()?,
            read_preference: self
                .read_preference
                .try_current_value()
                .map(|raw| {
                    options::ReadPreference::try_from(raw).expect("invalid read_preference value")
                })
                .unwrap_or_default(),
            sql_ddl_timeout_us: self
                .sql_ddl_timeout_us
                .try_current_value()
                .unwrap_or(options::DEFAULT_SQL_DDL_TIMEOUT_US),
            forward: self
                .forward
                .try_current_value()
                .map(|raw| options::Forward::try_from(raw).expect("invalid forward value"))
                .unwrap_or_default(),
        })
    }

    #[inline]
    pub fn current_raft_wal_mode(&self) -> RaftWalMode {
        self.raft_wal_mode
            .try_current_value()
            .map(|raw| RaftWalMode::try_from(raw).expect("invalid raft_wal_mode value"))
            .unwrap_or_default()
    }
}

pub static DYNAMIC_CONFIG: DynamicConfigProviders = DynamicConfigProviders::new();

////////////////////////////////////////////////////////////////////////////////
// validate_alter_system_parameter_value
////////////////////////////////////////////////////////////////////////////////

pub fn validate_alter_system_parameter_value<'v>(
    name: &str,
    value: &'v Value,
) -> Result<EncodedValue<'v>, Error> {
    let Some(expected_type) = get_type_of_alter_system_parameter(name) else {
        return Err(Error::other(format!("unknown parameter: '{name}'")));
    };

    let Some(casted_value) = cast_and_encode(value, &expected_type) else {
        let actual_type = value_type_str(value);
        #[rustfmt::skip]
        return Err(Error::other(format!("invalid value for '{name}': expected {expected_type}, got {actual_type}",)));
    };

    // Not sure how I feel about this...
    if name.ends_with("_timeout") {
        let value = casted_value
            .double()
            .expect("unreachable, already casted to double");

        if value < 0.0 {
            return Err(Error::other("timeout value cannot be negative"));
        }
        // Guard against values that would panic in Duration::from_secs_f64
        // (e.g. 1e100, NaN, infinity).
        std::time::Duration::try_from_secs_f64(value)
            .map_err(|_| Error::other(format!("timeout value is invalid: {value}")))?;
    }

    if name == system_parameter_name!(iproto_net_msg_max) {
        let net_msg_value = casted_value
            .integer()
            .expect("invalid value for iproto_net_msg_max");

        i32::try_from(net_msg_value)
            .ok()
            .filter(|&x| x >= 2)
            .ok_or_else(|| {
                // we try to throw error from a single place
                Error::other(format!(
                    "invalid value for '{name}': value must be between 2 and {}",
                    i32::MAX
                ))
            })?;
    }

    if name == system_parameter_name!(memtx_checkpoint_count) {
        let cp_count = casted_value
            .integer()
            .expect("invalid value for memtx_checkpoint_count");

        i32::try_from(cp_count)
            .ok()
            .filter(|&x| x >= 1)
            .ok_or_else(|| {
                // we try to throw error from a single place
                Error::other(format!(
                    "invalid value for '{name}': value must be between 1 and {}",
                    i32::MAX,
                ))
            })?;
    }

    if name == system_parameter_name!(sql_storage_cache_size_max) {
        let cache_size = casted_value
            .integer()
            .expect("invalid value for sql_storage_cache_size_max");

        i32::try_from(cache_size)
            .ok()
            .filter(|&x| x >= 1)
            .ok_or_else(|| {
                // we try to throw error from a single place
                Error::other(format!(
                    "invalid value for '{name}': value must be between 1 and {}",
                    i32::MAX,
                ))
            })?;
    }

    if name == system_parameter_name!(sql_storage_cache_count_max) {
        let cache_count = casted_value
            .integer()
            .expect("invalid value for sql_storage_cache_count_max");

        if cache_count < 1 {
            return Err(Error::other(format!(
                "invalid value for '{name}': value must be between 1 and {}",
                i64::MAX,
            )));
        }
    }

    if name == system_parameter_name!(sql_runtime_concurrency_max) {
        let concurrency = casted_value
            .integer()
            .expect("invalid value for sql_runtime_concurrency_max");

        if concurrency < 1 {
            return Err(Error::other(format!(
                "invalid value for '{name}': value must be between 1 and {}",
                i64::MAX,
            )));
        }
    }

    if name == system_parameter_name!(sql_parse_step_max) {
        let step_max = casted_value
            .integer()
            .expect("invalid value for sql_parse_step_max");

        // A lower limit would reject short queries, ALTER SYSTEM among them.
        let min = ::sql::frontend::sql::MIN_STEP_MAX as i64;
        if step_max != 0 && step_max < min {
            return Err(Error::other(format!(
                "invalid value for '{name}': value must be 0 or between {min} and {}",
                i64::MAX,
            )));
        }
    }

    if name == system_parameter_name!(jwt_auth_token_lifetime)
        || name == system_parameter_name!(jwt_refresh_token_lifetime)
    {
        let lifetime = casted_value
            .integer()
            .expect("unreachable, already casted to unsigned");

        // The upper bound keeps the token expiration time representable.
        i32::try_from(lifetime)
            .ok()
            .filter(|&x| x >= 1)
            .ok_or_else(|| {
                Error::other(format!(
                    "invalid value for '{name}': value must be between 1 and {}",
                    u64::MAX,
                ))
            })?;
    }

    if name == system_parameter_name!(read_preference) {
        if let Value::String(s) = value {
            let _ = options::ReadPreference::from_str(s).map_err(|_| {
                Error::other(format!(
                    "invalid value for '{name}': expected 'leader', 'replica' or 'any'"
                ))
            })?;
        } else {
            panic!("invalid value for '{name}'")
        }
    }

    if name == system_parameter_name!(raft_wal_mode) {
        if let Value::String(s) = value {
            let _ = RaftWalMode::from_str(s).map_err(|_| {
                Error::other(format!(
                    "invalid value for '{name}': expected 'write' or 'sync', got {s}",
                ))
            })?;
        } else {
            panic!("invalid value for '{name}'")
        }
    }

    if name == system_parameter_name!(replication_mode) {
        if let Value::String(s) = value {
            let _ = ReplicationMode::from_str(s).map_err(|_| {
                Error::other(format!(
                    "invalid value for '{name}': expected 'sync' or 'async', got {s}",
                ))
            })?;
        } else {
            panic!("invalid type for '{name}': expected string ('sync' or 'async'), got {value}")
        }
    }

    if name == system_parameter_name!(sql_preemption) {
        let _ = casted_value
            .bool()
            .expect("invalid value for sql_preemption");
    }

    if name == system_parameter_name!(sql_preemption_interval_us) {
        let interval = casted_value
            .integer()
            .expect("invalid value for sql_preemption_interval_us");

        let max = u64::MAX / 1000;
        if interval as u64 > max {
            return Err(Error::other(format!(
                "invalid value for '{name}': value must be between 0 and {max}",
            )));
        }
    }

    if name == system_parameter_name!(sql_preemption_opcode_max) {
        let opcode_count = casted_value
            .integer()
            .expect("invalid value for sql_preemption_opcode_yield_count");

        let max = u64::MAX;
        if opcode_count < 1 || opcode_count as u64 > max {
            return Err(Error::other(format!(
                "invalid value for '{name}': value must be between 1 and {max}",
            )));
        }
    }

    if name == system_parameter_name!(wal_mode) {
        // `WalMode::None` is still used internally to speed up the throw-away
        // storage in `Cfg::for_instance_pre_join`, but exposing `none` to users
        // would break replication for their real, lasting configuration.
        //
        // In addition, WAL mode is effectively a tier-level setting rather than
        // an instance-level one, so allowing `none` to be configured per instance
        // would not be meaningful. Therefore, `none` is not accepted or supported.
        if matches!(value, Value::String(string) if string == WalMode::None.as_str()) {
            return Err(Error::other(format!(
                "invalid value for '{name}': 'none' is not supported, use 'write' or 'fsync'"
            )));
        }
    }

    Ok(casted_value)
}

////////////////////////////////////////////////////////////////////////////////
// validate_jwt_token_lifetimes
////////////////////////////////////////////////////////////////////////////////

/// Checks that the `refresh` token outlives the `auth` token when JWT token
/// lifetime parameter `name` is about to be set to `value`.
///
/// Unlike [`validate_alter_system_parameter_value`], this check needs the
/// current value of the other parameter, so it reads it from `db_config`.
pub fn validate_jwt_token_lifetimes(
    db_config: &DbConfig,
    name: &str,
    value: u64,
) -> Result<(), Error> {
    let auth_name = system_parameter_name!(jwt_auth_token_lifetime);
    let refresh_name = system_parameter_name!(jwt_refresh_token_lifetime);
    debug_assert!(name == auth_name || name == refresh_name);

    // The parameters may be missing during a cluster upgrade.
    let mut auth = db_config
        .get::<u64>(auth_name, DbConfig::GLOBAL_SCOPE)?
        .unwrap_or(DEFAULT_JWT_AUTH_TOKEN_LIFETIME);
    let mut refresh = db_config
        .get::<u64>(refresh_name, DbConfig::GLOBAL_SCOPE)?
        .unwrap_or(DEFAULT_JWT_REFRESH_TOKEN_LIFETIME);

    if name == auth_name {
        auth = value;
    } else {
        refresh = value;
    }

    if refresh <= auth {
        return Err(Error::other(format!(
            "invalid value for '{name}': '{refresh_name}' ({refresh}) must be greater than '{auth_name}' ({auth})",
        )));
    }

    Ok(())
}

////////////////////////////////////////////////////////////////////////////////
//
////////////////////////////////////////////////////////////////////////////////

/// Returns `None` if there's no such parameter.
pub fn get_type_of_alter_system_parameter(name: &str) -> Option<SbroadType> {
    let Ok(typ) = AlterSystemParameters::get_sbroad_type_of_field(name) else {
        return None;
    };

    let typ = typ.expect("types must be specified for all parameters");
    Some(typ)
}

/// Returns `None` if there's no such parameter.
pub fn get_default_value_of_alter_system_parameter(name: &str) -> Option<rmpv::Value> {
    // NOTE: we need an instance of this struct because of how `Introspection::get_field_default_value_as_rmpv`
    // works. We allow default values to refer to other fields of the struct
    // which were actually provided (see `IprotoConfig::advertise` for example).
    // But for alter system parameters it doesn't make sense because these are not
    // stored in the struct itself but in a system table.
    // Alter system parameters currently don't delegate their defaults to other
    // fields, so we just construct a default value of the struct ad hoc when
    // needed.
    //
    // In the future maybe we want to maintain the values of the system
    // parameters in an actual struct and update those every time the values in
    // the system table change.
    let parameters = AlterSystemParameters::default();

    let Ok(default) = parameters.get_field_default_value_as_rmpv(name) else {
        return None;
    };

    let default = default.expect("default must be specified explicitly for all parameters");
    Some(default)
}

////////////////////////////////////////////////////////////////////////////////
// get_defaults_for_all_alter_system_parameters
////////////////////////////////////////////////////////////////////////////////

/// `tiers` is a list of names of all tiers in cluster.
/// Returns an array of dmls that replacing all entries in _pico_db_config
/// with default values for every possible scope.
///
/// `include_read_only` is `true` only when this function is called during
/// cluster bootstrap, in this case read-only parameters are also included in
/// the result for the purpose of initialization.
///
/// `include_read_only` is `false` when it's called during
/// ALTER SYSTEM RESET in which case read-only parameters are not changed.
pub fn get_defaults_for_all_system_parameters(
    tier_names: &[&str],
    include_read_only: bool,
) -> Result<Vec<Dml>, Error> {
    // NOTE: we need an instance of this struct because of how `Introspection::get_field_default_value_as_rmpv`
    // works. We allow default values to refer to other fields of the struct
    // which were actually provided (see `IprotoConfig::advertise` for example).
    // But for alter system parameters it doesn't make sense because these are not
    // stored in the struct itself but in a system table.
    // Alter system parameters currently don't delegate their defaults to other
    // fields, so we just construct a default value of the struct ad hoc when
    // needed.
    //
    // In the future maybe we want to maintain the values of the system
    // parameters in an actual struct and update those every time the values in
    // the system table change.
    let parameters = AlterSystemParameters::default();

    let mut dmls = vec![];

    let global_scope = &[DbConfig::GLOBAL_SCOPE];

    // This function called from two places: persisting bootstrap entries - `start_boot`, where
    // initiator is ADMIN, and ALTER SYSTEM which allowed only for ADMIN.
    let initiator = ADMIN_ID;

    for name in &leaf_field_paths::<AlterSystemParameters>() {
        if !include_read_only && AlterSystemParameters::is_read_only(name) {
            continue;
        }

        let default = parameters
            .get_field_default_value_as_rmpv(name)
            .expect("paths are correct");
        let default = default.expect("default must be specified explicitly for all parameters");

        let scope_values = if AlterSystemParameters::has_scope_tier(name)? {
            tier_names
        } else {
            global_scope
        };

        for scope_value in scope_values {
            #[rustfmt::skip]
            dmls.push(Dml::replace(DbConfig::TABLE_ID, &(&name, scope_value, &default), initiator,)?);
        }
    }

    Ok(dmls)
}

////////////////////////////////////////////////////////////////////////////////
// apply_alter_system_parameter
////////////////////////////////////////////////////////////////////////////////

/// Non-persistent apply of parameter from _pico_db_config
/// represented by key-value tuple.
///
/// In case of dynamic parameter, apply parameter via box.cfg.
///
/// Returns error in case of failed call to box.cfg or failed attempt to change
/// picodata sql cache capacity.
///
/// Yields.
///
/// Panic in following cases:
/// - invalid format tuple, format suppossed to be equal to _pico_db_config schema
/// - unknown parameter name
pub fn apply_alter_system_parameter(
    parameters: &AlterSystemParametersRef,
    pico_db_config_tuple: Tuple,
    current_tier: &str,
) -> Result<(), Error> {
    fn get_field<'a, T>(tuple: &'a Tuple, field_index: u32) -> T
    where
        T: serde::Deserialize<'a>,
    {
        tuple
            .field::<T>(field_index)
            .expect("specified type for field should be compatible with schema of _pico_db_config")
            .expect("specified field index shouldn't be higher than numbers of fields")
    }

    let name = get_field::<&str>(&pico_db_config_tuple, AlterSystemParameters::FIELD_NAME);

    // NOTE: even though value for `shredding` parameter is stored alongside
    // ALTER SYSTEM parameters in `_pico_db_config`, it is in fact not possible
    // to change `shredding` via ALTER SYSTEM, only via the configuration file
    // at cluster bootstrap.
    if name == SHREDDING_PARAM_NAME {
        // shredding is set up in init_common
        return Ok(());
    }

    let v: rmpv::Value = get_field(&pico_db_config_tuple, AlterSystemParameters::FIELD_VALUE);

    if AlterSystemParameters::has_scope_tier(name)
        .expect("apply_parameter called only with existing names")
    {
        // There is only two scopes: clusterwide(global) and tier.
        // Clusterwide represented as empty string, and scope tier represented by it's name.
        let target_tier_name =
            get_field::<&str>(&pico_db_config_tuple, AlterSystemParameters::FIELD_SCOPE);

        // FIXME: support all scope=tier parameters
        if name == system_parameter_name!(experimental_sharding_implementation) {
            let value = v.as_bool().expect("type is already checked");
            parameters
                .borrow_mut()
                .per_tier
                .entry(target_tier_name.into())
                .or_default()
                .experimental_sharding_implementation = Some(value);
        } else if name == system_parameter_name!(replication_mode) {
            let value = v.as_str().expect("type is already checked");
            parameters
                .borrow_mut()
                .per_tier
                .entry(target_tier_name.into())
                .or_default()
                .replication_mode =
                ReplicationMode::from_str(value).unwrap_or(DEFAULT_REPLICATION_MODE);
        }

        if target_tier_name != current_tier {
            return Ok(());
        }
    }

    parameters
        .borrow_mut()
        .set_field_from_rmpv(name, &v)
        .expect("apply_parameter called only with existing names");

    /// Mapping from ALTER SYSTEM parameter name to how it's named in tarantool's box.cfg
    #[rustfmt::skip]
    const MAPPING: &[(&str, &str)] = &[
        (system_parameter_name!(memtx_checkpoint_count),        "checkpoint_count"),
        (system_parameter_name!(memtx_checkpoint_interval),     "checkpoint_interval"),
        (system_parameter_name!(iproto_net_msg_max),            "net_msg_max"),
    ];

    if let Some((_, cfg_parameter)) = MAPPING.iter().find(|(n, _)| *n == name) {
        set_cfg_field_from_rmpv(cfg_parameter, v)?;
    } else if name == system_parameter_name!(pg_portal_max) {
        let value = v.as_u64().expect("type is already checked") as _;
        // Cache the value.
        DYNAMIC_CONFIG.pg_portal_max.update(value);
    } else if name == system_parameter_name!(pg_statement_max) {
        let value = v.as_u64().expect("type is already checked") as _;
        // Cache the value.
        DYNAMIC_CONFIG.pg_statement_max.update(value);
    } else if name == system_parameter_name!(sql_runtime_concurrency_max) {
        let value = v.as_u64().expect("type already checked");
        // Cache the value.
        DYNAMIC_CONFIG.sql_runtime_concurrency_max.update(value);
    } else if name == system_parameter_name!(sql_vdbe_opcode_max) {
        let value = v.as_u64().expect("type is already checked");
        // The only way for this value to get into the table is via SQL and it will be checked to fit into i64, so cast is safe.
        let value = value as i64;
        // Cache the value.
        DYNAMIC_CONFIG.sql_vdbe_opcode_max.update(value);
    } else if name == system_parameter_name!(sql_motion_row_max) {
        let value = v.as_u64().expect("type is already checked");
        // The only way for this value to get into the table is via SQL and it will be checked to fit into i64, so cast is safe.
        let value = value as i64;
        // Cache the value.
        DYNAMIC_CONFIG.sql_motion_row_max.update(value);
    } else if name == system_parameter_name!(sql_parse_step_max) {
        let value = v.as_u64().expect("type is already checked");
        ::sql::frontend::sql::set_step_max(usize::try_from(value).unwrap_or(usize::MAX));
    } else if name == system_parameter_name!(sql_predicate_propagation) {
        let value = v.as_bool().expect("type is already checked");
        ::sql::ir::transformation::set_predicate_propagation(value);
        // A cached plan keeps the conditions of the mode it was made in.
        crate::sql::router::flush_plan_cache()?;
    } else if name == system_parameter_name!(read_preference) {
        let value = v.as_str().expect("type is already checked");
        let value = options::ReadPreference::from_str(value).expect("value is already checked");
        // Cache the value.
        DYNAMIC_CONFIG.read_preference.update(value as u8);
    } else if name == system_parameter_name!(raft_wal_mode) {
        let value = v.as_str().expect("type is already checked");
        let mode = RaftWalMode::from_str(value).expect("value is already checked");
        // Cache the value.
        DYNAMIC_CONFIG.raft_wal_mode.update(mode as u8);
    } else if name == system_parameter_name!(sql_preemption) {
        let value = v.as_bool().expect("type is already checked");
        // Cache the value.
        DYNAMIC_CONFIG.sql_preemption.update(value);
    } else if name == system_parameter_name!(sql_preemption_interval_us) {
        let value = v.as_u64().expect("type already checked");
        // Cache the value.
        DYNAMIC_CONFIG.sql_preemption_interval_us.update(value);
    } else if name == system_parameter_name!(sql_preemption_opcode_max) {
        let value = v.as_u64().expect("type already checked");
        // Cache the value.
        DYNAMIC_CONFIG.sql_preemption_opcode_max.update(value);
        set_vdbe_opcode_yield_count(value);
    } else if name == system_parameter_name!(sql_storage_cache_count_max) {
        let value = v.as_u64().expect("type is already checked") as _;

        STATEMENT_CACHE.with(|cache| {
            // Yield might happen, but apply_parameter is not called from transaction.
            // lock() on cache might happen many times during executing sql, but
            // it doesn't take for long.
            // Also changing capacity is a very rare operation, so it shouldn't be a problem.
            let mut res = Ok(());
            if let Some(cache) = cache.get() {
                let mut cache = cache.lock();
                res = cache.adjust_count_max(value);
            } else {
                // Statement cache will be initialized later with the correct capacity
            }
            res
        })?;
        if let Err(e) = crate::sql::storage::process_deferred_evictions() {
            tlog!(
                Warning,
                "failed to finalize retired SQL plans after cache resize: {e}"
            );
        }
    } else if name == system_parameter_name!(sql_storage_cache_size_max) {
        let value = v.as_u64().expect("type is already checked") as _;

        STATEMENT_CACHE.with(|cache| {
            // Yield might happen, but apply_parameter is not called from transaction.
            // lock() on cache might happen many times during executing sql, but
            // it doesn't take for long.
            // Also changing capacity is a very rare operation, so it shouldn't be a problem.
            let mut res = Ok(());
            if let Some(cache) = cache.get() {
                let mut cache = cache.lock();
                res = cache.adjust_size_max(value);
            } else {
                // Statement cache will be initialized later with the correct capacity
            }
            res
        })?;
        if let Err(e) = crate::sql::storage::process_deferred_evictions() {
            tlog!(
                Warning,
                "failed to finalize retired SQL plans after cache resize: {e}"
            );
        }
    } else if name == system_parameter_name!(sql_log) {
        let value = v.as_bool().expect("type is already checked");
        // Cache the value.
        DYNAMIC_CONFIG.sql_log.update(value);
    } else if name == system_parameter_name!(sql_ddl_timeout) {
        let secs = v.as_f64().expect("type is already checked");
        let us = std::time::Duration::try_from_secs_f64(secs)
            .map_err(|e| Error::other(format!("invalid sql_ddl_timeout value: {e}")))?
            .as_micros() as u64;
        DYNAMIC_CONFIG.sql_ddl_timeout_us.update(us);
    }

    Ok(())
}

////////////////////////////////////////////////////////////////////////////////
// ADMIN_PASSWORD
////////////////////////////////////////////////////////////////////////////////

/// Read value of `PICODATA_ADMIN_PASSWORD` environment variable validate it
/// against our password policy and prepare the `AuthDef` using the md5 auth
/// method.
///
/// The resulting `AuthDef` will be used in [`crate::bootstrap_entries::prepare`]
/// to persist it in the system table `_pico_user`.
pub fn get_admin_auth_def_from_env(
    parameters: &AlterSystemParametersRef,
) -> Result<Option<AuthDef>, Error> {
    let Some(var_password) = env::var_os("PICODATA_ADMIN_PASSWORD") else {
        return Ok(None);
    };

    let password = var_password.into_string().map_err(|e| {
        Error::other(format!(
            "Failed to convert OsString: {}",
            e.into_string().unwrap()
        ))
    })?;

    let method = AuthMethod::Md5;
    validate_password(&password, &method, parameters)?;
    let data = AuthData::new(&method, ADMIN_NAME, &password);
    let auth = AuthDef::new(method, data.into_string());

    Ok(Some(auth))
}

////////////////////////////////////////////////////////////////////////////////
// tuple_vec_map_forbid_duplicate_keys
////////////////////////////////////////////////////////////////////////////////

mod tuple_vec_map_forbid_duplicate_keys {
    //! Serializes and deserializes a map as a list of tuples, forbidding duplicate keys.

    use serde::de::{MapAccess, Visitor};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::HashSet;
    use std::fmt;
    use std::fmt::Display;
    use std::hash::Hash;
    use std::marker::PhantomData;

    struct TupleVecMapVisitor<K, V> {
        marker: PhantomData<Vec<(K, V)>>,
    }

    impl<K, V> TupleVecMapVisitor<K, V> {
        pub fn new() -> Self {
            TupleVecMapVisitor {
                marker: PhantomData,
            }
        }
    }

    impl<'de, K, V> Visitor<'de> for TupleVecMapVisitor<K, V>
    where
        K: Deserialize<'de> + Eq + Hash + Display + Clone,
        V: Deserialize<'de>,
    {
        type Value = Option<Vec<(K, V)>>;

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("a map with unique keys")
        }

        #[inline]
        fn visit_unit<E>(self) -> Result<Option<Vec<(K, V)>>, E> {
            Ok(None)
        }

        #[inline]
        fn visit_map<T>(self, mut access: T) -> Result<Option<Vec<(K, V)>>, T::Error>
        where
            T: MapAccess<'de>,
        {
            let mut values = access.size_hint().map_or_else(Vec::new, Vec::with_capacity);
            let mut keys = HashSet::new();

            while let Some((key, value)) = access.next_entry::<K, V>()? {
                if !keys.insert(key.clone()) {
                    return Err(serde::de::Error::custom(format!(
                        "duplicate key `{key}` found",
                    )));
                }

                values.push((key, value));
            }

            Ok(Some(values))
        }
    }

    pub fn serialize<K, V, S>(data: &Option<Vec<(K, V)>>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
        K: Serialize,
        V: Serialize,
    {
        match data {
            None => serializer.serialize_unit(),
            Some(data) => serializer.collect_map(data.iter().map(|x| (&x.0, &x.1))),
        }
    }

    pub fn deserialize<'de, K, V, D>(deserializer: D) -> Result<Option<Vec<(K, V)>>, D::Error>
    where
        D: Deserializer<'de>,
        K: Deserialize<'de> + Eq + Hash + Display + Clone,
        V: Deserialize<'de>,
    {
        deserializer.deserialize_map(TupleVecMapVisitor::new())
    }
}

////////////////////////////////////////////////////////////////////////////////
// ElectionMode
////////////////////////////////////////////////////////////////////////////////

tarantool::define_str_enum! {
    #[derive(Default)]
    pub enum ElectionMode {
        #[default]
        Off = "off",
        Voter = "voter",
        Candidate = "candidate",
        Manual = "manual",
    }
}

tarantool::define_str_enum! {
    #[derive(Default)]
    pub enum BootstrapStrategy {
        #[default]
        Auto = "auto",
        Legacy = "legacy",
    }
}

tarantool::define_str_enum! {
    /// See tarantool docs <https://www.tarantool.io/en/doc/2.11/reference/configuration/#confval-wal_mode>
    #[derive(Default)]
    pub enum WalMode {
        /// Write-ahead log is not maintained.
        ///
        /// Can not be set by the user, since replication depends on the WAL to stream changes
        /// to replicas. Nevertheless, might still be useful in cases like rebootstrap when
        /// instance does not store any data and is not a part of any sort of a communication.
        None = "none",
        /// Fibers wait for their data to be written to the write-ahead log (no fsync(2));
        ///
        /// The tail of the log therefore is not guaranteed to be durable and lives in OS or disk
        /// caches and thus can be lost on a host crash. Some raft state is exempt and is
        /// always fsynced, see `traft::transaction_raft`; the rest of the raft log follows
        /// this setting, see `traft::transaction_raft_replayable`.
        #[default]
        Write = "write",
        /// Fibers wait for their data, fsync(2) follows each write(2);
        Fsync = "fsync",
    }
}

////////////////////////////////////////////////////////////////////////////////
// config_parameter_path!
////////////////////////////////////////////////////////////////////////////////

/// A helper macro for getting path of a configuration parameter as a
/// `&'static str` in a type safe fashion. Basically you provide a path to a
/// sub-field of [`PicodataConfig`] struct and the macro checks that such field
/// exists and returns a stringified version.
///
/// BTW rust-analyzer will also work with this macro, so you can do
/// go-to-definition and other stuff like that on the path you put into the macro.
#[macro_export]
macro_rules! config_parameter_path {
    ($head:ident $(. $tail:ident)*) => {{
        /// This computation is only needed to make sure that the provided path
        /// corresponds to some sub-field of `PicodataConfig` struct.
        const _: () = unsafe {
            let dummy = std::mem::MaybeUninit::<$crate::config::PicodataConfig>::uninit();
            let dummy_ptr = dummy.as_ptr();
            let _field_ptr = &raw const (*dummy_ptr).$head $(.$tail)*;
        };
        concat!(stringify!($head), $(".", stringify!($tail),)*)
    }}
}

////////////////////////////////////////////////////////////////////////////////
// tests
////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;
    use crate::address::PgprotoAddress;
    use crate::util::{on_scope_exit, ScopeGuard};
    use clap::Parser as _;
    use insta::{assert_snapshot, assert_yaml_snapshot};
    use pretty_assertions::assert_eq;
    use std::{str::FromStr, sync::Mutex};

    struct EnvScope {
        variable: String,
        old_value: Option<std::ffi::OsString>,
    }

    impl Drop for EnvScope {
        fn drop(&mut self) {
            if let Some(old_value) = &self.old_value {
                env::set_var(&self.variable, &old_value);
            } else {
                env::remove_var(&self.variable);
            }
        }
    }

    /// Set an environment variable and restore its original value at the end of the scope.
    fn set_env_scoped(
        _witness_guard: &ScopeGuard<impl FnOnce() -> ()>,
        variable: &str,
        value: impl AsRef<std::ffi::OsStr>,
    ) -> EnvScope {
        let old_value = env::var_os(variable);
        env::remove_var(variable);
        env::set_var(variable, value);

        EnvScope {
            variable: variable.to_string(),
            old_value,
        }
    }

    #[test]
    fn config_from_yaml() {
        //
        // Empty config is while useless still valid
        //
        let yaml = r###"
"###;
        let mut config = PicodataConfig::read_yaml_contents(&yaml).unwrap();
        // By default it deserializes as Value::Mapping for some reason
        config.unknown_sections = Default::default();
        assert_eq!(config, Default::default());

        let yaml = r###"
cluster:
    name: foobar

    tier:
        voter:
            can_vote: true

        storage:
            replication_factor: 3
            can_vote: false

        search-index:
            replication_factor: 2
            can_vote: false

        radix:
            bucket_count: 16384

instance:
    instance_name: voter1

goo-goo: ga-ga
"###;

        _ = PicodataConfig::read_yaml_contents(&yaml).unwrap();
    }

    #[test]
    fn duplicate_tiers_is_error() {
        let yaml = r###"
cluster:
    tier:
        voter:
            can_vote: true

        voter:
            can_vote: false

"###;

        let err = PicodataConfig::read_yaml_contents(&yaml.trim_start()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid configuration: cluster.tier: duplicate key `voter` found at line 3 column 9"
        );
    }

    #[test]
    fn wal_mode_none_is_rejected() {
        // YAML config path.
        let yaml = r###"
cluster:
    name: test
    tier:
        default:
            can_vote: true
            wal_mode: none
"###;
        let config = PicodataConfig::read_yaml_contents(&yaml.trim()).unwrap();
        let err = config.validate_tiers().unwrap_err();
        assert!(
            err.to_string()
                .contains("`wal_mode = none`, which is not supported"),
            "{err}"
        );

        // ALTER SYSTEM path.
        let err = validate_alter_system_parameter_value(
            system_parameter_name!(wal_mode),
            &Value::String("none".into()),
        )
        .unwrap_err();
        assert!(err.to_string().contains("'none' is not supported"), "{err}");

        // Backwards compat: stored "none" still parses.
        assert_eq!(WalMode::from_str("none").unwrap(), WalMode::None);
    }

    #[test]
    fn instance_wal_mode_is_read_from_tier() {
        let yaml = r###"
cluster:
    default_replication_factor: 1
    default_bucket_count: 3000
    tier:
        default:
            wal_mode: fsync
"###;
        let config = PicodataConfig::read_yaml_contents(yaml.trim()).unwrap();

        assert_eq!(config.this_instance_wal_mode(), WalMode::Fsync);
    }

    #[test]
    fn cluster_name_is_required() {
        let yaml = r###"
cluster:
    tier:
        default:
instance:
"###;
        let config = PicodataConfig::read_yaml_contents(&yaml.trim()).unwrap();
        let err = config.validate_from_file().unwrap_err();
        assert_eq!(err.to_string(), "invalid configuration: empty `cluster.name` parameter which is required to define instance membership");
    }

    #[test]
    fn missing_tiers_is_not_error() {
        let yaml = r###"
cluster:
    name: test
"###;
        let cfg = PicodataConfig::read_yaml_contents(&yaml.trim()).unwrap();

        cfg.validate_from_file()
            .expect("absence `tier` section is ok");

        let yaml = r###"
cluster:
    name: test
    tier:
"###;
        let config = PicodataConfig::read_yaml_contents(&yaml.trim()).unwrap();
        let err = config.validate_from_file().unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid configuration: empty `cluster.tier` section which is required to define the initial tiers"
        );

        let yaml = r###"
cluster:
    name: test
    tier: {}
"###;
        let config = PicodataConfig::read_yaml_contents(&yaml.trim()).unwrap();
        let err = config.validate_from_file().unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid configuration: empty `cluster.tier` section which is required to define the initial tiers"
        );

        let yaml = r###"
cluster:
    name: test
    tier:
        default:
"###;
        let config = PicodataConfig::read_yaml_contents(&yaml.trim()).unwrap();
        config.validate_from_file().unwrap();

        let yaml = r###"
cluster:
    default_replication_factor: 3
    default_bucket_count: 5000
    name: test
"###;
        let config = PicodataConfig::read_yaml_contents(&yaml.trim()).unwrap();
        config.validate_from_file().expect("");

        let tiers = config.cluster.tiers();
        assert_eq!(tiers.len(), 1);

        let default_tier = tiers
            .get("default")
            .expect("default replication factor should applied to default tier configuration");
        assert_eq!(default_tier.replication_factor, 3);
        assert_eq!(default_tier.bucket_count, 5000);
    }

    #[test]
    fn spaces_in_addresses() {
        let yaml = r###"
instance:
    iproto_listen:  kevin:  <- spacey
"###;
        let err = PicodataConfig::read_yaml_contents(&yaml.trim_start()).unwrap_err();
        #[rustfmt::skip]
        assert_eq!(err.to_string(), "invalid configuration: instance: valid format: [USER@]HOST:PORT at line 2 column 5");

        let yaml = r###"
instance:
    iproto:
        listen:  kevin->  :spacey   # <- some more trailing space
"###;
        let config = PicodataConfig::read_yaml_contents(&yaml.trim_start()).unwrap();
        let listen = config.instance.iproto.listen.unwrap();
        assert_eq!(listen.host, "kevin->  ");
        assert_eq!(listen.port, "spacey");

        let yaml = r###"
instance:
    iproto:
        listen:  kevin->  <-spacey:3301
"###;
        let config = PicodataConfig::read_yaml_contents(&yaml.trim_start()).unwrap();
        let listen = config.instance.iproto.listen.unwrap();
        assert_eq!(listen.host, "kevin->  <-spacey");
        assert_eq!(listen.port, "3301");
    }

    #[test]
    fn default_http_port() {
        let yaml = r###"
instance:
    http:
        listen: 127.0.0.1:8080
"###;
        let config = PicodataConfig::read_yaml_contents(&yaml.trim_start()).unwrap();
        let listen = config.instance.http.listen.unwrap();
        assert_eq!(listen.host, "127.0.0.1");
        assert_eq!(listen.port, "8080");
    }

    #[test]
    fn default_bucket_count_replication_factor() {
        let yaml = r###"
cluster:
    tier:
        non-default:
            replication_factor: 2
            bucket_count: 1000
        default:
        default-rf:
            bucket_count: 10000
        default-bc:
            replication_factor: 4
    default_replication_factor: 3
    default_bucket_count: 5000
    name: test
"###;
        let config = PicodataConfig::read_yaml_contents(&yaml.trim()).unwrap();
        config.validate_from_file().expect("");

        let tiers = config.cluster.tiers();
        assert_eq!(tiers.len(), 4);

        let assert_tier = |name: &str, rf: u8, bc: u64, is_default: bool| {
            let tier: &Tier = tiers
                .get(name)
                .expect("default replication factor should applied to default tier configuration");

            assert_eq!(tier.replication_factor, rf);
            assert_eq!(tier.bucket_count, bc);
            assert_eq!(tier.is_default, Some(is_default));
        };

        assert_tier("default", 3, 5000, false);
        assert_tier("non-default", 2, 1000, true);
        assert_tier("default-rf", 3, 10000, false);
        assert_tier("default-bc", 4, 5000, false);
    }

    #[track_caller]
    fn setup_for_tests(
        yaml: Option<&str>,
        args: &[&str],
        // witness guard serves as a reminder so people will not forget to use protect_env in their tests
        _witness_guard: &ScopeGuard<impl FnOnce() -> ()>,
    ) -> Result<Box<PicodataConfig>, Error> {
        let mut config = if let Some(yaml) = yaml {
            PicodataConfig::read_yaml_contents(yaml)?
        } else {
            Default::default()
        };
        let args = args::Run::try_parse_from(args).unwrap();
        let mut parameter_sources = Default::default();
        mark_non_none_field_sources(&mut parameter_sources, &config, ParameterSource::ConfigFile);
        // here we read from env, env access in tests must be protected to avoid flakiness
        config.set_from_args_and_env(args, &mut parameter_sources)?;

        config.handle_deprecated_parameters(&mut parameter_sources)?;
        config.set_defaults_explicitly(&parameter_sources);
        config.parameter_sources = parameter_sources;
        Ok(config)
    }

    // This is a helper for tests that modify environment variables to test how
    // we're parsing them. But rust unit-tests are ran in parallel, so we
    // must be careful: we can't allow other test which also read env to
    // run concurrently hence the lock.
    // Note: make sure to not assign the guard to `_` variable to avoid
    // premature lock release
    #[must_use]
    fn protect_env() -> ScopeGuard<impl FnOnce() -> ()> {
        static ENV_LOCK: Mutex<()> = Mutex::new(());
        let locked = ENV_LOCK.lock().unwrap();

        // Save environment before test, to avoid breaking something unrelated
        let env_before: Vec<_> = std::env::vars()
            .filter(|(k, _)| k.starts_with("PICODATA_"))
            .collect();
        for (k, _) in &env_before {
            std::env::remove_var(k);
        }
        on_scope_exit(|| {
            for (k, v) in env_before {
                std::env::set_var(k, v);
            }
            std::env::remove_var("PICODATA_CONFIG_PARAMETERS");

            drop(locked)
        })
    }

    #[rustfmt::skip]
    #[test]
    fn parameter_source_precedence() {
        let g = protect_env();

        //
        // Defaults
        //
        {
            let config = setup_for_tests(None, &["run"], &g).unwrap();

            assert_eq!(
                *config.instance.peers(),
                vec![IprotoAddress::default()]
            );
            assert_eq!(config.instance.name(), None);
            assert_eq!(config.instance.iproto.listen(), IprotoAddress::default());
            assert_eq!(config.instance.iproto.advertise(), IprotoAddress::default());
            assert_eq!(config.instance.pgproto.listen(), PgprotoAddress::default());
            assert_eq!(config.instance.pgproto.advertise(), PgprotoAddress::default());
            assert_eq!(config.instance.log_level(), LogLevel::Info);
            assert!(config.instance.failure_domain().data.is_empty());
        }

        //
        // Precedence: command line > env > config
        //
        {
            let yaml = r###"
instance:
    name: I-CONFIG
"###;

            // only config
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

            assert_eq!(config.instance.name().unwrap(), "I-CONFIG");

            // PICODATA_CONFIG_PARAMETERS > config
            std::env::set_var("PICODATA_CONFIG_PARAMETERS", "instance.name=I-ENV-CONF-PARAM");
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

            assert_eq!(config.instance.name().unwrap(), "I-ENV-CONF-PARAM");

            // other env > PICODATA_CONFIG_PARAMETERS
            std::env::set_var("PICODATA_INSTANCE_NAME", "I-ENVIRON");
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

            assert_eq!(config.instance.name().unwrap(), "I-ENVIRON");

            // command line > env
            let config = setup_for_tests(Some(yaml), &["run", "--instance-name=I-COMMANDLINE"], &g).unwrap();

            assert_eq!(config.instance.name().unwrap(), "I-COMMANDLINE");

            // -c PARAMETER=VALUE > other command line
            let config = setup_for_tests(Some(yaml), &["run", "-c", "instance.name=I-CLI-CONF-PARAM", "--instance-name=I-COMMANDLINE"], &g).unwrap();

            assert_eq!(config.instance.name().unwrap(), "I-CLI-CONF-PARAM");
        }

        //
        // peer parsing
        //
        {
            // empty config means default
            let yaml = r###"
instance:
    peer:
"###;
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

            assert_eq!(
                *config.instance.peers(),
                vec![IprotoAddress::default()]
            );

            // only config
            let yaml = r###"
instance:
    peer:
        - bobbert:420
        - tomathan:69
"###;
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

            assert_eq!(
                *config.instance.peers(),
                vec![
                    IprotoAddress {
                        user: None,
                        host: "bobbert".into(),
                        port: "420".into(),
                    },
                    IprotoAddress {
                        user: None,
                        host: "tomathan".into(),
                        port: "69".into(),
                    }
                ]
            );

            // env > config
            std::env::set_var("PICODATA_PEER", "oops there's a space over here -> <-:13,             maybe we should at least strip these:37");
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

            assert_eq!(
                *config.instance.peers(),
                vec![
                    IprotoAddress {
                        user: None,
                        host: "oops there's a space over here -> <-".into(),
                        port: "13".into(),
                    },
                    IprotoAddress {
                        user: None,
                        host: "             maybe we should at least strip these".into(),
                        port: "37".into(),
                    }
                ]
            );

            // command line > env
            let config = setup_for_tests(Some(yaml), &["run",
                "--peer", "one:1",
                "--peer", "two:2,    <- same problem here:3301,127.0.0.1:3,4:3301"
            ], &g).unwrap();

            assert_eq!(
                *config.instance.peers(),
                vec![
                    IprotoAddress {
                        user: None,
                        host: "one".into(),
                        port: "1".into(),
                    },
                    IprotoAddress {
                        user: None,
                        host: "two".into(),
                        port: "2".into(),
                    },
                    IprotoAddress {
                        user: None,
                        host: "    <- same problem here".into(),
                        port: "3301".into(),
                    },
                    IprotoAddress {
                        user: None,
                        host: "127.0.0.1".into(),
                        port: "3".into(),
                    },
                    IprotoAddress {
                        user: None,
                        host: "4".into(),
                        port: "3301".into(),
                    }
                ]
            );

            // --config-parameter > --peer
            let config = setup_for_tests(Some(yaml), &["run",
                "-c", "instance.peer=[  host:123  , ghost :321, гост:666]",
            ], &g).unwrap();

            assert_eq!(
                *config.instance.peers(),
                vec![
                    IprotoAddress {
                        user: None,
                        host: "host".into(),
                        port: "123".into(),
                    },
                    IprotoAddress {
                        user: None,
                        host: "ghost ".into(),
                        port: "321".into(),
                    },
                    IprotoAddress {
                        user: None,
                        host: "гост".into(),
                        port: "666".into(),
                    },
                ]
            );
        }

        //
        // Advertise = listen unless specified explicitly
        //
        {
            std::env::set_var("PICODATA_LISTEN", "L-ENVIRON:3301");
            let config = setup_for_tests(Some(""), &["run"], &g).unwrap();

            assert_eq!(config.instance.iproto.listen().to_host_port(), "L-ENVIRON:3301");
            assert_eq!(config.instance.iproto.advertise().to_host_port(), "L-ENVIRON:3301");

            let yaml = r###"
instance:
    iproto_advertise: A-CONFIG:3301
"###;
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

            assert_eq!(config.instance.iproto.listen().to_host_port(), "L-ENVIRON:3301");
            assert_eq!(config.instance.iproto.advertise().to_host_port(), "A-CONFIG:3301");

            let config = setup_for_tests(Some(yaml), &["run", "-l", "L-COMMANDLINE:3301"], &g).unwrap();

            assert_eq!(config.instance.iproto.listen().to_host_port(), "L-COMMANDLINE:3301");
            assert_eq!(config.instance.iproto.advertise().to_host_port(), "A-CONFIG:3301");
        }

        //
        // Pgproto advertise = listen unless specified explicitly
        //
        {
            // env PICODATA_PG_LISTEN sets new pgproto section
            std::env::set_var("PICODATA_PG_LISTEN", "L-ENVIRON:3301");
            let config = setup_for_tests(Some(""), &["run"], &g).unwrap();

            assert_eq!(config.instance.pgproto.listen().to_host_port(), "L-ENVIRON:3301");
            assert_eq!(config.instance.pgproto.advertise().to_host_port(), "L-ENVIRON:3301");

            // advertise via new pgproto section in yaml
            let yaml = r###"
instance:
    pgproto:
        advertise: A-CONFIG:3301
"###;
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

            assert_eq!(config.instance.pgproto.listen().to_host_port(), "L-ENVIRON:3301");
            assert_eq!(config.instance.pgproto.advertise().to_host_port(), "A-CONFIG:3301");

            let config = setup_for_tests(Some(yaml), &["run", "--pg-listen", "L-COMMANDLINE:3301"], &g).unwrap();

            assert_eq!(config.instance.pgproto.listen().to_host_port(), "L-COMMANDLINE:3301");
            assert_eq!(config.instance.pgproto.advertise().to_host_port(), "A-CONFIG:3301");
        }

        //
        // Failure domain is parsed correctly
        //
        {
            // FIXME: duplicate keys in failure-domain should be a hard error
            // config
            let yaml = r###"
instance:
    failure_domain:
        kconf1: vconf1
        kconf2: vconf2
        kconf2: vconf2-replaced
"###;
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
            assert_eq!(
                *config.instance.failure_domain(),
                FailureDomain::from([("KCONF1", "VCONF1"), ("KCONF2", "VCONF2-REPLACED")])
            );

            // environment
            std::env::set_var("PICODATA_FAILURE_DOMAIN", "kenv1=venv1,kenv2=venv2,kenv2=venv2-replaced");
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
            assert_eq!(
                *config.instance.failure_domain(),
                FailureDomain::from([("KENV1", "VENV1"), ("KENV2", "VENV2-REPLACED")])
            );

            // command line
            let config = setup_for_tests(
                Some(yaml),
                &["run", "--failure-domain", "karg1=varg1,karg1=varg1-replaced"],
                &g,
            ).unwrap();
            assert_eq!(
                *config.instance.failure_domain(),
                FailureDomain::from([("KARG1", "VARG1-REPLACED")])
            );

            // command line more complex
            let config = setup_for_tests(Some(yaml), &["run",
                "--failure-domain", "foo=1",
                "--failure-domain", "bar=2,baz=3"
            ], &g).unwrap();
            assert_eq!(
                *config.instance.failure_domain(),
                FailureDomain::from([
                    ("FOO", "1"),
                    ("BAR", "2"),
                    ("BAZ", "3"),
                ])
            );

            // --config-parameter
            let config = setup_for_tests(Some(yaml), &["run",
                "-c", "instance.failure_domain={foo: '11', bar: '22'}"
            ], &g).unwrap();
            assert_eq!(
                *config.instance.failure_domain(),
                FailureDomain::from([
                    ("FOO", "11"),
                    ("BAR", "22"),
                ])
            );
        }

        // --config-parameter + PICODATA_CONFIG_PARAMETERS
        {
            let yaml = r###"
instance:
    tier: this-will-be-overloaded
"###;
            std::env::set_var(
                "PICODATA_CONFIG_PARAMETERS",
                "  instance.tier = ABC;cluster.name=DEF  ;
                instance.audit=audit.txt ;;
                ; instance.instance_dir=. ;"
            );
            let config = setup_for_tests(Some(yaml), &["run",
                "-c", "  instance.log .level =debug  ",
                "--config-parameter", "instance. memtx . memory=  999",
                "--config-parameter", "instance. memtx . system_memory=  666",
                "--config-parameter", "instance. memtx . max_tuple_size=  998",
            ], &g).unwrap();
            assert_eq!(config.instance.tier.unwrap(), "ABC");
            assert_eq!(config.cluster.name.unwrap(), "DEF");
            assert_eq!(config.instance.log.level.unwrap(), args::LogLevel::Debug);
            assert_eq!(config.instance.memtx.memory.unwrap().to_string(), String::from("999B"));
            assert_eq!(config.instance.memtx.system_memory.unwrap().to_string(), String::from("666B"));
            assert_eq!(config.instance.memtx.max_tuple_size.unwrap().to_string(), String::from("998B"));
            assert_eq!(config.instance.audit.unwrap(), "audit.txt");
            assert_eq!(config.instance.instance_dir.unwrap(), PathBuf::from("."));

            //
            // Errors
            //
            let yaml = r###"
"###;
            let e = setup_for_tests(Some(yaml), &["run",
                "-c", "  instance.hoobabooba = malabar  ",
            ], &g).unwrap_err();
            assert!(dbg!(e.to_string()).starts_with("invalid configuration: instance: unknown field `hoobabooba`, expected one of"));

            let yaml = r###"
"###;
            std::env::set_var(
                "PICODATA_CONFIG_PARAMETERS",
                "  cluster.name=DEF  ;
                  cluster.asdfasdfbasdfbasd = "
            );
            let e = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
            assert!(dbg!(e.to_string()).starts_with("invalid configuration: cluster: unknown field `asdfasdfbasdfbasd`, expected one of"));
        }
    }

    #[test]
    fn pg_config() {
        let g = protect_env();

        let yaml = r###"
instance:
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        let pgproto = config.instance.pgproto;
        // pg section wasn't specified, but it should be enabled by default
        assert_eq!(pgproto.listen(), PgprotoAddress::default());

        let yaml = r###"
instance:
    pg:
        listen: "127.0.0.1:5432"
        ssl: true
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        let pgproto = config.instance.pgproto;
        assert_eq!(&pgproto.listen().to_host_port(), "127.0.0.1:5432");
        assert!(pgproto.tls.enabled());

        // test defaults
        let yaml = r###"
instance:
    pg:
        listen: "127.0.0.1:5432"
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        let pgproto = config.instance.pgproto;
        assert_eq!(
            pgproto.listen(),
            PgprotoAddress::from_str("127.0.0.1:5432").unwrap()
        );
        assert!(!pgproto.tls.enabled());

        // test config with -c option
        let config = setup_for_tests(
            None,
            &["run", "-c", "instance.pg.listen=127.0.0.1:5432"],
            &g,
        )
        .unwrap();
        let pgproto = config.instance.pgproto;
        assert_eq!(
            pgproto.listen(),
            PgprotoAddress::from_str("127.0.0.1:5432").unwrap()
        );
        assert!(!pgproto.tls.enabled());

        // test config from run args (--pg-listen sets new pgproto section)
        let config = setup_for_tests(None, &["run", "--pg-listen", "127.0.0.1:5432"], &g).unwrap();
        assert_eq!(
            config.instance.pgproto.listen(),
            PgprotoAddress::from_str("127.0.0.1:5432").unwrap()
        );

        // test config from env (PICODATA_PG_LISTEN sets new pgproto section)
        std::env::set_var("PICODATA_PG_LISTEN", "127.0.0.1:1234");
        let config = setup_for_tests(None, &["run"], &g).unwrap();
        assert_eq!(
            config.instance.pgproto.listen(),
            PgprotoAddress::from_str("127.0.0.1:1234").unwrap()
        );
    }

    #[test]
    fn test_bytesize_from_str() {
        let res = |s| ByteSize::from_str(s).unwrap();
        assert_eq!(res("1024").to_string(), "1024B");
        assert_eq!(res("1024").as_u64().unwrap(), 1024);

        assert_eq!(res("256B").to_string(), "256B");
        assert_eq!(res("256B").as_u64().unwrap(), 256);

        assert_eq!(res("64K").to_string(), "64K");
        assert_eq!(res("64K").as_u64().unwrap(), 65_536);

        assert_eq!(res("949M").to_string(), "949M");
        assert_eq!(res("949M").as_u64().unwrap(), 995_098_624);

        assert_eq!(res("1G").to_string(), "1G");
        assert_eq!(res("1G").as_u64().unwrap(), 1_073_741_824);

        assert_eq!(res("10T").to_string(), "10T");
        assert_eq!(res("10T").as_u64().unwrap(), 10_995_116_277_760);

        assert_eq!(res("0M").to_string(), "0M");
        assert_eq!(res("0M").as_u64().unwrap(), 0);

        assert_eq!(res("185T").to_string(), "185T");
        assert_eq!(res("185T").as_u64().unwrap(), 203_409_651_138_560);

        let e = |s| ByteSize::from_str(s).unwrap_err();
        assert_eq!(e(""), "cannot parse integer from empty string");
        assert_eq!(e("M"), "cannot parse integer from empty string");
        assert_eq!(e("X"), "invalid digit found in string");
        assert_eq!(e("errstr"), "invalid digit found in string");
        assert_eq!(e(" "), "invalid digit found in string");
        assert_eq!(e("1Z"), "invalid digit found in string");
        assert_eq!(e("1 K"), "invalid digit found in string");
        assert_eq!(e("1_000"), "invalid digit found in string");
        assert_eq!(e("1 000"), "invalid digit found in string");
        assert_eq!(e("1 000 X"), "invalid digit found in string");
        assert_eq!(e("17000000T"), "Value is too large");
    }

    #[test]
    fn test_iproto_listen_listen_interaction() {
        let g = protect_env();

        // listen
        let yaml = r###"
instance:
        listen: localhost:3304
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert_eq!(
            config.instance.iproto.listen().to_host_port(),
            "localhost:3304"
        );

        // iproto_listen should be equal to listen
        let yaml = r###"
instance:
        listen: localhost:3304
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert_eq!(
            config.instance.iproto.listen().to_host_port(),
            "localhost:3304"
        );

        // can't specify both
        let yaml = r###"
instance:
    listen: localhost:3302
    iproto_listen: localhost:3301
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g);
        assert_eq!(config.unwrap_err().to_string(), "invalid configuration: instance.listen is deprecated, use instance.iproto_listen instead (cannot use both at the same time)");

        // can't specify both in different flavour
        let yaml = r###"
instance:
    iproto_listen: localhost:3302
    iproto:
        listen: localhost:3301
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g);

        assert_eq!(config.unwrap_err().to_string(), "invalid configuration: cannot use both old iproto settings (iproto_listen, iproto_advertise, iproto_tls) and new `iproto` section simultaneously; please use only one configuration style");

        // can't specify both
        let yaml = r###"
instance:
    iproto_listen: localhost:3302
    iproto:
        listen: localhost:3301
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g);

        assert_eq!(config.unwrap_err().to_string(), "invalid configuration: cannot use both old iproto settings (iproto_listen, iproto_advertise, iproto_tls) and new `iproto` section simultaneously; please use only one configuration style");

        // command line takes precedence for iproto_listen
        let yaml = r###"
instance:
        iproto_listen: localhost:3302
"###;
        let config = setup_for_tests(
            Some(yaml),
            &["run", "--iproto-listen", "localhost:3303"],
            &g,
        )
        .unwrap();

        assert_eq!(
            config.instance.iproto.listen().to_host_port(),
            "localhost:3303"
        );

        // command line takes precedence for iproto.listen
        let yaml = r###"
instance:
        iproto:
            listen: localhost:3301
"###;
        let config = setup_for_tests(
            Some(yaml),
            &["run", "--iproto-listen", "localhost:3303"],
            &g,
        )
        .unwrap();

        assert_eq!(
            config.instance.iproto.listen().to_host_port(),
            "localhost:3303"
        );

        // --iproto-listen works when iproto_advertise is set in config
        let yaml = r###"
instance:
        iproto_advertise: localhost:3302
"###;
        let config = setup_for_tests(
            Some(yaml),
            &["run", "--iproto-listen", "localhost:3303"],
            &g,
        )
        .unwrap();

        assert_eq!(
            config.instance.iproto.listen().to_host_port(),
            "localhost:3303"
        );

        assert_eq!(
            config.instance.iproto.advertise().to_host_port(),
            "localhost:3302"
        );
    }

    #[test]
    fn test_abs_path_existing_relative_path_is_canonicalized() {
        // Use Cargo's "src" directory which should exist.
        let rel = PathBuf::from("src");
        let abs = to_absolute_path(&rel);
        assert!(abs.is_absolute());
        assert!(abs.ends_with("src"));
        assert_eq!(abs, fs::canonicalize(rel).unwrap());
    }

    #[test]
    fn test_abs_path_existing_absolute_path_is_canonicalized() {
        let abs = fs::canonicalize("src").unwrap();
        let res = to_absolute_path(&abs);
        assert_eq!(res, abs);
    }

    #[test]
    fn test_abs_path_non_existing_relative_path_is_normalized() {
        let rel = PathBuf::from("foo/bar/../baz");
        let abs = to_absolute_path(&rel);

        let expected = env::current_dir().unwrap().join("foo/baz");

        assert_eq!(abs, expected);
    }

    #[test]
    fn test_abs_path_non_existing_absolute_path_is_normalized() {
        let cwd = env::current_dir().unwrap();
        let abs = cwd.join("foo/./bar/../baz");

        let res = to_absolute_path(&abs);
        let expected = cwd.join("foo/baz");

        assert_eq!(res, expected);
    }

    #[test]
    fn test_abs_path_parent_dir_at_root_stays() {
        let root = Path::new("/");
        let non_existing = root.join("..").join("foo");
        let res = to_absolute_path(&non_existing);

        // It should stay "/foo" and not remove root directory.
        assert_eq!(res, Path::new("/foo"));
    }

    #[test]
    fn listen_addresses_all_default_no_conflict() {
        let g = protect_env();

        // All default addresses have no conflict
        let yaml = r###"
cluster:
    name: test
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert!(config.validate_listener_conflicts().is_ok());
    }

    #[test]
    fn listen_addresses_no_conflict() {
        let g = protect_env();

        // Different ports cause no conflict
        let yaml = r###"
cluster:
    name: test
instance:
    iproto:
        listen: 127.0.0.1:3301
    http:
        listen: 127.0.0.1:8080
    pgproto:
        listen: 127.0.0.1:4327
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert!(config.validate_listener_conflicts().is_ok());
    }

    #[test]
    fn listen_addresses_conflict_same_address() {
        let g = protect_env();

        // iproto and http can't use the same address
        let yaml = r###"
cluster:
    name: test
instance:
    iproto:
        listen: 127.0.0.1:3301
    http:
        listen: 127.0.0.1:3301
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert!(config.validate_listener_conflicts().is_err());
    }

    #[test]
    fn listen_addresses_conflict_implicit_address() {
        let g = protect_env();

        // pgproto (implicit) and http can't use the same address
        let yaml = r###"
cluster:
    name: test
instance:
    http:
        listen: 127.0.0.1:4327
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert!(config.validate_listener_conflicts().is_err());
    }
    #[test]
    fn listen_addresses_conflict_iproto_pg() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    iproto:
        listen: 127.0.0.1:3301
    pgproto:
        listen: 127.0.0.1:3301
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert!(config.validate_listener_conflicts().is_err());
    }

    #[test]
    fn listen_addresses_conflict_http_pg() {
        let g = protect_env();

        // Disallow wildcard hosts if using the same port
        let yaml = r###"
cluster:
    name: test
instance:
    http:
        listen: 0.0.0.0:5000
    pgproto:
        listen: 0.0.0.0:5000
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert!(config.validate_listener_conflicts().is_err());
    }

    #[test]
    fn listen_addresses_conflict_wildcard() {
        let g = protect_env();

        // 0.0.0.0 conflicts with any host on same port
        let yaml = r###"
cluster:
    name: test
instance:
    iproto:
        listen: 0.0.0.0:3301
    http:
        listen: 127.0.0.1:3301
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert!(config.validate_listener_conflicts().is_err());
    }

    #[test]
    fn listen_addresses_different_interfaces_ok() {
        let g = protect_env();

        // Different interfaces, same port - OK (user's explicit choice)
        let yaml = r###"
cluster:
    name: test
instance:
    iproto:
        listen: 192.168.1.1:3301
    http:
        listen: 127.0.0.1:3301
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert!(config.validate_listener_conflicts().is_ok());
    }

    #[test]
    fn new_iproto_config_basic() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    iproto:
        enabled: true
        listen: 127.0.0.1:3301
        advertise: 10.0.0.1:3301
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        let iproto = &config.instance.iproto;
        assert_eq!(iproto.enabled, Some(true));
        assert_eq!(
            iproto.listen.as_ref().unwrap().to_string(),
            "127.0.0.1:3301"
        );
        assert_eq!(
            iproto.advertise.as_ref().unwrap().to_string(),
            "10.0.0.1:3301"
        );
    }

    #[test]
    fn new_http_config_basic() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    http:
        enabled: true
        listen: 127.0.0.1:8080
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        let http = &config.instance.http;
        assert_eq!(http.enabled, Some(true));
        assert_eq!(http.listen.as_ref().unwrap().to_string(), "127.0.0.1:8080");
    }

    #[test]
    fn new_pgproto_config_basic() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    pgproto:
        enabled: true
        listen: 127.0.0.1:5432
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        let pgproto = &config.instance.pgproto;
        assert_eq!(pgproto.enabled, Some(true));
        assert_eq!(
            pgproto.listen.as_ref().unwrap().to_string(),
            "127.0.0.1:5432"
        );
    }

    #[test]
    fn new_iproto_config_with_tls() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    iproto:
        enabled: true
        listen: 127.0.0.1:3301
        tls:
            enabled: true
            cert_file: /path/to/cert.pem
            key_file: /path/to/key.pem
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        let iproto = &config.instance.iproto;
        assert!(iproto.tls.enabled());
        assert_eq!(
            iproto.tls.cert_file,
            Some(PathBuf::from("/path/to/cert.pem"))
        );
        assert_eq!(iproto.tls.key_file, Some(PathBuf::from("/path/to/key.pem")));
    }

    #[test]
    fn socket_config_conflict_iproto() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    iproto_listen: 127.0.0.1:3301
    iproto:
        enabled: true
        listen: 127.0.0.1:3302
"###;
        let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
        assert!(err
            .to_string()
            .contains("cannot use both old iproto settings"));
    }

    #[test]
    fn socket_config_conflict_iproto_advertise() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    iproto_advertise: 127.0.0.1:3301
    iproto:
        enabled: true
        listen: 127.0.0.1:3302
"###;
        let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
        assert!(err
            .to_string()
            .contains("cannot use both old iproto settings"));
    }

    #[test]
    fn socket_config_conflict_http() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    http_listen: 127.0.0.1:8080
    http:
        enabled: true
        listen: 127.0.0.1:8081
"###;
        let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
        assert!(err
            .to_string()
            .contains("cannot use both old http settings"));

        let err = setup_for_tests(Some(yaml), &["run", "--http-listen", "127.0.0.1:8088"], &g)
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("cannot use both old http settings"));
    }

    #[test]
    fn socket_config_conflict_https() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    https:
        enabled: true
    http:
        enabled: true
        listen: 127.0.0.1:8080
"###;
        let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
        assert!(err
            .to_string()
            .contains("cannot use both old http settings"));
    }

    #[test]
    fn socket_config_conflict_pgproto() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    pg:
        listen: 127.0.0.1:5432
    pgproto:
        enabled: true
        listen: 127.0.0.1:5433
"###;
        let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
        assert!(err.to_string().contains("cannot use both old pg settings"));
    }

    #[test]
    fn socket_config_iproto_cannot_be_disabled() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    iproto:
        enabled: false
        listen: 127.0.0.1:3301
"###;
        let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
        assert!(err.to_string().contains("iproto cannot be disabled"));
    }

    #[test]
    fn socket_config_enabled_defaults_when_not_specified() {
        let g = protect_env();

        // iproto defaults to enabled=true
        let yaml = r###"
cluster:
    name: test
instance:
    iproto:
        listen: 127.0.0.1:3301
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert!(config.instance.iproto.enabled()); // defaults to true
    }

    #[test]
    fn socket_config_http_defaults_to_enabled() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    http:
        listen: 127.0.0.1:8080
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert!(config.instance.http.enabled());
    }

    #[test]
    fn socket_config_plugin_listener_defaults_to_enabled() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    plugin:
        my_plugin:
            service:
                my_service:
                    listener:
                        listen: 127.0.0.1:7777
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

        let plugins = config.instance.plugin.as_ref().unwrap();
        let my_plugin = plugins.get("my_plugin").unwrap();
        let my_service = my_plugin.service.get("my_service").unwrap();
        assert!(my_service.listener.enabled());
    }

    #[test]
    fn plugin_listener_config() {
        let yaml = r###"
cluster:
    name: test
instance:
    plugin:
        my_plugin:
            service:
                my_service:
                    listener:
                        enabled: true
                        listen: 127.0.0.1:7777
                        tls:
                            enabled: true
                            cert_file: /path/to/cert.pem
                            key_file: /path/to/key.pem
"###;
        let config = PicodataConfig::read_yaml_contents(yaml.trim()).unwrap();
        let plugins = config.instance.plugin.as_ref().unwrap();
        let my_plugin = plugins.get("my_plugin").unwrap();
        let my_service = my_plugin.service.get("my_service").unwrap();
        assert_eq!(my_service.listener.enabled, Some(true));
        assert_eq!(
            my_service.listener.listen.as_ref().map(|a| a.to_string()),
            Some("127.0.0.1:7777".to_string())
        );
        assert!(my_service.listener.tls.enabled());
    }

    #[test]
    fn test_plugin_listener_addresses_empty() {
        let config = PicodataConfig::default();
        let addresses = config
            .instance
            .iter_plugin_advertise_addresses()
            .collect::<Vec<_>>();
        assert_eq!(addresses, vec![]);
    }

    #[test]
    fn test_plugin_listener_addresses_disabled() {
        let yaml = r###"
instance:
    plugin:
        testplug:
            service:
                testsvc:
                    listener:
                        enabled: false
                        listen: "127.0.0.1:7777"
"###;
        let config = PicodataConfig::read_yaml_contents(yaml.trim()).unwrap();
        let addresses = config
            .instance
            .iter_plugin_advertise_addresses()
            .collect::<Vec<_>>();
        assert_eq!(addresses, vec![]);
    }

    #[test]
    fn test_plugin_listener_addresses_enabled_with_advertise() {
        let yaml = r###"
instance:
    plugin:
        testplug:
            service:
                testsvc:
                    listener:
                        enabled: true
                        listen: "127.0.0.1:7777"
                        advertise: "public.example.com:7777"
"###;
        let config = PicodataConfig::read_yaml_contents(yaml.trim()).unwrap();
        let addresses = config
            .instance
            .iter_plugin_advertise_addresses()
            .collect::<Vec<_>>();

        assert_eq!(
            addresses,
            vec![(
                "testplug",
                "testsvc",
                &"public.example.com:7777".parse().unwrap()
            )]
        );
    }

    #[test]
    fn test_plugin_listener_addresses_fallback_to_listen() {
        let yaml = r###"
instance:
    plugin:
        testplug:
            service:
                testsvc:
                    listener:
                        enabled: true
                        listen: "127.0.0.1:7777"
"###;
        let config = PicodataConfig::read_yaml_contents(yaml.trim()).unwrap();
        let addresses = config
            .instance
            .iter_plugin_advertise_addresses()
            .collect::<Vec<_>>();

        assert_eq!(
            addresses,
            vec![("testplug", "testsvc", &"127.0.0.1:7777".parse().unwrap())]
        );
    }

    #[test]
    fn test_plugin_listener_addresses_multiple_services() {
        let yaml = r###"
instance:
    plugin:
        plugin1:
            service:
                svc1:
                    listener:
                        enabled: true
                        listen: "127.0.0.1:7001"
                svc2:
                    listener:
                        enabled: true
                        listen: "127.0.0.1:7002"
        plugin2:
            service:
                svc1:
                    listener:
                        enabled: true
                        listen: "127.0.0.1:7003"
"###;
        let config = PicodataConfig::read_yaml_contents(yaml.trim()).unwrap();
        let addresses = config
            .instance
            .iter_plugin_advertise_addresses()
            .collect::<Vec<_>>();

        assert_eq!(addresses.len(), 3);
    }

    #[test]
    fn test_plugin_listener_addresses_mixed_enabled_disabled() {
        let yaml = r###"
instance:
    plugin:
        testplug:
            service:
                enabled_svc:
                    listener:
                        enabled: true
                        listen: "127.0.0.1:7001"
                disabled_svc:
                    listener:
                        enabled: false
                        listen: "127.0.0.1:7002"
"###;
        let config = PicodataConfig::read_yaml_contents(yaml.trim()).unwrap();
        let addresses = config
            .instance
            .iter_plugin_advertise_addresses()
            .collect::<Vec<_>>();

        assert_eq!(
            addresses,
            vec![(
                "testplug",
                "enabled_svc",
                &"127.0.0.1:7001".parse().unwrap()
            )]
        );
    }

    #[test]
    fn test_legacy_iproto_config_still_works() {
        let g = protect_env();

        let yaml = r###"
instance:
    iproto_listen: "127.0.0.1:3301"
    iproto_advertise: "127.0.0.1:3301"
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

        assert_eq!(
            config.instance.iproto.listen().to_string(),
            "127.0.0.1:3301"
        );
        assert_eq!(
            config.instance.iproto.advertise().to_string(),
            "127.0.0.1:3301"
        );

        std::env::set_var("PICODATA_IPROTO_ADVERTISE", "L-ENVIRON:3301");
        let yaml = r###"
instance:
    iproto_advertise: A-CONFIG:3301
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert_eq!(
            config.instance.iproto.advertise().to_string(),
            "L-ENVIRON:3301"
        );
    }

    #[test]
    fn test_legacy_pgproto_config_still_works() {
        let g = protect_env();

        let yaml = r###"
instance:
    pg:
        listen: "127.0.0.1:5432"
"###;

        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

        // The config should parse without errors
        assert_eq!(
            config.instance.pgproto.listen().to_string(),
            "127.0.0.1:5432"
        );
    }

    #[test]
    fn test_legacy_http_config_still_works() {
        let g = protect_env();

        let yaml = r###"
instance:
    http_listen: "127.0.0.1:8080"
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert_eq!(
            config.instance.http.listen().to_host_port(),
            "127.0.0.1:8080"
        );

        std::env::set_var("PICODATA_HTTP_LISTEN", "L-ENVIRON:8080");
        let yaml = r###"
instance:
    http_listen: A-CONFIG:8080
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert_eq!(config.instance.http.listen().to_string(), "L-ENVIRON:8080");

        let yaml = r###"
instance:
    http_listen: A-CONFIG:8080
"###;
        let config =
            setup_for_tests(Some(yaml), &["run", "--http-listen", "ARG:8080"], &g).unwrap();
        assert_eq!(config.instance.http.listen().to_string(), "ARG:8080");
    }

    #[test]
    fn test_new_plugin_config_with_legacy_iproto() {
        let g = protect_env();

        let yaml = r###"
instance:
    iproto_listen: "127.0.0.1:3301"
    plugin:
        testplug:
            service:
                testsvc:
                    listener:
                        enabled: true
                        listen: "127.0.0.1:7777"
"###;
        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        assert_eq!(
            config.instance.iproto.listen().to_host_port(),
            "127.0.0.1:3301"
        );
        let addresses = config
            .instance
            .iter_plugin_advertise_addresses()
            .collect::<Vec<_>>();
        assert_eq!(
            addresses,
            vec![("testplug", "testsvc", &"127.0.0.1:7777".parse().unwrap())]
        );
    }

    #[test]
    fn config_parameter_new_iproto_section() {
        let g = protect_env();

        let config = setup_for_tests(
            None,
            &["run", "-c", "instance.iproto.listen=127.0.0.1:3305"],
            &g,
        )
        .unwrap();
        assert_eq!(
            config.instance.iproto.listen().to_string(),
            "127.0.0.1:3305"
        );
        assert_eq!(
            config.instance.iproto.advertise().to_string(),
            "127.0.0.1:3305"
        );
    }

    #[test]
    fn config_parameter_new_pgproto_section() {
        let g = protect_env();

        let config = setup_for_tests(
            None,
            &["run", "-c", "instance.pgproto.listen=127.0.0.1:5433"],
            &g,
        )
        .unwrap();
        assert_eq!(
            config.instance.pgproto.listen().to_string(),
            "127.0.0.1:5433"
        );
        assert_eq!(
            config.instance.pgproto.advertise().to_string(),
            "127.0.0.1:5433"
        );
    }

    #[test]
    fn config_parameter_new_http_section() {
        let g = protect_env();

        let config = setup_for_tests(
            None,
            &["run", "-c", "instance.http.listen=127.0.0.1:9090"],
            &g,
        )
        .unwrap();
        assert_eq!(
            config.instance.http.advertise().to_string(),
            "127.0.0.1:9090"
        );
    }

    #[test]
    fn config_parameter_new_iproto_tls() {
        let g = protect_env();

        let config = setup_for_tests(
            None,
            &[
                "run",
                "-c",
                "instance.iproto.listen=127.0.0.1:3305",
                "-c",
                "instance.iproto.tls.enabled=true",
                "-c",
                "instance.iproto.tls.cert_file=/path/cert.pem",
                "-c",
                "instance.iproto.tls.key_file=/path/key.pem",
            ],
            &g,
        )
        .unwrap();
        let tls = &config.instance.iproto.tls;
        assert!(tls.enabled());
        assert_eq!(tls.cert_file, Some("/path/cert.pem".into()));
        assert_eq!(tls.key_file, Some("/path/key.pem".into()));
    }

    #[test]
    fn config_parameter_new_section_conflicts_with_old() {
        let yaml = r###"
cluster:
    name: test
instance:
    iproto_listen: 127.0.0.1:3301
    iproto:
        listen: 127.0.0.1:3302
"###;
        let config = PicodataConfig::read_yaml_contents(yaml.trim()).unwrap();

        let err = config
            .check_deprecated_socket_parameters_conflicts()
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("cannot use both old iproto settings"));
    }

    #[test]
    fn config_parameter_new_section_no_conflict_when_only_new() {
        let yaml = r###"
cluster:
    name: test
instance:
    iproto:
        listen: 127.0.0.1:3301
"###;
        let config = PicodataConfig::read_yaml_contents(yaml.trim()).unwrap();

        config
            .check_deprecated_socket_parameters_conflicts()
            .unwrap();
    }

    #[test]
    fn config_parameter_new_section_effective_params_override_old() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    iproto:
        listen: 127.0.0.1:3305
        advertise: 127.0.0.1:3306
"###;

        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

        assert_eq!(
            config.instance.iproto.listen().to_host_port(),
            "127.0.0.1:3305"
        );
        assert_eq!(
            config.instance.iproto.advertise().to_host_port(),
            "127.0.0.1:3306"
        );
    }

    #[test]
    fn config_parameter_old_fields_used_when_new_section_empty() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    iproto_listen: 127.0.0.1:3301
    iproto_advertise: 127.0.0.1:3302
"###;

        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

        assert_eq!(
            config.instance.iproto.listen().to_host_port(),
            "127.0.0.1:3301"
        );
        assert_eq!(
            config.instance.iproto.advertise().to_host_port(),
            "127.0.0.1:3302"
        );
    }

    #[test]
    fn config_parameter_new_pgproto_effective_config() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    pgproto:
        listen: 127.0.0.1:5433
        tls:
            enabled: true
            cert_file: /path/cert.pem
            key_file: /path/key.pem
"###;

        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

        let pgproto = config.instance.pgproto;
        assert_eq!(pgproto.listen().to_string(), "127.0.0.1:5433");
        assert!(pgproto.tls.enabled());
        assert_eq!(pgproto.tls.cert_file, Some("/path/cert.pem".into()));
    }

    #[test]
    fn config_parameter_without_plugin_section() {
        let yaml = r###"
instance:
"###;
        let config = PicodataConfig::read_yaml_contents(yaml.trim()).unwrap();
        let addresses = config
            .instance
            .iter_plugin_advertise_addresses()
            .collect::<Vec<_>>();
        assert_eq!(addresses, vec![]);
    }

    #[test]
    fn parse_cluster_tier_via_cli() {
        let g = protect_env();

        // `cluster.tier` is parsed correctly when passed through --config-parameter
        {
            let config = setup_for_tests(
                None,
                &[
                    "run",
                    "--config-parameter",
                    "cluster.tier={\"default\":{\"can_vote\":true}}",
                ],
                &g,
            )
            .unwrap();
            assert_eq!(
                config.cluster.tier.unwrap(),
                vec![(
                    String::from("default"),
                    TierConfig {
                        can_vote: true,
                        ..TierConfig::default()
                    }
                )]
            );
        }
    }

    #[test]
    fn config_parameter_both_engines_max_tuple_size() {
        let yaml = r###"
instance:
    memtx:
        max_tuple_size: 5242880
    vinyl:
        max_tuple_size: 2621440
"###
        .trim();
        let config = PicodataConfig::read_yaml_contents(yaml).unwrap();
        assert_eq!(config.instance.memtx.max_tuple_size(), 5242880);
        assert_eq!(config.instance.vinyl.max_tuple_size(), 2621440);
    }

    #[test]
    fn config_parameter_ldap_missing_parameters() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    ldap:
        enabled: true
        connect: example.com:4242
"###;

        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

        let err = config.validate_ldap().unwrap_err();
        assert_snapshot!(err, @"invalid configuration: instance.ldap.dn_format is required when ldap is enabled");

        let yaml = r###"
cluster:
    name: test
instance:
    ldap:
        enabled: true
        dn_format: "cn=$USER,dc=example,dc=org"
"###;

        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();

        let err = config.validate_ldap().unwrap_err();
        assert_snapshot!(err, @"invalid configuration: instance.ldap.connect is required when ldap is enabled");
    }

    #[test]
    fn config_parameter_ldap_invalid_dn_fmt() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
instance:
    ldap:
        enabled: true
        dn_format: "cn=4242,dc=example,dc=org"
"###;

        let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();

        assert_snapshot!(err, @"invalid configuration: instance.ldap.dn_format: DN format string doesn't contain `$USER` at line 7 column 20");

        // this gets enforced even when ldap is disabled
        let yaml = r###"
cluster:
    name: test
instance:
    ldap:
        enabled: false
        dn_format: "cn=4242,dc=example,dc=org"
"###;

        let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();

        assert_snapshot!(err, @"invalid configuration: instance.ldap.dn_format: DN format string doesn't contain `$USER` at line 7 column 20");

        let yaml = r###"
cluster:
    name: test
instance:
    ldap:
        enabled: true
        dn_format: "cn=$USER,dc=$USER,dc=org"
"###;

        let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();

        assert_snapshot!(err, @"invalid configuration: instance.ldap.dn_format: DN format string contains more than one `$USER` at line 7 column 20");
    }

    #[test]
    fn config_parameter_ldap_defaults() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
"###;

        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        config.validate_ldap().unwrap();

        assert_yaml_snapshot!(config.instance.ldap, @r#"
            enabled: false
            dn_format: ~
            connect: ~
            tls:
              enabled: false
              method: implicit
              ca_file: ~
        "#);

        let yaml = r###"
cluster:
    name: test
instance:
    ldap:
        enabled: true
        connect: "example.com:4242"
        dn_format: "cn=$USER,dc=example,dc=org"
"###;

        let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        config.validate_ldap().unwrap();

        assert_yaml_snapshot!(config.instance.ldap, @r#"
            enabled: true
            dn_format: "cn=$USER,dc=example,dc=org"
            connect: "example.com:4242"
            tls:
              enabled: false
              method: implicit
              ca_file: ~
        "#);
    }

    #[test]
    fn config_parameter_ldap_legacy_env_invalid() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
"###;

        // missing variables
        {
            let _guard = set_env_scoped(&g, "TT_LDAP_URL", "ldap://127.0.0.1:4242");
            let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
            assert_snapshot!(err, @"invalid configuration: a required LDAP environment variable TT_LDAP_DN_FMT is not configured, while some other LDAP environment variable is set.");
        }
        {
            let _guard = set_env_scoped(&g, "TT_LDAP_DN_FMT", "cn=4242,dc=example,dc=org");
            let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
            assert_snapshot!(err, @"invalid configuration: a required LDAP environment variable TT_LDAP_URL is not configured, while some other LDAP environment variable is set.");
        }
        {
            let _guard = set_env_scoped(&g, "TT_LDAP_ENABLE_TLS", "true");
            let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
            assert_snapshot!(err, @"invalid configuration: a required LDAP environment variable TT_LDAP_URL is not configured, while some other LDAP environment variable is set.");
        }

        // invalid dn format
        {
            let _guard = set_env_scoped(&g, "TT_LDAP_URL", "ldap://127.0.0.1:4242");
            let _guard = set_env_scoped(&g, "TT_LDAP_DN_FMT", "cn=4242,dc=example,dc=org");
            let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
            assert_snapshot!(err, @"invalid configuration: TT_LDAP_DN_FMT is invalid: DN format string doesn't contain `$USER`");
        }

        // invalid url format
        {
            let _guard = set_env_scoped(&g, "TT_LDAP_URL", "ldap://127.0.0.1:4242/bad");
            let _guard = set_env_scoped(&g, "TT_LDAP_DN_FMT", "cn=$USER,dc=example,dc=org");
            let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
            assert_snapshot!(err, @"invalid configuration: TTL_LDAP_URL must not have a path, query or a fragment");
        }
        {
            let _guard = set_env_scoped(&g, "TT_LDAP_URL", "://127.0.0.1:4242/");
            let _guard = set_env_scoped(&g, "TT_LDAP_DN_FMT", "cn=$USER,dc=example,dc=org");
            let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
            assert_snapshot!(err, @"invalid configuration: Could not parse TT_LDAP_URL: relative URL without a base");
        }
        {
            let _guard = set_env_scoped(&g, "TT_LDAP_URL", "://127.0.0.1:4242/bad");
            let _guard = set_env_scoped(&g, "TT_LDAP_DN_FMT", "cn=$USER,dc=example,dc=org");
            let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
            assert_snapshot!(err, @"invalid configuration: Could not parse TT_LDAP_URL: relative URL without a base");
        }
        {
            let _guard = set_env_scoped(&g, "TT_LDAP_URL", "ldap:/");
            let _guard = set_env_scoped(&g, "TT_LDAP_DN_FMT", "cn=$USER,dc=example,dc=org");
            let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
            assert_snapshot!(err, @"invalid configuration: TTL_LDAP_URL must have a host");
        }

        // ldaps URL when already using starttls
        {
            let _guard = set_env_scoped(&g, "TT_LDAP_URL", "ldaps://127.0.0.1:4242");
            let _guard = set_env_scoped(&g, "TT_LDAP_DN_FMT", "cn=$USER,dc=example,dc=org");
            let _guard = set_env_scoped(&g, "TT_LDAP_ENABLE_TLS", "true");
            let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
            assert_snapshot!(err, @"invalid configuration: TT_LDAP_ENABLE_TLS cannot be used with an ldaps:// URL");
        }
    }

    #[test]
    fn config_parameter_ldap_legacy_env_valid() {
        let g = protect_env();

        let yaml = r###"
cluster:
    name: test
"###;

        // plaintext LDAP
        {
            let _guard = set_env_scoped(&g, "TT_LDAP_URL", "ldap://example.com:4242");
            let _guard = set_env_scoped(&g, "TT_LDAP_DN_FMT", "cn=$USER,dc=example,dc=org");
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
            config.validate_ldap().unwrap();

            assert_yaml_snapshot!(config.instance.ldap, @r#"
                enabled: true
                dn_format: "cn=$USER,dc=example,dc=org"
                connect: "example.com:4242"
                tls:
                  enabled: false
                  method: implicit
                  ca_file: ~
            "#);
        }
        // implicit TLS (LDAPS)
        {
            let _guard = set_env_scoped(&g, "TT_LDAP_URL", "ldaps://example.com:4242");
            let _guard = set_env_scoped(&g, "TT_LDAP_DN_FMT", "cn=$USER,dc=example,dc=org");
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
            config.validate_ldap().unwrap();

            assert_yaml_snapshot!(config.instance.ldap, @r#"
                enabled: true
                dn_format: "cn=$USER,dc=example,dc=org"
                connect: "example.com:4242"
                tls:
                  enabled: true
                  method: implicit
                  ca_file: ~
            "#);
        }
        // StartTLS
        {
            let _guard = set_env_scoped(&g, "TT_LDAP_URL", "ldap://example.com:4242");
            let _guard = set_env_scoped(&g, "TT_LDAP_DN_FMT", "cn=$USER,dc=example,dc=org");
            let _guard = set_env_scoped(&g, "TT_LDAP_ENABLE_TLS", "true");
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
            config.validate_ldap().unwrap();

            assert_yaml_snapshot!(config.instance.ldap, @r#"
                enabled: true
                dn_format: "cn=$USER,dc=example,dc=org"
                connect: "example.com:4242"
                tls:
                  enabled: true
                  method: start_tls
                  ca_file: ~
            "#);
        }

        // TT_LDAP_ENABLE_TLS values other than "true" (case-insensitive) are treated as if the variable is unset
        {
            let _guard = set_env_scoped(&g, "TT_LDAP_URL", "ldap://example.com:4242");
            let _guard = set_env_scoped(&g, "TT_LDAP_DN_FMT", "cn=$USER,dc=example,dc=org");
            let _guard = set_env_scoped(&g, "TT_LDAP_ENABLE_TLS", "nice value");
            let config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
            config.validate_ldap().unwrap();

            assert_yaml_snapshot!(config.instance.ldap, @r#"
                enabled: true
                dn_format: "cn=$USER,dc=example,dc=org"
                connect: "example.com:4242"
                tls:
                  enabled: false
                  method: implicit
                  ca_file: ~
            "#);
        }
    }

    #[test]
    fn config_parameter_ldap_legacy_and_yaml_conflict() {
        let g = protect_env();

        // setting any YAML option along with any LDAP environment variable is an error
        {
            let yaml = r###"
cluster:
    name: test
instance:
    ldap:
        enabled: true
"###;

            let _guard = set_env_scoped(&g, "TT_LDAP_URL", "ldap://example.com:4242");

            let err = setup_for_tests(Some(yaml), &["run"], &g).unwrap_err();
            assert_snapshot!(err, @"invalid configuration: LDAP cannot be configured both via the legacy environment variables (TT_LDAP_*) and via the yaml file. Offending variables: [\"TT_LDAP_URL\"]");
        }

        // just having an LDAP section in YAML is not an error though
        {
            let yaml = r###"
cluster:
    name: test
instance:
    ldap:
"###;

            let _guard = set_env_scoped(&g, "TT_LDAP_URL", "ldap://example.com:4242");
            let _guard = set_env_scoped(&g, "TT_LDAP_DN_FMT", "cn=$USER,dc=example,dc=org");

            let _config = setup_for_tests(Some(yaml), &["run"], &g).unwrap();
        }
    }

    #[test]
    fn bootstrap_read_only_parameters_persists_all_tier_params() {
        // A tier that enables both `experimental_sharding_implementation` and
        // `replication_mode: sync` must get a `_pico_db_config` row for *each*
        // parameter at bootstrap.
        let yaml = r###"
cluster:
    name: test
    tier:
        storage:
            replication_factor: 3
            experimental_sharding_implementation: true
            replication_mode: sync
"###
        .trim();
        let config = PicodataConfig::read_yaml_contents(yaml).unwrap();
        let dmls = config.cluster.bootstrap_read_only_parameters().unwrap();

        // Decode every persisted (name, scope) pair so we can assert both
        // per-tier parameters are present (alongside the global "shredding" row).
        let mut persisted = std::collections::HashSet::new();
        for dml in &dmls {
            assert_eq!(dml.table_id(), DbConfig::TABLE_ID);
            let (Dml::Replace { tuple, .. } | Dml::Insert { tuple, .. }) = dml else {
                panic!("unexpected dml kind: {dml:?}");
            };
            let (name, scope, _value): (String, String, rmpv::Value) =
                rmp_serde::from_slice(tuple.as_ref()).unwrap();
            persisted.insert((name, scope));
        }

        assert!(persisted.contains(&(
            system_parameter_name!(experimental_sharding_implementation).to_string(),
            "storage".to_string(),
        )));
        assert!(persisted.contains(&(
            system_parameter_name!(replication_mode).to_string(),
            "storage".to_string(),
        )));
    }
}
