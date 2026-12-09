use crate::catalog::pico_bucket::PicoBucket;
use crate::catalog::pico_resharding_state::PicoReshardingState;
use crate::catalog::pico_table::PicoTable;
use crate::catalog::pico_view::PicoView;
use crate::catalog::revoked_jwt::RevokedJwt;
use crate::config::apply_alter_system_parameter;
use crate::config::DEFAULT_EXPERIMENTAL_SHARDING_IMPLEMENTATION;
use crate::config::DEFAULT_GOVERNOR_COMMON_RPC_TIMEOUT;
use crate::config::DEFAULT_GOVERNOR_DDL_RPC_TIMEOUT;
use crate::config::DEFAULT_JWT_AUTH_TOKEN_LIFETIME;
use crate::config::DEFAULT_JWT_REFRESH_TOKEN_LIFETIME;
use crate::config::DEFAULT_REPLICATION_MODE;
use crate::storage::schema::ddl_change_format_on_master;
use crate::storage::{DbConfig, Instances, Plugins, Replicasets, SystemTable, Tiers};
use crate::sync_replication::elections_enabled;
use crate::tarantool::{box_owns_synchro_queue, exec_lua_keeping_box_error};
use crate::tier::DEFAULT_TIER;
use crate::traft;
use crate::{system_parameter_name, tlog};
use std::rc::Rc;
use tarantool::error::{BoxError, TarantoolErrorCode};
use tarantool::{fiber, transaction};

/// Maps system catalog versions to their corresponding upgrade governor operations.
///
/// This is an append-only array. The current system catalog version is defined by the last element.
///
/// # Governor Operations
/// - `sql`: Executes an SQL statement.
/// - `proc_name`: Creates a Tarantool procedure on all master replicas.
/// - `exec_script` - Executes internal script on all instances.
pub const CATALOG_UPGRADE_LIST: &'static [(
    &'static str,
    &'static [(&'static str, &'static str)],
)] = &[
    (
        "25.3.1",
        &[
            ("proc_name", "proc_before_online"),
            ("proc_name", "proc_cas_v2"),
            ("proc_name", "proc_instance_uuid"),
            ("proc_name", "proc_raft_leader_uuid"),
            ("proc_name", "proc_raft_leader_id"),
            ("proc_name", "proc_picodata_version"),
        ],
    ),
    ("25.3.3", &[("proc_name", "proc_runtime_info_v2")]),
    (
        "25.4.1",
        &[
            ("proc_name", "proc_backup_abort_clear"),
            ("proc_name", "proc_apply_backup"),
            ("sql", "CREATE TABLE _pico_user_audit_policy (user_id UNSIGNED NOT NULL, policy_id UNSIGNED NOT NULL, PRIMARY KEY (user_id, policy_id)) DISTRIBUTED GLOBALLY"),
            ("proc_name", "proc_internal_script"),

            // Upgrade `_pico_tier` table to add `is_default` field.
            ("exec_script", "alter_pico_tier_add_is_default"),
            // Make `is_default` contain sensible values.
            // NOTE: this order of SQL operations is buggy.
            // Since we don't change upgrades for versions that were already released, this is fixed later in 25.6.1 migration.
            // See https://git.picodata.io/core/picodata/-/issues/2683.
            ("sql", "UPDATE _pico_tier SET is_default = true WHERE 1 in (SELECT count(*) FROM _pico_tier)"),
            ("sql", "UPDATE _pico_tier SET is_default = CASE WHEN name = 'default' THEN true ELSE false END"),
        ],
    ),
    (
        "25.5.1",
        &[
            ("proc_name", "proc_config_file"),
            ("proc_name", "proc_instance_dir"),
            ("proc_name", "proc_instance_name"),
            ("proc_name", "proc_replicaset_name"),
            ("proc_name", "proc_tier_name"),
            ("proc_name", "proc_query_metadata"),
            ("exec_script", InternalScript::AlterPicoReplicasetAddMasterChangeCounter.as_str()),
            ("exec_script", InternalScript::AlterPicoReplicasetAddBucketStateFields.as_str()),
            ("exec_script", InternalScript::AlterPicoTierAddBucketStateFields.as_str()),
            ("sql", PicoBucket::SQL_CREATE),
            ("sql", PicoReshardingState::SQL_CREATE),
            // We've added function `_pico_bucket` in this release.
            ("exec_script", InternalScript::CreateIfNotExistSqlBuiltins.as_str()),
        ],
    ),
    (
        "25.5.2",
        &[
            // Creation of Lua stored function `_pico_bucket`.
            // Do it again (because it was a bug to create function previous time).
            ("exec_script", InternalScript::CreateIfNotExistSqlBuiltins.as_str()),
        ],
    ),
    (
        "25.5.3",
        &[
            // Creation of Lua stored function JSON_EXTRACT_PATH.
            ("exec_script", InternalScript::CreateIfNotExistSqlBuiltins.as_str()),
            ("exec_script", InternalScript::AlterPicoInstanceAddSyncIncarnationField.as_str()),
            ("exec_script", InternalScript::AlterPicoInstanceAddTargetStateReasonAndChangeTime.as_str()),
            ("proc_name", "proc_update_instance_v2"),
        ],
    ),
    (
        "25.5.8",
        &[
            // There was bug, so we need to create these procs again.
            ("proc_name", "proc_instance_dir"),
            ("proc_name", "proc_instance_name"),
            ("proc_name", "proc_replicaset_name"),
            ("proc_name", "proc_tier_name"),
            ("proc_name", "proc_query_metadata"),
        ]
    ),
    (
        "26.1.1",
        &[
            ("exec_script", InternalScript::AlterPicoTableAddOptsField.as_str()),

            // Make sure single-tier clusters have the single tier marked as default.
            // This fixes a bug in 25.4.1 migration.
            // See https://git.picodata.io/core/picodata/-/issues/2683
            ("sql", "UPDATE _pico_tier SET is_default = true WHERE 1 in (SELECT count(*) FROM _pico_tier)")
        ]
    ),
    (
        "26.2.1",
        &[
            // Creation of Lua stored function `pico_instance_health_status`.
            ("exec_script", InternalScript::CreateIfNotExistSqlBuiltins.as_str()),
            ("proc_name", "proc_instance_health_status"),
            ("proc_name", "proc_array_cast"),
            ("proc_name", "proc_raft_transfer_leader"),
            ("exec_script", InternalScript::InsertExperimentalShardingImplementationIntoPicoDbConfig.as_str()),
            ("exec_script", InternalScript::InsertReplicationModeIntoPicoDbConfig.as_str()),
            ("proc_name", "proc_instance_details"),
            ("proc_name", "proc_resharding"),
            ("exec_script", InternalScript::InsertWalModeIntoPicoDbConfig.as_str()),
        ]
    ),
    (
        "26.2.2",
        &[("exec_script", InternalScript::DropObsoleteProcedures.as_str())],
    ),
    (
        "26.3.1",
        &[
            (
                "exec_script",
                InternalScript::InsertGovernorDdlRpcTimeoutIntoPicoDbConfig.as_str(),
            ),
            (
                "exec_script",
                InternalScript::UpdateGovernorCommonRpcTimeoutInPicoDbConfig.as_str(),
            ),
            (
                "exec_script",
                InternalScript::AlterSystemSpacesIsSync.as_str(),
            ),
            // Missing operations from previous schema change.
            // It was problem before: we cherry-picked to 26.1 (release 26.1.3)
            // only one operation (`proc_raft_transfer_leader`) with schema version
            // 26.2.1, and other operations with version 26.2.1 are skipped for
            // the future upgrade 26.1 -> 26.2 or 26.1 -> 26.2 -> 26.3.
            ("exec_script", InternalScript::CreateIfNotExistSqlBuiltins.as_str()),
            ("proc_name", "proc_instance_health_status"),
            ("proc_name", "proc_array_cast"),
            ("exec_script", InternalScript::InsertExperimentalShardingImplementationIntoPicoDbConfig.as_str()),
            ("exec_script", InternalScript::InsertReplicationModeIntoPicoDbConfig.as_str()),
            ("proc_name", "proc_instance_details"),
            ("proc_name", "proc_resharding"),
            ("exec_script", InternalScript::InsertWalModeIntoPicoDbConfig.as_str()),
            // Procs for retrieving runtime log config
            ("proc_name", "proc_log_level"),
            ("proc_name", "proc_log_level_map"),
            // Adding UI extensions to _pico_plugin
            ("exec_script",InternalScript::AlterPicoPluginAddWebuiField.as_str()),
            (
                "exec_script",
                InternalScript::InsertJwtTokenLifetimesIntoPicoDbConfig.as_str(),
            ),
            ("exec_script", InternalScript::DropPgprotoTestProcedures.as_str()),
            // to_char and to_date became tarantool SQL built-ins.
            // json_extract_path is superseded by native `[]` subscript
            // desugaring; drop the now-unreachable builtin.
            ("exec_script", InternalScript::DropObsoleteProcedures.as_str()),
            // Resharder internals
            ("sql", "ALTER SYSTEM RESET resharder_bucket_count_max"),
            ("sql", "ALTER SYSTEM RESET resharder_chunk_size_max"),
            // The cap on the parser steps of an SQL query.
            ("sql", "ALTER SYSTEM RESET sql_parse_step_max"),
            // Which raft state must survive a host crash.
            ("sql", "ALTER SYSTEM RESET raft_wal_mode"),
            ("sql", RevokedJwt::SQL_CREATE),
            ("sql", "ALTER INDEX \"535_pkey\" RENAME TO _pico_revoked_jwt_pkey"),
            ("sql", RevokedJwt::SQL_CREATE_INDEX),
            // pico_size_pretty, pico_num_pretty and pico_sql_pretty.
            ("proc_name", "proc_size_pretty"),
            ("proc_name", "proc_num_pretty"),
            ("proc_name", "proc_sql_pretty"),
            // format.
            ("proc_name", "proc_format"),
            // Views (CREATE VIEW) are stored in `_pico_view`.
            ("sql", PicoView::SQL_CREATE),
            ("sql", PicoView::SQL_RENAME_PRIMARY_INDEX),
            ("sql", PicoView::SQL_CREATE_NAME_INDEX),
        ],
    ),
    (
        "26.3.2",
        &[
            // Resharder internals
            ("proc_name", "proc_resharding_confirm_active"),
            ("proc_name", "proc_resharding_confirm_no_read_refs"),
            // Whether the planner derives and moves conditions.
            ("sql", "ALTER SYSTEM RESET sql_predicate_propagation"),
        ],
    ),
];

/// Returns the system catalog versions whose operations an upgrade from
/// `current_version` to `target_version` runs, in the order of [`CATALOG_UPGRADE_LIST`].
///
/// Returns `None` if `target_version` is not in [`CATALOG_UPGRADE_LIST`] or
/// precedes `current_version` there.
pub fn versions_for_upgrade(
    current_version: &str,
    target_version: &str,
) -> Option<Vec<&'static str>> {
    let start = 1 + CATALOG_UPGRADE_LIST
        .iter()
        .position(|u| u.0 == current_version)
        .unwrap_or(0);
    let end = CATALOG_UPGRADE_LIST
        .iter()
        .position(|u| u.0 == target_version)?;
    let versions = CATALOG_UPGRADE_LIST.get(start..end + 1)?;
    Some(versions.iter().map(|u| u.0).collect())
}

tarantool::define_str_enum! {
    /// List of internal scripts.
    pub enum InternalScript {
        /// Schema upgrade operation `ALTER TABLE _pico_tier ADD is_default bool`.
        ///
        /// NOTE: this must be done as a special script step instead of simple
        /// SQL, because alterring any of _pico_instance, _pico_replicaset,
        /// _pico_tier via SQL will block any CAS requests into those tables
        /// which may lead to a deadlock if any instance in the cluster goes
        /// offline during cluster upgrade.
        AlterPicoTierAddIsDefault = "alter_pico_tier_add_is_default",

        /// Schema upgrade operation equivalent to:
        /// ```ignore
        /// ALTER TABLE _pico_replicaset ADD COLUMN master_change_counter UNSIGNED NULL
        /// ```
        AlterPicoReplicasetAddMasterChangeCounter = "alter_pico_replicaset_add_master_change_counter",

        /// Schema upgrade operation equivalent to:
        /// ```ignore
        /// ALTER TABLE _pico_replicaset ADD COLUMN
        ///     current_bucket_state_version UNSIGNED NULL,
        ///     target_bucket_state_version  UNSIGNED NULL
        /// ```
        AlterPicoReplicasetAddBucketStateFields = "alter_pico_replicaset_add_bucket_state_fields",

        /// Schema upgrade operation equivalent to:
        /// ```ignore
        /// ALTER TABLE _pico_tier ADD COLUMN
        ///     current_bucket_state_version UNSIGNED NULL,
        ///     target_bucket_state_version  UNSIGNED NULL
        /// ```
        AlterPicoTierAddBucketStateFields = "alter_pico_tier_add_bucket_state_fields",

        /// Schema upgrade operation equivalent to:
        ///
        /// ```ignore
        /// require('sbroad.builtins').create_functions()
        /// ```
        ///
        /// This may be called again whenever we add a new function.
        CreateIfNotExistSqlBuiltins = "create_if_not_exist_sql_builtins",

        /// Schema upgrade operation equivalent to:
        /// ```ignore
        /// ALTER TABLE _pico_instance ADD COLUMN
        ///     sync_incarnation UNSIGNED NULL,
        /// ```
        AlterPicoInstanceAddSyncIncarnationField = "alter_pico_instance_add_sync_incarnation_field",

        /// Schema upgrade operation equivalent to:
        /// ```ignore
        /// ALTER TABLE _pico_instance ADD COLUMN
        ///     target_state_reason TEXT NULL,
        ///     target_state_change_time DATETIME NULL,
        /// ```
        AlterPicoInstanceAddTargetStateReasonAndChangeTime = "alter_pico_instance_add_target_state_reason_and_change_time",

        /// Schema upgrade operation equivalent to:
        /// ```ignore
        /// ALTER TABLE _pico_table ADD COLUMN opts ARRAY NULL;
        /// ```
        AlterPicoTableAddOptsField = "alter_pico_table_add_opts_field",

        /// Default configuration parameter for each tier:
        /// ```ignore
        /// INSERT INTO _pico_db_config VALUES ('experimental_sharding_implementation', ?, false)
        /// ```
        InsertExperimentalShardingImplementationIntoPicoDbConfig = "insert_experimental_sharding_implementation_into_pico_db_config",

        /// Default configuration parameter for each tier:
        /// ```ignore
        /// INSERT INTO _pico_db_config VALUES ('replication_mode', ?, 'async')
        /// ```
        InsertReplicationModeIntoPicoDbConfig = "insert_replication_mode_into_pico_db_config",

        /// Schema upgrade operation equivalent to:
        /// ```ignore
        /// INSERT INTO _pico_db_config VALUES ('wal_mode', ?);
        /// ```
        InsertWalModeIntoPicoDbConfig = "insert_wal_mode_into_pico_db_config",

        /// Global configuration parameter:
        /// ```ignore
        /// INSERT INTO _pico_db_config VALUES ('governor_ddl_rpc_timeout', '', 30.0)
        /// ```
        InsertGovernorDdlRpcTimeoutIntoPicoDbConfig = "insert_governor_ddl_rpc_timeout_into_pico_db_config",

        /// Global configuration parameter. Raises the default from 3.0 to 7.0
        /// only for clusters whose stored value is still exactly the old default,
        /// which preserves any value tuned to something other than 3.0:
        /// ```ignore
        /// UPDATE _pico_db_config SET value = 7.0
        ///     WHERE key = 'governor_common_rpc_timeout' AND value = 3.0
        /// ```
        UpdateGovernorCommonRpcTimeoutInPicoDbConfig = "update_governor_common_rpc_timeout_in_pico_db_config",

        /// Global configuration parameters:
        /// ```ignore
        /// INSERT INTO _pico_db_config VALUES ('jwt_auth_token_lifetime', '', 1800)
        /// INSERT INTO _pico_db_config VALUES ('jwt_refresh_token_lifetime', '', 432000)
        /// ```
        InsertJwtTokenLifetimesIntoPicoDbConfig = "insert_jwt_token_lifetimes_into_pico_db_config",

        /// Drop obsolete versions of internal procedures from `_func`.
        DropObsoleteProcedures = "drop_obsolete_procedures",

        /// Make system tarantool spaces synchronous (`is_sync = true`).
        AlterSystemSpacesIsSync = "alter_system_spaces_is_sync",

        /// Schema upgrade operation equivalent to:
        /// ```ignore
        /// ALTER TABLE _pico_plugin ADD COLUMN webui ARRAY NULL;
        /// ```
        ///
        /// Rows written before this field existed simply decode `webui` as an
        /// empty array (see `#[serde(default)]` on `PluginDef::webui`) - there's
        /// nothing to backfill, since no manifest could declare `webui:` pages
        /// before this picodata version existed.
        AlterPicoPluginAddWebuiField = "alter_pico_plugin_add_webui_field",

        /// Drop the `pico.pg_*` functions and `.proc_pg_*` procedures from
        /// `_func`. Only tests used them to access the pgproto statement storage.
        DropPgprotoTestProcedures = "drop_pgproto_test_procedures",
    }
}

thread_local! {
    static LOCK: Rc<fiber::Mutex<()>> = Rc::new(fiber::Mutex::new(()));
}

crate::define_rpc_request! {
    fn proc_internal_script(req: Request) -> traft::Result<Response> {
        let script_name = req
            .script_name
            .parse::<InternalScript>()
            .map_err(|e| traft::error::Error::invalid_configuration(format!("bad script name: {e}")))?;
        let lock = LOCK.with(Rc::clone);
        let _guard = lock.lock();
        match script_name {
            InternalScript::AlterPicoTierAddIsDefault =>
                execute_alter_pico_tier_add_is_default(),

            InternalScript::AlterPicoReplicasetAddMasterChangeCounter =>
                execute_alter_pico_replicaset_add_master_change_counter(),

            InternalScript::AlterPicoReplicasetAddBucketStateFields =>
                execute_alter_pico_replicaset_add_bucket_state_fields(),

            InternalScript::AlterPicoTierAddBucketStateFields =>
                execute_alter_pico_tier_add_bucket_state_fields(),

            InternalScript::CreateIfNotExistSqlBuiltins =>
                execute_create_lua_procs(),

            InternalScript::AlterPicoInstanceAddSyncIncarnationField =>
                execute_alter_pico_instance_add_sync_incarnation_field(),

            InternalScript::AlterPicoInstanceAddTargetStateReasonAndChangeTime =>
                execute_alter_pico_instance_add_target_state_reason_and_change_time(),

            InternalScript::AlterPicoTableAddOptsField =>
                execute_alter_pico_table_add_opts_field(),

            InternalScript::InsertExperimentalShardingImplementationIntoPicoDbConfig =>
                insert_experimental_sharding_implementation_into_pico_db_config(),

            InternalScript::InsertReplicationModeIntoPicoDbConfig =>
                insert_replication_mode_into_pico_db_config(),

            InternalScript::InsertWalModeIntoPicoDbConfig =>
                insert_wal_mode_into_pico_db_config(),

            InternalScript::InsertGovernorDdlRpcTimeoutIntoPicoDbConfig =>
                insert_governor_ddl_rpc_timeout_into_pico_db_config(),

            InternalScript::UpdateGovernorCommonRpcTimeoutInPicoDbConfig =>
                update_governor_common_rpc_timeout_in_pico_db_config(),

            InternalScript::InsertJwtTokenLifetimesIntoPicoDbConfig =>
                insert_jwt_token_lifetimes_into_pico_db_config(),

            InternalScript::DropObsoleteProcedures =>
                execute_drop_obsolete_procedures(),

            InternalScript::AlterSystemSpacesIsSync =>
                alter_system_spaces_is_sync(),

            InternalScript::AlterPicoPluginAddWebuiField =>
                execute_alter_pico_plugin_add_webui_field(),

            InternalScript::DropPgprotoTestProcedures =>
                execute_drop_pgproto_test_procedures(),
        }
    }

    pub struct Request {
        pub script_name: String,
    }

    pub struct Response {}
}

fn execute_alter_pico_tier_add_is_default() -> traft::Result<Response> {
    let node = traft::node::global()?;

    // Preliminary check before schema change performing.
    let catalog_cache_ref = node.catalog_cache.get();
    let mut default_tier_name = catalog_cache_ref
        .tier_by_name(DEFAULT_TIER)
        .ok()
        .map(|t| &t.name);
    if default_tier_name.is_none() && catalog_cache_ref.all_tiers().count() == 1 {
        default_tier_name = Some(&catalog_cache_ref.this_tier().name);
    }
    if let Some(name) = default_tier_name {
        tlog!(Info, "successfully determined the default tier: `{name}`");
    } else {
        return Err(traft::error::Error::other(
            "cannot determine the default tier while altering _pico_tier",
        ));
    };
    drop(catalog_cache_ref);

    actualize_system_table_format::<Tiers>()?;

    Ok(Response {})
}

fn execute_alter_pico_replicaset_add_master_change_counter() -> traft::Result<Response> {
    actualize_system_table_format::<Replicasets>()?;
    Ok(Response {})
}

fn execute_alter_pico_replicaset_add_bucket_state_fields() -> traft::Result<Response> {
    actualize_system_table_format::<Replicasets>()?;
    Ok(Response {})
}

fn execute_alter_pico_tier_add_bucket_state_fields() -> traft::Result<Response> {
    actualize_system_table_format::<Tiers>()?;
    Ok(Response {})
}

fn execute_alter_pico_instance_add_sync_incarnation_field() -> traft::Result<Response> {
    actualize_system_table_format::<Instances>()?;
    Ok(Response {})
}

fn execute_alter_pico_instance_add_target_state_reason_and_change_time() -> traft::Result<Response>
{
    actualize_system_table_format::<Instances>()?;
    Ok(Response {})
}

fn execute_alter_pico_table_add_opts_field() -> traft::Result<Response> {
    actualize_system_table_format::<PicoTable>()?;
    Ok(Response {})
}

fn execute_alter_pico_plugin_add_webui_field() -> traft::Result<Response> {
    actualize_system_table_format::<Plugins>()?;
    Ok(Response {})
}

fn insert_experimental_sharding_implementation_into_pico_db_config() -> traft::Result<Response> {
    let node = traft::node::global()?;

    // For each tier insert a tuple
    // `("experimental_sharding_implementation", tier.name, false)` into
    // _pico_db_config
    transaction::transaction_force_async(|| -> traft::Result<()> {
        let topology_ref = node.catalog_cache.get();
        for tier in topology_ref.all_tiers() {
            node.storage.db_config.replace(
                system_parameter_name!(experimental_sharding_implementation),
                &tier.name,
                &DEFAULT_EXPERIMENTAL_SHARDING_IMPLEMENTATION,
            )?;
        }

        Ok(())
    })?;

    Ok(Response {})
}

fn insert_replication_mode_into_pico_db_config() -> traft::Result<Response> {
    let node = traft::node::global()?;

    // For each tier insert a tuple `("replication_mode", tier.name, "async")`
    // into _pico_db_config. Without this row the per-tier config stays partially
    // populated on upgraded clusters and `replication_mode(tier)` would have to
    // guess the default; persisting it keeps the catalog explicit and
    // consistent with freshly bootstrapped clusters.
    transaction::transaction_force_async(|| -> traft::Result<()> {
        let topology_ref = node.catalog_cache.get();
        for tier in topology_ref.all_tiers() {
            node.storage.db_config.replace(
                system_parameter_name!(replication_mode),
                &tier.name,
                &DEFAULT_REPLICATION_MODE.to_string(),
            )?;
        }

        Ok(())
    })?;

    Ok(Response {})
}

fn insert_wal_mode_into_pico_db_config() -> traft::Result<Response> {
    let node = traft::node::global()?;
    // A local table: the write must not wait for the synchro queue.
    transaction::transaction_force_async(|| -> traft::Result<()> {
        let topology = node.catalog_cache.get();
        for tier in topology.all_tiers() {
            node.storage.db_config.replace(
                system_parameter_name!(wal_mode),
                &tier.name,
                &crate::config::WalMode::default(),
            )?;
        }
        Ok(())
    })?;

    Ok(Response {})
}

/// Writes a global-scope parameter into `_pico_db_config` and refreshes the
/// in-memory parameter cache of this instance.
///
/// [`DbConfig::replace`] writes the local space directly instead of going
/// through raft, so the applied-DML path in `NodeImpl::handle_committed_entries`,
/// which is what normally calls [`apply_alter_system_parameter`], never runs for it.
/// Without the explicit call the table reports the new value while the instance keeps
/// using the old one until its next restart.
fn replace_global_parameter(name: &str, value: &impl serde::Serialize) -> traft::Result<()> {
    let node = traft::node::global()?;

    // A local table: the write must not wait for the synchro queue.
    transaction::transaction_force_async(|| -> traft::Result<()> {
        node.storage
            .db_config
            .replace(name, DbConfig::GLOBAL_SCOPE, value)?;
        Ok(())
    })?;

    let tuple = node
        .storage
        .db_config
        .primary
        .get(&(name, DbConfig::GLOBAL_SCOPE))?
        .expect("was just written by the transaction above");

    // Yields, hence it is done after the transaction commits.
    apply_alter_system_parameter(
        &node.alter_system_parameters,
        tuple,
        node.catalog_cache.my_tier_name(),
    )?;

    Ok(())
}

fn insert_governor_ddl_rpc_timeout_into_pico_db_config() -> traft::Result<Response> {
    // Global-scope parameter, so a single row with the empty tier scope.
    replace_global_parameter(
        system_parameter_name!(governor_ddl_rpc_timeout),
        &DEFAULT_GOVERNOR_DDL_RPC_TIMEOUT,
    )?;

    Ok(Response {})
}

fn insert_jwt_token_lifetimes_into_pico_db_config() -> traft::Result<Response> {
    replace_global_parameter(
        system_parameter_name!(jwt_auth_token_lifetime),
        &DEFAULT_JWT_AUTH_TOKEN_LIFETIME,
    )?;
    replace_global_parameter(
        system_parameter_name!(jwt_refresh_token_lifetime),
        &DEFAULT_JWT_REFRESH_TOKEN_LIFETIME,
    )?;

    Ok(Response {})
}

fn update_governor_common_rpc_timeout_in_pico_db_config() -> traft::Result<Response> {
    // Historical default we are migrating away from. _pico_db_config stores only
    // the value, not whether it was left at the default or set explicitly, so we
    // key off the value alone: a cluster still holding the old default exactly is
    // moved to the new one. This preserves any value tuned to something other than
    // 3.0. The one case it cannot preserve is an operator who set exactly 3.0,
    // which is indistinguishable from an untouched cluster and is also moved to 7.0.
    const PREVIOUS_DEFAULT_GOVERNOR_COMMON_RPC_TIMEOUT: f64 = 3.0;

    let node = traft::node::global()?;
    let current: Option<f64> = node.storage.db_config.get(
        system_parameter_name!(governor_common_rpc_timeout),
        DbConfig::GLOBAL_SCOPE,
    )?;
    if current == Some(PREVIOUS_DEFAULT_GOVERNOR_COMMON_RPC_TIMEOUT) {
        replace_global_parameter(
            system_parameter_name!(governor_common_rpc_timeout),
            &DEFAULT_GOVERNOR_COMMON_RPC_TIMEOUT,
        )?;
    }

    Ok(Response {})
}

/// Returns `true` if this instance is the writable master of its replicaset,
/// so it must run a script which changes the Tarantool schema. The governor
/// invokes the scripts on every instance, and replicas receive the schema
/// changes from their master.
///
/// Returns ER_READONLY if this instance is the designated master but it's not
/// writable yet, for example while it's being promoted in an election. The
/// governor retries the operation then. Skipping the script would leave the
/// whole replicaset without the change.
///
/// An instance which runs elections is read-only until it owns the synchro
/// queue, that is until the synchro quorum confirms its PROMOTE, see
/// [`promote`]. The exception is a queue which had no owner: then the elected
/// instance is writable before its PROMOTE is written, but a write to the
/// synchronous system spaces fails with ER_SYNC_QUEUE_UNCLAIMED. So until it
/// owns the queue it's not writable yet either.
///
/// The queue has no owner in a replicaset of a tier which was async before the
/// cluster reached [`ELECTIONS_ON_EVERY_TIER_SINCE`]: the governor made its
/// master writable without a PROMOTE. So the first master elected there after
/// the upgrade is in this state until its PROMOTE is written, and the upgrade
/// operations, e.g. [`alter_system_spaces_is_sync`], may run right then.
///
/// [`promote`]: crate::sync_replication::promote
/// [`ELECTIONS_ON_EVERY_TIER_SINCE`]: crate::sync_replication::ELECTIONS_ON_EVERY_TIER_SINCE
fn must_run_on_master() -> traft::Result<bool> {
    let node = traft::node::global()?;
    let writable = !node.is_readonly();
    if writable && (!elections_enabled() || box_owns_synchro_queue()) {
        return Ok(true);
    }

    if !writable {
        let my_name = node.catalog_cache.my_instance_name();
        let topology_ref = node.catalog_cache.get();
        let replicaset = topology_ref.this_replicaset();
        if replicaset.current_master_name != my_name && replicaset.target_master_name != my_name {
            return Ok(false);
        }
    }

    let e = BoxError::new(
        TarantoolErrorCode::Readonly,
        "the replicaset master is not writable yet",
    );
    Err(e.into())
}

fn execute_drop_obsolete_procedures() -> traft::Result<Response> {
    if !must_run_on_master()? {
        return Ok(Response {});
    }

    // Keeps the error code, so that ER_READONLY is retried, see
    // `must_run_on_master`.
    exec_lua_keeping_box_error(
        r#"
        local obsolete = {
            '.proc_cas',
            '.proc_runtime_info',
            '.proc_enable_all_plugins',
            '.proc_update_instance',
            'to_char',
            'to_date',
            'json_extract_path',
        }
        for _, name in ipairs(obsolete) do
            box.schema.func.drop(name, {if_exists = true})
        end
        "#,
    )?;
    Ok(Response {})
}

fn execute_drop_pgproto_test_procedures() -> traft::Result<Response> {
    let node = traft::node::global()?;
    // Replicas receive the schema changes from their writable replicaset master.
    if node.is_readonly() {
        return Ok(Response {});
    }

    let lua = tarantool::lua_state();
    lua.exec(
        r#"
        local names = {
            'pg_bind',
            'pg_close_stmt',
            'pg_close_portal',
            'pg_describe_stmt',
            'pg_describe_portal',
            'pg_execute',
            'pg_parse',
            'pg_statements',
            'pg_portals',
            'pg_close_client_stmts',
            'pg_close_client_portals',
        }
        for _, name in ipairs(names) do
            box.schema.func.drop('pico.' .. name, {if_exists = true})
            box.schema.func.drop('.proc_' .. name, {if_exists = true})
        end
        "#,
    )?;
    Ok(Response {})
}

fn actualize_system_table_format<T: SystemTable>() -> traft::Result<()> {
    let node = traft::node::global()?;
    let is_master = must_run_on_master()?;

    let table_id = T::TABLE_ID;
    let table_name = T::TABLE_NAME;
    let expected_format = T::format();

    // Idempotency check.
    let res = node
        .storage
        .pico_table
        .get(table_id)
        .expect("storage shouldn't fail");
    let Some(table_def) = res else {
        return Err(traft::error::Error::other(format!(
            "failed looking up info about table {table_name}",
        )));
    };

    if table_def.format == expected_format {
        tlog!(Info, "no need to alter {table_name}; this was already done",);
        return Ok(());
    }

    // We cannot perform all operations in a single transaction
    // because Tarantool prohibits space format check within multi-statement transaction.
    if is_master {
        transaction::transaction(|| ddl_change_format_on_master(table_id, &expected_format))?;
    }

    let res = transaction::transaction_force_async(|| -> traft::Result<()> {
        let rename_mapping = traft::op::RenameMappingBuilder::new().build();
        node.storage
            .pico_table
            .update_format(
                table_id,
                &expected_format,
                &rename_mapping,
                &node.catalog_cache,
            )
            .expect("storage shouldn't fail");

        crate::error_injection!("FAIL_SYSTEM_TABLE_FORMAT_UPDATE" => return Err(traft::error::Error::other("injected error")));
        Ok(())
    });
    if res.is_err() {
        // The catalog cache got the new format, the table rolled back.
        node.catalog_cache.full_reload(&node.storage)?;
    }
    res?;

    Ok(())
}

fn execute_create_lua_procs() -> traft::Result<Response> {
    if !must_run_on_master()? {
        return Ok(Response {});
    }
    // Keeps the error code, so that ER_READONLY is retried, see
    // `must_run_on_master`.
    exec_lua_keeping_box_error(r#" require('sbroad.builtins').create_functions() "#)?;
    Ok(Response {})
}

fn alter_system_spaces_is_sync() -> traft::Result<Response> {
    // The catalog is upgraded once every instance runs this version, so every
    // tier runs elections by now, see `ELECTIONS_ON_EVERY_TIER_SINCE`. The
    // master owns the synchro queue once it's writable.
    if !must_run_on_master()? {
        return Ok(Response {});
    }

    crate::sync_replication::make_system_spaces_sync()?;
    Ok(Response {})
}

#[cfg(feature = "error_injection")]
mod tests {
    use super::*;
    use crate::traft::op::RenameMappingBuilder;

    #[::tarantool::test]
    fn failed_format_update_reloads_catalog_cache() {
        let node = traft::node::Node::for_tests();
        // `_pico_tier` as in an older catalog version.
        let mut old_format = Tiers::format();
        old_format.pop();
        let renames = RenameMappingBuilder::new().build();
        let id = Tiers::TABLE_ID;
        let cache = &node.catalog_cache;
        (node.storage.pico_table)
            .update_format(id, &old_format, &renames, cache)
            .unwrap();

        crate::error_injection::enable("FAIL_SYSTEM_TABLE_FORMAT_UPDATE", "1");
        let res = actualize_system_table_format::<Tiers>();
        crate::error_injection::disable("FAIL_SYSTEM_TABLE_FORMAT_UPDATE");

        // The table rolled back the new format, and so did the cache.
        assert!(res.is_err());
        assert_eq!(cache.get().table(id).unwrap().format, old_format);
        assert_eq!(cache.find_mismatch(&node.storage).unwrap(), None);
    }
}
