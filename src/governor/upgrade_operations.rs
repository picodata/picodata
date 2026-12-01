use crate::catalog::pico_bucket::PicoBucket;
use crate::catalog::pico_resharding_state::PicoReshardingState;
use crate::catalog::pico_table::PicoTable;
use crate::config::DEFAULT_EXPERIMENTAL_SHARDING_IMPLEMENTATION;
use crate::config::DEFAULT_REPLICATION_MODE;
use crate::storage::schema::ddl_change_format_on_master;
use crate::storage::{Instances, Replicasets, SystemTable, Tiers};
use crate::tier::DEFAULT_TIER;
use crate::traft;
use crate::{system_parameter_name, tlog};
use std::rc::Rc;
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
        &[
            // introduced in 26.2.1 with no migration https://git.picodata.io/core/picodata/-/work_items/3175
            ("proc_name", "proc_replication_promote"),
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
            // Which raft state must survive a host crash.
            // The block is unreleased, so it may still grow.
            ("sql", "ALTER SYSTEM RESET raft_wal_mode"),
        ]
    ),
];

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
    let topology_cache_ref = node.topology_cache.get();
    let mut default_tier_name = topology_cache_ref
        .tier_by_name(DEFAULT_TIER)
        .ok()
        .map(|t| &t.name);
    if default_tier_name.is_none() && topology_cache_ref.all_tiers().count() == 1 {
        default_tier_name = Some(&topology_cache_ref.this_tier().name);
    }
    if let Some(name) = default_tier_name {
        tlog!(Info, "successfully determined the default tier: `{name}`");
    } else {
        return Err(traft::error::Error::other(
            "cannot determine the default tier while altering _pico_tier",
        ));
    };
    drop(topology_cache_ref);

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

fn insert_experimental_sharding_implementation_into_pico_db_config() -> traft::Result<Response> {
    let node = traft::node::global()?;

    // For each tier insert a tuple
    // `("experimental_sharding_implementation", tier.name, false)` into
    // _pico_db_config
    transaction::transaction_force_async(|| -> traft::Result<()> {
        let topology_ref = node.topology_cache.get();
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
        let topology_ref = node.topology_cache.get();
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
    transaction::transaction(|| -> traft::Result<()> {
        let topology = node.topology_cache.get();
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

fn actualize_system_table_format<T: SystemTable>() -> traft::Result<()> {
    let node = traft::node::global()?;
    let is_master = !node.is_readonly();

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

    transaction::transaction_force_async(|| -> traft::Result<()> {
        let rename_mapping = traft::op::RenameMappingBuilder::new().build();
        node.storage
            .pico_table
            .update_format(table_id, &expected_format, &rename_mapping)
            .expect("storage shouldn't fail");

        Ok(())
    })?;

    Ok(())
}

fn execute_create_lua_procs() -> traft::Result<Response> {
    let node = traft::node::global()?;
    let is_master = !node.is_readonly();
    if !is_master {
        return Ok(Response {});
    }
    let lua = tarantool::lua_state();
    lua.exec(r#" require('sbroad.builtins').create_functions() "#)?;
    Ok(Response {})
}
