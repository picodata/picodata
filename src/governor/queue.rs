use crate::cas;
use crate::catalog::governor_queue::{
    GovernorOpFormat, GovernorOpKind, GovernorOpStatus, GovernorOperationDef, GovernorQueue,
};
use crate::column_name;
use crate::governor::{
    upgrade_operations::CATALOG_UPGRADE_LIST, FinishCatalogUpgrade, InsertUpgradeOperation, Plan,
    RunExecScriptOperationStep, RunProcNameOperationStep, RunSqlOperationStep,
};
use crate::rpc;
use crate::schema::ADMIN_ID;
use crate::storage::{Properties, PropertyName, SystemTable};
use crate::tlog;
use crate::topology_cache::TopologyCacheRef;
use crate::traft::op::{Dml, Op};
use crate::traft::{RaftIndex, Result};
use crate::version::Version;
use smol_str::SmolStr;
use std::str::FromStr;
use std::time::Duration;
use tarantool::space::UpdateOps;

const MIN_PICODATA_VERSION_WITH_G_QUEUE: Version = Version::new_clean(25, 3, 0);

/// Handles operations from `_pico_governor_queue` table.
pub(super) fn handle_governor_queue<'i>(
    topology_ref: &TopologyCacheRef,
    governor_operations: &'i [GovernorOperationDef],
    global_cluster_version: &str,
    pending_catalog_version: Option<SmolStr>,
    current_catalog_version: SmolStr,
    applied: RaftIndex,
    sync_timeout: Duration,
) -> Result<Option<Plan<'i>>> {
    // check cluster version
    let global_cluster_version = Version::try_from(global_cluster_version)
        .expect("got from system table, should be already verified");
    if global_cluster_version
        .cmp_up_to_patch(&MIN_PICODATA_VERSION_WITH_G_QUEUE)
        .is_lt()
    {
        tlog!(
            Debug,
            "governor operations are available since version {} only",
            MIN_PICODATA_VERSION_WITH_G_QUEUE
        );
        return Ok(None);
    }

    // check if we have failed operations
    if let Some(failed) = governor_operations
        .iter()
        .find(|op| op.status == GovernorOpStatus::Failed)
    {
        tlog!(
            Error,
            "governor operation with id {} failed, stop to apply operations",
            failed.id
        );
        return Ok(None);
    }

    // check if we have pending system catalog upgrade
    if let Some(pending_catalog_version) = pending_catalog_version {
        return handle_catalog_upgrade(
            topology_ref,
            governor_operations,
            pending_catalog_version,
            current_catalog_version,
            applied,
            sync_timeout,
        );
    }

    // other (non-upgrade) operations
    if let Some(next_op) = governor_operations
        .iter()
        .find(|op| op.status == GovernorOpStatus::Pending && op.kind != GovernorOpKind::Upgrade)
    {
        return run_governor_operation(topology_ref, next_op, applied, sync_timeout);
    }

    Ok(None)
}

/// Handles system catalog upgrade to version `pending_catalog_version`.
fn handle_catalog_upgrade<'i>(
    topology_ref: &TopologyCacheRef,
    governor_operations: &'i [GovernorOperationDef],
    pending_catalog_version: SmolStr,
    current_catalog_version: SmolStr,
    applied: RaftIndex,
    sync_timeout: Duration,
) -> Result<Option<Plan<'i>>> {
    tlog!(
        Info,
        "there is a pending system catalog upgrade to version {}",
        pending_catalog_version,
    );

    let versions_for_upgrade =
        get_versions_for_upgrade(&current_catalog_version, &pending_catalog_version);

    // count system catalog upgrade operations
    let mut pending_upgrade_operation = None;
    for operation in governor_operations
        .iter()
        .filter(|op| versions_for_upgrade.contains(&op.batch_id.as_str()))
    {
        if operation.status == GovernorOpStatus::Pending {
            pending_upgrade_operation = Some(operation);
            break;
        }
    }

    // Insert the operations of the batches which have none in
    // `_pico_governor_queue`. The check is per batch: operations under a
    // name do not tell which release has run that block. If they are
    // ours, our block has already run or is part-way through an
    // interrupted upgrade, and ours must not be inserted a second time.
    // If they are another line's namesake (the lists of 26.1.3-26.1.6 end
    // with a block named "26.2.1", a quirk fixed in the 26.1.7 block),
    // our block has not run, but does not have to: the "26.2.2" block
    // carries the missing "26.2.1" operations for this case (see its
    // comment in `upgrade_operations.rs`).
    let batches_to_insert = batches_without_operations(governor_operations, &versions_for_upgrade);
    if !batches_to_insert.is_empty() {
        let insert_ops_plan = insert_catalog_upgrade_operations(
            governor_operations,
            &pending_catalog_version,
            batches_to_insert,
            applied,
        )?;
        if insert_ops_plan.is_some() {
            return Ok(insert_ops_plan);
        }
    }

    // check if we have at least one pending upgrade operation
    // run it in such case
    if let Some(next_op) = pending_upgrade_operation {
        return run_governor_operation(topology_ref, next_op, applied, sync_timeout);
    }

    // we have all upgrade operations completed here
    finish_catalog_upgrade(&pending_catalog_version, applied)
}

/// Runs operation from `_pico_governor_queue` table.
///
/// Returns one of governor's plans to run the operation.
fn run_governor_operation<'i>(
    topology_ref: &TopologyCacheRef,
    op: &'i GovernorOperationDef,
    applied: RaftIndex,
    sync_timeout: Duration,
) -> Result<Option<Plan<'i>>> {
    tlog!(Info, "next governor operation to apply: {}", op);
    let cas_on_success = make_change_status_cas(op.id, applied, false, None)?;
    match op.op_format {
        GovernorOpFormat::Sql => Ok(Some(
            RunSqlOperationStep {
                operation_id: op.id,
                query: &op.op,
                cas_on_success,
            }
            .into(),
        )),
        GovernorOpFormat::ProcName => {
            let rpc = rpc::ddl_apply::Request {
                term: cas_on_success.predicate.term,
                applied,
                timeout: sync_timeout,
            };
            let targets = rpc::replicasets_masters(topology_ref);
            Ok(Some(
                RunProcNameOperationStep {
                    operation_id: op.id,
                    proc_name: &op.op,
                    targets,
                    rpc,
                    cas_on_success,
                }
                .into(),
            ))
        }
        GovernorOpFormat::ExecScript => {
            let rpc = super::upgrade_operations::Request {
                script_name: op.op.clone(),
            };
            let targets: Vec<_> = topology_ref
                .all_instances()
                // FIXME: this is probably wrong, if instance temporarily goes
                // Offline during upgrade, we should wait until it returns,
                // otherwise it will remain in a non-upgraded state
                .filter(|i| i.may_respond())
                .map(|i| i.name.clone())
                .collect();
            Ok(Some(
                RunExecScriptOperationStep {
                    operation_id: op.id,
                    script_name: &op.op,
                    targets,
                    rpc,
                    cas_on_success,
                }
                .into(),
            ))
        }
    }
}

/// Inserts system catalog upgrade operations into `_pico_governor_queue` table.
/// The operations are taken from [`CATALOG_UPGRADE_LIST`] static variable.
///
/// Returns [`InsertUpgradeOperation`] plan if there are upgrade operations to insert.
/// Returns [`None`] if there are no upgrade operations to insert.
fn insert_catalog_upgrade_operations<'i>(
    governor_operations: &'i [GovernorOperationDef],
    pending_catalog_version: &str,
    versions_for_upgrade: Vec<&'static str>,
    applied: RaftIndex,
) -> Result<Option<Plan<'i>>> {
    tlog!(
        Info,
        "insert governor operations for system catalog upgrade to version {pending_catalog_version}",
    );

    let dmls = get_insert_dmls(governor_operations, versions_for_upgrade)?;
    if dmls.is_empty() {
        tlog!(
            Warning,
            "no governor operations to insert for the system catalog upgrade to version {pending_catalog_version}",
        );
        return Ok(None);
    }

    let op = Op::single_dml_or_batch(dmls);
    let predicate = cas::Predicate::new(applied, []);
    let cas = cas::Request::new(op, predicate, ADMIN_ID)?;

    Ok(Some(InsertUpgradeOperation { cas }.into()))
}

fn get_insert_dmls(
    governor_operations: &[GovernorOperationDef],
    versions_for_upgrade: Vec<&'static str>,
) -> Result<Vec<Dml>> {
    let upgrade_operations: Vec<_> = CATALOG_UPGRADE_LIST
        .iter()
        .filter(|u| versions_for_upgrade.contains(&u.0))
        .collect();
    let last_operation_id = governor_operations.last().map(|op| op.id).unwrap_or(0);

    let mut dmls = Vec::with_capacity(versions_for_upgrade.len());
    for (op_version, ops) in upgrade_operations {
        for (op_format, op) in *ops {
            let insert_def = GovernorOperationDef::new_upgrade(
                op_version,
                last_operation_id + 1 + dmls.len() as u64,
                op,
                GovernorOpFormat::from_str(op_format)
                    .expect("got from constant, converting to GovernorOpFormat should never fail"),
            );
            let dml = Dml::replace(GovernorQueue::TABLE_ID, &insert_def, ADMIN_ID)?;
            dmls.push(dml);
        }
    }

    Ok(dmls)
}

// The block list is a property of the binary and is not stored in the
// cluster: after an upgrade the leader sees only its own list, and the
// recorded catalog version is the only thing telling it where the cluster
// stopped. Block names form one sequence shared by all release lines, so a
// cluster may arrive with a name which belongs to another line's list (a
// 26.1.7 cluster carries "26.1.7", which no block of the 26.2 list has).
fn get_versions_for_upgrade(current_version: &str, target_version: &str) -> Vec<&'static str> {
    let start = match CATALOG_UPGRADE_LIST
        .iter()
        .position(|u| u.0 == current_version)
    {
        // The named block has already run, resume after it.
        Some(position) => position + 1,
        None => {
            let recorded = crate::version::Version::try_from(current_version).ok();
            CATALOG_UPGRADE_LIST
                .iter()
                .position(|u| {
                    matches!((&recorded, crate::version::Version::try_from(u.0)),
                        (Some(recorded), Ok(block))
                            if recorded.cmp_up_to_patch(&block) == std::cmp::Ordering::Less)
                })
                // Nothing sorts above the recorded name (or it is not a
                // version at all): an unsupported downgrade. Keep the old
                // behavior and fail loudly on the operations instead of
                // finishing the upgrade silently.
                .unwrap_or(1)
        }
    };
    let end = CATALOG_UPGRADE_LIST
        .iter()
        .position(|u| u.0 == target_version)
        .expect("target version should exist in CATALOG_UPGRADE_LIST");
    CATALOG_UPGRADE_LIST[start..end + 1]
        .iter()
        .map(|u| u.0)
        .collect()
}

/// Returns the names from `versions_for_upgrade` for which
/// `_pico_governor_queue` holds no operations at all.
fn batches_without_operations<'a>(
    governor_operations: &[GovernorOperationDef],
    versions_for_upgrade: &[&'a str],
) -> Vec<&'a str> {
    let queued_batches: std::collections::HashSet<&str> = governor_operations
        .iter()
        .map(|op| op.batch_id.as_str())
        .collect();
    versions_for_upgrade
        .iter()
        .copied()
        .filter(|batch| !queued_batches.contains(batch))
        .collect()
}

/// Finishes system catalog upgrade:
/// - remove `pending_catalog_version` from `_pico_property``
/// - update `system_catalog_version` in `_pico_property`.
///
/// Returns `FinishCatalogUpgrade` plan.
fn finish_catalog_upgrade<'i>(
    pending_catalog_version: &str,
    applied: RaftIndex,
) -> Result<Option<Plan<'i>>> {
    tlog!(
        Info,
        "all upgrade operations are done successfully, need to update system_catalog_version"
    );
    let ops = vec![
        Dml::delete(
            Properties::TABLE_ID,
            &[PropertyName::PendingCatalogVersion],
            ADMIN_ID,
            None,
        )?,
        Dml::replace(
            Properties::TABLE_ID,
            &(PropertyName::SystemCatalogVersion, pending_catalog_version),
            ADMIN_ID,
        )?,
    ];
    let op = Op::BatchDml { ops };
    let predicate = cas::Predicate::new(applied, []);
    let cas = cas::Request::new(op, predicate, ADMIN_ID)?;

    Ok(Some(FinishCatalogUpgrade { cas }.into()))
}

pub fn make_change_status_cas(
    operation_id: u64,
    applied: RaftIndex,
    is_error: bool,
    error_message: Option<String>,
) -> Result<cas::Request> {
    let mut ops = UpdateOps::new();
    let status = if is_error {
        GovernorOpStatus::Failed
    } else {
        GovernorOpStatus::Done
    };
    ops.assign(column_name!(GovernorOperationDef, status), status)?;
    if let Some(message) = error_message {
        ops.assign(
            column_name!(GovernorOperationDef, status_description),
            message,
        )?;
    }

    let dml = Dml::update(GovernorQueue::TABLE_ID, &[operation_id], ops, ADMIN_ID)?;
    let predicate = cas::Predicate::new(applied, vec![]);
    let cas = cas::Request::new(dml, predicate, ADMIN_ID)?;

    Ok(cas)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tarantool::tuple::Decode;

    /// Tests that getting dmls for insertion from [`CATALOG_UPGRADE_LIST`] is correct.
    #[test]
    fn test_insert_dmls() {
        let dmls = get_insert_dmls(&[], vec!["25.5.1", "25.5.2"]).unwrap();
        assert_eq!(dmls.len(), 13);

        let mut ids_set = std::collections::HashSet::new();
        for dml in dmls {
            match dml {
                Dml::Replace { tuple, .. } => {
                    let op = GovernorOperationDef::decode(tuple.as_ref()).unwrap();
                    ids_set.insert(op.id);
                }
                _ => panic!("incorrect operation type"),
            }
        }
        assert_eq!(ids_set.len(), 13);
        assert_eq!(ids_set.iter().min(), Some(1).as_ref());
        assert_eq!(ids_set.iter().max(), Some(13).as_ref());

        let governor_op = GovernorOperationDef {
            id: 42,
            ..GovernorOperationDef::default()
        };
        let dmls = get_insert_dmls(&[governor_op], vec!["25.5.1", "25.5.2", "25.5.3"]).unwrap();
        assert_eq!(dmls.len(), 17);

        ids_set.clear();
        for dml in dmls {
            match dml {
                Dml::Replace { tuple, .. } => {
                    let op = GovernorOperationDef::decode(tuple.as_ref()).unwrap();
                    ids_set.insert(op.id);
                }
                _ => panic!("incorrect operation type"),
            }
        }
        assert_eq!(ids_set.len(), 17);
        assert_eq!(ids_set.iter().min(), Some(43).as_ref());
        assert_eq!(ids_set.iter().max(), Some(59).as_ref());
    }

    #[test]
    fn test_get_versions_for_upgrade() {
        // A name found in the list resumes after it, as before.
        assert_eq!(get_versions_for_upgrade("26.2.1", "26.2.2"), ["26.2.2"]);
        assert_eq!(
            get_versions_for_upgrade("26.1.1", "26.2.2"),
            ["26.2.1", "26.2.2"]
        );
        // A 26.1.7 cluster carries a name which the 26.2 list has no block
        // for: the version-order rule resumes at the first block sorting
        // above the recorded name.
        assert_eq!(
            get_versions_for_upgrade("26.1.7", "26.2.2"),
            ["26.2.1", "26.2.2"]
        );
        // A name above every block, and a name which is not a version at
        // all, keep the old behavior: everything from the second block, so
        // an unsupported downgrade fails loudly on the operations instead
        // of finishing the upgrade silently.
        let from_second_block: Vec<&str> = CATALOG_UPGRADE_LIST[1..].iter().map(|u| u.0).collect();
        assert_eq!(
            get_versions_for_upgrade("99.0.0", "26.2.2"),
            from_second_block
        );
        assert_eq!(
            get_versions_for_upgrade("bogus", "26.2.2"),
            from_second_block
        );
    }

    /// A cluster which has upgraded within the 26.1 line holds a finished
    /// operation of ITS block named "26.2.1" (a quirk fixed only in the
    /// 26.1.7 block). The name collision must not hide our own blocks from
    /// the insertion.
    #[test]
    fn test_batches_without_operations() {
        let mut done_26_1_op = GovernorOperationDef::new_upgrade(
            "26.2.1",
            1,
            "proc_raft_transfer_leader",
            GovernorOpFormat::ProcName,
        );
        done_26_1_op.status = GovernorOpStatus::Done;

        assert_eq!(
            batches_without_operations(&[done_26_1_op.clone()], &["26.2.1", "26.2.2"]),
            ["26.2.2"]
        );
        // An empty queue inserts everything.
        assert_eq!(
            batches_without_operations(&[], &["26.2.1", "26.2.2"]),
            ["26.2.1", "26.2.2"]
        );
        // Finished operations of a batch outside the range do not satisfy
        // ours either.
        let mut done_other_op = GovernorOperationDef::new_upgrade(
            "26.1.7",
            2,
            "CREATE TABLE t (id INT PRIMARY KEY) DISTRIBUTED GLOBALLY",
            GovernorOpFormat::Sql,
        );
        done_other_op.status = GovernorOpStatus::Done;
        assert_eq!(
            batches_without_operations(&[done_other_op], &["26.2.1", "26.2.2"]),
            ["26.2.1", "26.2.2"]
        );
    }
}
