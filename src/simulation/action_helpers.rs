use crate::catalog::pico_bucket::BucketIdRange;
use crate::catalog::pico_bucket::BucketState;
use crate::column_name;
use crate::instance::InstanceName;
use crate::replicaset::Replicaset;
use crate::resharder::action::ReshardingActionKind;
use crate::resharder::bucket_version::make_version_bump_dml;
use crate::resharder::ReshardingStatus;
use crate::rpc::RequestArgs;
use crate::simulation::action::PretendAction;
use crate::simulation::cluster::PretendCluster;
use crate::simulation::engine::do_action;
use crate::simulation::engine::run_until;
use crate::simulation::engine::MAX_SAFE_ITERATIONS;
use crate::simulation::fiber::is_wait_satisfiable;
use crate::simulation::fiber::FiberState;
use crate::simulation::fiber::PretendFiber;
use crate::simulation::platform::Platform;
use crate::simulation::raft::CasOutcomeSlot;
use crate::simulation::raft::PretendCasOutcome;
use crate::simulation::raft::PretendCasRequest;
use crate::simulation::rpc::RpcDelivery;
use crate::simulation::sharded_wal::apply_sharded_statement;
use crate::simulation::sharded_wal::commit_sharded_entry;
use crate::simulation::sharded_wal::ShardedEntry;
use crate::storage::Replicasets;
use crate::storage::SystemTable;
use crate::traft::op::Dml;
use crate::vshard::VshardBucketRecord;
use crate::vshard::VshardBucketState;
use crate::Result;
use ::tarantool::fiber;
use ::tarantool::space::UpdateOps;
use std::cell::Cell;
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

pub fn crash_instance(cluster: &PretendCluster, instance_name: &str) {
    do_action(
        cluster,
        PretendAction::CrashInstance {
            instance: instance_name.into(),
        },
    );
}

pub fn restart_instance(cluster: &PretendCluster, instance_name: &str) {
    do_action(
        cluster,
        PretendAction::RestartInstance {
            instance: instance_name.into(),
        },
    );
    cluster.run_to_next_park();
}

pub fn commit_governor_dmls(cluster: &PretendCluster, what: &str, dmls: Vec<Dml>) {
    assert_eq!(
        cluster.cas_fault_probability.get(),
        0.0,
        "{what} would be proposed into a CAS-faulting run, where a single \
         attempt isn't enough — commit governor decisions with the knob off",
    );

    // The proposal has to be the head of the outbox, since that's the one
    // `ResolveCasRequest` decides — a decision resolved behind somebody
    // else's proposal is not the one this asked for.
    let leader = cluster.most_applied_instance();
    assert_eq!(leader.applied_index.get(), cluster.raft_log.last_index());
    assert!(
        leader.cas_outbox.borrow().is_empty(),
        "[{}] stands in for the leader, so it must be free to propose {what}, \
         but it has a proposal of its own outstanding",
        leader.name,
    );

    let outcome: CasOutcomeSlot = Rc::new(Cell::new(None));
    leader.cas_outbox.borrow_mut().push_back(PretendCasRequest {
        index: leader.applied_index.get(),
        dmls,
        outcome: outcome.clone(),
    });

    do_action(
        cluster,
        PretendAction::ResolveCasRequest {
            instance: leader.name.clone(),
            outcome: None,
        },
    );

    // Must land in a single attempt.
    let decided = outcome.get().expect("just resolved");

    assert!(
        matches!(decided, PretendCasOutcome::Committed { .. }),
        "{what} got {decided:?} instead of committing; trace: {:#?}",
        cluster.trace.borrow(),
    );
}

/// World action: proposes the DML batch a real governor's promotion would
/// eventually produce for `replicaset`, and sees it through to committed
/// by CAS. Uses [`PretendCluster::most_applied_instance`] as a leader stand-in.
///
/// Proposed and resolved before this returns, in one attempt which must
/// commit.
// TODO: we should model topology changes as distinct actions
// see also <https://git.picodata.io/core/picodata/-/work_items/3144>
pub fn commit_master_switchover(cluster: &PretendCluster, replicaset_name: &str, new_master: &str) {
    let replicaset = {
        let most_applied = cluster.most_applied_instance();
        let topology_ref = most_applied.topology.get();
        topology_ref
            .replicaset_by_name(replicaset_name)
            .expect("must exist")
            .clone()
    };
    let new_master_name: InstanceName = new_master.into();

    // No *transaction* may span the flip either: an in-progress WAL write
    // can't be aborted, so a demoted master holding one would land it
    // after the flip, on top of whatever the new master wrote meanwhile.
    // That is a real production race, and one these tests pin as out of
    // scope.
    // FIXME we actually want to check what happens without this
    settle_pending_writes(cluster, &replicaset.current_master_name);
    for name in cluster.instance_names() {
        if cluster.instance(&name).topology.my_replicaset_name() == &*replicaset.name {
            catch_up_on_sharded_wal(cluster, &name);
        }
    }

    // The proposal has to be the head of the outbox.
    let leader = cluster.most_applied_instance();
    let topology_ref = leader.topology.get();

    let master_change_counter = topology_ref
        .replicaset_by_name(&replicaset.name)
        .expect("must exist")
        .master_change_counter;

    drop(topology_ref);

    commit_governor_dmls(
        cluster,
        &format!("the promotion of {new_master_name}"),
        vec![Replicasets::dml_update(
            &[&*replicaset.name],
            UpdateOps::new()
                .into_assign(
                    column_name!(Replicaset, current_master_name),
                    new_master_name.clone(),
                )
                .expect("valid update op")
                .into_assign(
                    column_name!(Replicaset, target_master_name),
                    new_master_name.clone(),
                )
                .expect("valid update op")
                .into_assign(
                    column_name!(Replicaset, master_change_counter),
                    master_change_counter + 1,
                )
                .expect("valid update op"),
        )],
    );
}

/// World action: puts the transfer of bucket range `range` from `from_name` to
/// `to_name` into the state it is in right after the sender has handed over
/// the last chunk of the range's data: `_pico_bucket` says the range is "sent",
/// while the sender's `_bucket` still says "sending" and the receiver's says
/// "receiving". What's left of the transfer from there is its cleanup — the
/// receiver activating its copy, the sender collecting its own — which is the
/// resharder's job.
///
/// Gets there the way the transfer itself would, as far as the global and the
/// sharded state are concerned:
/// - the governor bumps both replicasets' `target_bucket_state_version`;
/// - both masters write their `_bucket` stamped with that version, which their
///   replicas get through the sharded replication stream;
/// - one global batch bumps both replicasets' `current_bucket_state_version`
///   and marks the range "sent".
///
/// Neither master holds the storage move lock afterwards, like after a
/// restart: taking it is part of what the loop is supposed to figure out.
pub fn commit_sent_bucket_range(
    cluster: &PretendCluster,
    tier_name: &str,
    from_name: &str,
    to_name: &str,
    range: BucketIdRange,
) {
    let replicaset_by_name = |name: &str| -> Replicaset {
        cluster
            .most_applied_instance()
            .topology
            .get()
            .replicaset_by_name(name)
            .expect("must exist")
            .clone()
    };

    let (from_replicaset, to_replicaset) =
        (replicaset_by_name(from_name), replicaset_by_name(to_name));
    commit_governor_dmls(
        cluster,
        &format!("the rebalance from {from_name} to {to_name}"),
        vec![
            Replicasets::dml_update(
                &[&from_replicaset.name],
                UpdateOps::new()
                    .into_assign(
                        column_name!(Replicaset, target_bucket_state_version),
                        from_replicaset.target_bucket_state_version + 1,
                    )
                    .expect("valid update op"),
            ),
            Replicasets::dml_update(
                &[&to_replicaset.name],
                UpdateOps::new()
                    .into_assign(
                        column_name!(Replicaset, target_bucket_state_version),
                        to_replicaset.target_bucket_state_version + 1,
                    )
                    .expect("valid update op"),
            ),
        ],
    );
    catch_up_on_raft_log(cluster);

    let (from_replicaset, to_replicaset) =
        (replicaset_by_name(from_name), replicaset_by_name(to_name));
    for (replicaset, state, peer) in [
        (&from_replicaset, VshardBucketState::Sending, &to_replicaset),
        (
            &to_replicaset,
            VshardBucketState::Receiving,
            &from_replicaset,
        ),
    ] {
        let master = cluster.instance(&replicaset.current_master_name);
        let entry = ShardedEntry::WriteBuckets {
            buckets: range
                .clone()
                .map(|bucket_id| VshardBucketRecord::new(bucket_id, state, Some(peer.uuid.clone())))
                .collect(),
            bucket_state_version: replicaset.target_bucket_state_version,
        };
        apply_sharded_statement(&master, &entry);
        commit_sharded_entry(&master, entry);
    }

    let mut bucket_ranges = cluster
        .most_applied_instance()
        .topology
        .get()
        .buckets_info(tier_name)
        .expect("tier must exist")
        .ranges
        .clone();
    let mut dmls = vec![];
    for replicaset in [&from_replicaset, &to_replicaset] {
        let (_, dml) = make_version_bump_dml(replicaset).expect("valid update op");
        dmls.push(dml);
    }
    // Through "sending", like the transfer itself.
    for state in [BucketState::Sending, BucketState::Sent] {
        bucket_ranges
            .change_range_state(
                &range,
                state,
                &from_replicaset.name.0,
                &to_replicaset.name.0,
                &mut dmls,
            )
            .expect("range must belong to the sender");
    }
    bucket_ranges
        .normalize_ranges(&mut dmls)
        .expect("ranges are valid");
    commit_governor_dmls(
        cluster,
        &format!("the transfer of {range:?} from {from_name} to {to_name}"),
        dmls,
    );
}

/// World action: explicitly drops `instance`'s first CAS request in the queue.
pub fn drop_next_cas_request(cluster: &PretendCluster, instance_name: &str) {
    let instance = cluster.instance(instance_name);
    do_action(
        cluster,
        PretendAction::ResolveCasRequest {
            instance: instance.name.clone(),
            outcome: Some(PretendCasOutcome::Dropped),
        },
    );
}

/// World action: times out the `instance`'s first CAS request in the queue.
pub fn timeout_cas_wait(cluster: &PretendCluster, instance_name: &str) {
    let instance = cluster.instance(instance_name);
    let fiber = instance.resharder_fiber();
    let state = fiber.state();
    assert!(
        matches!(state, FiberState::WaitCasOutcome { .. }),
        "[{instance_name}] isn't waiting on a CAS proposal, it's {state:?}"
    );
    do_action(
        cluster,
        PretendAction::TimeoutWait {
            fiber: fiber.id.clone(),
            state: state.snapshot(),
        },
    );
    cluster.run_to_next_park();
}

pub fn timeout_rpc_wait(cluster: &PretendCluster, instance_name: &str) {
    let instance = cluster.instance(instance_name);
    let fiber = instance.resharder_fiber();
    let state = fiber.state();
    assert!(
        matches!(state, FiberState::WaitRpcResponse { .. }),
        "[{instance_name}] isn't waiting on an RPC response, it's {state:?}"
    );
    do_action(
        cluster,
        PretendAction::TimeoutWait {
            fiber: fiber.id.clone(),
            state: state.snapshot(),
        },
    );
    cluster.run_to_next_park();
}

pub fn timeout_move_wait(cluster: &PretendCluster, instance_name: &str) {
    let instance = cluster.instance(instance_name);
    let fiber = instance.resharder_fiber();
    let state = fiber.state();
    assert!(
        matches!(state, FiberState::WaitStorageRefsDrained { .. }),
        "[{instance_name}] isn't waiting for storage refs to drain, it's {state:?}"
    );
    do_action(
        cluster,
        PretendAction::TimeoutWait {
            fiber: fiber.id.clone(),
            state: state.snapshot(),
        },
    );
    cluster.run_to_next_park();
}

/// Drives the scheduler until `instance` has a CAS proposal outstanding,
/// i.e. until there is something for [`drop_next_cas_request`] to
/// drop.
pub fn run_until_cas_request_is_outstanding(cluster: &PretendCluster, instance_name: &str) {
    let instance = cluster.instance(instance_name);
    run_until(
        cluster,
        || !instance.cas_outbox.borrow().is_empty(),
        &format!("simulation converged before instance {instance_name} proposed a CAS"),
    );
}

/// Drives the scheduler until instance's last_action is `target`.
pub fn run_until_last_action(
    cluster: &PretendCluster,
    instance_name: &str,
    target: ReshardingActionKind,
) {
    let instance = cluster.instance(instance_name);
    run_until(
        cluster,
        || {
            instance
                .loop_state
                .borrow()
                .last_action
                .is_some_and(|(last_action, _)| last_action == target)
        },
        &format!("simulation converged before instance {instance_name} reach action {target:?}"),
    );
}

/// Drives the scheduler until `instance`'s runner is parked on an RPC
/// response.
pub fn run_until_rpc_is_in_flight(cluster: &PretendCluster, instance_name: &str) {
    let instance = cluster.instance(instance_name);
    run_until(
        cluster,
        || {
            matches!(
                instance.resharder_fiber().state(),
                FiberState::WaitRpcResponse { .. }
            )
        },
        &format!("simulation converged before instance {instance_name} sent an RPC"),
    );
}

/// Drives the scheduler until `instance_name`'s loop is inside
/// `sched_move_start` waiting for the storage refs which are out to be
/// dropped.
pub fn run_until_move_waits_for_storage_refs(cluster: &PretendCluster, instance_name: &str) {
    let instance = cluster.instance(instance_name);
    run_until(
        cluster,
        || {
            matches!(
                instance.resharder_fiber().state(),
                FiberState::WaitStorageRefsDrained { .. }
            )
        },
        "simulation converged before a move queued up behind the storage ref",
    )
}

/// Applies the whole raft log to every instance in the cluster.
///
/// Doesn't wake anybody up.
pub fn catch_up_on_raft_log(cluster: &PretendCluster) {
    for instance in cluster.instances() {
        while instance.applied_index.get() < cluster.raft_log.last_index() {
            do_action(
                cluster,
                PretendAction::AdvanceGlobal {
                    instance: instance.name.clone(),
                    index: instance.applied_index.get() + 1,
                    dmls: None,
                },
            );
        }
    }
}

/// World action: the harness playing governor.
/// Mirrors `ResharderLoop::request_action` + `fiber::wakeup`.
pub fn request_resharding_status(
    cluster: &PretendCluster,
    instance_name: &str,
    status: ReshardingStatus,
) {
    let instance = cluster.instance(instance_name);
    do_action(
        cluster,
        PretendAction::RequestReshardingStatus {
            instance: instance.name.clone(),
            status,
        },
    );
    cluster.run_to_next_park();
}

/// World action: pauses/resumes one instance's sharded-replication
/// stream. See [`PretendInstance::sharded_replication_paused`](crate::simulation::instance::PretendInstance::sharded_replication_paused).
pub fn set_sharded_replication_paused(cluster: &PretendCluster, instance_name: &str, paused: bool) {
    let instance = cluster.instance(instance_name);
    do_action(
        cluster,
        PretendAction::SetShardedReplicationPaused {
            instance: instance.name.clone(),
            paused,
        },
    );
}

/// Catches `instance` up with its replicaset's sharded-replication WAL,
/// applying every entry it hasn't yet, in order.
pub fn catch_up_on_sharded_wal(cluster: &PretendCluster, instance_name: &str) {
    let instance = cluster.instance(instance_name);
    while instance.sharded_lsn.get() < instance.sharded_wal.len() {
        do_action(
            cluster,
            PretendAction::AdvanceSharded {
                instance: instance.name.clone(),
                lsn: instance.sharded_lsn.get() + 1,
                entry: None,
            },
        );
    }
}

/// Drives `instance` until nothing of its is mid-transaction: commits
/// whatever its WAL still holds and lets each writer run on to its next
/// park. What a switchover needs of the master it demotes, since a
/// transaction can't be made to span the flip.
pub fn settle_pending_writes(cluster: &PretendCluster, instance_name: &str) {
    let instance = cluster.instance(instance_name);
    for _ in 0..MAX_SAFE_ITERATIONS {
        let writing = instance
            .all_fibers()
            .into_iter()
            .find(|fiber| matches!(fiber.state(), FiberState::WaitWalWrite { .. }));
        let Some(fiber) = writing else {
            return;
        };
        let state = fiber.state();
        if is_wait_satisfiable(&instance, &state) {
            do_action(
                cluster,
                PretendAction::SatisfyWait {
                    fiber: fiber.id.clone(),
                    state: state.snapshot(),
                },
            );
            cluster.run_to_next_park();
        } else {
            // Not this fiber's turn yet: the head of the WAL belongs to
            // some other fiber of the same instance.
            do_action(
                cluster,
                PretendAction::CommitWalWrite {
                    instance: instance.name.clone(),
                    outcome: None,
                },
            );
        }
    }
    panic!(
        "simulation: [{instance_name}] never stopped writing; trace: {:#?}",
        cluster.trace.borrow(),
    );
}

/// World action: places (`on`) or releases a vshard ro ref on `bucket_id`
/// of `instance_name` — see [`PretendAction::BucketRefRo`].
pub fn bucket_ref_ro(cluster: &PretendCluster, instance_name: &str, bucket_id: u64, on: bool) {
    do_action(
        cluster,
        PretendAction::BucketRefRo {
            instance: instance_name.into(),
            bucket_id,
            on,
        },
    );
}

/// How many RPC requests have been delivered so far, from the trace.
pub fn rpc_deliveries(cluster: &PretendCluster) -> usize {
    cluster
        .trace
        .borrow()
        .iter()
        .filter(|action| {
            matches!(
                action,
                PretendAction::DeliverRpc {
                    outcome: Some(RpcDelivery::Delivered),
                    ..
                }
            )
        })
        .count()
}

/// Asserts that every bucket id in `1..=bucket_count` is owned, locally,
/// by exactly one *replicaset*, no bucket counted twice or zero times.
///
/// Only masters are counted: a replica holds a *copy* of its master's
/// buckets, which [`assert_converged`](crate::simulation::engine::assert_converged)
/// checks.
pub fn assert_bucket_partition(cluster: &PretendCluster, tier_name: &str, bucket_count: u64) {
    let mut all_ids: Vec<u64> = Vec::new();
    for instance in cluster.instances() {
        if !instance.is_master() {
            continue;
        }
        all_ids.extend(instance.local_buckets.borrow().keys().copied());
    }
    all_ids.sort_unstable();
    let expected: Vec<u64> = crate::simulation::sharding::full_range(bucket_count).collect();
    assert_eq!(
        all_ids,
        expected,
        "bucket ids must partition tier '{tier_name}''s full range exactly once each; trace: {:#?}",
        cluster.trace.borrow()
    );
}

/// World action: takes a vshard storage ref on `instance` by hand, the way
/// a test takes an ro ref — see [`PretendAction::RequestStorageRef`]. The
/// caller owes it a [`drop_storage_ref`]: a ref left out is a move nobody
/// can ever start.
pub fn request_storage_ref(cluster: &PretendCluster, instance_name: &str) {
    let instance = cluster.instance(instance_name);
    do_action(
        cluster,
        PretendAction::RequestStorageRef {
            instance: instance.name.clone(),
        },
    );
    cluster.run_to_next_park();
}

pub fn drop_storage_ref(cluster: &PretendCluster, instance_name: &str) {
    let instance = cluster.instance(instance_name);
    do_action(
        cluster,
        PretendAction::DropStorageRef {
            instance: instance.name.clone(),
        },
    );
    cluster.run_to_next_park();
}

/// World action: an RPC client on `from_name` which isn't the resharder
/// sends `request` to `to_name`, like a peer's master would. The client runs
/// in a fiber of its own, which the scheduler drives like any other, so the
/// response lands in the returned slot only once the scheduler has delivered
/// the request and the handler has answered it (or the wait timed out).
pub fn send_rpc<R>(
    cluster: &PretendCluster,
    from_name: &str,
    to_name: &str,
    proc_name: &'static str,
    request: R,
    timeout: Duration,
) -> RpcResponseSlot<R::Response>
where
    R: RequestArgs + 'static,
{
    let instance = cluster.instance(from_name);
    let fiber = Rc::new(PretendFiber::new(&instance, "pretend_rpc_client"));
    instance.register_fiber(fiber.clone());

    let response: RpcResponseSlot<R::Response> = Rc::new(RefCell::new(None));
    let response_copy = response.clone();
    let target = InstanceName::from(to_name);
    let fiber_copy = fiber.clone();
    let join_handle = fiber::Builder::new()
        .name(fiber.id.to_string())
        .func_async(async move {
            let res = instance.do_rpc(&target, proc_name, &request, timeout).await;
            *response_copy.borrow_mut() = Some(res);
            fiber.set_finished();
        })
        .start()
        .expect("starting a fiber shouldn't fail");
    fiber_copy.set_join_handle(join_handle);

    response
}

/// Where [`send_rpc`] puts the response, once there is one.
pub type RpcResponseSlot<T> = Rc<RefCell<Option<Result<T>>>>;

/// World action: `from_name`'s master writes `state` into its `_bucket` for
/// the whole `range` (which it's transferring to `to_name`), stamped with its
/// replicaset's `target_bucket_state_version`, which is returned. Like
/// [`commit_sent_bucket_range`] the write is committed right away, and the
/// replicas get it through the sharded replication stream. Catches up on the
/// raft log first, so the version is the one every instance agrees on.
pub fn commit_sender_bucket_state(
    cluster: &PretendCluster,
    from_name: &str,
    to_name: &str,
    range: BucketIdRange,
    state: VshardBucketState,
) -> u64 {
    catch_up_on_raft_log(cluster);
    let instance = cluster.most_applied_instance();
    let topology_ref = instance.topology.get();
    let from = topology_ref
        .replicaset_by_name(from_name)
        .expect("must exist")
        .clone();
    let to = topology_ref
        .replicaset_by_name(to_name)
        .expect("must exist")
        .clone();
    drop(topology_ref);

    let master = cluster.instance(&from.current_master_name);
    let entry = ShardedEntry::WriteBuckets {
        buckets: range
            .map(|bucket_id| VshardBucketRecord::new(bucket_id, state, Some(to.uuid.clone())))
            .collect(),
        bucket_state_version: from.target_bucket_state_version,
    };
    apply_sharded_statement(&master, &entry);
    commit_sharded_entry(&master, entry);

    from.target_bucket_state_version
}

/// World action: bumps `replicaset_name`'s bucket state version the way a
/// master does it (see [`make_version_bump_dml`]): catches up on the raft log,
/// commits the bump and applies it everywhere.
pub fn commit_bucket_state_version_bump(cluster: &PretendCluster, replicaset_name: &str) {
    catch_up_on_raft_log(cluster);
    let replicaset = cluster
        .most_applied_instance()
        .topology
        .get()
        .replicaset_by_name(replicaset_name)
        .expect("must exist")
        .clone();
    let (_, dml) = make_version_bump_dml(&replicaset).expect("valid update op");
    commit_governor_dmls(
        cluster,
        &format!("the bucket state version bump of {replicaset_name}"),
        vec![dml],
    );
    catch_up_on_raft_log(cluster);
}
