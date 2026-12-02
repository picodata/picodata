use crate::simulation::action::PretendAction;
use crate::simulation::catalog::apply_dml;
use crate::simulation::cluster::PretendCluster;
use crate::simulation::fiber::is_wait_satisfiable;
use crate::simulation::fiber::wake_fiber;
use crate::simulation::fiber::FiberState;
use crate::simulation::fiber::WaitOutcome;
use crate::simulation::instance::PretendInstance;
use crate::simulation::raft::resolve_cas_request;
use crate::simulation::raft::PretendCasOutcome;
use crate::simulation::rpc::spawn_rpc_handler;
use crate::simulation::rpc::RpcDelivery;
use crate::simulation::sharded_wal::apply_next_sharded_entry;
use crate::simulation::sharded_wal::commit_sharded_entry;
use crate::simulation::sharded_wal::undo_sharded_statement;
use crate::simulation::sharded_wal::WalOutcome;
use crate::simulation::sharding::is_governor_poke_enabled;
use crate::simulation::sharding::spawn_resharder_fiber;
use crate::simulation::vshard;
use crate::storage::space_by_id_unchecked;
use crate::tlog;
use crate::traft::error::Error;
use crate::vshard::VshardBucketState;
use rand::RngExt;
use std::collections::BTreeSet;
use tarantool::index::IteratorType;

////////////////////////////////////////////////////////////////////////////////
// do_action
////////////////////////////////////////////////////////////////////////////////

/// This is the main simulation engine function. Applies the `action` to the
/// `cluster` and records the action along with it's outcome (if any) to
/// [`PretendCluster::trace`].
///
/// This is the only place where actions must be applied and saved to trace.
///
/// The `action` should have been returned by [`determine_potential_actions`].
///
/// Some tests call this directly with ad-hoc actions, in this case they should
/// make sure not to violate the simulation invariants.
///
/// An action can have a pre-filled outcome slot
/// ([`PretendAction::ResolveCasRequest`], [`PretendAction::CommitWalWrite`],
/// etc.), which allows for fault injection.
///
/// This function should also check as many invariants as it can.
///
/// If the action wakes up a fiber, it will not be run automatically, a separate
/// call to [`PretendCluster::run_to_next_park`] is needed.
pub fn do_action(cluster: &PretendCluster, mut action: PretendAction) {
    // Invariant: all fibers must be parked while the engine performs an action.
    if let Some((_, fiber)) = cluster.running_fiber() {
        panic!(
            "simulation: {action:?} was applied while fiber {} was still running",
            fiber.id,
        );
    }

    // Perform the action
    match &mut action {
        PretendAction::AdvanceGlobal {
            instance,
            index,
            dmls,
        } => {
            let instance = cluster.instance(instance);

            assert_eq!(
                instance.applied_index.get() + 1,
                *index,
                "[{}] stale AdvanceGlobal",
                instance.name
            );
            assert!(dmls.is_none(), "must be set here");

            let entry = cluster
                .raft_log
                .entry(*index)
                .expect("checked non-empty by `enabled_actions`");
            for dml in &*entry.dmls {
                apply_dml(&instance, dml);
            }
            instance.applied_index.set(entry.index);
            *dmls = Some(entry.dmls);
        }

        PretendAction::AdvanceSharded {
            instance,
            lsn,
            entry,
        } => {
            let instance = cluster.instance(instance);
            assert_eq!(
                instance.sharded_lsn.get() + 1,
                *lsn,
                "[{}] stale AdvanceSharded",
                instance.name
            );
            assert!(entry.is_none(), "must be set here");
            let summary = apply_next_sharded_entry(&instance);
            *entry = Some(summary);
        }

        PretendAction::SatisfyWait {
            fiber: fiber_id,
            state,
        } => {
            let instance = cluster.instance(&fiber_id.instance);
            let fiber = cluster.find_fiber(&instance.name, fiber_id.id);
            assert_eq!(&fiber.id, fiber_id);
            assert_eq!(&fiber.state().snapshot(), state, "stale SatisfyWait");
            wake_fiber(cluster, &instance, &fiber, WaitOutcome::Ok);
        }

        PretendAction::TimeoutWait {
            fiber: fiber_id,
            state,
        } => {
            let instance = cluster.instance(&fiber_id.instance);
            let fiber = cluster.find_fiber(&instance.name, fiber_id.id);
            assert_eq!(&fiber.id, fiber_id);
            assert!(
                fiber.state().is_wait_timeoutable(),
                "simulation: {state:?} is not a Timeout-candidate"
            );
            cluster
                .timed_out_waits
                .borrow_mut()
                .insert(fiber.park_fingerprint());
            wake_fiber(cluster, &instance, &fiber, WaitOutcome::Timeout);
        }

        PretendAction::ResolveCasRequest { instance, outcome } => {
            // Enumerated with no outcome, which means "draw for it". A
            // test forcing the drop pre-fills the outcome it injects, and
            // nothing else may pre-fill this field.
            let should_drop = match outcome {
                None => cluster.should_drop_cas_request(),
                Some(PretendCasOutcome::Dropped) => true,
                Some(decided) => panic!(
                    "simulation: {decided:?} is the leader's verdict, not the test's to force"
                ),
            };

            *outcome = Some(resolve_cas_request(cluster, instance, should_drop));
        }

        PretendAction::CommitWalWrite { instance, outcome } => {
            assert!(
                outcome.is_none(),
                "simulation: a WAL write carries its outcome only once committed"
            );
            let instance = cluster.instance(instance);
            // The head, always: WAL entries persist in submission order,
            // so this is not a choice the scheduler gets to make.
            let write = instance
                .unstable_wal
                .borrow_mut()
                .pop_front()
                .expect("checked non-empty by `enabled_actions`");

            let decided = cluster.roll_wal_outcome();
            match decided {
                WalOutcome::Persisted => commit_sharded_entry(&instance, write.entry),
                WalOutcome::Failed => undo_sharded_statement(&instance, write.undo),
            }

            write.outcome.set(Some(decided));
            *outcome = Some(decided);
        }

        PretendAction::DeliverRpc {
            instance,
            proc_name,
            outcome,
        } => {
            assert!(
                outcome.is_none(),
                "simulation: an RPC carries its delivery only once delivered"
            );

            let instance = cluster.instance(instance);
            let rpc_request = instance
                .rpc_inbox
                .borrow_mut()
                .pop_front()
                .expect("checked non-empty by `enabled_actions`");
            assert_eq!(
                rpc_request.request.proc, *proc_name,
                "[{}] stale DeliverRpc",
                instance.name,
            );

            let decided = cluster.roll_rpc_delivery();
            match decided {
                RpcDelivery::Delivered => {
                    spawn_rpc_handler(&instance, rpc_request);
                }
                RpcDelivery::Dropped => {
                    rpc_request.request.on_result.handle(Err(Error::timeout()));
                }
            }

            *outcome = Some(decided);
        }

        PretendAction::RequestReshardingStatus { instance, status } => {
            let instance = cluster.instance(instance);
            instance.set_requested_resharding_status(*status);

            // A poke is `fiber::wakeup`, which only *resolves* the status watch.
            let loop_fiber = instance.resharder_fiber();
            if matches!(loop_fiber.state(), FiberState::WaitIdle) {
                wake_fiber(cluster, &instance, &loop_fiber, WaitOutcome::Ok);
            }
        }

        PretendAction::SetShardedReplicationPaused { instance, paused } => {
            cluster
                .instance(instance)
                .sharded_replication_paused
                .set(*paused);
        }

        PretendAction::CrashInstance { instance } => {
            let instance = cluster.instance(instance);
            instance.cancel_all_fibers();
            instance.lose_process_state();
        }

        PretendAction::RestartInstance { instance } => {
            let instance = cluster.instance(instance);
            assert!(
                instance.is_down(),
                "[{}] restarted without having crashed",
                instance.name
            );
            spawn_resharder_fiber(&instance);
        }

        PretendAction::GovernorPoke { instance } => {
            let instance = cluster.instance(instance);
            instance.set_requested_resharding_status(instance.last_requested_resharding_status());
            wake_fiber(
                cluster,
                &instance,
                &instance.resharder_fiber(),
                WaitOutcome::Ok,
            );
        }

        PretendAction::RequestStorageRef { instance } => {
            let instance = cluster.instance(instance);
            assert!(
                !instance.move_started.get() && !instance.move_queued.get(),
                "simulation: [{}] a storage ref was granted while a move was in progress or queued",
                instance.name,
            );
            instance.storage_refs.update(|i| i + 1);
            instance.storage_refs_granted_count.update(|i| i + 1);
        }

        PretendAction::DropStorageRef { instance } => {
            let instance = cluster.instance(instance);
            let refs = instance.storage_refs.get();
            assert!(
                refs > 0,
                "simulation: [{}] no storage ref to drop",
                instance.name
            );
            instance.storage_refs.set(refs - 1);
        }

        PretendAction::BucketRefRo {
            instance,
            bucket_id,
            on,
        } => {
            let instance = cluster.instance(instance);
            let res = if *on {
                vshard::bucket_ref_ro(&instance, *bucket_id)
            } else {
                vshard::bucket_unref_ro(&instance, *bucket_id)
            };

            if let Err(e) = res {
                panic!(
                    "simulation: BucketRefRo({}, {bucket_id}, {on}) failed: {e}",
                    instance.name,
                );
            }
        }
    }

    tlog!(Info, "PretendCluster::do_action({action:?})");
    // Save the action to the trace
    cluster.trace.borrow_mut().push(action);
}

////////////////////////////////////////////////////////////////////////////////
// determine_potential_actions
////////////////////////////////////////////////////////////////////////////////

/// Enumerates every `PretendAction` available in the `cluster` as this moment.
///
/// The actions are returned in a deterministic order.
pub fn determine_potential_actions(cluster: &PretendCluster) -> PotentialActions {
    let mut actions = PotentialActions::default();

    for (name, instance) in cluster.pretend_instances.borrow().iter() {
        if instance.is_down() {
            continue;
        }

        if !instance.cas_outbox.borrow().is_empty() {
            actions.regular.push(PretendAction::ResolveCasRequest {
                instance: name.clone(),
                outcome: None,
            });
        }

        let applied = instance.applied_index.get();
        if applied < cluster.raft_log.last_index() {
            actions.regular.push(PretendAction::AdvanceGlobal {
                instance: name.clone(),
                index: applied + 1,
                dmls: None,
            });
        }

        let lsn = instance.sharded_lsn.get();
        if lsn < instance.sharded_wal.len() && !instance.sharded_replication_paused.get() {
            actions.regular.push(PretendAction::AdvanceSharded {
                instance: name.clone(),
                lsn: lsn + 1,
                entry: None,
            });
        }

        if !instance.unstable_wal.borrow().is_empty() {
            actions.regular.push(PretendAction::CommitWalWrite {
                instance: name.clone(),
                outcome: None,
            });
        }

        if let Some(request) = instance.rpc_inbox.borrow().front() {
            actions.regular.push(PretendAction::DeliverRpc {
                instance: name.clone(),
                proc_name: request.request.proc,
                outcome: None,
            });
        }

        if is_governor_poke_enabled(instance) {
            actions.regular.push(PretendAction::GovernorPoke {
                instance: name.clone(),
            });
        }

        if cluster.storage_ref_probability.get() > 0.0 {
            if !instance.move_started.get() && !instance.move_queued.get() {
                actions.storage_refs.push(PretendAction::RequestStorageRef {
                    instance: name.clone(),
                });
            }

            if instance.storage_refs.get() > 0 {
                let drop = PretendAction::DropStorageRef {
                    instance: name.clone(),
                };
                if instance
                    .all_fibers()
                    .iter()
                    .any(|fiber| matches!(fiber.state(), FiberState::WaitStorageRefsDrained { .. }))
                {
                    // Only add storage ref drops to the regular pool if
                    // somebody is actually waiting for refs to be dropped.
                    // Otherwise the simulation could go into idle spinning.
                    actions.regular.push(drop);
                } else {
                    actions.storage_refs.push(drop);
                }
            }
        }
    }

    for (instance, fiber) in cluster.all_fibers() {
        let state = fiber.state();
        if is_wait_satisfiable(&instance, &state) {
            actions.regular.push(PretendAction::SatisfyWait {
                fiber: fiber.id.clone(),
                state: state.snapshot(),
            });
        }

        if state.is_wait_timeoutable()
            && !(cluster.timeout_each_wait_once.get() && cluster.was_wait_timed_out(&fiber))
        {
            if !state.is_idle_wait() {
                actions.have_non_idle_timeouts = true;
            }
            actions.timeouts.push(PretendAction::TimeoutWait {
                fiber: fiber.id.clone(),
                state: state.snapshot(),
            });
        }
    }

    actions
}

#[derive(Default, Debug)]
pub struct PotentialActions {
    /// All kinds of actions being performed on the simulated cluster except
    /// for ones which go into separate fields bellow.
    regular: Vec<PretendAction>,

    /// Just the `TimeoutWait` actions. These are stored separately because we
    /// pick from those based on a separate schedule.
    timeouts: Vec<PretendAction>,

    /// Whether either timeout pool has a non-idle wait.
    have_non_idle_timeouts: bool,

    /// Just the `RequestStorageRef` actions.
    /// These are stored separately because they are special "world" actions
    /// which simulate user behavior and don't affect convergence otherwise.
    ///
    /// Note that `DropStorageRef` does go into `regular` because it does affect
    /// convergence - it unblocks move locks.
    storage_refs: Vec<PretendAction>,
}

////////////////////////////////////////////////////////////////////////////////
// step_once
////////////////////////////////////////////////////////////////////////////////

/// One scheduler step: enumerates every enabled action and picks one with
/// the seeded RNG.
///
/// Timeout candidates are handled a bit differently.
///
/// If [`PretendCluster::timeout_each_wait_once`] is enabled we only enumerate
/// waits which haven't already been picked before, and if there are any such
/// timeouts we pick one of them as an action to perform.
///
/// Otherwise all timeouts are enumerated, then we choose if we're going to
/// perform the TimeoutWait action with probability [`PretendCluster::timeout_probability`]
/// and if rolled succesfully we pick an action from all enumerated timeouts.
/// That way the probability of a timeout action is not a function of the number
/// of enabled actions at any point in time.
///
/// Returns `false` once nothing is enabled.
///
/// Panics with a registry dump if the *only* thing enabled is a timeout if
/// timeout probability is 0.
pub fn step_once(cluster: &PretendCluster) -> bool {
    let actions = determine_potential_actions(cluster);

    let have_regular = !actions.regular.is_empty();
    let have_timeouts = !actions.timeouts.is_empty();

    if !have_regular && !actions.have_non_idle_timeouts {
        // Only idle waits remain, simulation converged
        return false;
    }

    // RequestStorageRef is a "world" action or a simulated external event, it's
    // not necessary for convergence, so there's a separate queue for these
    // events with a lower priority.
    let have_storage_refs = !actions.storage_refs.is_empty();
    let p_storage_ref = cluster.storage_ref_probability.get();

    let take_timeout =
        have_timeouts && (cluster.timeout_each_wait_once.get() || cluster.roll_wait_timeout());

    let mut candidates;
    if take_timeout || !have_regular {
        assert!(have_timeouts);
        assert!(
            have_regular
                || cluster.timeout_probability.get() > 0.0
                || cluster.timeout_each_wait_once.get(),
            "simulation: deadlock - every parked fiber can only be resolved by \
             a Timeout, but timeout_probability is 0\n{}",
            cluster.dump_state(),
        );

        // Note: if timeout_each_wait_once is enabled, the `timeouts` only contains
        // unique timeouts which haven't been picked before.
        candidates = actions.timeouts;
    } else if have_storage_refs && cluster.roll(p_storage_ref) {
        candidates = actions.storage_refs;
    } else {
        candidates = actions.regular;
    }

    // Pick a random action
    let pick = cluster.rng.borrow_mut().random_range(0..candidates.len());
    let action = candidates.remove(pick);

    // Perform the action
    do_action(cluster, action);

    // The action could have unparked a fiber, now we need to wait until it parks
    cluster.run_to_next_park();
    cluster.prune_finished_fibers();
    assert_step_was_not_a_livelock(cluster);

    true
}

////////////////////////////////////////////////////////////////////////////////
// run_until_converged
////////////////////////////////////////////////////////////////////////////////

/// An upper bound on the number of iterations for [`run_until_converged`].
/// This is needed to detect live locks and other infinite loops.
pub const MAX_SAFE_ITERATIONS: usize = 50_000;

/// Simulation considered to be live-locked after this many iterations with no
/// change in any state.
const MAX_STEPS_WITHOUT_PROGRESS: usize = 20;

/// Run the `cluster` simulation until cluster is resting.
pub fn run_until_converged(cluster: &PretendCluster) {
    let mut steps = 0;
    loop {
        let running = step_once(cluster);
        if !running {
            break;
        }

        steps += 1;
        if steps >= MAX_SAFE_ITERATIONS {
            panic!(
                "simulation did not converge after {MAX_SAFE_ITERATIONS} iterations\n{}",
                cluster.dump_state(),
            );
        }
    }

    for instance in cluster.instances() {
        assert_converged(&instance);
    }
}

pub fn run_until(cluster: &PretendCluster, exit_condition: impl Fn() -> bool, panic_message: &str) {
    let mut steps = 0;
    loop {
        if exit_condition() {
            break;
        }

        let running = step_once(cluster);
        assert!(running, "{panic_message}\n{}", cluster.dump_state(),);

        steps += 1;
        if steps >= MAX_SAFE_ITERATIONS {
            panic!(
                "simulation did not converge after {MAX_SAFE_ITERATIONS} iterations\n{}",
                cluster.dump_state(),
            );
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// assert_converged
////////////////////////////////////////////////////////////////////////////////

pub fn assert_converged(instance: &PretendInstance) {
    instance.prune_finished_fibers();

    let instance_name = &instance.name;
    let cluster = instance
        .cluster()
        .expect("assert_converged called during teardown");
    let topology_ref = instance.topology.get();

    let panic_message = |message: &str| -> String {
        format!("[{instance_name}] {message}\n{}", cluster.dump_state())
    };

    assert!(
        !instance.is_down(),
        "{}",
        panic_message("converged while still down")
    );

    let live_fibers: Vec<_> = instance
        .fibers
        .borrow()
        .values()
        .map(|fiber| fiber.id.clone())
        .collect();
    let resharder_fiber = instance.resharder_fiber().id.clone();
    assert_eq!(
        live_fibers,
        [resharder_fiber],
        "{}",
        panic_message(&format!(
            "converged with fibers other than its runner ({live_fibers:?})"
        )),
    );

    assert_eq!(
        instance.sharded_lsn.get(),
        instance.sharded_wal.len(),
        "{}",
        panic_message("converged with an unapplied sharded-replication WAL tail"),
    );

    assert!(
        instance.cas_outbox.borrow().is_empty(),
        "{}",
        panic_message("converged with an undecided CAS proposal"),
    );

    assert!(
        instance.unstable_wal.borrow().is_empty(),
        "{}",
        panic_message("converged with an unpersisted WAL write"),
    );

    assert!(
        instance.rpc_inbox.borrow().is_empty(),
        "{}",
        panic_message("converged with an undelivered RPC request"),
    );

    assert_eq!(
        instance.applied_index.get(),
        cluster.raft_log.last_index(),
        "{}",
        panic_message("converged with an unapplied raft log tail"),
    );

    // The resting wait differs by role: a master rests in `Idle`; a
    // non-master that was ever driven rests in the not-a-master
    // branch's `wait_index_change`, waiting for an entry which
    // doesn't exist yet and so unsatisfiable at convergence. A
    // never-driven non-master never left its initial `Idle` park,
    // which is equally at rest.
    let fiber_state = instance.resharder_fiber().state();
    assert!(
        fiber_state.is_idle_wait(),
        "{}",
        panic_message(&format!(
            "resharder_loop is not in idle state: {fiber_state:?}"
        )),
    );

    assert!(
        !instance.move_started.get(),
        "{}",
        panic_message("converged while still holding the storage move lock",),
    );

    assert!(
        !instance.move_queued.get(),
        "{}",
        panic_message("converged while still holding the storage move lock",),
    );

    let this_replicaset = topology_ref.this_replicaset();
    assert_eq!(
        this_replicaset.current_bucket_state_version,
        this_replicaset.target_bucket_state_version,
        "{}",
        panic_message(&format!(
            "replicaset '{}' bucket_state_version not actualized",
            this_replicaset.name
        )),
    );
    assert_eq!(
        this_replicaset.current_bucket_state_version,
        instance.local_bucket_state_version.get(),
        "{}",
        panic_message(&format!(
            "replicaset '{}' local_bucket_state_version out of sync with global",
            this_replicaset.name
        )),
    );

    let mut expected_bucket_count = 0u64;
    for range in topology_ref
        .buckets_info(&this_replicaset.tier)
        .expect("tier must exist")
        .ranges
        .iter()
    {
        if this_replicaset.name == range.current_replicaset_name && range.state.is_active() {
            expected_bucket_count += range.count();
        }
    }

    let buckets = instance.local_buckets.borrow();
    assert_eq!(
        buckets.len() as u64,
        expected_bucket_count,
        "{}",
        panic_message(&format!(
            "local bucket count doesn't match owned _pico_bucket ranges: {buckets:?}"
        )),
    );

    assert!(
        buckets
            .values()
            .all(|b| b.state == VshardBucketState::Active),
        "{}",
        panic_message(&format!("not all local buckets are Active: {buckets:?}")),
    );

    // At convergence we must only have sharded data belonging to only our buckets
    for table in instance.sharded_tables.borrow().iter() {
        let space = space_by_id_unchecked(table.id);
        let mut stray_bucket_ids = BTreeSet::new();
        for tuple in space
            .select_v2(IteratorType::All, &())
            .expect("selecting from a test table cannot fail")
        {
            let tuple = tuple.expect("iterating a test table cannot fail");
            let bucket_id: u64 = tuple
                .field(table.bucket_id_column_index)
                .expect("sharded table rows have a bucket id")
                .expect("sharded table rows have a bucket id");
            if !buckets.contains_key(&bucket_id) {
                stray_bucket_ids.insert(bucket_id);
            }
        }
        assert!(
            stray_bucket_ids.is_empty(),
            "{}",
            panic_message(&format!(
                "table '{}' has data in buckets not held locally: {stray_bucket_ids:?}",
                table.name
            )),
        );
    }

    let bucket_refs: Vec<_> = instance
        .bucket_refs
        .borrow()
        .iter()
        .filter(|(_, bucket_ref)| bucket_ref.ro != 0 || bucket_ref.rw != 0)
        .map(|(&bucket_id, &bucket_ref)| (bucket_id, bucket_ref))
        .collect();
    assert_eq!(
        bucket_refs,
        [],
        "{}",
        panic_message(&format!("unresolved bucket refs remain: {bucket_refs:?}")),
    );

    if !instance.is_master() {
        let replicaset = topology_ref.this_replicaset();
        let Some(master_name) = replicaset.effective_master_name() else {
            panic!(
                "{}",
                panic_message(&format!(
                    "replicaset {} is in master switchover",
                    replicaset.name
                ))
            );
        };

        let master = cluster.instance(master_name);

        assert_eq!(
            *instance.local_buckets.borrow(),
            *master.local_buckets.borrow(),
            "{}",
            panic_message(&format!(
                "replica's local _bucket diverged from its master's ({master_name})"
            ))
        );
    }
}

////////////////////////////////////////////////////////////////////////////////
// assert_step_was_not_a_livelock
////////////////////////////////////////////////////////////////////////////////

fn assert_step_was_not_a_livelock(cluster: &PretendCluster) {
    if cluster.expect_no_progress.get() {
        return;
    }

    let fingerprint = cluster.fingerprint();
    let last_fingerprint = cluster.last_fingerprint.take();
    if last_fingerprint.as_ref() != Some(&fingerprint) {
        cluster.last_fingerprint.set(Some(fingerprint));
        cluster.steps_without_progress.set(0);
        return;
    } else {
        cluster.last_fingerprint.set(last_fingerprint);
    }

    let steps = cluster.steps_without_progress.get() + 1;
    cluster.steps_without_progress.set(steps);
    assert!(
        steps < MAX_STEPS_WITHOUT_PROGRESS,
        "simulation: livelock — {steps} steps in a row changed nothing about the world\n{}",
        cluster.dump_state(),
    );
}
