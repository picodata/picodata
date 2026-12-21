//! The resharding tests themselves. The simulation they run in lives in
//! [`crate::simulation`].

use crate::catalog::pico_bucket::BucketIdRange;
use crate::catalog::pico_bucket::BucketRecord;
use crate::catalog::pico_bucket::BUCKET_ID_MIN;
use crate::error_code::ErrorCode;
use crate::instance::Instance;
use crate::proc_name;
use crate::replicaset::Replicaset;
use crate::resharder::action::ReshardingActionKind;
use crate::resharder::walk_sharded_data::test::PretendShardedTable;
use crate::resharder::ReshardingStatus;
use crate::rpc::sharding::proc_resharding_confirm_active;
use crate::rpc::sharding::proc_resharding_confirm_no_read_refs;
use crate::rpc::sharding::ConfirmActiveBucketsRequest;
use crate::rpc::sharding::ConfirmNoReadRefsRequest;
use crate::simulation::action::PretendAction;
use crate::simulation::action_helpers::assert_bucket_partition;
use crate::simulation::action_helpers::bucket_ref_ro;
use crate::simulation::action_helpers::catch_up_on_raft_log;
use crate::simulation::action_helpers::catch_up_on_sharded_wal;
use crate::simulation::action_helpers::commit_bucket_state_version_bump;
use crate::simulation::action_helpers::commit_master_switchover;
use crate::simulation::action_helpers::commit_sender_bucket_state;
use crate::simulation::action_helpers::commit_sent_bucket_range;
use crate::simulation::action_helpers::crash_instance;
use crate::simulation::action_helpers::drop_next_cas_request;
use crate::simulation::action_helpers::drop_storage_ref;
use crate::simulation::action_helpers::request_resharding_status;
use crate::simulation::action_helpers::request_storage_ref;
use crate::simulation::action_helpers::restart_instance;
use crate::simulation::action_helpers::rpc_deliveries;
use crate::simulation::action_helpers::run_until_cas_request_is_outstanding;
use crate::simulation::action_helpers::run_until_last_action;
use crate::simulation::action_helpers::run_until_move_waits_for_storage_refs;
use crate::simulation::action_helpers::run_until_rpc_is_in_flight;
use crate::simulation::action_helpers::send_rpc;
use crate::simulation::action_helpers::set_sharded_replication_paused;
use crate::simulation::action_helpers::timeout_cas_wait;
use crate::simulation::action_helpers::timeout_move_wait;
use crate::simulation::action_helpers::timeout_rpc_wait;
use crate::simulation::action_helpers::RpcResponseSlot;
use crate::simulation::cluster::PretendCluster;
use crate::simulation::engine::run_until;
use crate::simulation::engine::run_until_converged;
use crate::simulation::engine::step_once;
use crate::simulation::engine::MAX_SAFE_ITERATIONS;
use crate::simulation::fiber::FiberState;
use crate::simulation::platform::Platform;
use crate::simulation::raft::PretendCasOutcome;
use crate::simulation::rpc::RpcDelivery;
use crate::simulation::sharding::first_half;
use crate::simulation::sharding::full_range;
use crate::simulation::sharding::no_buckets;
use crate::simulation::sharding::second_half;
use crate::tier::Tier;
use crate::tlog;
use crate::traft::RaftId;
use crate::util::test_rng_seed;
use crate::vshard::MoveState;
use crate::vshard::VshardBucketState;
use crate::Result;
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::SeedableRng;
use smol_str::SmolStr;
use std::rc::Rc;
use std::time::Duration;

struct ReshardingTestParameters {
    seed: u64,
}

impl ReshardingTestParameters {
    fn with_seed(seed: u64) -> Self {
        Self { seed }
    }

    fn with_fresh_seed() -> Self {
        let seed = test_rng_seed();
        Self { seed }
    }
}

fn pretend_buckets_range(
    range: BucketIdRange,
    tier: &Tier,
    replicaset: &Replicaset,
) -> BucketRecord {
    BucketRecord::new_active(
        tier.name.clone(),
        *range.start(),
        *range.end(),
        replicaset.name.clone().into(),
    )
}

pub type PretendTierSpec<'a> = (&'a str, u64, &'a [PretendReplicasetSpec<'a>]);
pub type PretendReplicasetSpec<'a> = (
    &'a str,
    PretendInstanceSpec<'a>,
    &'a [PretendInstanceSpec<'a>],
    BucketIdRange,
);
pub type PretendInstanceSpec<'a> = (RaftId, &'a str);

pub fn setup_by_spec(seed: u64, tier_specs: &[PretendTierSpec<'_>]) -> Rc<PretendCluster> {
    let mut instances = vec![];
    let mut replicasets = vec![];
    let mut tiers = vec![];
    let mut bucket_records = vec![];

    for (tier_name, bucket_count, replicaset_specs) in tier_specs {
        let tier = pretend_tier_info(tier_name, *bucket_count);

        for (replicaset_name, master_spec, replica_specs, initial_buckets) in *replicaset_specs {
            let (master_raft_id, master_name) = master_spec;
            let replicaset = pretend_replicaset_info(replicaset_name, master_name, &tier.name);

            instances.push(pretend_instance_info(
                *master_raft_id,
                master_name,
                &replicaset,
            ));

            for (raft_id, name) in *replica_specs {
                instances.push(pretend_instance_info(*raft_id, name, &replicaset));
            }

            // An empty range means the replicaset joins the topology owning
            // nothing — there is no such thing as an empty `_pico_bucket`
            // record, so it simply gets none.
            if !initial_buckets.is_empty() {
                bucket_records.push(pretend_buckets_range(
                    initial_buckets.clone(),
                    &tier,
                    &replicaset,
                ));
            }
            replicasets.push(replicaset);
        }

        tiers.push(tier);
    }

    PretendCluster::setup(seed, &instances, &replicasets, &tiers, &bucket_records)
}

pub fn uuid_v4() -> SmolStr {
    smol_str::format_smolstr!("{}", uuid::Uuid::new_v4().to_hyphenated())
}

pub fn pretend_instance_info(
    raft_id: RaftId,
    name: impl AsRef<str>,
    replicaset: &Replicaset,
) -> Instance {
    let mut instance = Instance::for_tests();
    instance.raft_id = raft_id;
    instance.name = name.as_ref().into();
    instance.uuid = uuid_v4();
    instance.replicaset_name = replicaset.name.clone();
    instance.replicaset_uuid = replicaset.uuid.clone();
    instance.tier = replicaset.tier.clone();
    instance
}

pub fn pretend_replicaset_info(
    name: impl AsRef<str>,
    master_name: impl AsRef<str>,
    tier_name: impl AsRef<str>,
) -> Replicaset {
    let mut replicaset = Replicaset::for_tests();
    replicaset.name = name.as_ref().into();
    replicaset.uuid = uuid_v4();
    replicaset.current_master_name = master_name.as_ref().into();
    replicaset.target_master_name = master_name.as_ref().into();
    replicaset.tier = tier_name.as_ref().into();
    replicaset.current_bucket_state_version = 0;
    replicaset.target_bucket_state_version = 1;
    replicaset
}

pub fn pretend_tier_info(name: impl AsRef<str>, tier_bucket_count: u64) -> Tier {
    let mut tier = Tier::default();
    tier.name = name.as_ref().into();
    tier.bucket_count = tier_bucket_count;
    tier
}

////////////////////////////////////////////////////////////////////////////////
// activation of a sent bucket range
////////////////////////////////////////////////////////////////////////////////

/// How many buckets the transfers in these tests move. Small next to the tier's
/// bucket count on purpose: the interesting part is the transfer machinery, and
/// every moved bucket costs scheduler steps.
const SENT_RANGE_COUNT: u64 = 120;

/// The bucket range which the transfers in these tests move: the first
/// [`SENT_RANGE_COUNT`] buckets of the tier.
fn sent_range() -> BucketIdRange {
    BUCKET_ID_MIN..=(BUCKET_ID_MIN + SENT_RANGE_COUNT - 1)
}

/// Sets up the topology most of the tests below share and runs the initial
/// distribution on it: `storage_1` owning all of tier `storage`'s
/// `bucket_count` buckets, `storage_2` owning none, each with a master and
/// optionally a replica.
fn setup_sender_and_receiver(
    seed: u64,
    bucket_count: u64,
    sender_replica: Option<PretendInstanceSpec<'_>>,
    receiver_replica: Option<PretendInstanceSpec<'_>>,
) -> Rc<PretendCluster> {
    let sender_replicas: Vec<_> = sender_replica.into_iter().collect();
    let receiver_replicas: Vec<_> = receiver_replica.into_iter().collect();
    let cluster = setup_by_spec(
        seed,
        &[(
            "storage",
            bucket_count,
            &[
                (
                    "storage_1",
                    (2, "storage_1_1"),
                    sender_replicas.as_slice(),
                    full_range(bucket_count),
                ),
                (
                    "storage_2",
                    (4, "storage_2_1"),
                    receiver_replicas.as_slice(),
                    no_buckets(),
                ),
            ],
        )],
    );

    for name in cluster.instance_names() {
        request_resharding_status(&cluster, &name, ReshardingStatus::Initialize);
    }
    run_until_converged(&cluster);

    cluster
}

/// Whether every bucket of `range` is in `state` in `instance_name`'s `_bucket`.
fn local_buckets_are_in_state(
    cluster: &PretendCluster,
    instance_name: &str,
    range: BucketIdRange,
    state: VshardBucketState,
) -> bool {
    let instance = cluster.instance(instance_name);
    let local_buckets = instance.local_buckets.borrow();
    range.into_iter().all(|bucket_id| {
        local_buckets
            .get(&bucket_id)
            .is_some_and(|bucket| bucket.state == state)
    })
}

/// Drives the scheduler until the receiver has activated its copy of
/// [`sent_range`], on its master and its replica, and has given the storage move
/// lock back.
///
/// That's as far as a transfer gets without a sender to collect its own copy
/// and hand the range over in `_pico_bucket`, so the cluster never converges
/// here: the receiver keeps waiting for that.
fn run_until_sent_range_is_activated(
    cluster: &PretendCluster,
    receiver: &str,
    receiver_replica: &str,
) {
    run_until(
        cluster,
        || {
            local_buckets_are_in_state(cluster, receiver, sent_range(), VshardBucketState::Active)
                && local_buckets_are_in_state(
                    cluster,
                    receiver_replica,
                    sent_range(),
                    VshardBucketState::Active,
                )
                && !cluster.instance(receiver).move_started.get()
                && !cluster.instance(receiver).move_queued.get()
        },
        &format!("[{receiver}] never activated the sent range"),
    );
}

/// The receiving half of the cleanup phase of a bucket range transfer:
/// `storage_1` has handed over the data of [`sent_range`] to `storage_2` =
/// {`storage_2_1` master, `storage_2_2` replica} and the range is "sent" (see
/// [`commit_sent_bucket_range`]). The receiver must activate its copy of the
/// range, under the storage move lock, and give the lock back once it's done:
/// collecting the sender's copy is none of its business.
fn do_simulation_sent_bucket_range_activation(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 300;
    let tier = "storage";
    let (sender_replicaset, receiver_replicaset) = ("storage_1", "storage_2");
    let (sender, receiver, receiver_replica) = ("storage_1_1", "storage_2_1", "storage_2_2");
    let cluster =
        setup_sender_and_receiver(params.seed, bucket_count, None, Some((5, receiver_replica)));
    // The sender is left out of this: collecting its own copy of the range
    // is a story of its own.
    request_resharding_status(&cluster, sender, ReshardingStatus::Idle);

    // Only the sender owned buckets during initialization.
    assert_eq!(cluster.instance(sender).move_lock_acquired_count.get(), 1);
    assert_eq!(cluster.instance(receiver).move_lock_acquired_count.get(), 0);

    commit_sent_bucket_range(
        &cluster,
        tier,
        sender_replicaset,
        receiver_replicaset,
        sent_range(),
    );
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);
    run_until_sent_range_is_activated(&cluster, receiver, receiver_replica);

    assert_eq!(
        cluster.instance(receiver).move_lock_acquired_count.get(),
        1,
        "[{receiver}] didn't bracket the activation with the storage move lock\n{}",
        cluster.dump_state(),
    );
    assert_eq!(
        cluster.instance(receiver).local_buckets.borrow().len() as u64,
        SENT_RANGE_COUNT
    );

    // The sender's copy of the range is untouched.
    assert!(local_buckets_are_in_state(
        &cluster,
        sender,
        sent_range(),
        VshardBucketState::Sending,
    ));
    assert_eq!(cluster.instance(sender).move_lock_acquired_count.get(), 1);
}

#[::tarantool::test]
fn simulation_sent_bucket_range_activation_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053180);
    do_simulation_sent_bucket_range_activation(params);
}

#[::tarantool::test]
fn simulation_sent_bucket_range_activation_random() {
    do_simulation_sent_bucket_range_activation(ReshardingTestParameters::with_fresh_seed());
}

#[::tarantool::test]
fn simulation_sender_rotates_between_cleanup_targets() {
    let cluster = setup_by_spec(
        1770229753053180,
        &[(
            "storage",
            12,
            &[
                ("a", (2, "a_1"), &[], 1..=12),
                ("b", (3, "b_1"), &[], no_buckets()),
                ("c", (4, "c_1"), &[], no_buckets()),
            ],
        )],
    );
    for name in cluster.instance_names() {
        request_resharding_status(&cluster, &name, ReshardingStatus::Initialize);
    }
    run_until_converged(&cluster);
    for name in cluster.instance_names() {
        request_resharding_status(&cluster, &name, ReshardingStatus::Idle);
    }

    commit_sent_bucket_range(&cluster, "storage", "a", "b", 1..=2);
    catch_up_on_raft_log(&cluster);
    commit_sent_bucket_range(&cluster, "storage", "a", "c", 3..=4);
    catch_up_on_raft_log(&cluster);
    request_resharding_status(&cluster, "a_1", ReshardingStatus::Resharding);

    // Both targets are runnable. After marking one range sent locally, the
    // sender should mark the other one sent before starting the read-ref
    // confirmation for either range, which begins with a global version bump.
    run_until_last_action(
        &cluster,
        "a_1",
        ReshardingActionKind::BumpGlobalBucketStateVersion,
    );
    assert!(
        local_buckets_are_in_state(&cluster, "a_1", 1..=4, VshardBucketState::Sent),
        "sender started read-ref confirmation before marking both ranges sent"
    );
}

/// Another target's cleanup can advance the replicaset's current version
/// after we have marked this range sent, without another local WAL write.
#[::tarantool::test]
fn simulation_sender_catches_up_before_confirming_read_refs() {
    let (sender, receiver) = ("storage_1_1", "storage_2_1");
    let cluster = setup_sender_and_receiver(1770229753053210, 300, Some((3, "storage_1_2")), None);
    commit_sent_bucket_range(&cluster, "storage", "storage_1", "storage_2", sent_range());
    let sent_version = commit_sender_marked_range_sent(&cluster);
    commit_bucket_state_version_bump(&cluster, "storage_1");

    let master = cluster.instance(sender);
    let current = master
        .topology
        .get()
        .this_replicaset()
        .current_bucket_state_version;
    assert_eq!(master.local_bucket_state_version.get(), sent_version);
    assert!(sent_version < current);

    request_resharding_status(&cluster, sender, ReshardingStatus::Resharding);
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);
    run_until_last_action(&cluster, sender, ReshardingActionKind::ConfirmNoReadRefs);
    assert_eq!(master.local_bucket_state_version.get(), current);
    assert!(local_buckets_are_in_state(
        &cluster,
        sender,
        sent_range(),
        VshardBucketState::Sent
    ));
    run_until_converged(&cluster);
    assert_bucket_partition(&cluster, "storage", 300);
}

/// [`do_simulation_sent_bucket_range_activation`] with the receiver crashing
/// while it's activating the range: whatever it was in the middle of is lost
/// (the WAL entry which never persisted, the storage move lock) and it has to
/// pick the activation back up from what it committed before it died.
fn do_simulation_crash_restart_during_activation(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 300;
    let tier = "storage";
    let (sender_replicaset, receiver_replicaset) = ("storage_1", "storage_2");
    let (sender, receiver, receiver_replica) = ("storage_1_1", "storage_2_1", "storage_2_2");
    let cluster =
        setup_sender_and_receiver(params.seed, bucket_count, None, Some((5, receiver_replica)));
    // The sender is left out of this: collecting its own copy of the range
    // is a story of its own.
    request_resharding_status(&cluster, sender, ReshardingStatus::Idle);

    commit_sent_bucket_range(
        &cluster,
        tier,
        sender_replicaset,
        receiver_replicaset,
        sent_range(),
    );
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);
    run_until_last_action(
        &cluster,
        receiver,
        ReshardingActionKind::UpdateLocalBucketState,
    );

    crash_instance(&cluster, receiver);
    restart_instance(&cluster, receiver);
    // A restarted instance has no memory of what was requested of it.
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);
    run_until_sent_range_is_activated(&cluster, receiver, receiver_replica);
}

#[::tarantool::test]
fn simulation_crash_restart_during_activation_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053184);
    do_simulation_crash_restart_during_activation(params);
}

#[::tarantool::test]
fn simulation_crash_restart_during_activation_random() {
    do_simulation_crash_restart_during_activation(ReshardingTestParameters::with_fresh_seed());
}

////////////////////////////////////////////////////////////////////////////////
// a reader holds up the activation without deadlocking it
////////////////////////////////////////////////////////////////////////////////

/// # What this pins: a move which doesn't get its turn keeps its place in line
///
/// The receiver can't touch its `_bucket` before it has the storage move lock,
/// and it can't have the lock while a reader holds a storage ref on it. That is
/// by design and it is fine, as long as it ends.
///
/// What made it not end was `sched.lua`'s `sched_move_start`, which drops out of
/// the queue when its timeout expires (`::fail:: M.move_queue = M.move_queue - 1`).
/// `resharder_loop` decides afresh every round, so it asked, waited its
/// `Duration::from_secs(10)`, gave up, and asked again 300ms later — telling
/// vshard "no move pending" thirty times a minute, which is exactly the
/// condition `sched_ref_start` reads to decide whether to yield to a move
/// (`M.move_queue > 0 and M.ref_strike >= M.ref_quota`). A production run of
/// `test_resharding_sql_reads_during_rebalancing` showed one instance doing this
/// for five straight minutes, 31 move starts and 0 ends, while a broadcast read
/// sat blocked on it.
///
/// So the wait is split from the enqueue: timing out leaves us
/// [`MoveState::Enqueued`], asking again is a no-op which waits another slice,
/// and only [`MoveState::None`] means we've given up. This test holds a reader's
/// ref across several such slices and checks that the receiver stays in line,
/// keeps asking, and gets its turn the moment the ref goes.
fn do_simulation_storage_ref_holds_up_activation(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 300;
    let tier = "storage";
    let (sender_replicaset, receiver_replicaset) = ("storage_1", "storage_2");
    let (sender, receiver, receiver_replica) = ("storage_1_1", "storage_2_1", "storage_2_2");
    let cluster =
        setup_sender_and_receiver(params.seed, bucket_count, None, Some((5, receiver_replica)));
    // The sender is left out of this: collecting its own copy of the range
    // is a story of its own.
    request_resharding_status(&cluster, sender, ReshardingStatus::Idle);

    // A broadcast read arrives on the receiver before it gets to the
    // activation, so it is granted on vshard's fast path — nothing is moving
    // yet — and is still out when the receiver comes to want its move lock.
    request_storage_ref(&cluster, receiver);

    commit_sent_bucket_range(
        &cluster,
        tier,
        sender_replicaset,
        receiver_replicaset,
        sent_range(),
    );
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);

    // The receiver gets as far as asking for the move and no further.
    run_until_move_waits_for_storage_refs(&cluster, receiver);
    assert_eq!(
        cluster.instance(receiver).sched_move_state().unwrap(),
        MoveState::Enqueued,
    );

    // Several slices go by without its turn coming. Each one is an ordinary
    // outcome the loop comes back from — not an error, and not a lost place in
    // the queue.
    for _ in 0..3 {
        timeout_move_wait(&cluster, receiver);
        assert_eq!(
            cluster.instance(receiver).sched_move_state().unwrap(),
            MoveState::Enqueued,
            "[{receiver}] gave up its place in the move queue on a timeout\n{}",
            cluster.dump_state(),
        );
        // ... and it asks again rather than sitting idle, which is what
        // re-parking on the same wait shows.
        run_until_move_waits_for_storage_refs(&cluster, receiver);
    }

    // Nothing has changed in the receiver's `_bucket` in the meantime.
    assert!(
        local_buckets_are_in_state(
            &cluster,
            receiver,
            sent_range(),
            VshardBucketState::Receiving
        ),
        "[{receiver}] changed its `_bucket` while it was still queued\n{}",
        cluster.dump_state(),
    );

    // The read finishes. Now the receiver's turn comes and the whole thing
    // unwinds — which is the part that never happened before.
    drop_storage_ref(&cluster, receiver);
    run_until_sent_range_is_activated(&cluster, receiver, receiver_replica);
}

#[::tarantool::test]
fn simulation_storage_ref_holds_up_activation_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053194);
    do_simulation_storage_ref_holds_up_activation(params);
}

#[::tarantool::test]
fn simulation_storage_ref_holds_up_activation_random() {
    do_simulation_storage_ref_holds_up_activation(ReshardingTestParameters::with_fresh_seed());
}

////////////////////////////////////////////////////////////////////////////////
// cleanup of a sent bucket range
////////////////////////////////////////////////////////////////////////////////

/// The cleanup phase of a bucket range transfer, with a replica on each side:
/// `storage_1` = {`storage_1_1` master, `storage_1_2` replica} has handed over
/// the data of [`sent_range`] to `storage_2` = {`storage_2_1` master,
/// `storage_2_2` replica} and the range is "sent" (see
/// [`commit_sent_bucket_range`]). The receiver must activate its copy of the
/// range, the sender must collect its own and the range must end up belonging
/// to the receiver — with every replica's `_bucket` matching its master's, which
/// [`run_until_converged`] checks.
fn do_simulation_sent_bucket_range_cleanup(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 300;
    let tier = "storage";
    let (sender_replicaset, receiver_replicaset) = ("storage_1", "storage_2");
    let (sender, receiver) = ("storage_1_1", "storage_2_1");
    let cluster = setup_sender_and_receiver(
        params.seed,
        bucket_count,
        Some((3, "storage_1_2")),
        Some((5, "storage_2_2")),
    );

    let before_cleanup = [sender, receiver]
        .map(|name| (name, cluster.instance(name).move_lock_acquired_count.get()));

    commit_sent_bucket_range(
        &cluster,
        tier,
        sender_replicaset,
        receiver_replicaset,
        sent_range(),
    );
    request_resharding_status(&cluster, sender, ReshardingStatus::Resharding);
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);
    run_until_converged(&cluster);

    assert_bucket_partition(&cluster, tier, bucket_count);
    assert_eq!(
        cluster.instance(sender).local_buckets.borrow().len() as u64,
        bucket_count - SENT_RANGE_COUNT
    );
    assert_eq!(
        cluster.instance(receiver).local_buckets.borrow().len() as u64,
        SENT_RANGE_COUNT
    );

    // Each side changes its `_bucket` under the storage move lock, and gives
    // the lock back once its part is done.
    for (name, before) in before_cleanup {
        assert!(
            cluster.instance(name).move_lock_acquired_count.get() > before,
            "[{name}] changed its `_bucket` without taking the storage move lock\n{}",
            cluster.dump_state(),
        );
    }
}

#[::tarantool::test]
fn simulation_sent_bucket_range_cleanup_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053180);
    do_simulation_sent_bucket_range_cleanup(params);
}

#[::tarantool::test]
fn simulation_sent_bucket_range_cleanup_random() {
    do_simulation_sent_bucket_range_cleanup(ReshardingTestParameters::with_fresh_seed());
}

/// The cleanup phase of a bucket range transfer where the first bucket of
/// [`sent_range`] holds more data than fits in one chunk (see
/// `resharder_chunk_size_max`): the sender must remove its copy of the
/// range's data chunk by chunk, the first of which ends in the middle of that
/// bucket, and leave the data outside the range alone.
fn do_simulation_sent_bucket_range_cleanup_bucket_exceeds_chunk(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 300;
    let tier = "storage";
    let (sender_replicaset, receiver_replicaset) = ("storage_1", "storage_2");
    let (sender, receiver) = ("storage_1_1", "storage_2_1");
    let cluster = setup_sender_and_receiver(params.seed, bucket_count, None, None);

    let table = PretendShardedTable::new("sent_bucket_range_cleanup");
    // Two rows in the first bucket of the range...
    let first_bucket = *sent_range().start();
    table.insert(1, first_bucket, 0);
    table.insert(2, first_bucket, 0);
    // ...and one outside of it, which stays with the sender.
    table.insert(3, *sent_range().end() + 1, 0);
    // The table is the sender's data, the receiver's copy of the range is none
    // of this test's business.
    cluster
        .instance(sender)
        .sharded_tables
        .replace(vec![table.info.clone()]);
    // A primary key is a few bytes long, so each chunk is a single key.
    cluster
        .instance(sender)
        .parameters
        .borrow_mut()
        .resharder_chunk_size_max = 1;

    commit_sent_bucket_range(
        &cluster,
        tier,
        sender_replicaset,
        receiver_replicaset,
        sent_range(),
    );
    request_resharding_status(&cluster, sender, ReshardingStatus::Resharding);
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);
    run_until_converged(&cluster);

    assert_bucket_partition(&cluster, tier, bucket_count);
    assert_eq!(table.ids(), [3]);
}

#[::tarantool::test]
fn simulation_sent_bucket_range_cleanup_bucket_exceeds_chunk_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053180);
    do_simulation_sent_bucket_range_cleanup_bucket_exceeds_chunk(params);
}

#[::tarantool::test]
fn simulation_sent_bucket_range_cleanup_bucket_exceeds_chunk_random() {
    do_simulation_sent_bucket_range_cleanup_bucket_exceeds_chunk(
        ReshardingTestParameters::with_fresh_seed(),
    );
}

////////////////////////////////////////////////////////////////////////////////
// a replica's raft log runs ahead of its paused sharded replication
////////////////////////////////////////////////////////////////////////////////

/// Which side of the transfer the lagging replica of
/// [`do_simulation_replica_sharded_replication_paused`] is on.
#[derive(Clone, Copy, Debug)]
enum LaggingReplica {
    /// `storage_1_2`, which the sender asks to confirm it holds no read refs.
    Sender,
    /// `storage_2_2`, which takes no part in the transfer.
    Receiver,
}

/// Cut a replica's sharded stream (the simulation's `box.cfg{replication =
/// {}}`) mid-transfer and prove that its raft log application doesn't wait
/// for it: the replica applies its replicaset's version bumps while its local
/// `_bucket` stays behind them. A sender's replica holds up the collection of
/// the sender's copy meanwhile, because it can't confirm a `_bucket` it
/// doesn't have yet. Then restore the stream and prove full convergence.
///
/// Topology: `storage_1` = {`storage_1_1` master} owning everything,
/// `storage_2` = {`storage_2_1` master} owning nothing, and a replica on the
/// `lagging` side only.
fn do_simulation_replica_sharded_replication_paused(
    params: ReshardingTestParameters,
    lagging: LaggingReplica,
) {
    tlog!(
        Info,
        "random seed: {}, lagging replica: {lagging:?}",
        params.seed
    );

    let bucket_count = 300;
    let tier = "storage";
    let (sender_replicaset, receiver_replicaset) = ("storage_1", "storage_2");
    let (sender, receiver) = ("storage_1_1", "storage_2_1");
    let (sender_replica, receiver_replica, lagging_replica) = match lagging {
        LaggingReplica::Sender => (Some((3, "storage_1_2")), None, "storage_1_2"),
        LaggingReplica::Receiver => (None, Some((5, "storage_2_2")), "storage_2_2"),
    };
    let cluster =
        setup_sender_and_receiver(params.seed, bucket_count, sender_replica, receiver_replica);

    set_sharded_replication_paused(&cluster, lagging_replica, true);
    commit_sent_bucket_range(
        &cluster,
        tier,
        sender_replicaset,
        receiver_replicaset,
        sent_range(),
    );
    request_resharding_status(&cluster, sender, ReshardingStatus::Resharding);
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);

    let replica = cluster.instance(lagging_replica);
    let applied_version = || {
        replica
            .topology
            .get()
            .this_replicaset()
            .current_bucket_state_version
    };
    let replica_ran_ahead = || applied_version() > replica.local_bucket_state_version.get();
    let mut steps = 0;
    while !replica_ran_ahead() {
        assert!(
            step_once(&cluster),
            "world went quiet before the replica applied its replicaset's version bump\n{}",
            cluster.dump_state(),
        );
        steps += 1;
        assert!(
            steps < MAX_SAFE_ITERATIONS,
            "simulation: gave up after {MAX_SAFE_ITERATIONS} steps\n{}",
            cluster.dump_state(),
        );
    }

    // The rest of the world keeps running. The sender can't collect its copy
    // of the sent range while its replica can't confirm it, which isn't a
    // livelock.
    cluster.set_expect_no_progress(true);
    for _ in 0..500 {
        step_once(&cluster);
        assert!(replica.local_bucket_state_version.get() < applied_version());
        if let LaggingReplica::Sender = lagging {
            assert_eq!(
                cluster.instance(sender).local_buckets.borrow().len() as u64,
                bucket_count,
                "the sender collected its copy before its replica confirmed it",
            );
        }
    }

    // Restore the replication, everything must converge.
    cluster.set_expect_no_progress(false);
    set_sharded_replication_paused(&cluster, lagging_replica, false);
    run_until_converged(&cluster);

    assert_bucket_partition(&cluster, tier, bucket_count);
    assert_eq!(
        cluster.instance(sender).local_buckets.borrow().len() as u64,
        bucket_count - SENT_RANGE_COUNT
    );
    assert_eq!(
        cluster.instance(receiver).local_buckets.borrow().len() as u64,
        SENT_RANGE_COUNT
    );
}

#[::tarantool::test]
fn simulation_sender_replica_sharded_replication_paused_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053181);
    do_simulation_replica_sharded_replication_paused(params, LaggingReplica::Sender);
}

#[::tarantool::test]
fn simulation_sender_replica_sharded_replication_paused_random() {
    do_simulation_replica_sharded_replication_paused(
        ReshardingTestParameters::with_fresh_seed(),
        LaggingReplica::Sender,
    );
}

#[::tarantool::test]
fn simulation_receiver_replica_sharded_replication_paused_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053181);
    do_simulation_replica_sharded_replication_paused(params, LaggingReplica::Receiver);
}

#[::tarantool::test]
fn simulation_receiver_replica_sharded_replication_paused_random() {
    do_simulation_replica_sharded_replication_paused(
        ReshardingTestParameters::with_fresh_seed(),
        LaggingReplica::Receiver,
    );
}

////////////////////////////////////////////////////////////////////////////////
// an ro ref on a replica blocks bucket GC
////////////////////////////////////////////////////////////////////////////////

/// The deterministic counterpart of
/// `test_resharding_ro_ref_on_replica_blocks_bucket_gc`: an `ro` bucket ref
/// held on the *sender's replica* must keep the sender's transferred buckets
/// in `Sent` — not garbage-collected — until the ref is released, because the
/// removal is fenced by the `ConfirmNoReadRefs` fan-out to every instance of
/// the sender's replicaset, which refuses to report clean while a ref is out.
///
/// On the mechanism: while the ref is held, the replica's
/// `proc_resharding_confirm_no_read_refs` handler *observes* it and polls
/// `bucket_generation_wait` hoping it clears, which is production's behavior;
/// a non-empty `still_refed` reply only happens on a real-clock timeout.
/// Either way the blocking is the replica's doing — the fan-out cannot
/// complete without it.
///
/// Same topology as [`do_simulation_replica_sharded_replication_paused`].
fn do_simulation_ro_ref_on_replica_blocks_bucket_gc(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 300;
    let tier = "storage";
    let (sender_replicaset, receiver_replicaset) = ("storage_1", "storage_2");
    let (sender, sender_replica) = ("storage_1_1", "storage_1_2");
    let receiver = "storage_2_1";
    let cluster =
        setup_sender_and_receiver(params.seed, bucket_count, Some((3, sender_replica)), None);

    // Take ro refs on the replica for the first and the last buckets of the
    // tier (the same trick as the integration test): the first one is in the
    // transferred range, the last one isn't.
    let refed_bucket_ids = [BUCKET_ID_MIN, BUCKET_ID_MIN + bucket_count - 1];
    for bucket_id in refed_bucket_ids {
        bucket_ref_ro(&cluster, sender_replica, bucket_id, true);
    }

    // Drive the scheduler until the sender has buckets in `Sent` — getting
    // there must not be blocked by a read ref, only the GC is.
    commit_sent_bucket_range(
        &cluster,
        tier,
        sender_replicaset,
        receiver_replicaset,
        sent_range(),
    );
    request_resharding_status(&cluster, sender, ReshardingStatus::Resharding);
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);

    let sender_sent_buckets = || -> Vec<u64> {
        cluster
            .instance(sender)
            .local_buckets
            .borrow()
            .values()
            .filter(|b| b.state == VshardBucketState::Sent)
            .map(|b| b.bucket_id)
            .collect()
    };

    let mut steps = 0;
    while sender_sent_buckets().is_empty() {
        assert!(
            step_once(&cluster),
            "blocked before any bucket became Sent\n{}",
            cluster.dump_state(),
        );
        steps += 1;
        assert!(
            steps < MAX_SAFE_ITERATIONS,
            "simulation: gave up after {MAX_SAFE_ITERATIONS} steps\n{}",
            cluster.dump_state(),
        );
    }

    let sent = sender_sent_buckets();
    let refed_and_sent: Vec<u64> = refed_bucket_ids
        .iter()
        .copied()
        .filter(|id| sent.contains(id))
        .collect();
    assert!(
        !refed_and_sent.is_empty(),
        "at least one of the refed buckets {refed_bucket_ids:?} must be in \
         the transferred range; sent: {sent:?}"
    );

    // Positive proof over further steps: while the ref is held the refed
    // buckets sit in `Sent` on the sender and are never garbage-collected.
    // This can't run to a blocked state — the replica's handler keeps polling
    // an always-satisfiable registered sleep, so the action set never empties,
    // which is itself part of the proof that the system keeps *trying* and
    // still gets nowhere.
    cluster.set_expect_no_progress(true);
    for _ in 0..500 {
        assert!(step_once(&cluster));
        let sender = cluster.instance(sender);
        let buckets = sender.local_buckets.borrow();
        for bucket_id in &refed_and_sent {
            let Some(bucket) = buckets.get(bucket_id) else {
                panic!(
                    "bucket {bucket_id} was garbage-collected from the sender \
                     while an ro ref was held on its replica\n{}",
                    cluster.dump_state(),
                );
            };
            assert_eq!(bucket.state, VshardBucketState::Sent, "{bucket:?}");
        }
    }

    // While the sender is stuck like this the *receiver* is not: the range is
    // `Sent`, so its own copy of it is `Active` and it has nothing left to do
    // for this transfer. It must therefore not be holding the storage move
    // lock — the sender is waiting out a read ref it doesn't control, and
    // making a `map_call` against the receiver wait for that too is exactly
    // the availability loss the per-episode bracketing exists to avoid. The
    // sender itself does still hold the lock: it has `Sent` buckets, i.e.
    // buckets which aren't readable.
    assert!(
        !cluster.instance(receiver).move_started.get(),
        "[{receiver}] is still holding the storage move lock, blocking storage \
         refs on itself while the sender waits out a read ref\n{}",
        cluster.dump_state(),
    );
    assert!(
        cluster.instance(sender).move_started.get(),
        "[{sender}] let go of the storage move lock while it still had buckets \
         in `Sent`\n{}",
        cluster.dump_state(),
    );

    // Release the refs; GC must now complete and the partition invariant hold.
    cluster.set_expect_no_progress(false);
    for bucket_id in refed_bucket_ids {
        bucket_ref_ro(&cluster, sender_replica, bucket_id, false);
    }
    run_until_converged(&cluster);

    assert_bucket_partition(&cluster, tier, bucket_count);
    // The refed-and-transferred buckets really are gone from the sender and
    // its replica, and live on the receiver now.
    for bucket_id in &refed_and_sent {
        assert!(!cluster
            .instance(sender)
            .local_buckets
            .borrow()
            .contains_key(bucket_id));
        assert!(!cluster
            .instance(sender_replica)
            .local_buckets
            .borrow()
            .contains_key(bucket_id));
        assert!(cluster
            .instance(receiver)
            .local_buckets
            .borrow()
            .contains_key(bucket_id));
    }
}

#[::tarantool::test]
fn simulation_ro_ref_on_replica_blocks_bucket_gc_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053182);
    do_simulation_ro_ref_on_replica_blocks_bucket_gc(params);
}

#[::tarantool::test]
fn simulation_ro_ref_on_replica_blocks_bucket_gc_random() {
    do_simulation_ro_ref_on_replica_blocks_bucket_gc(ReshardingTestParameters::with_fresh_seed());
}

////////////////////////////////////////////////////////////////////////////////
// duplicate RPC requests
////////////////////////////////////////////////////////////////////////////////

/// A handler handling the same request twice must be a no-op the second time.
///
/// The duplicate is produced the way production produces one, rather than by
/// copying a message on the wire: the sender's response wait is timed out
/// while its handler runs to completion and applies its effects, so the sender
/// re-sends a request the receiver has already carried out. (Copying the
/// message instead would be a different, and less honest, scenario: the
/// original sender would still be waiting, and its response would arrive from
/// whichever copy finished first.)
///
/// Asserts the run converges on exactly the same distribution as a
/// duplicate-free one, and that a duplicate really was delivered.
fn do_simulation_rpc_duplicate_idempotent(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 300;
    let tier = "storage";
    let (sender_replicaset, receiver_replicaset) = ("storage_1", "storage_2");
    let (sender, receiver) = ("storage_1_1", "storage_2_1");
    let cluster = setup_sender_and_receiver(params.seed, bucket_count, None, None);

    commit_sent_bucket_range(
        &cluster,
        tier,
        sender_replicaset,
        receiver_replicaset,
        sent_range(),
    );
    request_resharding_status(&cluster, sender, ReshardingStatus::Resharding);
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);

    // Lose the response to one in-flight request. Which request it is, is up
    // to the scheduler — every one of the cleanup's RPCs is supposed to
    // survive being re-sent.
    run_until_rpc_is_in_flight(&cluster, sender);
    let deliveries_before = rpc_deliveries(&cluster);
    timeout_rpc_wait(&cluster, sender);

    run_until_converged(&cluster);

    // The sender did re-send: more requests were delivered after the lost
    // response than had been before it.
    assert!(
        rpc_deliveries(&cluster) > deliveries_before,
        "the sender never re-sent, so nothing was handled twice\n{}",
        cluster.dump_state(),
    );

    assert_bucket_partition(&cluster, tier, bucket_count);
    assert_eq!(
        cluster.instance(sender).local_buckets.borrow().len() as u64,
        bucket_count - SENT_RANGE_COUNT
    );
    assert_eq!(
        cluster.instance(receiver).local_buckets.borrow().len() as u64,
        SENT_RANGE_COUNT
    );
}

#[::tarantool::test]
fn simulation_rpc_duplicate_idempotent_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053187);
    do_simulation_rpc_duplicate_idempotent(params);
}

#[::tarantool::test]
fn simulation_rpc_duplicate_idempotent_random() {
    do_simulation_rpc_duplicate_idempotent(ReshardingTestParameters::with_fresh_seed());
}

////////////////////////////////////////////////////////////////////////////////
// crash/restart mid-cleanup
////////////////////////////////////////////////////////////////////////////////

/// Where in the cleanup of a sent bucket range the crash lands, and on which
/// side of the transfer. Each one is the moment the named action is in flight
/// on that side.
#[derive(Clone, Copy, Debug)]
enum CleanupCrashCheckpoint {
    /// The sender's version bump which its replicas have to catch up with
    /// before they're asked about read refs.
    SenderBumpGlobalBucketStateVersion,
    /// The sender's `ConfirmNoReadRefs` fan-out to its own replicaset.
    SenderConfirmNoReadRefs,
    /// The sender's `ConfirmBucketsActive` RPC to the receiver.
    SenderConfirmBucketsActive,
    /// The sender deleting its copy of the range from `_bucket`.
    SenderRemoveShardedBuckets,
    /// The sender's CAS handing the range over to the receiver in
    /// `_pico_bucket`.
    SenderUpdateGlobalBucketStates,
    /// The receiver marking its copy of the range "active" in `_bucket`.
    ReceiverUpdateLocalBucketState,
}

const CLEANUP_CRASH_CHECKPOINTS: &[CleanupCrashCheckpoint] = &[
    CleanupCrashCheckpoint::SenderBumpGlobalBucketStateVersion,
    CleanupCrashCheckpoint::SenderConfirmNoReadRefs,
    CleanupCrashCheckpoint::SenderConfirmBucketsActive,
    CleanupCrashCheckpoint::SenderRemoveShardedBuckets,
    CleanupCrashCheckpoint::SenderUpdateGlobalBucketStates,
    CleanupCrashCheckpoint::ReceiverUpdateLocalBucketState,
];

/// Crash and restart one side of a transfer mid-cleanup, and assert the
/// cleanup still finishes and converges on the distribution it was aiming
/// for. Whatever the dead process was in the middle of is lost — an
/// outstanding proposal it will never hear about, a WAL entry that never
/// persisted, an RPC nobody will answer, the storage move lock — and
/// everything it has to pick the cleanup back up from is what it committed
/// before it died.
fn do_simulation_crash_restart_during_cleanup(
    params: ReshardingTestParameters,
    checkpoint: CleanupCrashCheckpoint,
) {
    tlog!(
        Info,
        "random seed: {}, checkpoint: {checkpoint:?}",
        params.seed
    );

    let bucket_count = 300;
    let tier = "storage";
    let (sender_replicaset, receiver_replicaset) = ("storage_1", "storage_2");
    let (sender, receiver) = ("storage_1_1", "storage_2_1");
    let cluster = setup_sender_and_receiver(params.seed, bucket_count, None, None);

    commit_sent_bucket_range(
        &cluster,
        tier,
        sender_replicaset,
        receiver_replicaset,
        sent_range(),
    );
    request_resharding_status(&cluster, sender, ReshardingStatus::Resharding);
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);

    type C = CleanupCrashCheckpoint;
    type K = ReshardingActionKind;
    let (crashed, action) = match checkpoint {
        C::SenderBumpGlobalBucketStateVersion => (sender, K::BumpGlobalBucketStateVersion),
        C::SenderConfirmNoReadRefs => (sender, K::ConfirmNoReadRefs),
        C::SenderConfirmBucketsActive => (sender, K::ConfirmBucketsActive),
        C::SenderRemoveShardedBuckets => (sender, K::RemoveShardedBuckets),
        C::SenderUpdateGlobalBucketStates => (sender, K::UpdateGlobalBucketStates),
        C::ReceiverUpdateLocalBucketState => (receiver, K::UpdateLocalBucketState),
    };
    run_until_last_action(&cluster, crashed, action);

    crash_instance(&cluster, crashed);
    restart_instance(&cluster, crashed);
    // A restarted instance has no memory of what was requested of it, and a
    // real governor keeps re-poking both sides until the whole rebalance
    // actualizes — not just the one which came back.
    request_resharding_status(&cluster, sender, ReshardingStatus::Resharding);
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);
    run_until_converged(&cluster);

    assert_bucket_partition(&cluster, tier, bucket_count);
    assert_eq!(
        cluster.instance(sender).local_buckets.borrow().len() as u64,
        bucket_count - SENT_RANGE_COUNT
    );
    assert_eq!(
        cluster.instance(receiver).local_buckets.borrow().len() as u64,
        SENT_RANGE_COUNT
    );
}

#[::tarantool::test]
fn simulation_crash_restart_during_cleanup_fixed() {
    for &checkpoint in CLEANUP_CRASH_CHECKPOINTS {
        let params = ReshardingTestParameters::with_seed(1770229753053184);
        do_simulation_crash_restart_during_cleanup(params, checkpoint);
    }
}

#[::tarantool::test]
fn simulation_crash_restart_during_cleanup_random() {
    let params = ReshardingTestParameters::with_fresh_seed();
    let checkpoint =
        CLEANUP_CRASH_CHECKPOINTS[(params.seed % CLEANUP_CRASH_CHECKPOINTS.len() as u64) as usize];
    do_simulation_crash_restart_during_cleanup(params, checkpoint);
}

////////////////////////////////////////////////////////////////////////////////
// master switchover mid-cleanup
////////////////////////////////////////////////////////////////////////////////

/// The deterministic counterpart of
/// `test_resharding_sender_master_switchover`: mid-cleanup, the *sender*'s
/// master is demoted in favour of its replica, and the promoted replica must
/// pick the cleanup up from the global tables and drive it to completion —
/// converging on exactly the distribution the no-switchover run produces.
///
/// The promoted master knows nothing about the transfer but what it finds in
/// `_pico_bucket`: the governor's `_pico_resharding_state` record saying how
/// many buckets are left to send is long gone by the time the range is "sent".
///
/// Topology: `storage_1` = {`storage_1_1` master, `storage_1_2` replica} owning everything, `storage_2` =
/// {`storage_2_1` master, `storage_2_2` replica} owning nothing.
fn do_simulation_sender_master_switchover_during_cleanup(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 300;
    let tier = "storage";
    let (sender_replicaset, receiver_replicaset) = ("storage_1", "storage_2");
    let (sender, sender_replica) = ("storage_1_1", "storage_1_2");
    let (receiver, receiver_replica) = ("storage_2_1", "storage_2_2");
    let cluster = setup_sender_and_receiver(
        params.seed,
        bucket_count,
        Some((3, sender_replica)),
        Some((5, receiver_replica)),
    );

    commit_sent_bucket_range(
        &cluster,
        tier,
        sender_replicaset,
        receiver_replicaset,
        sent_range(),
    );
    request_resharding_status(&cluster, sender, ReshardingStatus::Resharding);
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);

    let (replicaset, demoted, promoted) = (sender_replicaset, sender, sender_replica);

    // Drive until the sender has actually started collecting its copy of the
    // range, so the flip lands mid-cleanup rather than before it.
    let started = || {
        cluster
            .instance(demoted)
            .local_buckets
            .borrow()
            .values()
            .any(|b| {
                matches!(
                    b.state,
                    VshardBucketState::Sent | VshardBucketState::Garbage
                )
            })
    };
    let mut steps = 0;
    while !started() {
        assert!(
            step_once(&cluster),
            "world went quiet before [{demoted}] made any progress\n{}",
            cluster.dump_state(),
        );
        steps += 1;
        assert!(
            steps < MAX_SAFE_ITERATIONS,
            "simulation: gave up after {MAX_SAFE_ITERATIONS} steps\n{}",
            cluster.dump_state(),
        );
    }

    // Clean switchover: catch the replica up with the sharded WAL first, then
    // flip. The demoted master may still be mid-action, and it must not
    // complete it past the flip with a stale `is_master()` read — so the
    // process it was running goes away with the promotion, which is both what
    // a real switchover usually follows and the only ending the harness has
    // for an action that cannot be aborted mid-transaction.
    //
    // The nudge to the new master must land *before* `catch_up_on_raft_log`
    // lets it discover it is master: production reads `want_status` once at
    // `resharder_loop()` entry, so a promoted replica which saw the flip
    // first would (re-)run the stale request left over from the `Initialize`
    // phase instead.
    catch_up_on_sharded_wal(&cluster, promoted);
    commit_master_switchover(&cluster, replicaset, promoted);
    crash_instance(&cluster, demoted);
    request_resharding_status(&cluster, promoted, ReshardingStatus::Resharding);
    catch_up_on_raft_log(&cluster);
    // The demoted master comes back as a replica, which is what makes the
    // assertions below about *its* data the assertions of a live instance. It
    // has no memory of what the governor wanted, so the re-request is this
    // test's job.
    restart_instance(&cluster, demoted);
    request_resharding_status(&cluster, promoted, ReshardingStatus::Resharding);
    run_until_converged(&cluster);

    assert_bucket_partition(&cluster, tier, bucket_count);
    assert_eq!(
        cluster.instance(sender).local_buckets.borrow().len() as u64,
        bucket_count - SENT_RANGE_COUNT
    );
    assert_eq!(
        cluster.instance(receiver).local_buckets.borrow().len() as u64,
        SENT_RANGE_COUNT
    );
    assert!(
        cluster.instance(promoted).is_master(),
        "{promoted} must be {replicaset}'s master now"
    );
    assert!(
        !cluster.instance(demoted).is_master(),
        "{demoted} must be demoted"
    );
}

#[::tarantool::test]
fn simulation_sender_master_switchover_during_cleanup_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053191);
    do_simulation_sender_master_switchover_during_cleanup(params);
}

#[::tarantool::test]
fn simulation_sender_master_switchover_during_cleanup_random() {
    do_simulation_sender_master_switchover_during_cleanup(
        ReshardingTestParameters::with_fresh_seed(),
    );
}

////////////////////////////////////////////////////////////////////////////////
// a reader holds up the cleanup without deadlocking it
////////////////////////////////////////////////////////////////////////////////

/// # What this pins: a move which doesn't get its turn keeps its place in line
///
/// The sender can't touch its `_bucket` before it has the storage move lock,
/// and it can't have the lock while a reader holds a storage ref on it. That is
/// by design and it is fine, as long as it ends.
///
/// What made it not end was `sched.lua`'s `sched_move_start`, which drops out of
/// the queue when its timeout expires (`::fail:: M.move_queue = M.move_queue - 1`).
/// `resharder_loop` decides afresh every round, so it asked, waited its
/// `Duration::from_secs(10)`, gave up, and asked again 300ms later — telling
/// vshard "no move pending" thirty times a minute, which is exactly the
/// condition `sched_ref_start` reads to decide whether to yield to a move
/// (`M.move_queue > 0 and M.ref_strike >= M.ref_quota`). A production run of
/// `test_resharding_sql_reads_during_rebalancing` showed one instance doing this
/// for five straight minutes, 31 move starts and 0 ends, while a broadcast read
/// sat blocked on it.
///
/// So the wait is split from the enqueue: timing out leaves us
/// [`MoveState::Enqueued`], asking again is a no-op which waits another slice,
/// and only [`MoveState::None`] means we've given up. This test holds a reader's
/// ref across several such slices and checks that the sender stays in line,
/// keeps asking, and gets its turn the moment the ref goes.
fn do_simulation_storage_ref_holds_up_cleanup(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 300;
    let tier = "storage";
    let (sender_replicaset, receiver_replicaset) = ("storage_1", "storage_2");
    let (sender, receiver) = ("storage_1_1", "storage_2_1");
    let cluster = setup_sender_and_receiver(params.seed, bucket_count, None, None);

    // A broadcast read arrives on the sender before it gets to the cleanup, so
    // it is granted on vshard's fast path — nothing is moving yet — and is
    // still out when the sender comes to want its move lock.
    request_storage_ref(&cluster, sender);

    commit_sent_bucket_range(
        &cluster,
        tier,
        sender_replicaset,
        receiver_replicaset,
        sent_range(),
    );
    request_resharding_status(&cluster, sender, ReshardingStatus::Resharding);
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);

    // The sender gets as far as asking for the move and no further.
    run_until_move_waits_for_storage_refs(&cluster, sender);
    assert_eq!(
        cluster.instance(sender).sched_move_state().unwrap(),
        MoveState::Enqueued,
    );

    // Several slices go by without its turn coming. Each one is an ordinary
    // outcome the loop comes back from — not an error, and not a lost place in
    // the queue.
    for _ in 0..3 {
        timeout_move_wait(&cluster, sender);
        assert_eq!(
            cluster.instance(sender).sched_move_state().unwrap(),
            MoveState::Enqueued,
            "[{sender}] gave up its place in the move queue on a timeout\n{}",
            cluster.dump_state(),
        );
        // ... and it asks again rather than sitting idle, which is what
        // re-parking on the same wait shows.
        run_until_move_waits_for_storage_refs(&cluster, sender);
    }

    // Nothing has changed in the sender's `_bucket` in the meantime.
    assert!(
        cluster
            .instance(sender)
            .local_buckets
            .borrow()
            .range(sent_range())
            .all(|(_, bucket)| bucket.state == VshardBucketState::Sending),
        "[{sender}] changed its `_bucket` while it was still queued\n{}",
        cluster.dump_state(),
    );

    // The read finishes. Now the sender's turn comes and the whole thing
    // unwinds — which is the part that never happened before.
    drop_storage_ref(&cluster, sender);
    run_until_converged(&cluster);

    assert_bucket_partition(&cluster, tier, bucket_count);
    assert_eq!(
        cluster.instance(sender).local_buckets.borrow().len() as u64,
        bucket_count - SENT_RANGE_COUNT
    );
    assert_eq!(
        cluster.instance(receiver).local_buckets.borrow().len() as u64,
        SENT_RANGE_COUNT
    );
}

#[::tarantool::test]
fn simulation_storage_ref_holds_up_cleanup_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053194);
    do_simulation_storage_ref_holds_up_cleanup(params);
}

#[::tarantool::test]
fn simulation_storage_ref_holds_up_cleanup_random() {
    do_simulation_storage_ref_holds_up_cleanup(ReshardingTestParameters::with_fresh_seed());
}

/// Initialization must wait for readers before creating _bucket entries and
/// again if a restart loses the move lock between receiving and active.
#[::tarantool::test]
fn simulation_storage_ref_holds_up_initialization_across_restart() {
    let (master, count) = ("storage_1_1", 12);
    let cluster = setup_by_spec(
        1770229753053209,
        &[(
            "storage",
            count,
            &[("storage_1", (2, master), &[], full_range(count))],
        )],
    );
    let instance = cluster.instance(master);
    request_storage_ref(&cluster, master);
    request_resharding_status(&cluster, master, ReshardingStatus::Initialize);
    run_until_move_waits_for_storage_refs(&cluster, master);
    assert!(instance.local_buckets.borrow().is_empty());
    assert_eq!(instance.sched_move_state().unwrap(), MoveState::Enqueued);
    drop_storage_ref(&cluster, master);

    // Crash after the first WAL commit, before the next write is submitted.
    let receiving = || {
        local_buckets_are_in_state(
            &cluster,
            master,
            full_range(count),
            VshardBucketState::Receiving,
        )
    };
    run_until(
        &cluster,
        || receiving() && instance.unstable_wal.borrow().is_empty(),
        "initialization never persisted the receiving buckets",
    );
    assert_eq!(instance.sched_move_state().unwrap(), MoveState::Started);
    crash_instance(&cluster, master);
    restart_instance(&cluster, master);
    assert!(receiving());

    request_storage_ref(&cluster, master);
    request_resharding_status(&cluster, master, ReshardingStatus::Initialize);
    run_until_move_waits_for_storage_refs(&cluster, master);
    assert!(receiving());
    assert_eq!(instance.sched_move_state().unwrap(), MoveState::Enqueued);
    drop_storage_ref(&cluster, master);

    run_until_converged(&cluster);
    assert_bucket_partition(&cluster, "storage", count);
    assert_eq!(instance.move_lock_acquired_count.get(), 2);
    assert_eq!(instance.sched_move_state().unwrap(), MoveState::None);
}

////////////////////////////////////////////////////////////////////////////////
// timeout verdicts
////////////////////////////////////////////////////////////////////////////////

/// Injects a timeout error into every single unique timeoutable wait which can
/// happen during a sharding initialization round and makes sure the simulation
/// still convergence, meaning that the production code handles those timeout
/// errors gracefully.
fn do_simulation_timeout_verdicts_retry(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let (red_tier, red_replicaset, red_master, red_count) = ("red", "red_1", "red_1_1", 3000);
    let (red_replicaset_2, red_master_2) = ("red_2", "red_2_1");
    let (blue_tier, blue_replicaset, blue_master, blue_count) =
        ("blue", "blue_1", "blue_1_1", 1500);
    let cluster = setup_by_spec(
        params.seed,
        &[
            (
                red_tier,
                red_count,
                &[
                    (red_replicaset, (2, red_master), &[], full_range(red_count)),
                    (red_replicaset_2, (4, red_master_2), &[], no_buckets()),
                ],
            ),
            (
                blue_tier,
                blue_count,
                &[(
                    blue_replicaset,
                    (3, blue_master),
                    &[],
                    full_range(blue_count),
                )],
            ),
        ],
    );

    // Set the special flag which enables the "time out each unique wait once" mode
    cluster.set_timeout_each_wait_once(true);

    request_resharding_status(&cluster, red_master, ReshardingStatus::Initialize);
    request_resharding_status(&cluster, red_master_2, ReshardingStatus::Initialize);
    request_resharding_status(&cluster, blue_master, ReshardingStatus::Initialize);
    run_until_converged(&cluster);

    let fired_timeout = cluster
        .trace
        .borrow()
        .iter()
        .any(|e| matches!(e, PretendAction::TimeoutWait { .. }));
    assert!(
        fired_timeout,
        "no fiber waits were timed out during the run\n{}",
        cluster.dump_state(),
    );
}

#[::tarantool::test]
fn simulation_timeout_verdicts_retry_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053183);
    do_simulation_timeout_verdicts_retry(params);
}

#[::tarantool::test]
fn simulation_timeout_verdicts_retry_random() {
    do_simulation_timeout_verdicts_retry(ReshardingTestParameters::with_fresh_seed());
}

////////////////////////////////////////////////////////////////////////////////
// dropped CAS proposals
////////////////////////////////////////////////////////////////////////////////

/// Check that a dropped CAS proposal is succesfully retried eventually.
fn do_simulation_cas_proposal_dropped(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let (tier, replicaset, master, bucket_count) = ("red", "red_1", "red_1_1", 3000);
    let cluster = setup_by_spec(
        params.seed,
        &[(
            tier,
            bucket_count,
            &[(replicaset, (2, master), &[], full_range(bucket_count))],
        )],
    );

    request_resharding_status(&cluster, master, ReshardingStatus::Initialize);
    run_until_cas_request_is_outstanding(&cluster, master);
    drop_next_cas_request(&cluster, master);
    run_until_converged(&cluster);

    assert!(
        cluster
            .instance(master)
            .loop_state
            .borrow()
            .last_error
            .is_some(),
        "the injected CAS drop never fired"
    );
}

#[::tarantool::test]
fn simulation_cas_proposal_dropped_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053188);
    do_simulation_cas_proposal_dropped(params);
}

#[::tarantool::test]
fn simulation_cas_proposal_dropped_random() {
    do_simulation_cas_proposal_dropped(ReshardingTestParameters::with_fresh_seed());
}

/// Check that even if a CAS request succeeds, but response doesn't arrive to
/// the sender, the sender still eventually finds out about the success.
fn do_simulation_cas_committed_after_timeout(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 3000;
    let (tier, replicaset, master) = ("red", "red_1", "red_1_1");
    let cluster = setup_by_spec(
        params.seed,
        &[(
            tier,
            bucket_count,
            &[(replicaset, (2, master), &[], full_range(bucket_count))],
        )],
    );

    request_resharding_status(&cluster, master, ReshardingStatus::Initialize);
    run_until_cas_request_is_outstanding(&cluster, master);
    timeout_cas_wait(&cluster, master);
    run_until_converged(&cluster);

    assert!(
        cluster
            .instance(master)
            .loop_state
            .borrow()
            .last_error
            .is_some(),
        "the fired timeout never reached the proposer"
    );

    // The whole point of the run: the abandoned proposal was still resolved,
    // and committed, after its proposer had been told it timed out.
    let trace = cluster.trace.borrow();
    let timed_out = trace
        .iter()
        .position(|action| matches!(action, PretendAction::TimeoutWait { .. }))
        .expect("the forced timeout is in the trace");
    let committed_after = trace[timed_out..].iter().any(|action| {
        matches!(
            action,
            PretendAction::ResolveCasRequest {
                outcome: Some(PretendCasOutcome::Committed { .. }),
                ..
            }
        )
    });
    assert!(
        committed_after,
        "the abandoned proposal never committed\n{}",
        cluster.dump_state(),
    );
}

#[::tarantool::test]
fn simulation_cas_committed_after_timeout_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053189);
    do_simulation_cas_committed_after_timeout(params);
}

#[::tarantool::test]
fn simulation_cas_committed_after_timeout_random() {
    do_simulation_cas_committed_after_timeout(ReshardingTestParameters::with_fresh_seed());
}

////////////////////////////////////////////////////////////////////////////////
// a lagging replica's sharded stream
////////////////////////////////////////////////////////////////////////////////

/// Check that a lagging replica eventually catches up to the master.
fn do_simulation_replica_sharded_lag(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let (tier, replicaset) = ("red", "red_1");
    let (master_name, replica_name) = ("red_1_1", "red_1_2");
    let cluster = setup_by_spec(
        params.seed,
        &[(
            tier,
            3000,
            &[(replicaset, (2, master_name), &[(3, replica_name)], 1..=300)],
        )],
    );

    // The replica is cut off before the master writes anything at all.
    set_sharded_replication_paused(&cluster, replica_name, true);
    request_resharding_status(&cluster, master_name, ReshardingStatus::Initialize);
    request_resharding_status(&cluster, replica_name, ReshardingStatus::Initialize);

    // Drive to a standstill by hand: `run_until_converged` would assert every
    // instance has applied its whole sharded WAL, which is precisely what the
    // pause forbids.
    let mut steps = 0;
    while step_once(&cluster) {
        steps += 1;
        assert!(
            steps < MAX_SAFE_ITERATIONS,
            "simulation: gave up after {MAX_SAFE_ITERATIONS} steps\n{}",
            cluster.dump_state(),
        );
    }

    let master = cluster.instance(master_name);
    let replica = cluster.instance(replica_name);
    assert!(
        !master.local_buckets.borrow().is_empty(),
        "the master wrote nothing, so there is no lag to observe\n{}",
        cluster.dump_state(),
    );
    assert!(
        replica.local_buckets.borrow().is_empty(),
        "a replica with a paused stream must not have applied anything\n{}",
        cluster.dump_state(),
    );
    assert!(replica.sharded_lsn.get() < replica.sharded_wal.len());

    // Put the stream back and let it replay.
    set_sharded_replication_paused(&cluster, replica_name, false);
    run_until_converged(&cluster);
}

#[::tarantool::test]
fn simulation_replica_sharded_lag_fixed() {
    let params = ReshardingTestParameters {
        seed: 1770229753053187,
    };
    do_simulation_replica_sharded_lag(params);
}

#[::tarantool::test]
fn simulation_replica_sharded_lag_random() {
    do_simulation_replica_sharded_lag(ReshardingTestParameters::with_fresh_seed());
}

////////////////////////////////////////////////////////////////////////////////
// crash/restart
////////////////////////////////////////////////////////////////////////////////

/// Drives an instance to `checkpoint`, crashes it mid-action, restarts it,
/// nudges it back into action the way a governor noticing it came back would,
/// and asserts the distribution still converges to the same final state as
/// the crash-free run.
fn do_simulation_crash_restart(params: ReshardingTestParameters, checkpoint: ReshardingActionKind) {
    tlog!(
        Info,
        "random seed: {}, checkpoint: {checkpoint:?}",
        params.seed
    );
    assert!(
        matches!(
            checkpoint,
            ReshardingActionKind::UpdateLocalBucketState
                | ReshardingActionKind::FinalizeLocalBucketStateVersion
                | ReshardingActionKind::FinalizeGlobalBucketStateVersion
        ),
        "invalid simulation setup: {checkpoint}"
    );

    let (tier, bucket_count) = ("red", 3000);
    let (crashed_replicaset, peer_replicaset) = ("red_1", "red_2");
    let (crashed, peer) = ("red_1_1", "red_2_1");
    // Both replicasets own half of the tier's buckets, so both have real
    // work to do and the crashed one is crashed with a peer still running.
    let cluster = setup_by_spec(
        params.seed,
        &[(
            tier,
            bucket_count,
            &[
                (
                    crashed_replicaset,
                    (2, crashed),
                    &[],
                    first_half(bucket_count),
                ),
                (peer_replicaset, (3, peer), &[], second_half(bucket_count)),
            ],
        )],
    );

    request_resharding_status(&cluster, crashed, ReshardingStatus::Initialize);
    request_resharding_status(&cluster, peer, ReshardingStatus::Initialize);

    run_until_last_action(&cluster, crashed, checkpoint);

    crash_instance(&cluster, crashed);
    restart_instance(&cluster, crashed);
    // A restarted instance has no memory of what was requested of it, and a
    // real governor keeps re-poking until the versions actualize.
    request_resharding_status(&cluster, crashed, ReshardingStatus::Initialize);
    request_resharding_status(&cluster, peer, ReshardingStatus::Initialize);
    run_until_converged(&cluster);

    assert_bucket_partition(&cluster, tier, bucket_count);
}

#[::tarantool::test]
fn simulation_crash_restart_update_local_bucket_state_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053184);
    do_simulation_crash_restart(params, ReshardingActionKind::UpdateLocalBucketState);
}

#[::tarantool::test]
fn simulation_crash_restart_finalize_local_bucket_state_version_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053186);
    do_simulation_crash_restart(
        params,
        ReshardingActionKind::FinalizeLocalBucketStateVersion,
    );
}

#[::tarantool::test]
fn simulation_crash_restart_finalize_global_bucket_state_version_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053185);
    do_simulation_crash_restart(
        params,
        ReshardingActionKind::FinalizeGlobalBucketStateVersion,
    );
}

#[::tarantool::test]
fn simulation_crash_restart_random() {
    let params = ReshardingTestParameters::with_fresh_seed();
    let mut rng = StdRng::seed_from_u64(params.seed);
    let checkpoints = [
        ReshardingActionKind::UpdateLocalBucketState,
        ReshardingActionKind::FinalizeLocalBucketStateVersion,
        ReshardingActionKind::FinalizeGlobalBucketStateVersion,
    ];
    do_simulation_crash_restart(params, *checkpoints.choose(&mut rng).unwrap());
}

////////////////////////////////////////////////////////////////////////////////
// everything-at-once fault campaign
////////////////////////////////////////////////////////////////////////////////

/// Runs a simulation with all fault injection types enabled.
///
/// Asserts that every fault injection type was actually observed.
fn do_simulation_fault_campaign(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let (tier, bucket_count) = ("red", 3000);
    let (first_replicaset, second_replicaset) = ("red_1", "red_2");
    let (first_master, second_master) = ("red_1_1", "red_2_1");
    let cluster = setup_by_spec(
        params.seed,
        &[(
            tier,
            bucket_count,
            &[
                (
                    first_replicaset,
                    (2, first_master),
                    &[],
                    first_half(bucket_count),
                ),
                (
                    second_replicaset,
                    (3, second_master),
                    &[],
                    second_half(bucket_count),
                ),
            ],
        )],
    );

    // CAS fault probability needs to be higher, because they're more rare.
    cluster.set_cas_fault_probability(0.9);
    cluster.set_timeout_probability(0.5);
    request_resharding_status(&cluster, first_master, ReshardingStatus::Initialize);
    request_resharding_status(&cluster, second_master, ReshardingStatus::Initialize);
    run_until_converged(&cluster);

    // Then the cleanup of a transfer under the same conditions plus the RPC
    // knob, which has nothing to lose until there are messages on the wire.
    // The transfer itself is set up with the CAS knob off — it is the premise
    // of the phase, not one of the things being faulted.
    cluster.set_cas_fault_probability(0.0);
    commit_sent_bucket_range(
        &cluster,
        tier,
        first_replicaset,
        second_replicaset,
        sent_range(),
    );
    cluster.set_cas_fault_probability(0.9);
    cluster.set_rpc_fault_probability(0.5);
    // Broadcast reads arriving throughout, at moments nobody picked — the one
    // knob here which isn't a fault. A storage ref is legitimate traffic the
    // loop has to share the storage with, and the reason it is in the campaign
    // rather than only in a scenario test is that it has to hold up under
    // everything else going wrong at the same time.
    cluster.set_storage_ref_probability(0.3);
    request_resharding_status(&cluster, first_master, ReshardingStatus::Resharding);
    request_resharding_status(&cluster, second_master, ReshardingStatus::Resharding);
    run_until_converged(&cluster);

    // Off before the final settle, so the assertions below are about a
    // cluster which has finished recovering rather than one still being hit.
    cluster.set_cas_fault_probability(0.0);
    cluster.set_rpc_fault_probability(0.0);
    cluster.set_timeout_probability(0.0);
    cluster.set_storage_ref_probability(0.0);
    run_until_converged(&cluster);

    assert_bucket_partition(&cluster, tier, bucket_count);

    let trace = cluster.trace.borrow();
    let cas_faults = trace
        .iter()
        .filter(|action| {
            matches!(
                action,
                PretendAction::ResolveCasRequest {
                    outcome: Some(PretendCasOutcome::Dropped),
                    ..
                }
            )
        })
        .count();
    assert!(
        cas_faults > 0,
        "the CAS half of the campaign never fired\n{}",
        cluster.dump_state(),
    );

    let timeouts = trace
        .iter()
        .filter(|action| matches!(action, PretendAction::TimeoutWait { .. }))
        .count();
    assert!(
        timeouts > 0,
        "the timeout half of the campaign never fired\n{}",
        cluster.dump_state(),
    );

    let lost_rpcs = trace
        .iter()
        .filter(|action| {
            matches!(
                action,
                PretendAction::DeliverRpc {
                    outcome: Some(RpcDelivery::Dropped),
                    ..
                }
            )
        })
        .count();
    assert!(
        lost_rpcs > 0,
        "the RPC half of the campaign never fired\n{}",
        cluster.dump_state(),
    );
    drop(trace);

    // Not just "the knob fired" but the property the knob is here for: reads
    // got in while there were still buckets to move. A loop which held the move
    // lock for the whole session would leave this at zero — the fast path the
    // grant needs (`move_count == 0 and move_queue == 0`) would never come up,
    // so the action would never even be enumerated for the two masters.
    let refs_granted: u64 = cluster
        .instances()
        .into_iter()
        .map(|instance| instance.storage_refs_granted_count.get())
        .sum();
    assert!(
        refs_granted > 0,
        "no storage ref was ever granted, so nothing read from this cluster \
         while it was resharding\n{}",
        cluster.dump_state(),
    );
}

#[::tarantool::test]
fn simulation_fault_campaign_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053191);
    do_simulation_fault_campaign(params);
}

#[::tarantool::test]
fn simulation_fault_campaign_random() {
    do_simulation_fault_campaign(ReshardingTestParameters::with_fresh_seed());
}

////////////////////////////////////////////////////////////////////////////////
// master switchover
////////////////////////////////////////////////////////////////////////////////

/// Checks that master switchover is handled correctly during initial sharding.
fn do_simulation_master_switchover(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let (tier, bucket_count) = ("red", 3000);
    let (switching_replicaset, other_replicaset) = ("red_1", "red_2");
    let (old_master, new_master) = ("red_1_1", "red_1_2");
    let (other_master, other_replica) = ("red_2_1", "red_2_2");
    let cluster = setup_by_spec(
        params.seed,
        &[(
            tier,
            bucket_count,
            &[
                // A master and a replica, owning the first half of the tier.
                (
                    switching_replicaset,
                    (2, old_master),
                    &[(3, new_master)],
                    first_half(bucket_count),
                ),
                // The other replicaset owns the second half, and just gets on with it.
                (
                    other_replicaset,
                    (4, other_master),
                    &[(5, other_replica)],
                    second_half(bucket_count),
                ),
            ],
        )],
    );

    for name in cluster.instance_names() {
        request_resharding_status(&cluster, &name, ReshardingStatus::Initialize);
    }

    // Wait until old master moves a bucket.
    run_until(
        &cluster,
        || {
            !cluster
                .instance(old_master)
                .local_buckets
                .borrow()
                .is_empty()
        },
        &format!("simulation converged before {old_master} made any progress"),
    );

    // Clean switchover: catch the replica up with the sharded WAL first,
    // then flip. The nudge to the new master must land *before*
    // `catch_up_on_raft_log` lets it
    // discover it's master, production reads `want_status` once at
    // `resharder_loop()` entry, so if the flip is observed before a fresh
    // request lands, the promoted replica would (re-)run the stale
    // `requested_status` instead.
    catch_up_on_sharded_wal(&cluster, new_master);
    commit_master_switchover(&cluster, switching_replicaset, new_master);
    request_resharding_status(&cluster, new_master, ReshardingStatus::Initialize);
    catch_up_on_raft_log(&cluster);
    run_until_converged(&cluster);

    assert_bucket_partition(&cluster, tier, bucket_count);
    assert!(
        cluster.instance(new_master).is_master(),
        "{new_master} must be {switching_replicaset}'s master now"
    );
    assert!(
        !cluster.instance(old_master).is_master(),
        "{old_master} must be demoted"
    );
}

#[::tarantool::test]
fn simulation_master_switchover_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053190);
    do_simulation_master_switchover(params);
}

#[::tarantool::test]
fn simulation_master_switchover_random() {
    do_simulation_master_switchover(ReshardingTestParameters::with_fresh_seed());
}

////////////////////////////////////////////////////////////////////////////////
// trace determinism
////////////////////////////////////////////////////////////////////////////////

/// Initialization alone never makes a sender choose between multiple targets.
/// Leave three ranges pending at once, in a different order from target names.
/// A randomly seeded progress map used to change which RPC went out first,
/// even though the simulation's own RNG was seeded identically on every run.
fn check_multi_target_cleanup_determinism(restart_sender: bool) {
    let run = || {
        let cluster = setup_by_spec(
            1770229753053208,
            &[(
                "storage",
                12,
                &[
                    ("a", (2, "a_1"), &[], full_range(12)),
                    ("b", (3, "b_1"), &[], no_buckets()),
                    ("c", (4, "c_1"), &[], no_buckets()),
                    ("d", (5, "d_1"), &[], no_buckets()),
                ],
            )],
        );
        for name in cluster.instance_names() {
            request_resharding_status(&cluster, &name, ReshardingStatus::Initialize);
        }
        run_until_converged(&cluster);

        for (target, range) in [("d", 1..=2), ("b", 3..=4), ("c", 5..=6)] {
            commit_sent_bucket_range(&cluster, "storage", "a", target, range);
            catch_up_on_raft_log(&cluster);
        }
        for name in cluster.instance_names() {
            request_resharding_status(&cluster, &name, ReshardingStatus::Resharding);
        }
        if restart_sender {
            // Rebuild progress from _pico_bucket while all targets are still pending.
            run_until_last_action(
                &cluster,
                "a_1",
                ReshardingActionKind::BumpGlobalBucketStateVersion,
            );
            crash_instance(&cluster, "a_1");
            restart_instance(&cluster, "a_1");
            request_resharding_status(&cluster, "a_1", ReshardingStatus::Resharding);
        }
        run_until_converged(&cluster);
        assert_bucket_partition(&cluster, "storage", 12);

        let trace = cluster.trace.borrow();
        let targets: Vec<_> = trace
            .iter()
            .filter_map(|action| match action {
                PretendAction::DeliverRpc {
                    instance,
                    proc_name,
                    ..
                } if *proc_name == proc_name!(proc_resharding_confirm_active) => {
                    Some(instance.clone())
                }
                _ => None,
            })
            .collect();
        for target in ["b_1", "c_1", "d_1"] {
            assert!(
                targets.iter().any(|name| name == target),
                "missing {target}: {targets:?}"
            );
        }
        (targets, trace.clone())
    };

    let (targets, trace) = run();
    for i in 1..5 {
        let (next_targets, next_trace) = run();
        assert_eq!(
            targets, next_targets,
            "cleanup target order changed on rerun {i}"
        );
        assert_eq!(trace, next_trace, "cleanup trace changed on rerun {i}");
    }
}

#[::tarantool::test]
fn simulation_multi_target_cleanup_is_deterministic() {
    check_multi_target_cleanup_determinism(false);
}

#[::tarantool::test]
fn simulation_multi_target_cleanup_is_deterministic_after_sender_restart() {
    check_multi_target_cleanup_determinism(true);
}

/// The determinism seal: the same seed must produce the same action trace and
/// the same final state, every time. Everything else in this file is only
/// worth anything if this holds.
#[::tarantool::test]
pub fn simulation_trace_is_deterministic() {
    const RERUNS: usize = 5;

    {
        let seed = 1770229753053178;
        let (red_count, blue_count) = (3000, 1500);
        let (red_tier, red_replicaset, red_master) = ("red", "red_1", "red_1_1");
        let (blue_tier, blue_replicaset, blue_master) = ("blue", "blue_1", "blue_1_1");
        let mut traces = Vec::with_capacity(RERUNS);
        let mut final_states = Vec::with_capacity(RERUNS);

        for _ in 0..RERUNS {
            let cluster = setup_by_spec(
                seed,
                &[
                    (
                        red_tier,
                        red_count,
                        &[(red_replicaset, (2, red_master), &[], full_range(red_count))],
                    ),
                    (
                        blue_tier,
                        blue_count,
                        &[(
                            blue_replicaset,
                            (3, blue_master),
                            &[],
                            full_range(blue_count),
                        )],
                    ),
                ],
            );

            request_resharding_status(&cluster, red_master, ReshardingStatus::Initialize);
            request_resharding_status(&cluster, blue_master, ReshardingStatus::Initialize);
            run_until_converged(&cluster);

            traces.push(cluster.trace.borrow().clone());
            final_states.push((
                cluster.instance(red_master).local_buckets.borrow().clone(),
                cluster.instance(blue_master).local_buckets.borrow().clone(),
            ));
        }

        for i in 1..RERUNS {
            assert_eq!(
                traces[0], traces[i],
                "[two_tier] action trace diverged on rerun {i}"
            );
            assert_eq!(
                final_states[0], final_states[i],
                "[two_tier] final cluster state diverged on rerun {i}"
            );
        }
    }

    {
        let seed = 1770229753053180;
        let bucket_count = 3000;
        let tier = "red";
        let (first_replicaset, second_replicaset) = ("red_1", "red_2");
        let (first_master, first_replica) = ("red_1_1", "red_1_2");
        let (second_master, second_replica) = ("red_2_1", "red_2_2");
        let mut traces = Vec::with_capacity(RERUNS);
        let mut final_states = Vec::with_capacity(RERUNS);

        for _ in 0..RERUNS {
            let cluster = setup_by_spec(
                seed,
                &[(
                    tier,
                    bucket_count,
                    &[
                        (
                            first_replicaset,
                            (2, first_master),
                            &[(3, first_replica)],
                            first_half(bucket_count),
                        ),
                        (
                            second_replicaset,
                            (4, second_master),
                            &[(5, second_replica)],
                            second_half(bucket_count),
                        ),
                    ],
                )],
            );

            for name in cluster.instance_names() {
                request_resharding_status(&cluster, &name, ReshardingStatus::Initialize);
            }
            run_until_converged(&cluster);

            traces.push(cluster.trace.borrow().clone());
            final_states.push(
                cluster
                    .instances()
                    .into_iter()
                    .map(|i| i.local_buckets.borrow().clone())
                    .collect::<Vec<_>>(),
            );
        }

        for i in 1..RERUNS {
            assert_eq!(
                traces[0], traces[i],
                "[replicated] action trace diverged on rerun {i}"
            );
            assert_eq!(
                final_states[0], final_states[i],
                "[replicated] final cluster state diverged on rerun {i}"
            );
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// proc_resharding_confirm_active & proc_resharding_confirm_no_read_refs
////////////////////////////////////////////////////////////////////////////////

/// No timeout in these tests is supposed to expire: the handlers bound their
/// waits by `fiber::clock`, i.e. real time, not the scheduler's steps, so an
/// expiring one would make the outcome depend on how fast the test runs.
const CONFIRM_RPC_TIMEOUT: Duration = Duration::from_secs(3600);

/// Whether one of `instance_name`'s fibers is parked in `state`.
fn some_fiber_is_parked(
    cluster: &PretendCluster,
    instance_name: &str,
    state: impl Fn(&FiberState) -> bool,
) -> bool {
    let instance = cluster.instance(instance_name);
    let fibers = instance.fibers.borrow();
    fibers.values().any(|fiber| state(&fiber.state()))
}

/// Takes the response out of `slot`, panicking if there's none yet.
fn take_rpc_response<T>(slot: &RpcResponseSlot<T>, what: &str) -> Result<T> {
    let Some(res) = slot.borrow_mut().take() else {
        panic!("{what}: no response");
    };
    res
}

/// What the sender's master does to a "sent" range of [`commit_sent_bucket_range`]
/// before it asks its replicas to confirm that nobody reads it: marks the range
/// "sent" in its own `_bucket` and bumps its bucket state version, so that
/// the replicas can tell when their `_bucket` has caught up with that.
///
/// Returns the version to put into [`ConfirmNoReadRefsRequest::current_bucket_state_version`].
fn commit_sender_marked_range_sent(cluster: &PretendCluster) -> u64 {
    let version = commit_sender_bucket_state(
        cluster,
        "storage_1",
        "storage_2",
        sent_range(),
        VshardBucketState::Sent,
    );
    commit_bucket_state_version_bump(cluster, "storage_1");
    version
}

/// `proc_resharding_confirm_active` sent to a receiver which hasn't activated
/// its copy of a "sent" range yet answers only once it has.
fn do_simulation_confirm_active_waits_for_activation(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 300;
    let (sender, receiver) = ("storage_1_1", "storage_2_1");
    let cluster = setup_sender_and_receiver(params.seed, bucket_count, None, None);
    // The sender's loop is left out: the request below is what it would send.
    request_resharding_status(&cluster, sender, ReshardingStatus::Idle);

    commit_sent_bucket_range(&cluster, "storage", "storage_1", "storage_2", sent_range());
    catch_up_on_raft_log(&cluster);
    assert!(local_buckets_are_in_state(
        &cluster,
        receiver,
        sent_range(),
        VshardBucketState::Receiving
    ));
    let target_bucket_state_version = cluster
        .most_applied_instance()
        .topology
        .get()
        .replicaset_by_name("storage_2")
        .expect("must exist")
        .target_bucket_state_version;

    let response = send_rpc(
        &cluster,
        sender,
        receiver,
        proc_name!(proc_resharding_confirm_active),
        ConfirmActiveBucketsRequest {
            target_bucket_state_version,
            replicaset_name: "storage_2".into(),
            range: sent_range(),
            timeout: CONFIRM_RPC_TIMEOUT,
        },
        CONFIRM_RPC_TIMEOUT,
    );
    request_resharding_status(&cluster, receiver, ReshardingStatus::Resharding);
    run_until(
        &cluster,
        || response.borrow().is_some(),
        "proc_resharding_confirm_active never answered",
    );

    if let Err(e) = take_rpc_response(&response, "proc_resharding_confirm_active") {
        panic!("proc_resharding_confirm_active failed: {e}");
    }
    assert!(local_buckets_are_in_state(
        &cluster,
        receiver,
        sent_range(),
        VshardBucketState::Active
    ));
}

#[::tarantool::test]
fn simulation_confirm_active_waits_for_activation_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053200);
    do_simulation_confirm_active_waits_for_activation(params);
}

#[::tarantool::test]
fn simulation_confirm_active_waits_for_activation_random() {
    do_simulation_confirm_active_waits_for_activation(ReshardingTestParameters::with_fresh_seed());
}

/// `proc_resharding_confirm_no_read_refs` on a replica which holds an "ro"
/// ref on a bucket of the "sent" range waits for the ref to go away, and
/// answers that nothing is refed any more once it has.
fn do_simulation_confirm_no_read_refs_waits_for_ro_ref(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 300;
    let (sender, sender_replica) = ("storage_1_1", "storage_1_2");
    let cluster =
        setup_sender_and_receiver(params.seed, bucket_count, Some((3, sender_replica)), None);
    // The loops are left out: the harness plays the sender's master.
    request_resharding_status(&cluster, sender, ReshardingStatus::Idle);
    request_resharding_status(&cluster, "storage_2_1", ReshardingStatus::Idle);

    let refed_bucket_id = BUCKET_ID_MIN;
    bucket_ref_ro(&cluster, sender_replica, refed_bucket_id, true);

    commit_sent_bucket_range(&cluster, "storage", "storage_1", "storage_2", sent_range());
    let current_bucket_state_version = commit_sender_marked_range_sent(&cluster);

    let response = send_rpc(
        &cluster,
        sender,
        sender_replica,
        proc_name!(proc_resharding_confirm_no_read_refs),
        ConfirmNoReadRefsRequest {
            current_bucket_state_version,
            range: sent_range(),
            timeout: CONFIRM_RPC_TIMEOUT,
        },
        CONFIRM_RPC_TIMEOUT,
    );
    // Gets as far as waiting for the ref to be dropped, and no further.
    run_until(
        &cluster,
        || {
            some_fiber_is_parked(&cluster, sender_replica, |state| {
                matches!(state, FiberState::WaitBucketGeneration { .. })
            })
        },
        "proc_resharding_confirm_no_read_refs never waited for the ro ref",
    );
    assert!(response.borrow().is_none());

    bucket_ref_ro(&cluster, sender_replica, refed_bucket_id, false);
    run_until(
        &cluster,
        || response.borrow().is_some(),
        "proc_resharding_confirm_no_read_refs never answered",
    );

    match take_rpc_response(&response, "proc_resharding_confirm_no_read_refs") {
        Ok(response) => assert_eq!(response.still_refed, Vec::<u64>::new()),
        Err(e) => panic!("proc_resharding_confirm_no_read_refs failed: {e}"),
    }
}

#[::tarantool::test]
fn simulation_confirm_no_read_refs_waits_for_ro_ref_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053201);
    do_simulation_confirm_no_read_refs_waits_for_ro_ref(params);
}

#[::tarantool::test]
fn simulation_confirm_no_read_refs_waits_for_ro_ref_random() {
    do_simulation_confirm_no_read_refs_waits_for_ro_ref(ReshardingTestParameters::with_fresh_seed());
}

/// `proc_resharding_confirm_no_read_refs` on a replica whose sharded
/// replication is behind the version in the request — its raft log isn't,
/// the two streams are independent — waits for its `_bucket` to catch up
/// before it looks at the refs.
fn do_simulation_confirm_no_read_refs_waits_for_sharded_replication(
    params: ReshardingTestParameters,
) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 300;
    let (sender, sender_replica) = ("storage_1_1", "storage_1_2");
    let cluster =
        setup_sender_and_receiver(params.seed, bucket_count, Some((3, sender_replica)), None);
    // The loops are left out: the harness plays the sender's master.
    request_resharding_status(&cluster, sender, ReshardingStatus::Idle);
    request_resharding_status(&cluster, "storage_2_1", ReshardingStatus::Idle);

    set_sharded_replication_paused(&cluster, sender_replica, true);
    commit_sent_bucket_range(&cluster, "storage", "storage_1", "storage_2", sent_range());
    let current_bucket_state_version = commit_sender_marked_range_sent(&cluster);

    let response = send_rpc(
        &cluster,
        sender,
        sender_replica,
        proc_name!(proc_resharding_confirm_no_read_refs),
        ConfirmNoReadRefsRequest {
            current_bucket_state_version,
            range: sent_range(),
            timeout: CONFIRM_RPC_TIMEOUT,
        },
        CONFIRM_RPC_TIMEOUT,
    );
    run_until(
        &cluster,
        || {
            some_fiber_is_parked(&cluster, sender_replica, |state| {
                matches!(state, FiberState::WaitLocalBucketStateVersion { .. })
            })
        },
        "proc_resharding_confirm_no_read_refs never waited for the sharded replication",
    );
    assert!(response.borrow().is_none());
    assert!(
        cluster
            .instance(sender_replica)
            .local_bucket_state_version
            .get()
            < current_bucket_state_version
    );

    set_sharded_replication_paused(&cluster, sender_replica, false);
    run_until(
        &cluster,
        || response.borrow().is_some(),
        "proc_resharding_confirm_no_read_refs never answered",
    );

    match take_rpc_response(&response, "proc_resharding_confirm_no_read_refs") {
        Ok(response) => assert_eq!(response.still_refed, Vec::<u64>::new()),
        Err(e) => panic!("proc_resharding_confirm_no_read_refs failed: {e}"),
    }
    assert!(local_buckets_are_in_state(
        &cluster,
        sender_replica,
        sent_range(),
        VshardBucketState::Sent
    ));
}

#[::tarantool::test]
fn simulation_confirm_no_read_refs_waits_for_sharded_replication_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053202);
    do_simulation_confirm_no_read_refs_waits_for_sharded_replication(params);
}

#[::tarantool::test]
fn simulation_confirm_no_read_refs_waits_for_sharded_replication_random() {
    do_simulation_confirm_no_read_refs_waits_for_sharded_replication(
        ReshardingTestParameters::with_fresh_seed(),
    );
}

/// A `proc_resharding_confirm_no_read_refs` request which arrives after the
/// replica's `_bucket` has moved past the version it asks about (e.g. it
/// was held up in transit while a retry of it got answered and the range went
/// "garbage") is rejected: the state it asks about is gone.
fn do_simulation_confirm_no_read_refs_rejects_stale_request(params: ReshardingTestParameters) {
    tlog!(Info, "random seed: {}", params.seed);

    let bucket_count = 300;
    let (sender, sender_replica) = ("storage_1_1", "storage_1_2");
    let cluster =
        setup_sender_and_receiver(params.seed, bucket_count, Some((3, sender_replica)), None);
    // The loops are left out: the harness plays the sender's master.
    request_resharding_status(&cluster, sender, ReshardingStatus::Idle);
    request_resharding_status(&cluster, "storage_2_1", ReshardingStatus::Idle);

    commit_sent_bucket_range(&cluster, "storage", "storage_1", "storage_2", sent_range());
    let current_bucket_state_version = commit_sender_marked_range_sent(&cluster);
    let garbage_version = commit_sender_bucket_state(
        &cluster,
        "storage_1",
        "storage_2",
        sent_range(),
        VshardBucketState::Garbage,
    );
    assert!(garbage_version > current_bucket_state_version);
    catch_up_on_sharded_wal(&cluster, sender_replica);

    let response = send_rpc(
        &cluster,
        sender,
        sender_replica,
        proc_name!(proc_resharding_confirm_no_read_refs),
        ConfirmNoReadRefsRequest {
            current_bucket_state_version,
            range: sent_range(),
            timeout: CONFIRM_RPC_TIMEOUT,
        },
        CONFIRM_RPC_TIMEOUT,
    );
    run_until(
        &cluster,
        || response.borrow().is_some(),
        "proc_resharding_confirm_no_read_refs never answered",
    );

    match take_rpc_response(&response, "proc_resharding_confirm_no_read_refs") {
        Ok(response) => panic!("a stale request was answered: {response:?}"),
        Err(e) => assert_eq!(
            e.error_code(),
            ErrorCode::BucketStateVersionMismatch as u32,
            "{e}"
        ),
    }
}

#[::tarantool::test]
fn simulation_confirm_no_read_refs_rejects_stale_request_fixed() {
    let params = ReshardingTestParameters::with_seed(1770229753053203);
    do_simulation_confirm_no_read_refs_rejects_stale_request(params);
}

#[::tarantool::test]
fn simulation_confirm_no_read_refs_rejects_stale_request_random() {
    do_simulation_confirm_no_read_refs_rejects_stale_request(
        ReshardingTestParameters::with_fresh_seed(),
    );
}
