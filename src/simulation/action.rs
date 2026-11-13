use crate::instance::InstanceName;
use crate::resharder::ReshardingStatus;
#[allow(unused_imports)]
use crate::simulation::cluster::PretendCluster;
use crate::simulation::fiber::FiberState;
use crate::simulation::fiber::PretendFiberId;
#[allow(unused_imports)]
use crate::simulation::instance::PretendInstance;
use crate::simulation::raft::PretendCasOutcome;
use crate::simulation::rpc::RpcDelivery;
use crate::simulation::sharded_wal::WalOutcome;
use crate::traft::op::Dml;
use crate::traft::op::Op;
use crate::traft::RaftIndex;
use std::rc::Rc;

/// An enumeration of actions which the simulation engine can perform.
///
/// Actions are performed in [`do_action`].
///
/// Each performed action is recorded into [`PretendCluster::trace`] which is
/// used for debugging.
///
/// [`do_action`]: crate::simulation::engine::do_action
#[derive(Clone, PartialEq, Eq)]
pub enum PretendAction {
    /// Wakeup the resharder_loop on the given `instance` and set it's
    /// requested `status`.
    RequestReshardingStatus {
        instance: InstanceName,
        status: ReshardingStatus,
    },

    /// `instance` applies a raft entry at given `index` to it's local state.
    /// Applies global DML and advances the instance's [`PretendInstance::applied_index`].
    AdvanceGlobal {
        instance: InstanceName,
        index: RaftIndex,

        /// Dmls contained in the entry.
        ///
        /// This is `None` when returned from [`determine_potential_actions`]
        /// and is set when the operation is performed in [`do_action`] for
        /// debugging purposes.
        ///
        /// [`determine_potential_actions`]: crate::simulation::engine::determine_potential_actions
        /// [`do_action`]: crate::simulation::engine::do_action
        dmls: Option<Rc<[Dml]>>,
    },

    /// `instance` applies the sharded WAL entry at given `lsn` to it's local
    /// state. Applies the corresponding WAL entry payload and advances
    /// instance's [`PretendInstance::sharded_lsn`].
    AdvanceSharded {
        instance: InstanceName,
        lsn: usize,

        /// Payload contained in the entry. Stored as string for simplicity,
        /// only used for debugging.
        ///
        /// This is `None` when returned from [`determine_potential_actions`]
        /// and is set when the operation is performed in [`do_action`] for
        /// debugging purposes.
        ///
        /// [`determine_potential_actions`]: crate::simulation::engine::determine_potential_actions
        /// [`do_action`]: crate::simulation::engine::do_action
        entry: Option<String>,
    },

    /// Resolves the first CAS request in [`PretendInstance::cas_outbox`] of
    /// given `instance`.
    ///
    /// Request resolution is stored to `outcome` after the action is performed
    /// and saved to [`PretendCluster::trace`].
    ResolveCasRequest {
        instance: InstanceName,
        outcome: Option<PretendCasOutcome>,
    },

    /// Resolves the first enqueued WAL write in
    /// [`PretendInstance::unstable_wal`] of given `instance`.
    ///
    /// The `outcome` is stored when the action is performed and saved to the
    /// trace.
    CommitWalWrite {
        instance: InstanceName,
        outcome: Option<WalOutcome>,
    },

    /// Determines the fate of the first enqueued RPC request in
    /// [`PretendInstance::rpc_inbox`] of given `instance`.
    ///
    /// Either injects a fault and drops the request.
    ///
    /// Or delivers it and spawns a handler fiber for it.
    ///
    /// The `outcome` records the engine's decision: delivered or dropped.
    ///
    /// The handler fiber runs like any other fiber: it parks on the same
    /// registry, and the engine's actions drive it to its next park.
    DeliverRpc {
        instance: InstanceName,
        proc_name: &'static str,
        outcome: Option<RpcDelivery>,
    },

    /// Wakes the given fiber. It's wait must be satisfiable.
    SatisfyWait {
        fiber: PretendFiberId,
        state: FiberState,
    },

    /// Same as `RequestReshardingAction` but more specific.
    // TODO: remove in favour of `RequestReshardingStatus`.
    GovernorPoke { instance: InstanceName },

    /// Pauses the sharded replication stream of given instance for testing purposes.
    SetShardedReplicationPaused {
        instance: InstanceName,
        paused: bool,
    },

    /// Wakes the given fiber without satisfying it's wait. For example if the
    /// fiber is parked on `wait_index`, that operation will return a timeout
    /// error.
    TimeoutWait {
        fiber: PretendFiberId,
        state: FiberState,
    },

    /// Simulates a crash of a given `instance`.
    CrashInstance { instance: InstanceName },

    /// Simulates a restart of a previously crashed `instance`.
    RestartInstance { instance: InstanceName },

    /// World action: somebody takes a vshard storage ref on `instance`.
    RequestStorageRef { instance: InstanceName },

    /// World action: a storage ref is dropped.
    DropStorageRef { instance: InstanceName },

    /// Acquires or releases a "ro" ref on a bucket with given `bucket_id` on
    /// `instance`.
    BucketRefRo {
        instance: InstanceName,
        bucket_id: u64,
        on: bool,
    },
}

impl std::fmt::Debug for PretendAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RequestReshardingStatus { instance, status } => {
                write!(f, "RequestReshardingStatus({instance}, {status:?})")
            }
            Self::AdvanceGlobal {
                instance,
                index,
                dmls,
            } => {
                write!(f, "AdvanceGlobal({instance}, {index}")?;
                for dml in dmls.iter().flat_map(|dmls| dmls.iter()) {
                    // Reuse `Op`s pretty Display impl
                    write!(f, ", {}", Op::Dml(dml.clone()))?;
                }
                write!(f, ")")
            }
            Self::AdvanceSharded {
                instance,
                lsn,
                entry,
            } => {
                write!(f, "AdvanceSharded({instance}, {lsn}")?;
                if let Some(entry) = entry {
                    write!(f, ", {entry}")?;
                } else {
                    write!(f, ", None")?;
                }
                write!(f, ")")
            }
            Self::ResolveCasRequest { instance, outcome } => {
                write!(f, "ResolveCasRequest({instance}, {outcome:?})")
            }
            Self::CommitWalWrite { instance, outcome } => {
                write!(f, "CommitWalWrite({instance}, {outcome:?})")
            }
            Self::DeliverRpc {
                instance,
                proc_name,
                outcome,
            } => {
                write!(f, "DeliverRpc({instance}, {proc_name}, {outcome:?})")
            }
            Self::SatisfyWait { fiber, state } => {
                write!(f, "SatisfyWait({fiber}, {state:?})")
            }
            Self::GovernorPoke { instance } => {
                write!(f, "GovernorPoke({instance})")
            }
            Self::SetShardedReplicationPaused { instance, paused } => {
                write!(f, "SetShardedReplicationPaused({instance}, {paused})")
            }
            Self::TimeoutWait { fiber, state } => {
                write!(f, "TimeoutWait({fiber}, {state:?})")
            }
            Self::CrashInstance { instance } => {
                write!(f, "CrashInstance({instance})")
            }
            Self::RestartInstance { instance } => {
                write!(f, "RestartInstance({instance})")
            }
            Self::RequestStorageRef { instance } => {
                write!(f, "RequestStorageRef({instance})")
            }
            Self::DropStorageRef { instance } => {
                write!(f, "DropStorageRef({instance})")
            }
            Self::BucketRefRo {
                instance,
                bucket_id,
                on,
            } => {
                write!(f, "BucketRefRo({instance}, {bucket_id}, {on})")
            }
        }
    }
}
