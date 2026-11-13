//! This file defines [`ReshardingAction`] & [`ReshardingActionKind`] enums by
//! means of the [`define_ReshardingAction`] macro.
//!
//! Variants of enum [`ReshardingAction`] are structs which are also defined in
//! here and describe actions to be performed in [`resharder_loop`] as part of
//! the bucket rebalancing algorithm.
//!
//! For each variant of [`ReshardingAction`] there's an identically named variant
//! of [`ReshardingActionKind`], but the latter enum doesn't contain any
//! associated data, so it can be used for debugging, tracking progess, etc.
//! It's basically something like rust's [`std::mem::Discriminant`], but with
//! more functionality.
//!
//! [`resharder_loop`]: crate::resharder::resharder_loop
//! [`define_ReshardingAction`]: crate::define_ReshardingAction
use crate::catalog::pico_bucket::BucketIdRange;
use crate::catalog::pico_bucket::BucketState;
use crate::instance::InstanceName;
use crate::resharder::sharded_tables::TableData;
use crate::resharder::walk_sharded_data::WalkShardedDataOffset;
use crate::traft::op::Dml;
use crate::vshard::VshardBucketRecord;
use crate::vshard::VshardBucketState;
use smol_str::SmolStr;
use std::time::Duration;

////////////////////////////////////////////////////////////////////////////////
// ReshardingAction
////////////////////////////////////////////////////////////////////////////////

// See module-level doc-comments.
crate::define_ReshardingAction! {
    pub struct GoIdle {
        pub did_something: bool,
    }

    pub struct SleepDueToBackoff {
        pub timeout: Duration,
    }

    pub struct AcquireVshardMoveLock {
    }

    pub struct UpdateLocalBucketState {
        pub from_state: Option<VshardBucketState>,
        pub to_state: VshardBucketState,
        pub range: BucketIdRange,
        pub changes: Vec<VshardBucketRecord>,
        pub local_bucket_state_version: u64,
    }

    pub struct BumpGlobalBucketStateVersion {
        pub version_bump: Vec<Dml>,
        pub version: u64,
    }

    pub struct UpdateGlobalBucketStates {
        pub range: BucketIdRange,
        pub target_replicaset: SmolStr,
        pub new_state: BucketState,
        pub state_updates: Vec<Dml>,
        pub sender_local_bucket_state_version: u64,
        pub sender_bucket_state_version: u64,
        pub receiver_bucket_state_version: u64,
        pub next_offset: Option<WalkShardedDataOffset>,
    }

    pub struct ConfirmBucketsActive {
        pub target_master: InstanceName,
        pub target_replicaset: SmolStr,
        pub rpc: crate::rpc::sharding::ConfirmActiveBucketsRequest,
    }

    pub struct ConfirmNoReadRefs {
        pub target_replicaset: SmolStr,
        /// List of replicas in the this replicaset.
        pub targets: Vec<InstanceName>,
        pub rpc: crate::rpc::sharding::ConfirmNoReadRefsRequest,
    }

    pub struct RemoveShardedTableData {
        pub tuples_count: u64,
        pub tables_keys: Vec<TableData>,
    }

    pub struct RemoveShardedBuckets {
        pub range: BucketIdRange,
        pub local_bucket_state_version: u64,
    }

    pub struct ConfirmNoReceivingInProgress {
        pub target_bucket_state_version: u64,
    }

    pub struct ReleaseVshardMoveLock {
    }

    pub struct FinalizeLocalBucketStateVersion {
        pub version: u64,
    }

    pub struct FinalizeGlobalBucketStateVersion {
        pub tier_name: SmolStr,
        pub version_bump: Vec<Dml>,
        pub version: u64,
    }
}

impl Default for ReshardingAction {
    fn default() -> Self {
        Self::GoIdle(GoIdle {
            did_something: false,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////
// define_ReshardingAction macro
////////////////////////////////////////////////////////////////////////////////

// NOTE: it's marked with `macro_export` so that it can be used before it's
// declaration in the file. We do this for readability.
#[macro_export]
macro_rules! define_ReshardingAction {
    (
        $(
            $(#[$struct_meta:meta])*
            pub struct $action:ident {
                $(
                    $(#[$field_meta:meta])*
                    pub $field:ident: $field_ty:ty,
                )*
            }
        )+
    ) => {
        $(
            $(#[$struct_meta])*
            pub struct $action {
                $(
                    $(#[$field_meta])*
                    pub $field: $field_ty,
                )*
            }

            impl From<$action> for ReshardingAction {
                fn from(s: $action) -> Self {
                    Self::$action(s)
                }
            }

            impl $action {
                #[allow(dead_code)]
                pub const KIND: ReshardingActionKind = ReshardingActionKind::$action;
            }
        )+

        // We don't care about `large_enum_variant` in this case, because this
        // enum is only stored on the stack and never even gets copied.
        #[allow(clippy::large_enum_variant)]
        pub enum ReshardingAction {
            $(
                $(#[$struct_meta])*
                $action ( $action ),
            )+
        }

        impl ReshardingAction {
            pub fn kind(&self) -> ReshardingActionKind {
                match self {
                    $(
                        Self::$action { .. } => ReshardingActionKind::$action,
                    )+
                }
            }
        }

        #[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
        pub enum ReshardingActionKind {
            $(
                $(#[$struct_meta])*
                $action,
            )+
        }

        impl ::std::fmt::Display for ReshardingActionKind {
            fn fmt(&self, f: &mut ::std::fmt::Formatter) -> ::std::fmt::Result {
                write!(f, "{self:?}")
            }
        }
    }
}

#[macro_export]
macro_rules! debug_assert_action_kind {
    ($action:expr, $pattern:pat) => {
        debug_assert!(
            matches!($action, $pattern),
            "Unexpected ReshardingActionKind: {:?}, expected this: {}",
            $action.kind(),
            stringify!($pattern)
        );
    };
}
