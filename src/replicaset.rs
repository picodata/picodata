use super::instance::InstanceName;
use crate::catalog_cache::CatalogCacheRef;
use crate::config::{AlterSystemParameters, ReplicationMode};
use crate::instance::Instance;
use crate::sync_replication::{count_replicaset_members, synchro_quorum_breaking_tie};
use ::tarantool::tuple::Encode;
use ::tarantool::vclock::Vclock;
use smol_str::SmolStr;

// TODO: this redundant boilerplate needs to be removed
crate::define_smolstr_newtype! {
    /// Unique name of a replicaset.
    ///
    /// This is a new-type style wrapper around String,
    /// to distinguish it from other strings.
    pub struct ReplicasetName(pub SmolStr);
}

pub type Weight = f64;

////////////////////////////////////////////////////////////////////////////////
/// Replicaset info
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct Replicaset {
    /// Primary identifier.
    pub name: ReplicasetName,

    /// UUID used to identify replicasets by tarantool's subsystems.
    pub uuid: SmolStr,

    /// Instance name of the current replication leader.
    pub current_master_name: InstanceName,

    /// Name of instance which should become the replication leader.
    pub target_master_name: InstanceName,

    /// Name of the tier the replicaset belongs to.
    pub tier: SmolStr,

    /// Sharding weight of the replicaset.
    ///
    /// Determines the portion of the tier's buckets which will be stored in
    /// this replicaset.
    pub weight: Weight,

    /// Describes how the `weight` is chosen: either automatically by governor,
    /// or manually by the user.
    pub weight_origin: WeightOrigin,

    /// Current state of the replicaset. This is set to `NotReady` when the
    /// replicaset is not filled up to the tier's replication factor.
    pub state: ReplicasetState,

    /// Version number of the replication configuration which was most recently applied to this replicaset.
    /// If this is not equal to the value of target_config_version,
    /// then the actual runtime replication configuration may be different on different instances.
    ///
    /// The replication config consists of:
    /// - box.cfg.replication
    /// - box.cfg.read_only
    pub current_config_version: u64,

    /// Version number of the replication configuration which should be applied to this replicaset.
    /// If this is equal to the value of current_config_version, then the configuration is up to date.
    pub target_config_version: u64,

    /// Vclock of the current master at the moment it was promoted.
    pub promotion_vclock: Vclock,

    /// Is increased everytime [`Self::current_master_name`] changes.
    ///
    /// It can be used to guard against requests from deposed masters.
    // XXX maybe it should instead increase each time target_master_name
    // changes? But in that case the user can change target_master_name without
    // bumping the version and everything breaks...
    #[serde(default)]
    pub master_change_counter: u64,

    /// Version of the bucket distribution which is currently applied on this replicaset.
    ///
    /// If `current_bucket_state_version` != `target_bucket_state_version` then
    /// bucket rebalancing is currently in progress on this replicaset.
    #[serde(default)]
    pub current_bucket_state_version: u64,

    /// Version of the bucket distribution which should be applied on this replicaset.
    ///
    /// This value is increased everytime the bucket rebalancing process starts.
    #[serde(default)]
    pub target_bucket_state_version: u64,
}
impl Encode for Replicaset {}

impl Replicaset {
    /// Index of field "uuid" in the table _pico_replicaset format.
    ///
    /// Index of first field is 0.
    pub const FIELD_REPLICASET_UUID: u32 = 1;

    /// Index of field "target_master_name" in the table _pico_replicaset format.
    pub const FIELD_TARGET_MASTER_NAME: u32 = 3;

    /// Index of field "tier" in the table _pico_replicaset format.
    pub const FIELD_TIER: u32 = 4;

    /// Index of field "state" in the table _pico_replicaset format.
    pub const FIELD_STATE: u32 = 7;

    #[inline]
    pub fn with_one_instance(master: &Instance) -> Replicaset {
        Replicaset {
            name: master.replicaset_name.clone(),
            uuid: master.replicaset_uuid.clone(),
            current_master_name: master.name.clone(),
            target_master_name: master.name.clone(),
            tier: master.tier.clone(),
            weight: 0.,
            weight_origin: WeightOrigin::Auto,
            state: ReplicasetState::NotReady,
            current_config_version: 0,
            target_config_version: 0,
            promotion_vclock: Vclock::from([]),
            master_change_counter: 0,
            current_bucket_state_version: 0,
            target_bucket_state_version: 0,
        }
    }

    /// Format of the _pico_replicaset global table.
    #[inline(always)]
    pub fn format() -> Vec<::tarantool::space::Field> {
        use ::tarantool::space::{Field, FieldType};
        vec![
            Field::from(("name", FieldType::String)),
            Field::from(("uuid", FieldType::String)),
            Field::from(("current_master_name", FieldType::String)),
            Field::from(("target_master_name", FieldType::String)),
            Field::from(("tier", FieldType::String)),
            Field::from(("weight", FieldType::Double)),
            Field::from(("weight_origin", FieldType::String)),
            Field::from(("state", FieldType::String)),
            Field::from(("current_config_version", FieldType::Unsigned)),
            Field::from(("target_config_version", FieldType::Unsigned)),
            Field::from(("promotion_vclock", FieldType::Map)),
            Field::from(("master_change_counter", FieldType::Unsigned)).is_nullable(true),
            Field::from(("current_bucket_state_version", FieldType::Unsigned)).is_nullable(true),
            Field::from(("target_bucket_state_version", FieldType::Unsigned)).is_nullable(true),
        ]
    }

    #[inline(always)]
    pub fn master_is_transitioning(&self) -> bool {
        self.current_master_name != self.target_master_name
    }

    #[inline(always)]
    pub fn resharding_in_progress(&self) -> bool {
        self.current_bucket_state_version != self.target_bucket_state_version
    }

    /// Returns the name of instance which should be the master replica at this
    /// moment.
    ///
    /// Returns `None` if the role of the master is transitioning from
    /// [`Self::current_master_name`] to [`Self::target_master_name`].
    ///
    /// NOTE if this function returns `None` then all replicas should be
    /// read-only.
    pub fn effective_master_name(&self) -> Option<&InstanceName> {
        if self.master_is_transitioning() {
            return None;
        }

        Some(&self.current_master_name)
    }

    /// Whether the vshard storage of the replicaset may have a master.
    ///
    /// In a sync tier a replicaset which hasn't gathered its replication
    /// factor may have no synchro quorum, see `synchro_quorum`. Its
    /// master can't configure the vshard storage then: that runs vshard
    /// DDL (creation of `_bucket`), which waits for the quorum forever,
    /// because the system spaces are synchronous. So it has no master
    /// in the config until it's Ready. A replicaset being expelled keeps
    /// its master: its buckets are sent away from it.
    ///
    /// In an async tier the quorum is the majority of the members the
    /// replicaset has, so it's never out of reach because of that.
    pub fn may_have_vshard_master(&self, replication_mode: ReplicationMode) -> bool {
        !replication_mode.is_sync()
            || self.state == ReplicasetState::Ready
            || self.state == ReplicasetState::ToBeExpelled
    }

    /// A dummy instance of the type for use in tests.
    #[inline(always)]
    pub fn for_tests() -> Self {
        Self {
            name: "r1".into(),
            uuid: "r1-uuid".into(),
            current_master_name: "i".into(),
            target_master_name: "j".into(),
            tier: "storage".into(),
            weight: 13.37,
            weight_origin: WeightOrigin::Auto,
            state: ReplicasetState::Ready,
            current_config_version: 13,
            target_config_version: 13,
            promotion_vclock: Vclock::from([420, 69105]),
            master_change_counter: 24,
            current_bucket_state_version: 37,
            target_bucket_state_version: 37,
        }
    }
}

impl std::fmt::Display for Replicaset {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "({}, master: {}, tier: {}, weight: {}, weight_origin: {}, state: {})",
            self.name,
            crate::util::Transition {
                from: &self.current_master_name,
                to: &self.target_master_name,
            },
            self.tier,
            self.weight,
            self.weight_origin,
            self.state,
        )
    }
}

/// Returns the synchro quorum of the replicaset, see
/// [`synchro_quorum_breaking_tie`].
pub(crate) fn replicaset_synchro_quorum(
    replicaset: &Replicaset,
    topology_ref: &CatalogCacheRef,
    db_config: &AlterSystemParameters,
) -> crate::traft::Result<u8> {
    let tier = topology_ref.tier_by_name(&replicaset.tier)?;
    let members: Vec<&Instance> = topology_ref
        .all_instances()
        .filter(|instance| instance.replicaset_name == replicaset.name)
        .collect();
    let live_count = members
        .iter()
        .filter(|instance| instance.may_respond())
        .count();

    Ok(synchro_quorum_breaking_tie(
        db_config.replication_mode(&tier.name),
        tier.replication_factor,
        count_replicaset_members(members),
        live_count,
    ))
}

/// Returns whether responsive members form a synchro quorum.
pub(crate) fn has_synchro_quorum(
    replicaset: &Replicaset,
    topology_ref: &CatalogCacheRef,
    db_config: &AlterSystemParameters,
) -> bool {
    if replicaset.state == ReplicasetState::NotReady {
        return true;
    }
    let Ok(synchro_quorum) = replicaset_synchro_quorum(replicaset, topology_ref, db_config) else {
        return false;
    };

    let responsive_count = topology_ref
        .all_instances()
        .filter(|instance| instance.replicaset_name == replicaset.name && instance.may_respond())
        .count();

    responsive_count >= synchro_quorum as usize
}

::tarantool::define_str_enum! {
    /// Replicaset weight origin
    #[derive(Default)]
    pub enum WeightOrigin {
        /// Weight is determined by governor.
        #[default]
        Auto = "auto",

        /// Weight is specified by user.
        User = "user",
    }
}

::tarantool::define_str_enum! {
    /// Replicaset weight state
    #[derive(Default)]
    pub enum ReplicasetState {
        /// Replicaset is not filled up to the replication factor yet.
        ///
        /// Instances cannot store any sharded data.
        #[default]
        NotReady = "not-ready",

        /// Replicaset is fully operable.
        Ready = "ready",

        /// Replicaset is in the process of being expelled.
        ///
        /// This means that governor is currently waiting until all buckets are
        /// transferred away from this replicaset.
        ///
        /// No more instances can join this replicaset.
        ToBeExpelled = "to-be-expelled",

        /// Replicaset has been expelled.
        ///
        /// All instances from this replicaset have been expelled.
        ///
        /// No more instances can join this replicaset.
        Expelled = "expelled",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tarantool::tuple::ToTupleBuffer;

    #[test]
    fn matches_format() {
        let r = Replicaset::for_tests();
        let tuple_data = r.to_tuple_buffer().unwrap();
        let format = Replicaset::format();
        crate::util::check_tuple_matches_format(tuple_data.as_ref(), &format, "Replicaset::format");

        assert_eq!(
            format[Replicaset::FIELD_REPLICASET_UUID as usize].name,
            "uuid"
        );
        assert_eq!(
            format[Replicaset::FIELD_TARGET_MASTER_NAME as usize].name,
            "target_master_name"
        );
        assert_eq!(format[Replicaset::FIELD_TIER as usize].name, "tier");
        assert_eq!(format[Replicaset::FIELD_STATE as usize].name, "state");
    }
}
