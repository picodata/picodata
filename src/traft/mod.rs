//! Compatibility layer between Tarantool and `raft-rs`.

pub mod error;
pub(crate) mod network;
pub mod node;
pub mod op;
pub(crate) mod raft_storage;

use crate::instance::Instance;
use ::raft::prelude as raft;
use ::tarantool::tuple::Encode;
use error::to_error_other;
pub use network::ConnectionPool;
use op::Op;
use picodata_plugin::util::msgpack_decode_bin;
use protobuf::Message as _;
pub use raft_storage::transaction_raft;
pub use raft_storage::transaction_raft_replayable;
pub use raft_storage::RaftSpaceAccess;
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;
use std::convert::TryFrom;
use std::fmt::Debug;
use std::result::Result as StdResult;
use std::sync::atomic::AtomicU64;
use tarantool::error::BoxError;
use tarantool::error::TarantoolErrorCode;
use tarantool::tuple::Tuple;

pub type RaftId = u64;
pub type RaftTerm = u64;
pub type ResRowCount = u64;
pub type RaftIndex = u64;
pub type Address = SmolStr;
pub type Distance = u64;

pub const INIT_RAFT_TERM: RaftTerm = 1;

pub type Result<T, E = error::Error> = std::result::Result<T, E>;

::tarantool::define_str_enum! {
    /// An enumeration of system connection types that picodata supports.
    pub enum SystemConnectionType {
        Iproto = "iproto",
        Pgproto = "pgproto",
        Http = "http",
    }
}

/// Connection type that includes both system protocols and plugin listeners.
///
/// For system protocols (iproto, pgproto, http), use `ConnectionType::System`.
/// For plugin listeners, use `ConnectionType::Plugin { plugin, service }`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ConnectionType {
    /// System protocol connection type.
    System(SystemConnectionType),
    /// Plugin service listener.
    /// Stored as "plugin_name.service_name" in the database.
    Plugin { plugin: SmolStr, service: SmolStr },
}

impl ConnectionType {
    /// Creates a new plugin connection type.
    #[inline]
    pub fn plugin(plugin: impl Into<SmolStr>, service: impl Into<SmolStr>) -> Self {
        Self::Plugin {
            plugin: plugin.into(),
            service: service.into(),
        }
    }

    /// Returns the string representation for storage in _pico_peer_address.
    #[inline]
    pub fn as_storage_string(&self) -> SmolStr {
        match self {
            Self::System(ct) => ct.as_str().into(),
            Self::Plugin { plugin, service } => {
                smol_str::format_smolstr!("plugin:{}.{}", plugin, service)
            }
        }
    }

    /// Parses a storage string back into a ConnectionType.
    pub fn from_storage_string(s: &str) -> Self {
        if let Ok(ct) = s.parse::<SystemConnectionType>() {
            return Self::System(ct);
        }

        if let Some(rest) = s.strip_prefix("plugin:") {
            if let Some((plugin, service)) = rest.split_once('.') {
                return Self::Plugin {
                    plugin: plugin.into(),
                    service: service.into(),
                };
            }
            return Self::Plugin {
                plugin: rest.into(),
                service: SmolStr::default(),
            };
        }

        panic!("unknown connection type: {s}");
    }

    /// Returns the system connection type if this is a system type, or `None`
    /// for plugin listeners.
    #[inline]
    pub fn as_system(&self) -> Option<SystemConnectionType> {
        match self {
            Self::System(ct) => Some(*ct),
            Self::Plugin { .. } => None,
        }
    }
}

//////////////////////////////////////////////////////////////////////////////////////////
// RaftEntryId
//////////////////////////////////////////////////////////////////////////////////////////

/// A pair of raft entry index and term. Uniquely identifies a raft log entry.
/// Defines a strict lexicographical ordering equivalent to (term, index).
#[rustfmt::skip]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
#[derive(serde::Serialize, serde::Deserialize)]
pub struct RaftEntryId {
    pub index: RaftIndex,
    pub term: RaftTerm,
}
impl Encode for RaftEntryId {}

impl PartialOrd for RaftEntryId {
    #[inline(always)]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RaftEntryId {
    #[inline(always)]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.term, self.index).cmp(&(other.term, other.index))
    }
}

impl std::fmt::Display for RaftEntryId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[term: {}, index: {}]", self.term, self.index)
    }
}

//////////////////////////////////////////////////////////////////////////////////////////
/// Timestamps for raft read states.
///
/// Logical clock provides a cheap and easy way for generating globally unique identifiers.
///
/// - `count` is a simple in-memory counter. It's cheap to increment because it's volatile.
/// - `generation` should be persisted upon LogicalClock initialization to ensure the uniqueness.
/// - `id` corresponds to `raft_id` of the instance (that is already unique across nodes).
#[derive(Debug)]
pub struct LogicalClock {
    id: u64,
    generation: u64,
    // storing count as an atomic integer allows mutating it via a shared reference
    count: AtomicU64,
}

impl LogicalClock {
    pub fn new(id: u64, generation: u64) -> Self {
        Self {
            id,
            generation,
            count: AtomicU64::new(0),
        }
    }

    /// Increments the local counter and returns the current instant
    pub fn inc(&self) -> LogicalClockInstant {
        let prev_count = self
            .count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        LogicalClockInstant {
            id: self.id,
            generation: self.generation,
            count: prev_count + 1,
        }
    }
}

/// A logical instant generated by [`LogicalClock`].
#[derive(Copy, Clone, Debug, Default, Serialize, Deserialize, Hash, PartialEq, Eq)]
pub struct LogicalClockInstant {
    pub id: u64,
    pub generation: u64,
    pub count: u64,
}

impl std::fmt::Display for LogicalClockInstant {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}.{}.{}", self.id, self.generation, self.count)
    }
}

////////////////////////////////////////////////////////////////////////////////
// ReadStateContext
////////////////////////////////////////////////////////////////////////////////

/// Context of a raft read state request. Is required to distinguish between
/// responses to different read state requests.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReadStateContext {
    pub lc: LogicalClockInstant,
}

impl ReadStateContext {
    #[inline(always)]
    fn from_raft_ctx(ctx: &[u8]) -> Result<Self> {
        let res = rmp_serde::from_slice(ctx).map_err(tarantool::error::Error::from)?;
        Ok(res)
    }

    #[inline(always)]
    fn to_raft_ctx(&self) -> Vec<u8> {
        rmp_serde::to_vec_named(self).expect("out of memory")
    }
}

//////////////////////////////////////////////////////////////////////////////////////////
/// Serializable struct representing an address of a member of raft group.
///
/// Supports both system connection types ("iproto", "pgproto", "http") and
/// plugin service listeners. The `connection_type` field is stored as a plain
/// string in `_pico_peer_address`, so custom serde impls are used.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerAddress {
    /// Used for identifying raft nodes.
    /// Must be unique in the raft group.
    pub raft_id: RaftId,

    /// Inbound address used for communication with the node.
    /// Not to be confused with listen address.
    pub address: Address,

    /// Used for identifying the connection type.
    /// For example "iproto", "pgproto", or "plugin_name.service_name".
    pub connection_type: ConnectionType,
}
impl Encode for PeerAddress {}

// connection_type is stored as a plain string in the database, so we need
// custom serde impls that go through ConnectionType::as_storage_string /
// from_storage_string rather than the derived representation.
impl<'de> serde::Deserialize<'de> for PeerAddress {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(serde::Deserialize)]
        struct Raw {
            raft_id: RaftId,
            address: Address,
            connection_type: SmolStr,
        }

        let raw = Raw::deserialize(deserializer)?;
        Ok(Self {
            raft_id: raw.raft_id,
            address: raw.address,
            connection_type: ConnectionType::from_storage_string(&raw.connection_type),
        })
    }
}

impl serde::Serialize for PeerAddress {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("PeerAddress", 3)?;
        state.serialize_field("raft_id", &self.raft_id)?;
        state.serialize_field("address", &self.address)?;
        state.serialize_field("connection_type", &self.connection_type.as_storage_string())?;
        state.end()
    }
}

//////////////////////////////////////////////////////////////////////////////////////////
/// Serializable representation of `raft::prelude::Entry`.
///
/// See correspondig definition in `raft-rs`:
/// - <https://github.com/tikv/raft-rs/blob/v0.6.0/proto/proto/eraftpb.proto#L23>
///
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Entry {
    /// See correspondig definition in `raft-rs`:
    /// - <https://github.com/tikv/raft-rs/blob/v0.6.0/proto/proto/eraftpb.proto#L7>
    ///
    /// ```
    /// enum EntryType {
    ///     EntryNormal = 0,
    ///     EntryConfChange = 1,
    ///     EntryConfChangeV2 = 2,
    /// }
    /// ```
    #[serde(with = "entry_type_as_i32")]
    pub entry_type: raft::EntryType,
    pub index: RaftIndex,
    pub term: RaftTerm,

    /// Corresponding `entry.data`. Solely managed by `raft-rs`.
    #[serde(with = "serde_bytes")]
    pub data: Vec<u8>,

    /// Corresponding `entry.payload`. Managed by the Picodata.
    pub context: EntryContext,
}
impl Encode for Entry {}

impl Entry {
    /// Computes the number of bytes the entry with these fields will take up
    /// when encoded into a tuple and checks whether this tuple will fit.
    /// This function is used to catch early the entries which exceed the
    /// max_tuple_size threshold.
    pub fn check_tuple_size(
        space: tarantool::space::SpaceId,
        index: RaftIndex,
        term: RaftTerm,
        data: &[u8],
        context: &[u8],
    ) -> Result<(), usize> {
        // This capacity fits any msgpack value header and then some
        const CAPACITY: usize = 16;
        let mut dummy = [0_u8; CAPACITY];

        // Msgpack array of 5 elements, header needs 1 byte
        let msgpack_header_size = 1;

        // Entry type is an enum with only 3 variants, is encoded as 1 byte
        let entry_type_size = 1;

        // Encoded size of the raft index
        let mut buf = dummy.as_mut_slice();
        rmp::encode::write_uint(&mut buf, index).expect("buffer has enough capacity");
        let index_size = CAPACITY - buf.len();

        // Encoded size of the raft term
        let mut buf = dummy.as_mut_slice();
        rmp::encode::write_uint(&mut buf, term).expect("buffer has enough capacity");
        let term_size = CAPACITY - buf.len();

        // Encoded size of the raft-rs specific data field
        let mut buf = dummy.as_mut_slice();
        rmp::encode::write_bin_len(&mut buf, data.len() as _).expect("buffer has enough capacity");
        let data_header_size = CAPACITY - buf.len();
        let data_size = data_header_size + data.len();

        // Context is already encoded as msgpack value, so we use it's length as is
        let context_size = context.len();

        let total_size = msgpack_header_size
            + entry_type_size
            + index_size
            + term_size
            + data_size
            + context_size;
        Tuple::check_size(space, total_size).map_err(|_| total_size)
    }
}

mod entry_type_as_i32 {
    use ::raft::prelude as raft;
    use protobuf::Enum as _;
    use serde::{self, Deserialize, Deserializer, Serializer};

    use serde::de::Error as _;

    pub fn serialize<S>(t: &raft::EntryType, ser: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        ser.serialize_i32(t.value())
    }

    pub fn deserialize<'de, D>(de: D) -> Result<raft::EntryType, D::Error>
    where
        D: Deserializer<'de>,
    {
        let t = i32::deserialize(de)?;
        raft::EntryType::from_i32(t)
            .ok_or_else(|| D::Error::custom(format!("unknown entry type ({t})")))
    }
}

// This warning doesn't make any sense, because the enum is functionally
// equivalent to `Option<T>`, and clippy doesn't warn about `Option<T>` when `T`
// is large.
#[allow(clippy::large_enum_variant)]
/// Raft entry payload specific to the Picodata.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum EntryContext {
    Op(Op),
    #[default]
    None,
}
impl Encode for EntryContext {}

impl Entry {
    /// Returns the contained `Op` if it's an `EntryNormal`
    /// consuming `self` by value.
    pub fn into_op(self) -> Option<Op> {
        match self.context {
            EntryContext::Op(op) => Some(op),
            EntryContext::None => None,
        }
    }

    /// Whether the entry carries a topology change: a raft membership
    /// change, or a DML into a topology space. Such an entry persists
    /// durably, see `persist_needs_sync`.
    ///
    /// A membership change is recognized by its entry type, the normal
    /// entries are classified by their Op type.
    pub fn is_topology_change(&self) -> bool {
        if self.entry_type != raft::EntryType::EntryNormal {
            return true;
        }
        match &self.context {
            EntryContext::Op(op) => op.is_topology(),
            EntryContext::None => false,
        }
    }

    pub fn payload(&self) -> EntryPayload<'_> {
        match (self.entry_type, &self.context) {
            (raft::EntryType::EntryNormal, EntryContext::None) => {
                debug_assert!(self.data.is_empty());
                EntryPayload::NormalEmpty
            }
            (raft::EntryType::EntryNormal, EntryContext::Op(op)) => {
                debug_assert!(self.data.is_empty());
                EntryPayload::Normal(op)
            }
            (raft::EntryType::EntryConfChange, EntryContext::None) => {
                let mut cc = raft::ConfChange::default();
                cc.merge_from_bytes(&self.data).unwrap();
                EntryPayload::ConfChange(cc)
            }
            (raft::EntryType::EntryConfChangeV2, EntryContext::None) => {
                let mut cc = raft::ConfChangeV2::default();
                cc.merge_from_bytes(&self.data).unwrap();
                EntryPayload::ConfChangeV2(cc)
            }
            (e, c) => {
                crate::warn_or_panic!("Unexpected context `{:?}` for entry `{:?}`", c, e);
                EntryPayload::NormalEmpty
            }
        }
    }
}

impl std::fmt::Display for Entry {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "[index: {}, term: {}] ", self.index, self.term)?;
        let payload = self.payload();
        if matches!(
            payload,
            EntryPayload::ConfChange { .. } | EntryPayload::ConfChangeV2 { .. }
        ) {
            write!(f, "ConfChange")?;
        }
        write!(f, "{payload}")?;
        Ok(())
    }
}

#[derive(Debug)]
pub enum EntryPayload<'a> {
    NormalEmpty,
    Normal(&'a Op),
    ConfChange(raft::ConfChange),
    ConfChangeV2(raft::ConfChangeV2),
}

impl std::fmt::Display for EntryPayload<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        return match self {
            EntryPayload::NormalEmpty => f.write_str("-"),
            EntryPayload::Normal(op) => write!(f, "{op}"),
            EntryPayload::ConfChange(cc) => {
                write!(f, "{}({})", change_type(cc.change_type()), cc.node_id)
            }
            EntryPayload::ConfChangeV2(ccv2) => {
                write!(f, "{:?}(", ccv2.transition)?;
                let mut iter = ccv2.changes.iter();
                if let Some(cc) = iter.next() {
                    write!(f, "{}({})", change_type(cc.change_type()), cc.node_id)?;
                    for cc in iter.take(ccv2.changes.len() - 1) {
                        write!(f, ", {}({})", change_type(cc.change_type()), cc.node_id)?;
                    }
                }
                f.write_str(")")?;
                Ok(())
            }
        };

        const fn change_type(ct: raft::ConfChangeType) -> &'static str {
            match ct {
                raft::ConfChangeType::AddNode => "AddNode",
                raft::ConfChangeType::AddLearnerNode => "AddLearnerNode",
                raft::ConfChangeType::RemoveNode => "RemoveNode",
            }
        }
    }
}

impl EntryContext {
    #[inline]
    pub fn from_raft_entry(e: &raft::Entry) -> Result<Self> {
        if e.context.is_empty() {
            return Ok(Self::None);
        }
        let res: Self = rmp_serde::from_slice(&e.context).map_err(tarantool::error::Error::from)?;
        Ok(res)
    }

    #[inline]
    fn to_raft_ctx(&self) -> Vec<u8> {
        match self {
            Self::None => vec![],
            Self::Op(op) => rmp_serde::to_vec(op).expect("encoding may only fail due to oom"),
        }
    }

    #[inline(always)]
    fn to_raft_entry(&self) -> raft::Entry {
        let mut res = raft::Entry::new();
        res.set_entry_type(raft::EntryType::EntryNormal);
        res.context = self.to_raft_ctx();
        res
    }
}

impl TryFrom<&raft::Entry> for self::Entry {
    type Error = error::Error;

    fn try_from(e: &raft::Entry) -> StdResult<Self, Self::Error> {
        let ret = Self {
            entry_type: e.entry_type(),
            index: e.index,
            term: e.term,
            data: Vec::from(e.data()),
            context: EntryContext::from_raft_entry(e)?,
        };

        Ok(ret)
    }
}

impl From<self::Entry> for raft::Entry {
    fn from(row: self::Entry) -> raft::Entry {
        raft::Entry {
            entry_type: row.entry_type.into(),
            index: row.index,
            term: row.term,
            data: row.data,
            context: row.context.to_raft_ctx(),
            ..Default::default()
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// RaftMessageExt
////////////////////////////////////////////////////////////////////////////////

/// This struct represents arguments for the [`proc_raft_interact`] stored
/// procedure which is used to send messages between cluster instances as part
/// of the raft algorithm.
///
/// Note that in some comments I sometimes call it "request" because it's used
/// as part of RPC requests and also because it has some quirks in how it is
/// encoded.
///
/// Most of the data in this struct comes from the raft-rs library in form of
/// [`raft::Message`]. But we also add extra information which is used only by
/// picodata for various purposes.
///
/// # Encoding format
///
/// At the IPROTO protocol level [`proc_raft_interact`] receives an array of msgpack
/// binary data:
/// - the first blob in the array is a protobuf-encoded [`raft::Message`]
/// - the second blob is the msgpack-encoded array of extra fields
///
/// See [`RaftMessageExt::encode`] and [`RaftMessageExt::decode`] functions for
/// detailed implementation.
///
/// This format is very unusual and confusing, but there's historical reasons
/// for it's existence and we must retain backwards compatibility, so it stays
/// this way at least for now.
///
/// TODO: simplify the format in the next major release <https://git.picodata.io/core/picodata/-/issues/2069>
///
/// [`proc_raft_interact`]: node::proc_raft_interact
#[derive(Debug, Default)]
pub struct RaftMessageExt {
    /// Info generated by raft-rs as part of the implementation of the raft algorithm.
    inner: raft::Message,

    /// Numeric version of the request encoding format. Must increase every time
    /// a change is made to the request encoding format.
    version: u64,

    /// Miscellaneous flags
    flags: RaftMessageFlags,

    /// Applied index of the sender.
    ///
    /// This is used by the leader to check whether some nodes are lagging behind
    applied: RaftIndex,
}

bitflags::bitflags! {
    #[derive(Debug, Default, PartialEq, Eq)]
    struct RaftMessageFlags: u64 {
        /// This flag is set in a message if the sender is expecting the
        /// receiver to report the status of applying the raft snapshot.
        const EXPECTING_SNAPSHOT_STATUS = 1 << 0;

        /// Snapshot was successfully received and applied.
        const SNAPSHOT_STATUS_SUCCESS = 1 << 1;

        /// Snapshot was never received or we failed to apply it.
        const SNAPSHOT_STATUS_FAILURE = 1 << 2;

        /// This raft message doesn't need to be handled by raft-rs.
        const SKIP_RAW_NODE_STEP = 1 << 3;

        /// The sender of this message does not know who the leader is.
        const LEADER_UNKNOWN = 1 << 4;

        /// A magic field required by bitflags! for future compatibility
        const _ = !0;
    }
}

type Flags = RaftMessageFlags;

impl RaftMessageExt {
    const FIRST_ENCODING_VERSION: u64 = 1;
    /// Don't forget to update this if the encoding format changes!
    const LATEST_ENCODING_VERSION: u64 = 2;

    #[inline(always)]
    const fn new(inner: raft::Message, applied: RaftIndex) -> Self {
        Self {
            inner,
            version: Self::LATEST_ENCODING_VERSION,
            flags: RaftMessageFlags::empty(),
            applied,
        }
    }

    fn snapshot_report(
        applied: RaftIndex,
        from: RaftId,
        to: RaftId,
        status: RaftMessageFlags,
    ) -> Self {
        debug_assert!(
            status == Flags::SNAPSHOT_STATUS_SUCCESS || status == Flags::SNAPSHOT_STATUS_FAILURE
        );

        // The message we generate will not be passed to raft-rs on the receiving side (because of `SKIP_RAW_NODE_STEP` flag).
        // It's only purpose is to arrange for the call of `report_snapshot` on the leader.
        // This is due to the design of raft-rs API (see https://github.com/tikv/raft-rs/issues/502).
        // Because of that, it doesn't matter which `msg_type` we will use (we end up using the default one - `MsgType::MsgHup`)
        let mut res = Self::default();
        res.inner.to = to;
        res.inner.from = from;
        res.version = Self::LATEST_ENCODING_VERSION;
        res.flags = Flags::SKIP_RAW_NODE_STEP | status;
        res.applied = applied;
        res
    }

    fn decode(data: &[u8]) -> Result<Self> {
        let mut res = Self::default();

        let mut iter = match tarantool::msgpack::ValueIter::from_array(data) {
            Ok(v) => v,
            // NOTE: here and later we use an explicit match + return instead
            // of `map_err()?` because we use `#[track_caller]` to capture the
            // source location of the error which in case of `map_err()` will
            // show a random location in raft std library.
            Err(e) => return Err(invalid_msgpack(e).into()),
        };

        // Read the protobuf-encoded raft-rs message
        let Some(first_arg) = iter.next() else {
            return Err(invalid_msgpack("expected at least 1 argument, got none").into());
        };
        let protobuf = match msgpack_decode_bin(first_arg) {
            Ok(v) => v,
            Err(e) => return Err(invalid_msgpack(e).into()),
        };

        res.inner
            .merge_from_bytes(protobuf)
            .map_err(error::Error::other)?;

        let Some(second_arg) = iter.next() else {
            // If we only got a single value in that msgpack array, this means
            // that was the old version of the request encoding. This is needed
            // for backwards compatibility during the rolling upgrade to a newer
            // picodata version.

            res.version = Self::FIRST_ENCODING_VERSION;
            return Ok(res);
        };

        // New version of request encoding - msgpack array with elements:
        // - msgpack bin: protobuf-encoded raft-rs message
        // - msgpack bin: msgpack-encoded array with elements:
        //    - request version number
        //    - raft applied index
        //    - flags
        // NOTE: we put all the new fields into a msgpack bin for backwards
        // compatibility, because proc_raft_interact on older versions of picodata
        // expects an array of msgpack bin

        let extra_args = match msgpack_decode_bin(second_arg) {
            Ok(v) => v,
            Err(e) => return Err(invalid_msgpack(e).into()),
        };

        res.decode_extra_args(extra_args)?;

        // For future compatibility we don't check if there's more elements in
        // the array. That way we can add more arguments in the future and older
        // versions will simply ignore them.

        Ok(res)
    }

    fn decode_extra_args(&mut self, data: &[u8]) -> Result<(), BoxError> {
        let mut iter = match tarantool::msgpack::ValueIter::from_array(data) {
            Ok(v) => v,
            Err(e) => return Err(invalid_msgpack(e)),
        };

        // Read the version number
        let Some(mut first_arg) = iter.next() else {
            return Ok(());
        };
        let version = match rmp::decode::read_int(&mut first_arg) {
            Ok(v) => v,
            Err(e) => return Err(invalid_msgpack(e)),
        };
        self.version = version;

        // Read flags
        let Some(mut second_arg) = iter.next() else {
            return Ok(());
        };
        let bits: u64 = match rmp::decode::read_int(&mut second_arg) {
            Ok(v) => v,
            Err(e) => return Err(invalid_msgpack(e)),
        };
        self.flags = RaftMessageFlags::from_bits_retain(bits as _);

        // Read the applied index
        let Some(mut third_arg) = iter.next() else {
            return Ok(());
        };
        let applied = match rmp::decode::read_int(&mut third_arg) {
            Ok(v) => v,
            Err(e) => return Err(invalid_msgpack(e)),
        };
        self.applied = applied;

        // For future compatibility we don't check if there's more elements in
        // the array. That way we can add more arguments in the future and older
        // versions will simply ignore them.

        Ok(())
    }

    fn encode(&self, buffer: &mut impl std::io::Write) -> Result<(), BoxError> {
        rmp::encode::write_array_len(buffer, 2).map_err(to_error_other)?;

        // NOTE we put the raft-rs message as first value because this gives us
        // backwards compatibility for free. Older version of picodata will
        // decode this first message, handle it successfully. After that it will
        // attempt to decode the next message in the array, but will fail
        // because it's not a message but a version number. This is ok for us
        // because such errors are just logged as warnings and effectively
        // ignored otherwise, so we don't break anything. At the same time the
        // older picodata version successfully decodes the newer request encoding.

        // Write the protobuf-encoded raft-rs message
        let bin_len = self.inner.compute_size();
        rmp::encode::write_bin_len(buffer, bin_len as _).map_err(to_error_other)?;
        self.inner.write_to_writer(buffer).map_err(to_error_other)?;

        self.encode_extra_args(buffer).map_err(to_error_other)?;

        Ok(())
    }

    fn encode_extra_args(&self, buffer: &mut impl std::io::Write) -> Result<(), BoxError> {
        const N_EXTRA_ARGS: usize = 3;

        // Allocate a temporary buffer on the stack with enough capacity:
        // 1 byte for the msgack array header
        // 9 is the maximum number size of encoded integer of which there's currently 3.
        let mut temp = smallvec::SmallVec::<[u8; 1 + 9 * N_EXTRA_ARGS]>::new();

        rmp::encode::write_array_len(&mut temp, N_EXTRA_ARGS as _).map_err(to_error_other)?;

        // Write the version number
        debug_assert_eq!(self.version, Self::LATEST_ENCODING_VERSION);
        rmp::encode::write_uint(&mut temp, self.version).map_err(to_error_other)?;

        // Write flags
        let flags = self.flags.bits();
        rmp::encode::write_uint(&mut temp, flags as _).map_err(to_error_other)?;

        // Write the applied index
        rmp::encode::write_uint(&mut temp, self.applied).map_err(to_error_other)?;

        // Copy from the temporary buffer to the output buffer
        rmp::encode::write_bin(buffer, &temp).map_err(to_error_other)?;

        Ok(())
    }
}

impl tarantool::tuple::ToTupleBuffer for RaftMessageExt {
    #[inline(always)]
    fn write_tuple_data(&self, buffer: &mut impl std::io::Write) -> tarantool::Result<()> {
        self.encode(buffer)?;
        Ok(())
    }
}

#[inline(always)]
#[track_caller]
fn invalid_msgpack(error: impl ToString) -> BoxError {
    BoxError::new(TarantoolErrorCode::InvalidMsgpack, error.to_string())
}

///////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod test {
    use super::*;
    use tarantool::tuple::ToTupleBuffer;

    // =========================================================================
    // ConnectionType tests
    // =========================================================================

    #[test]
    fn test_extended_connection_type_plugin_constructor() {
        let ct = ConnectionType::plugin("myplugin", "myservice");
        match ct {
            ConnectionType::Plugin { plugin, service } => {
                assert_eq!(plugin.as_str(), "myplugin");
                assert_eq!(service.as_str(), "myservice");
            }
            _ => panic!("Expected Plugin variant"),
        }
    }

    #[test]
    fn test_extended_connection_type_as_storage_string_system() {
        let ct = ConnectionType::System(SystemConnectionType::Iproto);
        assert_eq!(ct.as_storage_string().as_str(), "iproto");

        let ct = ConnectionType::System(SystemConnectionType::Pgproto);
        assert_eq!(ct.as_storage_string().as_str(), "pgproto");

        let ct = ConnectionType::System(SystemConnectionType::Http);
        assert_eq!(ct.as_storage_string().as_str(), "http");
    }

    #[test]
    fn test_extended_connection_type_as_storage_string_plugin() {
        let ct = ConnectionType::plugin("radix", "api");
        assert_eq!(ct.as_storage_string().as_str(), "plugin:radix.api");

        let ct = ConnectionType::plugin("my_plugin", "my_service");
        assert_eq!(
            ct.as_storage_string().as_str(),
            "plugin:my_plugin.my_service"
        );
    }

    #[test]
    fn test_extended_connection_type_from_storage_string_system() {
        assert!(matches!(
            ConnectionType::from_storage_string("iproto"),
            ConnectionType::System(SystemConnectionType::Iproto)
        ));
        assert!(matches!(
            ConnectionType::from_storage_string("pgproto"),
            ConnectionType::System(SystemConnectionType::Pgproto)
        ));
        assert!(matches!(
            ConnectionType::from_storage_string("http"),
            ConnectionType::System(SystemConnectionType::Http)
        ));
    }

    #[test]
    fn test_extended_connection_type_from_storage_string_plugin() {
        let ct = ConnectionType::from_storage_string("plugin:myplugin.myservice");
        match ct {
            ConnectionType::Plugin { plugin, service } => {
                assert_eq!(plugin.as_str(), "myplugin");
                assert_eq!(service.as_str(), "myservice");
            }
            _ => panic!("Expected Plugin variant"),
        }
    }

    #[test]
    fn test_extended_connection_type_roundtrip() {
        // Test roundtrip for plugin type
        let original = ConnectionType::plugin("test", "svc");
        let s = original.as_storage_string();
        let restored = ConnectionType::from_storage_string(&s);
        assert_eq!(original, restored);

        // Test roundtrip for system types
        for ct in [
            SystemConnectionType::Iproto,
            SystemConnectionType::Pgproto,
            SystemConnectionType::Http,
        ] {
            let original = ConnectionType::System(ct);
            let s = original.as_storage_string();
            let restored = ConnectionType::from_storage_string(&s);
            assert_eq!(original, restored);
        }
    }

    // =========================================================================
    // PeerAddress tests
    // =========================================================================

    #[test]
    fn test_peer_address_serialization_roundtrip() {
        let original = PeerAddress {
            raft_id: 42,
            address: "10.0.0.1:8080".into(),
            connection_type: ConnectionType::plugin("myplug", "mysvc"),
        };

        let serialized = rmp_serde::to_vec(&original).unwrap();
        let restored: PeerAddress = rmp_serde::from_slice(&serialized).unwrap();

        assert_eq!(original, restored);
    }

    #[test]
    fn test_peer_address_serialization_system_type() {
        let original = PeerAddress {
            raft_id: 1,
            address: "127.0.0.1:3301".into(),
            connection_type: ConnectionType::System(SystemConnectionType::Iproto),
        };

        let serialized = rmp_serde::to_vec(&original).unwrap();
        let restored: PeerAddress = rmp_serde::from_slice(&serialized).unwrap();

        assert_eq!(original, restored);
    }

    // =========================================================================
    // Existing tests
    // =========================================================================

    #[::tarantool::test]
    fn traft_entry_tuple_size_calculation() {
        // `Entry::check_tuple_size` calls into the live `box` via
        // FFI, so the `_raft_log` space must exist before the check
        // and the Tarantool itself must be initialized via `box.cfg`.

        let _ = RaftSpaceAccess::new().unwrap();

        let entry = Entry {
            entry_type: raft::EntryType::EntryNormal,
            index: 420,
            term: 69,
            data: vec![4, 8, 15, 16, 23, 42],
            context: EntryContext::Op(
                op::Dml::Replace {
                    table: 69105,
                    tuple: ("foo", 100500, "bar").to_tuple_buffer().unwrap(),
                    initiator: 1337,
                    cas: None,
                }
                .into(),
            ),
        };

        let entry_tuple = entry.to_tuple_buffer().unwrap();
        #[rustfmt::skip]
        eprintln!("{}", tarantool::util::DisplayAsHexBytes(entry_tuple.as_ref()));

        let encoded_context = entry.context.to_raft_ctx();
        #[rustfmt::skip]
        eprintln!("{}", tarantool::util::DisplayAsHexBytes(&encoded_context));

        Entry::check_tuple_size(
            RaftSpaceAccess::SPACE_ID_RAFT_LOG,
            entry.index,
            entry.term,
            &entry.data,
            &encoded_context,
        )
        .unwrap();
    }
}
