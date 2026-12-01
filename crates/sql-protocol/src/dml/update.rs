use crate::dml::dml_type::DMLType::Update;
use crate::dml::dml_type::{write_dml_header, write_dml_with_sql_header};
use crate::dml::{get_builder, get_column_types, get_tuples, remaining, RawDmlPacket};
use crate::dql::{write_tuples, DecodedDqlPacket};
use crate::dql_encoder::{ColumnType, MsgpackEncode};
use crate::error::ProtocolError;
use crate::iterators::{MsgpackArrayIterator, TupleIterator};
use rmp::decode::read_pfix;
use rmp::encode::{write_array_len, write_pfix, write_uint};
use std::io::Write;

#[derive(Copy, Clone, PartialEq, Debug)]
#[repr(u8)]
pub enum UpdateType {
    Shared = 0,
    Local,
}

impl TryFrom<u8> for UpdateType {
    type Error = String;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(UpdateType::Shared),
            1 => Ok(UpdateType::Local),
            _ => Err(format!("Invalid update type: {}", value)),
        }
    }
}

/// An UPDATE of the sharding key: the router reads the rows and sends the
/// keys of the old tuples and the new tuples. The storage deletes the old
/// tuples and replaces the new ones.
///
/// Like [`crate::dql_encoder::DqlPacket`], it is generic over its fields:
/// the router gives iterators over its virtual table, the storage gets
/// cursors over the received message, see [`DecodedUpdateSharedKeyPacket`].
#[derive(Clone)]
pub struct UpdateSharedKeyPacket<D, T> {
    pub table_id: u32,
    pub table_version: u64,
    pub update_type: UpdateType,
    /// The keys of the tuples to delete, each one a msgpack array.
    pub del_tuples: D,
    /// The new tuples, each one a msgpack array.
    pub tuples: T,
}

impl<D, T> UpdateSharedKeyPacket<D, T>
where
    Self: MsgpackEncode,
{
    pub fn encode(&self, w: &mut impl Write, request_id: &str) -> Result<(), std::io::Error> {
        write_dml_header(w, Update, request_id)?;
        self.encode_into(w)
    }
}

/// The tuples are cloned for each encoding, as in
/// [`crate::dql_encoder::DqlPacket`].
impl<D, T> MsgpackEncode for UpdateSharedKeyPacket<D, T>
where
    D: ExactSizeIterator + Clone,
    D::Item: MsgpackEncode,
    T: ExactSizeIterator + Clone,
    T::Item: MsgpackEncode,
{
    fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
        write_array_len(w, UPDATE_SHARED_KEY_FIELD_COUNT as u32)?;
        write_uint(w, self.table_id as u64)?;
        write_uint(w, self.table_version)?;
        write_pfix(w, self.update_type as u8)?;
        write_tuples(w, self.del_tuples.clone())?;
        write_tuples(w, self.tuples.clone())
    }
}

const UPDATE_SHARED_KEY_FIELD_COUNT: usize = 5;

pub type DecodedUpdateSharedKeyPacket<'a> =
    UpdateSharedKeyPacket<TupleIterator<'a>, TupleIterator<'a>>;

impl<'a> DecodedUpdateSharedKeyPacket<'a> {
    pub fn decode(mut raw: RawDmlPacket<'a>) -> Result<Self, ProtocolError> {
        let (table_id, table_version) = (raw.table_id, raw.table_version);
        let rest = raw.rest(UPDATE_SHARED_KEY_FIELD_COUNT, "Shared Update")?;
        Ok(Self {
            table_id,
            table_version,
            update_type: read_pfix(rest)?
                .try_into()
                .map_err(ProtocolError::DecodeError)?,
            del_tuples: get_tuples(rest)?,
            tuples: get_tuples(rest)?,
        })
    }
}

/// An UPDATE of other columns: the storage executes the DQL, builds the
/// key and the update operations of each row from its result and updates
/// the row. The message has no update type: it is always
/// [`UpdateType::Local`].
///
/// It is generic over its fields, as [`UpdateSharedKeyPacket`] is, see
/// [`DecodedUpdateLocalPacket`].
#[derive(Clone)]
pub struct UpdateLocalPacket<C, B, D> {
    pub table_id: u32,
    pub table_version: u64,
    pub column_types: C,
    /// The commands that build the key and the update operations from a
    /// DQL result row, a msgpack array.
    pub builder: B,
    pub dql: D,
}

impl<C, B, D> UpdateLocalPacket<C, B, D>
where
    Self: MsgpackEncode,
{
    pub fn encode(&self, w: &mut impl Write, request_id: &str) -> Result<(), std::io::Error> {
        write_dml_with_sql_header(w, Update, request_id)?;
        self.encode_into(w)
    }
}

/// The column types are cloned for each encoding, as in
/// [`crate::dql_encoder::DqlPacket`].
impl<C, B, D> MsgpackEncode for UpdateLocalPacket<C, B, D>
where
    C: ExactSizeIterator<Item = ColumnType> + Clone,
    B: MsgpackEncode,
    D: MsgpackEncode,
{
    fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
        write_array_len(w, UPDATE_LOCAL_FIELD_COUNT as u32)?;
        write_uint(w, self.table_id as u64)?;
        write_uint(w, self.table_version)?;

        write_array_len(w, self.column_types.len() as u32)?;
        for ty in self.column_types.clone() {
            write_pfix(w, ty as u8)?;
        }

        self.builder.encode_into(w)?;
        self.dql.encode_into(w)
    }
}

const UPDATE_LOCAL_FIELD_COUNT: usize = 5;

/// A local update as the storage reads it. The builder is the raw msgpack
/// array.
pub type DecodedUpdateLocalPacket<'a> =
    UpdateLocalPacket<MsgpackArrayIterator<'a, ColumnType>, &'a [u8], DecodedDqlPacket<'a>>;

impl<'a> DecodedUpdateLocalPacket<'a> {
    pub fn decode(mut raw: RawDmlPacket<'a>) -> Result<Self, ProtocolError> {
        let (table_id, table_version) = (raw.table_id, raw.table_version);
        let rest = raw.rest(UPDATE_LOCAL_FIELD_COUNT, "Local Update")?;
        Ok(Self {
            table_id,
            table_version,
            column_types: get_column_types(rest)?,
            builder: get_builder(rest)?,
            dql: DecodedDqlPacket::decode(remaining(rest))?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::{ProtocolMessage, ProtocolMessageType};
    use crate::dml::dml_type::DMLType;
    use crate::dql_encoder::test::{
        assert_test_dql_packet, test_dql_builder, TestUintArrayEncoder,
    };

    const REQUEST_ID: &str = "d3763996-6d21-418d-987f-d7349d034da9";

    #[test]
    fn test_encode_update_shared_key() {
        let del_tuples = [vec![1], vec![3]];
        let tuples = [vec![1, 2], vec![3, 4]];
        let packet = UpdateSharedKeyPacket {
            table_id: 128,
            table_version: 1,
            update_type: UpdateType::Shared,
            del_tuples: del_tuples.iter().map(|t| TestUintArrayEncoder::new(t)),
            tuples: tuples.iter().map(|t| TestUintArrayEncoder::new(t)),
        };

        let expected: &[u8] =
            b"\x93\xd9$d3763996-6d21-418d-987f-d7349d034da9\x01\x92\x01\x95\xcc\x80\x01\x00\x92\xc4\x02\x91\x01\xc4\x02\x91\x03\x92\xc4\x03\x92\x01\x02\xc4\x03\x92\x03\x04";
        let mut actual = Vec::new();

        packet.encode(&mut actual, REQUEST_ID).unwrap();

        assert_eq!(actual, expected);
    }

    #[test]
    fn test_decode_update_shared_key() {
        let data: &[u8] = b"\x93\xd9$d3763996-6d21-418d-987f-d7349d034da9\x01\x92\x01\x95\xcc\x80\x01\x00\x92\xc4\x02\x91\x01\xc4\x02\x91\x03\x92\xc4\x03\x92\x01\x02\xc4\x03\x92\x03\x04";

        let msg = ProtocolMessage::decode_from_bytes(data).unwrap();
        assert_eq!(msg.request_id, REQUEST_ID);
        assert_eq!(msg.msg_type, ProtocolMessageType::Dml(DMLType::Update));
        let raw = RawDmlPacket::decode(msg.payload).unwrap();
        let packet = DecodedUpdateSharedKeyPacket::decode(raw).unwrap();
        assert_eq!(packet.table_id, 128);
        assert_eq!(packet.table_version, 1);
        assert_eq!(packet.update_type, UpdateType::Shared);
        assert_eq!(packet.del_tuples.len(), 2);
        let del_tuples = packet.del_tuples.map(Result::unwrap).collect::<Vec<_>>();
        assert_eq!(del_tuples, [[145, 1], [145, 3]]);
        assert_eq!(packet.tuples.len(), 2);
        let tuples = packet.tuples.map(Result::unwrap).collect::<Vec<_>>();
        assert_eq!(tuples, [[146, 1, 2], [146, 3, 4]]);
    }

    #[test]
    fn test_encode_update() {
        let dql = test_dql_builder(14235593344027757343).build();
        let builder = vec![138]; // some command
        let packet = UpdateLocalPacket {
            table_id: 128,
            table_version: 1,
            column_types: [ColumnType::Integer].into_iter(),
            builder: TestUintArrayEncoder::new(&builder),
            dql: dql.packet(),
        };

        let expected: &[u8] =
            b"\x93\xd9$d3763996-6d21-418d-987f-d7349d034da9\x02\x92\x01\x95\xcc\x80\x01\x91\x05\x91\xcc\x8a\x97\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\xcf\xc5\x8e\xfc\xb9\x15\xb0\x8b\x1f*\x81\xaa_tmp_1302_\x92\xc4\x05\x94\x01\x02\x03\x00\xc4\x05\x94\x03\x02\x01\x01\x92{\xcd\x01\xc8\x93\xcc\x8a{\xcd\x01\xb0";
        let mut actual = Vec::new();

        packet.encode(&mut actual, REQUEST_ID).unwrap();

        assert_eq!(actual, expected);
    }

    #[test]
    fn test_decode_update() {
        let data: &[u8] = b"\x93\xd9$d3763996-6d21-418d-987f-d7349d034da9\x02\x92\x01\x95\xcc\x80\x01\x91\x05\x91\xcc\x8a\x97\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\xcf\xc5\x8e\xfc\xb9\x15\xb0\x8b\x1f*\x81\xaa_tmp_1302_\x92\xc4\x05\x94\x01\x02\x03\x00\xc4\x05\x94\x03\x02\x01\x01\x92{\xcd\x01\xc8\x93\xcc\x8a{\xcd\x01\xb0";

        let msg = ProtocolMessage::decode_from_bytes(data).unwrap();
        assert_eq!(msg.request_id, REQUEST_ID);
        assert_eq!(msg.msg_type, ProtocolMessageType::LocalDml(DMLType::Update));
        let raw = RawDmlPacket::decode(msg.payload).unwrap();
        let packet = DecodedUpdateLocalPacket::decode(raw).unwrap();
        assert_eq!(packet.table_id, 128);
        assert_eq!(packet.table_version, 1);
        let columns = packet.column_types.map(Result::unwrap);
        assert_eq!(columns.collect::<Vec<_>>(), [ColumnType::Integer]);
        assert_eq!(packet.builder, [145, 204, 138]);
        assert_test_dql_packet(packet.dql, 14235593344027757343);
    }
}
