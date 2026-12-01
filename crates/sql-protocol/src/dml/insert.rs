use crate::dml::dml_type::DMLType::Insert;
use crate::dml::dml_type::{write_dml_header, write_dml_with_sql_header};
use crate::dml::{get_builder, get_column_types, get_tuples, remaining, RawDmlPacket};
use crate::dql::{write_tuples, DecodedDqlPacket};
use crate::dql_encoder::{ColumnType, MsgpackEncode};
use crate::error::ProtocolError;
use crate::iterators::{MsgpackArrayIterator, TupleIterator};
use rmp::decode::read_pfix;
use rmp::encode::{write_array_len, write_pfix, write_uint};
use std::io::{Cursor, Write};

#[derive(Copy, Clone, PartialEq, Debug)]
#[repr(u8)]
pub enum ConflictPolicy {
    DoFail = 0,
    DoNothing,
    DoReplace,
}

impl TryFrom<u8> for ConflictPolicy {
    type Error = String;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(ConflictPolicy::DoFail),
            1 => Ok(ConflictPolicy::DoNothing),
            2 => Ok(ConflictPolicy::DoReplace),
            _ => Err(format!("Invalid conflict policy: {}", value)),
        }
    }
}

fn get_conflict_policy(raw_payload: &mut Cursor<&[u8]>) -> Result<ConflictPolicy, ProtocolError> {
    read_pfix(raw_payload)?
        .try_into()
        .map_err(ProtocolError::DecodeError)
}

/// An INSERT of the tuples that the router sends: the storage inserts
/// each tuple.
///
/// Like [`crate::dql_encoder::DqlPacket`], it is generic over its fields:
/// the router gives an iterator over its virtual table, the storage gets a
/// cursor over the received message, see [`DecodedInsertPacket`].
#[derive(Clone)]
pub struct InsertPacket<T> {
    pub table_id: u32,
    pub table_version: u64,
    pub conflict_policy: ConflictPolicy,
    /// The tuples to insert, each one a msgpack array.
    pub tuples: T,
}

impl<T> InsertPacket<T>
where
    Self: MsgpackEncode,
{
    pub fn encode(&self, w: &mut impl Write, request_id: &str) -> Result<(), std::io::Error> {
        write_dml_header(w, Insert, request_id)?;
        self.encode_into(w)
    }
}

/// The tuples are cloned for each encoding, as in
/// [`crate::dql_encoder::DqlPacket`].
impl<T> MsgpackEncode for InsertPacket<T>
where
    T: ExactSizeIterator + Clone,
    T::Item: MsgpackEncode,
{
    fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
        write_array_len(w, INSERT_FIELD_COUNT as u32)?;
        write_uint(w, self.table_id as u64)?;
        write_uint(w, self.table_version)?;
        write_pfix(w, self.conflict_policy as u8)?;
        write_tuples(w, self.tuples.clone())
    }
}

const INSERT_FIELD_COUNT: usize = 4;

pub type DecodedInsertPacket<'a> = InsertPacket<TupleIterator<'a>>;

impl<'a> DecodedInsertPacket<'a> {
    pub fn decode(mut raw: RawDmlPacket<'a>) -> Result<Self, ProtocolError> {
        let (table_id, table_version) = (raw.table_id, raw.table_version);
        let rest = raw.rest(INSERT_FIELD_COUNT, "Tuple Insert")?;
        Ok(Self {
            table_id,
            table_version,
            conflict_policy: get_conflict_policy(rest)?,
            tuples: get_tuples(rest)?,
        })
    }
}

/// An `INSERT ... SELECT`: the storage executes the DQL, builds the tuples
/// from its result and inserts them.
///
/// It is generic over its fields, as [`InsertPacket`] is, see
/// [`DecodedInsertMaterializedPacket`].
#[derive(Clone)]
pub struct InsertMaterializedPacket<C, B, D> {
    pub table_id: u32,
    pub table_version: u64,
    pub conflict_policy: ConflictPolicy,
    pub column_types: C,
    /// The commands that build a tuple from a DQL result row, a msgpack
    /// array.
    pub builder: B,
    pub dql: D,
}

impl<C, B, D> InsertMaterializedPacket<C, B, D>
where
    Self: MsgpackEncode,
{
    pub fn encode(&self, w: &mut impl Write, request_id: &str) -> Result<(), std::io::Error> {
        write_dml_with_sql_header(w, Insert, request_id)?;
        self.encode_into(w)
    }
}

/// The column types are cloned for each encoding, as in
/// [`crate::dql_encoder::DqlPacket`].
impl<C, B, D> MsgpackEncode for InsertMaterializedPacket<C, B, D>
where
    C: ExactSizeIterator<Item = ColumnType> + Clone,
    B: MsgpackEncode,
    D: MsgpackEncode,
{
    fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
        write_array_len(w, INSERT_MATERIALIZED_FIELD_COUNT as u32)?;
        write_uint(w, self.table_id as u64)?;
        write_uint(w, self.table_version)?;
        write_pfix(w, self.conflict_policy as u8)?;

        write_array_len(w, self.column_types.len() as u32)?;
        for ty in self.column_types.clone() {
            write_pfix(w, ty as u8)?;
        }

        self.builder.encode_into(w)?;
        self.dql.encode_into(w)
    }
}

const INSERT_MATERIALIZED_FIELD_COUNT: usize = 6;

/// An `INSERT ... SELECT` as the storage reads it. The builder is the raw
/// msgpack array.
pub type DecodedInsertMaterializedPacket<'a> =
    InsertMaterializedPacket<MsgpackArrayIterator<'a, ColumnType>, &'a [u8], DecodedDqlPacket<'a>>;

impl<'a> DecodedInsertMaterializedPacket<'a> {
    pub fn decode(mut raw: RawDmlPacket<'a>) -> Result<Self, ProtocolError> {
        let (table_id, table_version) = (raw.table_id, raw.table_version);
        let rest = raw.rest(INSERT_MATERIALIZED_FIELD_COUNT, "Local Insert")?;
        Ok(Self {
            table_id,
            table_version,
            conflict_policy: get_conflict_policy(rest)?,
            column_types: get_column_types(rest)?,
            builder: get_builder(rest)?,
            dql: DecodedDqlPacket::decode(remaining(rest))?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dql_encoder::test::{assert_test_dql_packet, TestDQLEncoderBuilder};
    use crate::dql_encoder::DQLOptions;
    use crate::iterators::TestPureTupleEncoder;
    use crate::message_type::MessageType;
    use rmp::decode::{read_array_len, read_str_len};
    use std::collections::HashMap;
    use std::str::from_utf8;

    const REQUEST_ID: &str = "d3763996-6d21-418d-987f-d7349d034da9";

    #[test]
    fn test_encode_insert() {
        let tuples = [vec![1, 2], vec![3, 4]];
        let packet = InsertPacket {
            table_id: 128,
            table_version: 1,
            conflict_policy: ConflictPolicy::DoNothing,
            tuples: tuples.iter().map(TestPureTupleEncoder::new),
        };

        let expected: &[u8] =
            b"\x93\xd9$d3763996-6d21-418d-987f-d7349d034da9\x01\x92\x00\x94\xcc\x80\x01\x01\x92\xc4\x03\x92\x01\x02\xc4\x03\x92\x03\x04";
        let mut actual = Vec::new();

        packet.encode(&mut actual, REQUEST_ID).unwrap();

        assert_eq!(expected, actual);
    }

    #[test]
    fn test_decode_insert() {
        let mut data: &[u8] =
            b"\x93\xd9$d3763996-6d21-418d-987f-d7349d034da9\x01\x92\x00\x94\xcc\x80\x01\x01\x92\xc4\x03\x92\x01\x02\xc4\x03\x92\x03\x04";

        let l = read_array_len(&mut data).unwrap();
        assert_eq!(l, 3);
        let str_len = read_str_len(&mut data).unwrap();
        let (request_id, new_data) = data.split_at(str_len as usize);
        let request_id = from_utf8(request_id).unwrap();
        assert_eq!(request_id, REQUEST_ID);
        data = new_data;
        let msg_type = rmp::decode::read_pfix(&mut data).unwrap();
        assert_eq!(msg_type, MessageType::DML as u8);

        // dml specific
        let l = read_array_len(&mut data).unwrap();
        assert_eq!(l, 2);
        let dml_type = rmp::decode::read_pfix(&mut data).unwrap();
        assert_eq!(dml_type, Insert as u8);

        let raw = RawDmlPacket::decode(data).unwrap();
        let packet = DecodedInsertPacket::decode(raw).unwrap();
        assert_eq!(packet.table_id, 128);
        assert_eq!(packet.table_version, 1);
        assert_eq!(packet.conflict_policy, ConflictPolicy::DoNothing);
        assert_eq!(packet.tuples.len(), 2);
        let tuples = packet.tuples.map(Result::unwrap).collect::<Vec<_>>();
        assert_eq!(tuples, [[146, 1, 2], [146, 3, 4]]);
    }

    #[test]
    fn test_encode_insert_materialized() {
        let dql = TestDQLEncoderBuilder::new()
            .set_plan_id(14235593344027757343)
            .set_schema_info((HashMap::from([(12, 138)]), HashMap::from([([12, 12], 138)])))
            .set_sender_id(42)
            .set_vtables(HashMap::from([(
                "_tmp_1302_".to_string(),
                vec![vec![1, 2, 3], vec![3, 2, 1]],
            )]))
            .set_options(DQLOptions {
                sql_motion_row_max: 123,
                sql_vdbe_opcode_max: 456,
            })
            .set_params(vec![138, 123, 432])
            .build();
        let builder = vec![12, 14];
        let packet = InsertMaterializedPacket {
            table_id: 128,
            table_version: 1,
            conflict_policy: ConflictPolicy::DoNothing,
            column_types: [ColumnType::Integer, ColumnType::Datetime].into_iter(),
            builder: TestPureTupleEncoder::new(&builder),
            dql: dql.packet(),
        };

        let expected: &[u8] =
            b"\x93\xd9$d3763996-6d21-418d-987f-d7349d034da9\x02\x92\x00\x96\xcc\x80\x01\x01\x92\x05\x02\x92\x0c\x0e\x97\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\xcf\xc5\x8e\xfc\xb9\x15\xb0\x8b\x1f*\x81\xaa_tmp_1302_\x92\xc4\x05\x94\x01\x02\x03\x00\xc4\x05\x94\x03\x02\x01\x01\x92{\xcd\x01\xc8\x93\xcc\x8a{\xcd\x01\xb0";
        let mut actual = Vec::new();

        packet.encode(&mut actual, REQUEST_ID).unwrap();

        assert_eq!(actual, expected);
    }

    #[test]
    fn test_decode_insert_materialized() {
        let mut data: &[u8] = b"\x93\xd9$d3763996-6d21-418d-987f-d7349d034da9\x02\x92\x00\x96\xcc\x80\x01\x01\x92\x05\x02\x92\x0c\x0e\x97\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\xcf\xc5\x8e\xfc\xb9\x15\xb0\x8b\x1f*\x81\xaa_tmp_1302_\x92\xc4\x05\x94\x01\x02\x03\x00\xc4\x05\x94\x03\x02\x01\x01\x92{\xcd\x01\xc8\x93\xcc\x8a{\xcd\x01\xb0";

        let l = read_array_len(&mut data).unwrap();
        assert_eq!(l, 3);
        let str_len = read_str_len(&mut data).unwrap();
        let (request_id, new_data) = data.split_at(str_len as usize);
        let request_id = from_utf8(request_id).unwrap();
        assert_eq!(request_id, REQUEST_ID);
        data = new_data;
        let msg_type = rmp::decode::read_pfix(&mut data).unwrap();
        assert_eq!(msg_type, MessageType::LocalDML as u8);

        // dml specific
        let l = read_array_len(&mut data).unwrap();
        assert_eq!(l, 2);
        let dml_type = read_pfix(&mut data).unwrap();
        assert_eq!(dml_type, Insert as u8);

        let raw = RawDmlPacket::decode(data).unwrap();
        let packet = DecodedInsertMaterializedPacket::decode(raw).unwrap();
        assert_eq!(packet.table_id, 128);
        assert_eq!(packet.table_version, 1);
        assert_eq!(packet.conflict_policy, ConflictPolicy::DoNothing);
        let columns = packet.column_types.map(Result::unwrap);
        assert_eq!(
            columns.collect::<Vec<_>>(),
            [ColumnType::Integer, ColumnType::Datetime]
        );
        assert_eq!(packet.builder, [146, 12, 14]);
        assert_test_dql_packet(packet.dql, 14235593344027757343);
    }
}
