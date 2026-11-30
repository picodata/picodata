use crate::dml::dml_type::DMLType::Delete;
use crate::dml::dml_type::{write_dml_header, write_dml_with_sql_header};
use crate::dml::{remaining, RawDmlPacket};
use crate::dql::{get_options, write_options, DecodedDqlPacket};
use crate::dql_encoder::{ColumnType, DQLOptions, MsgpackEncode};
use crate::error::ProtocolError;
use crate::iterators::MsgpackArrayIterator;
use crate::msgpack::skip_value;
use rmp::decode::{read_array_len, read_int, read_pfix};
use rmp::encode::{write_array_len, write_pfix, write_uint};
use std::io::{Cursor, Write};

/// A DELETE without a filter: the storage deletes all rows of the table
/// with a cached statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeleteFullPacket {
    pub table_id: u32,
    pub table_version: u64,
    pub plan_id: u64,
    pub options: DQLOptions,
}

impl DeleteFullPacket {
    pub fn encode(&self, w: &mut impl Write, request_id: &str) -> Result<(), std::io::Error> {
        write_dml_header(w, Delete, request_id)?;
        self.encode_into(w)
    }

    pub fn decode(mut raw: RawDmlPacket<'_>) -> Result<Self, ProtocolError> {
        let (table_id, table_version) = (raw.table_id, raw.table_version);
        let rest = raw.rest(DELETE_FULL_FIELD_COUNT, "Full Delete")?;
        Ok(Self {
            table_id,
            table_version,
            plan_id: read_int(rest)?,
            options: get_options(rest)?,
        })
    }
}

impl MsgpackEncode for DeleteFullPacket {
    fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
        write_array_len(w, DELETE_FULL_FIELD_COUNT as u32)?;
        write_uint(w, self.table_id as u64)?;
        write_uint(w, self.table_version)?;
        write_uint(w, self.plan_id)?;
        write_options(w, self.options)
    }
}

const DELETE_FULL_FIELD_COUNT: usize = 4;

/// A DELETE with a filter: the storage executes the DQL, builds the keys
/// of the target rows from its result and deletes them.
///
/// Like [`crate::dql_encoder::DqlPacket`], it is generic over its fields:
/// the router gives iterators over its plan, the storage gets cursors over
/// the received message, see [`DecodedDeleteFilteredPacket`].
#[derive(Clone)]
pub struct DeleteFilteredPacket<C, B, D> {
    pub table_id: u32,
    pub table_version: u64,
    pub column_types: C,
    /// The commands that build a key from a DQL result row, a msgpack array.
    pub builder: B,
    pub dql: D,
}

impl<C, B, D> DeleteFilteredPacket<C, B, D>
where
    Self: MsgpackEncode,
{
    pub fn encode(&self, w: &mut impl Write, request_id: &str) -> Result<(), std::io::Error> {
        write_dml_with_sql_header(w, Delete, request_id)?;
        self.encode_into(w)
    }
}

/// The column types are cloned for each encoding, as in
/// [`crate::dql_encoder::DqlPacket`].
impl<C, B, D> MsgpackEncode for DeleteFilteredPacket<C, B, D>
where
    C: ExactSizeIterator<Item = ColumnType> + Clone,
    B: MsgpackEncode,
    D: MsgpackEncode,
{
    fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
        write_array_len(w, DELETE_FILTERED_FIELD_COUNT as u32)?;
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

const DELETE_FILTERED_FIELD_COUNT: usize = 5;

/// A filtered DELETE as the storage reads it. The builder is the raw msgpack
/// array.
pub type DecodedDeleteFilteredPacket<'a> =
    DeleteFilteredPacket<MsgpackArrayIterator<'a, ColumnType>, &'a [u8], DecodedDqlPacket<'a>>;

impl<'a> DecodedDeleteFilteredPacket<'a> {
    pub fn decode(mut raw: RawDmlPacket<'a>) -> Result<Self, ProtocolError> {
        let (table_id, table_version) = (raw.table_id, raw.table_version);
        let rest = raw.rest(DELETE_FILTERED_FIELD_COUNT, "Filtered Delete")?;
        Ok(Self {
            table_id,
            table_version,
            column_types: get_column_types(rest)?,
            builder: get_builder(rest)?,
            dql: DecodedDqlPacket::decode(remaining(rest))?,
        })
    }
}

fn get_column_types<'a>(
    raw_payload: &mut Cursor<&'a [u8]>,
) -> Result<MsgpackArrayIterator<'a, ColumnType>, ProtocolError> {
    let size = read_array_len(raw_payload)?;
    let start = raw_payload.position() as usize;
    for _ in 0..size {
        skip_value(raw_payload).map_err(|err| ProtocolError::DecodeError(err.to_string()))?;
    }
    let end = raw_payload.position() as usize;
    let payload = &raw_payload.get_ref()[start..end];
    Ok(MsgpackArrayIterator::new(payload, size, |cur| {
        read_pfix(cur)
            .map_err(ProtocolError::from)?
            .try_into()
            .map_err(ProtocolError::DecodeError)
    }))
}

fn get_builder<'a>(raw_payload: &mut Cursor<&'a [u8]>) -> Result<&'a [u8], ProtocolError> {
    let start = raw_payload.position() as usize;
    let size = read_array_len(raw_payload)?;
    for _ in 0..size {
        skip_value(raw_payload).map_err(|err| ProtocolError::DecodeError(err.to_string()))?;
    }
    let end = raw_payload.position() as usize;
    Ok(&raw_payload.get_ref()[start..end])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dql_encoder::test::{assert_test_dql_packet, TestDQLEncoderBuilder};
    use crate::iterators::TestPureTupleEncoder;
    use crate::message_type::MessageType;
    use rmp::decode::read_str_len;
    use std::collections::HashMap;
    use std::str::from_utf8;

    const REQUEST_ID: &str = "d3763996-6d21-418d-987f-d7349d034da9";

    #[test]
    fn test_encode_delete_full() {
        let packet = DeleteFullPacket {
            table_id: 128,
            table_version: 1,
            plan_id: 14235593344027757343,
            options: DQLOptions {
                sql_motion_row_max: 123,
                sql_vdbe_opcode_max: 456,
            },
        };

        let expected: &[u8] =
            b"\x93\xd9$d3763996-6d21-418d-987f-d7349d034da9\x01\x92\x02\x94\xcc\x80\x01\xcf\xc5\x8e\xfc\xb9\x15\xb0\x8b\x1f\x92{\xcd\x01\xc8";
        let mut actual = Vec::new();

        packet.encode(&mut actual, REQUEST_ID).unwrap();

        assert_eq!(expected, actual);
    }

    #[test]
    fn test_decode_delete_full() {
        let mut data: &[u8] =
            b"\x93\xd9$d3763996-6d21-418d-987f-d7349d034da9\x01\x92\x02\x94\xcc\x80\x01\xcf\xc5\x8e\xfc\xb9\x15\xb0\x8b\x1f\x92{\xcd\x01\xc8";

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
        assert_eq!(dml_type, Delete as u8);

        let packet = DeleteFullPacket::decode(RawDmlPacket::decode(data).unwrap()).unwrap();
        assert_eq!(
            packet,
            DeleteFullPacket {
                table_id: 128,
                table_version: 1,
                plan_id: 14235593344027757343,
                options: DQLOptions {
                    sql_motion_row_max: 123,
                    sql_vdbe_opcode_max: 456,
                },
            }
        );
    }

    #[test]
    fn test_encode_delete_filtered() {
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
        let packet = DeleteFilteredPacket {
            table_id: 128,
            table_version: 1,
            column_types: [ColumnType::Integer].into_iter(),
            builder: TestPureTupleEncoder::new(&builder),
            dql: dql.packet(),
        };

        let expected: &[u8] =
            b"\x93\xd9$d3763996-6d21-418d-987f-d7349d034da9\x02\x92\x02\x95\xcc\x80\x01\x91\x05\x92\x0c\x0e\x97\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\xcf\xc5\x8e\xfc\xb9\x15\xb0\x8b\x1f*\x81\xaa_tmp_1302_\x92\xc4\x05\x94\x01\x02\x03\x00\xc4\x05\x94\x03\x02\x01\x01\x92{\xcd\x01\xc8\x93\xcc\x8a{\xcd\x01\xb0";
        let mut actual = Vec::new();

        packet.encode(&mut actual, REQUEST_ID).unwrap();

        assert_eq!(actual, expected);
    }

    #[test]
    fn test_decode_delete_filtered() {
        let mut data: &[u8] =
            b"\x93\xd9$d3763996-6d21-418d-987f-d7349d034da9\x02\x92\x02\x95\xcc\x80\x01\x91\x05\x92\x0c\x0e\x97\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\xcf\xc5\x8e\xfc\xb9\x15\xb0\x8b\x1f*\x81\xaa_tmp_1302_\x92\xc4\x05\x94\x01\x02\x03\x00\xc4\x05\x94\x03\x02\x01\x01\x92{\xcd\x01\xc8\x93\xcc\x8a{\xcd\x01\xb0";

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
        let dml_type = rmp::decode::read_pfix(&mut data).unwrap();
        assert_eq!(dml_type, Delete as u8);

        let raw = RawDmlPacket::decode(data).unwrap();
        let packet = DecodedDeleteFilteredPacket::decode(raw).unwrap();
        assert_eq!(packet.table_id, 128);
        assert_eq!(packet.table_version, 1);
        let columns = packet.column_types.map(Result::unwrap);
        assert_eq!(columns.collect::<Vec<_>>(), [ColumnType::Integer]);
        assert_eq!(packet.builder, [146, 12, 14]);
        assert_test_dql_packet(packet.dql, 14235593344027757343);
    }
}
