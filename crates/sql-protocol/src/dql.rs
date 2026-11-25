use crate::dql_encoder::{ColumnType, DQLOptions, DqlCacheMissPacket, DqlPacket, MsgpackEncode};
use crate::error::ProtocolError;
use crate::iterators::{MsgpackMapIterator, TupleIterator};
use crate::message_type::write_request_header;
use crate::message_type::MessageType::DQL;
use crate::msgpack::{shift_pos, skip_value, ByteCounter};
use rmp::decode::{read_array_len, read_int, read_map_len, read_str_len, read_u64};
use rmp::encode::{write_array_len, write_map_len, write_str, write_u64, write_uint};
use std::io::{Cursor, Write};
use std::str::from_utf8;

impl<T, I, V, P> DqlPacket<T, I, V, P>
where
    Self: MsgpackEncode,
{
    pub fn encode(&self, w: &mut impl Write, request_id: &str) -> Result<(), std::io::Error> {
        write_request_header(w, DQL, request_id)?;
        self.encode_into(w)
    }
}

/// The iterators are cloned for each encoding, so that the router can make
/// a pass to count the bytes and a pass to write them.
impl<'a, T, I, V, R, P> MsgpackEncode for DqlPacket<T, I, V, P>
where
    T: ExactSizeIterator<Item = (u32, u64)> + Clone,
    I: ExactSizeIterator<Item = ([u32; 2], u64)> + Clone,
    V: ExactSizeIterator<Item = (&'a str, R)> + Clone,
    R: ExactSizeIterator,
    R::Item: MsgpackEncode,
    P: MsgpackEncode,
{
    fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
        write_array_len(w, DQL_PACKET_FIELD_COUNT as u32)?;
        write_schema_info(w, self.table_schema_info.clone())?;
        write_index_schema_info(w, self.index_schema_info.clone())?;
        // A fixed-width integer: the decoder reads it with `read_u64`.
        write_u64(w, self.plan_id)?;
        write_uint(w, self.sender_id)?;
        write_vtables(w, self.vtables.clone())?;
        write_options(w, self.options)?;
        self.params.encode_into(w)
    }
}

pub(crate) fn write_schema_info(
    w: &mut impl Write,
    schema_info: impl ExactSizeIterator<Item = (u32, u64)>,
) -> Result<(), std::io::Error> {
    write_map_len(w, schema_info.len() as u32)?;
    for (key, value) in schema_info {
        write_uint(w, key as u64)?;
        write_uint(w, value)?;
    }

    Ok(())
}

pub(crate) fn write_index_schema_info(
    w: &mut impl Write,
    schema_info: impl ExactSizeIterator<Item = ([u32; 2], u64)>,
) -> Result<(), std::io::Error> {
    write_map_len(w, schema_info.len() as u32)?;
    for (key, value) in schema_info {
        write_array_len(w, 2)?;
        write_uint(w, key[0] as u64)?;
        write_uint(w, key[1] as u64)?;
        write_uint(w, value)?;
    }

    Ok(())
}

pub(crate) fn write_vtables<'a>(
    w: &mut impl Write,
    vtables: impl ExactSizeIterator<Item = (&'a str, impl ExactSizeIterator<Item = impl MsgpackEncode>)>,
) -> Result<(), std::io::Error> {
    write_map_len(w, vtables.len() as u32)?;

    for (key, tuples) in vtables {
        write_str(w, key)?;
        write_tuples(w, tuples)?;
    }

    Ok(())
}
pub(crate) fn write_tuples(
    w: &mut impl Write,
    tuples: impl ExactSizeIterator<Item = impl MsgpackEncode>,
) -> Result<(), std::io::Error> {
    write_array_len(w, tuples.len() as u32)?;
    for tuple in tuples {
        let mut tuple_counter = ByteCounter::default();
        tuple.encode_into(&mut tuple_counter)?;
        rmp::encode::write_bin_len(w, tuple_counter.bytes() as u32)?;
        tuple.encode_into(w)?;
    }

    Ok(())
}

pub(crate) fn write_options(w: &mut impl Write, options: DQLOptions) -> Result<(), std::io::Error> {
    write_array_len(w, 2)?;
    write_uint(w, options.sql_motion_row_max)?;
    write_uint(w, options.sql_vdbe_opcode_max)?;

    Ok(())
}
const DQL_PACKET_FIELD_COUNT: usize = 7;

/// A DQL request as the storage reads it: the maps and the rows are cursors
/// over the message.
pub type DecodedDqlPacket<'a> = DqlPacket<
    MsgpackMapIterator<'a, u32, u64>,
    MsgpackMapIterator<'a, [u32; 2], u64>,
    MsgpackMapIterator<'a, &'a str, TupleIterator<'a>>,
    &'a [u8],
>;

impl<'a> DecodedDqlPacket<'a> {
    /// The parameters are the last field and take the remaining bytes, so
    /// `raw_payload` must end where the packet ends.
    pub fn decode(raw_payload: &'a [u8]) -> Result<Self, ProtocolError> {
        let mut cursor = Cursor::new(raw_payload);

        let l = read_array_len(&mut cursor)?;
        if l != DQL_PACKET_FIELD_COUNT as u32 {
            return Err(ProtocolError::DecodeError(format!(
                "DQL package is invalid: expected to have package array length {DQL_PACKET_FIELD_COUNT}, got {l}"
            )));
        }

        Ok(Self {
            table_schema_info: get_schema_info(&mut cursor)?,
            index_schema_info: get_index_schema_info(&mut cursor)?,
            plan_id: read_u64(&mut cursor)?,
            sender_id: read_int(&mut cursor)?,
            vtables: get_vtables(&mut cursor)?,
            options: get_options(&mut cursor)?,
            params: &raw_payload[cursor.position() as usize..],
        })
    }
}

pub(crate) fn get_schema_info<'a>(
    raw_payload: &mut Cursor<&'a [u8]>,
) -> Result<MsgpackMapIterator<'a, u32, u64>, ProtocolError> {
    let l = read_map_len(raw_payload)?;

    let start = raw_payload.position() as usize;
    for _ in 0..l * 2 {
        skip_value(raw_payload).map_err(|err| ProtocolError::DecodeError(err.to_string()))?;
    }
    let end = raw_payload.position() as usize;

    Ok(MsgpackMapIterator::new(
        &raw_payload.get_ref()[start..end],
        l,
        |r| read_int(r).map_err(|err| ProtocolError::DecodeError(err.to_string())),
        |r| read_int(r).map_err(|err| ProtocolError::DecodeError(err.to_string())),
    ))
}

pub(crate) fn get_index_schema_info<'a>(
    raw_payload: &mut Cursor<&'a [u8]>,
) -> Result<MsgpackMapIterator<'a, [u32; 2], u64>, ProtocolError> {
    let l = read_map_len(raw_payload)?;

    let start = raw_payload.position() as usize;

    // Skip all keys and values from map.
    for _ in 0..l * 2 {
        skip_value(raw_payload).map_err(|err| ProtocolError::DecodeError(err.to_string()))?;
    }
    let end = raw_payload.position() as usize;

    let index_schema_decoder = |r: &mut Cursor<&'a [u8]>| -> Result<[u32; 2], ProtocolError> {
        let l =
            read_array_len(r).map_err(|err| ProtocolError::DecodeError(err.to_string()))? as usize;
        debug_assert_eq!(l, 2);
        let table_id = read_int(r).map_err(|err| ProtocolError::DecodeError(err.to_string()))?;
        let index_id = read_int(r).map_err(|err| ProtocolError::DecodeError(err.to_string()))?;

        let pk = [table_id, index_id];
        Ok(pk)
    };

    Ok(MsgpackMapIterator::new(
        &raw_payload.get_ref()[start..end],
        l,
        index_schema_decoder,
        |r| read_int(r).map_err(|err| ProtocolError::DecodeError(err.to_string())),
    ))
}

pub(crate) fn get_vtables<'a>(
    raw_payload: &mut Cursor<&'a [u8]>,
) -> Result<MsgpackMapIterator<'a, &'a str, TupleIterator<'a>>, ProtocolError> {
    let l = read_map_len(raw_payload)?;
    let start = raw_payload.position() as usize;
    for _ in 0..l * 2 {
        skip_value(raw_payload).map_err(|err| ProtocolError::DecodeError(err.to_string()))?;
    }
    let end = raw_payload.position() as usize;

    let table_name_decoder = |r: &mut Cursor<&'a [u8]>| -> Result<&'a str, ProtocolError> {
        let l = read_str_len(r)?;
        let start = r.position() as usize;
        let end = start + l as usize;
        let vtable_name = from_utf8(&r.get_ref()[start..end])
            .map_err(|err| ProtocolError::DecodeError(err.to_string()))?;
        r.set_position(end as u64);
        Ok(vtable_name)
    };

    let tuple_iterator_decoder =
        |r: &mut Cursor<&'a [u8]>| -> Result<TupleIterator<'a>, ProtocolError> {
            let l = read_array_len(r)? as usize;
            let start = r.position() as usize;
            for _ in 0..l {
                skip_value(r).map_err(|err| ProtocolError::DecodeError(err.to_string()))?;
            }
            let end = r.position() as usize;

            Ok(TupleIterator::new(&r.get_ref()[start..end], l))
        };

    Ok(MsgpackMapIterator::new(
        &raw_payload.get_ref()[start..end],
        l,
        table_name_decoder,
        tuple_iterator_decoder,
    ))
}

pub(crate) fn get_options(raw_payload: &mut Cursor<&[u8]>) -> Result<DQLOptions, ProtocolError> {
    let options = read_array_len(raw_payload)?;
    let (sql_motion_row_max, sql_vdbe_opcode_max) = match options {
        2 => {
            let sql_motion_row_max = read_int(raw_payload)?;
            let sql_vdbe_opcode_max = read_int(raw_payload)?;
            (sql_motion_row_max, sql_vdbe_opcode_max)
        }
        _ => {
            return Err(ProtocolError::DecodeError(format!(
                "DQL package is invalid: expected to have options array length 2, got {options}"
            )));
        }
    };
    Ok(DQLOptions {
        sql_motion_row_max,
        sql_vdbe_opcode_max,
    })
}

/// The iterators are cloned for each encoding, as in [`DqlPacket`].
impl<'a, T, I, M, C> MsgpackEncode for DqlCacheMissPacket<'a, T, I, M>
where
    T: ExactSizeIterator<Item = (u32, u64)> + Clone,
    I: ExactSizeIterator<Item = ([u32; 2], u64)> + Clone,
    M: ExactSizeIterator<Item = (&'a str, C)> + Clone,
    C: ExactSizeIterator<Item = (&'a str, ColumnType)>,
{
    fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
        write_array_len(w, DQL_CACHE_MISS_PACKET_FIELD_COUNT as u32)?;
        write_schema_info(w, self.table_schema_info.clone())?;
        write_index_schema_info(w, self.index_schema_info.clone())?;

        write_map_len(w, self.vtables_metadata.len() as u32)?;
        for (key, columns) in self.vtables_metadata.clone() {
            write_str(w, key)?;
            write_array_len(w, columns.len() as u32)?;
            for (column, ty) in columns {
                write_array_len(w, 2)?;
                write_str(w, column)?;
                rmp::encode::write_pfix(w, ty as u8)?;
            }
        }

        write_str(w, self.sql)?;

        Ok(())
    }
}

const DQL_CACHE_MISS_PACKET_FIELD_COUNT: usize = 4;

/// Column names and types of the virtual tables, decoded one table at a time.
pub type VTablesMetadata<'a> = MsgpackMapIterator<'a, &'a str, Vec<(&'a str, ColumnType)>>;

/// A cache-miss reply as the storage reads it: the maps are cursors over the
/// message.
pub type DecodedDqlCacheMissPacket<'a> = DqlCacheMissPacket<
    'a,
    MsgpackMapIterator<'a, u32, u64>,
    MsgpackMapIterator<'a, [u32; 2], u64>,
    VTablesMetadata<'a>,
>;

impl<'a> DecodedDqlCacheMissPacket<'a> {
    pub fn decode(raw_payload: &'a [u8]) -> Result<Self, ProtocolError> {
        let mut cursor = Cursor::new(raw_payload);

        let l = read_array_len(&mut cursor)?;
        if l != DQL_CACHE_MISS_PACKET_FIELD_COUNT as u32 {
            return Err(ProtocolError::DecodeError(format!(
                "DQL package is invalid: expected to have package array length {DQL_CACHE_MISS_PACKET_FIELD_COUNT}, got {l}"
            )));
        }

        Ok(Self {
            table_schema_info: get_schema_info(&mut cursor)?,
            index_schema_info: get_index_schema_info(&mut cursor)?,
            vtables_metadata: get_vtables_metadata(&mut cursor)?,
            sql: read_str(&mut cursor)?,
        })
    }
}

fn get_vtables_metadata<'a>(
    raw_payload: &mut Cursor<&'a [u8]>,
) -> Result<VTablesMetadata<'a>, ProtocolError> {
    let l = read_map_len(raw_payload)?;
    let start = raw_payload.position() as usize;
    for _ in 0..l * 2 {
        skip_value(raw_payload).map_err(|err| ProtocolError::DecodeError(err.to_string()))?;
    }
    let end = raw_payload.position() as usize;

    let columns_decoder =
        |r: &mut Cursor<&'a [u8]>| -> Result<Vec<(&'a str, ColumnType)>, ProtocolError> {
            let l = read_array_len(r)? as usize;
            // The values were skipped above, so `l` does not exceed the message.
            let mut columns = Vec::with_capacity(l);
            for _ in 0..l {
                let l = read_array_len(r)? as usize;
                if l != 2 {
                    return Err(ProtocolError::DecodeError(format!(
                        "DQL Cache Miss package is invalid: expected to have array length 2, got {l}"
                    )));
                }
                let column_name = read_str(r)?;
                let ct = rmp::decode::read_pfix(r)?;
                let ct = ColumnType::try_from(ct)
                    .map_err(|err| ProtocolError::DecodeError(err.to_string()))?;
                columns.push((column_name, ct));
            }
            Ok(columns)
        };

    Ok(MsgpackMapIterator::new(
        &raw_payload.get_ref()[start..end],
        l,
        read_str,
        columns_decoder,
    ))
}

fn read_str<'a>(raw_payload: &mut Cursor<&'a [u8]>) -> Result<&'a str, ProtocolError> {
    let l = read_str_len(raw_payload)?;
    let start = raw_payload.position() as usize;
    shift_pos(raw_payload, l as u64).map_err(|err| ProtocolError::DecodeError(err.to_string()))?;
    let end = raw_payload.position() as usize;
    from_utf8(&raw_payload.get_ref()[start..end])
        .map_err(|err| ProtocolError::DecodeError(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dql_encoder::test::{assert_test_dql_packet, TestDQLEncoderBuilder};
    use crate::dql_encoder::ColumnType;

    use std::collections::HashMap;
    use std::str::from_utf8;

    #[test]
    fn test_encode_dql() {
        let data = TestDQLEncoderBuilder::new()
            .set_plan_id(5264743718663535479)
            .set_request_id("14e84334-71df-4e69-8c85-dc2707a390c6".to_string())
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

        let mut writer = Vec::new();

        data.packet().encode(&mut writer, &data.request_id).unwrap();
        let expected: &[u8] = b"\x93\xd9$14e84334-71df-4e69-8c85-dc2707a390c6\x00\x97\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\xcfI\x10 \x84\xb0h\xbbw\x2a\x81\xaa_tmp_1302_\x92\xc4\x05\x94\x01\x02\x03\x00\xc4\x05\x94\x03\x02\x01\x01\x92{\xcd\x01\xc8\x93\xcc\x8a{\xcd\x01\xb0";

        assert_eq!(writer, expected);
    }

    #[test]
    fn test_execute_dql_cache_hit() {
        let mut data: &[u8] = b"\x93\xd9$14e84334-71df-4e69-8c85-dc2707a390c6\x00\x97\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\xcfI\x10 \x84\xb0h\xbbw\x2a\x81\xaa_tmp_1302_\x92\xc4\x05\x94\x01\x02\x03\x00\xc4\x05\x94\x03\x02\x01\x01\x92{\xcd\x01\xc8\x93\xcc\x8a{\xcd\x01\xb0";

        let l = read_array_len(&mut data).unwrap();
        assert_eq!(l, 3);
        let str_len = read_str_len(&mut data).unwrap();
        let (request_id, new_data) = data.split_at(str_len as usize);
        let request_id = from_utf8(request_id).unwrap();
        assert_eq!(request_id, "14e84334-71df-4e69-8c85-dc2707a390c6");
        data = new_data;
        let msg_type = rmp::decode::read_pfix(&mut data).unwrap();
        assert_eq!(msg_type, DQL as u8);

        let packet = DecodedDqlPacket::decode(data).unwrap();
        assert_test_dql_packet(packet, 5264743718663535479);
    }

    #[test]
    fn test_encode_dql_cache_miss() {
        let data = TestDQLEncoderBuilder::new()
            .set_schema_info((HashMap::from([(12, 138)]), HashMap::from([([12, 12], 138)])))
            .set_meta(HashMap::from([(
                "_tmp_1302_".to_string(),
                vec![
                    ("a".to_string(), ColumnType::Integer),
                    ("b".to_string(), ColumnType::Integer),
                ],
            )]))
            .set_sql("select * from _tmp_1302_;".to_string())
            .build();

        // The router counts the bytes and then writes them, from one packet.
        let packet = data.cache_miss_packet();
        let mut counter = ByteCounter::default();
        packet.encode_into(&mut counter).unwrap();
        let mut writer = Vec::new();
        packet.encode_into(&mut writer).unwrap();
        let expected: &[u8] = b"\x94\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\x81\xaa_tmp_1302_\x92\x92\xa1a\x05\x92\xa1b\x05\xb9select * from _tmp_1302_;";
        assert_eq!(writer, expected);
        assert_eq!(counter.bytes(), expected.len());
    }

    #[test]
    fn test_handle_dql_cache_miss() {
        let data: &[u8] = b"\x94\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\x81\xaa_tmp_1302_\x92\x92\xa1a\x05\x92\xa1b\x05\xb9select * from _tmp_1302_;";

        let packet = DecodedDqlCacheMissPacket::decode(data).unwrap();

        let tables = packet.table_schema_info.map(Result::unwrap);
        assert_eq!(tables.collect::<Vec<_>>(), [(12, 138)]);
        let indexes = packet.index_schema_info.map(Result::unwrap);
        assert_eq!(indexes.collect::<Vec<_>>(), [([12, 12], 138)]);
        let expected = vec![("a", ColumnType::Integer), ("b", ColumnType::Integer)];
        let metadata = packet.vtables_metadata.map(Result::unwrap);
        assert_eq!(metadata.collect::<Vec<_>>(), [("_tmp_1302_", expected)]);
        assert_eq!(packet.sql, "select * from _tmp_1302_;");
    }

    #[test]
    fn test_dql_cache_miss_broken_reply() {
        let data: &[u8] = b"\x94\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\x81\xaa_tmp_1302_\x92\x92\xa1a\x05\x92\xa1b\x05\xb9select * from _tmp_1302_;";

        // Cut inside the table name, the first column name and the SQL.
        for len in [15, 26, 40] {
            assert!(
                DecodedDqlCacheMissPacket::decode(&data[..len]).is_err(),
                "{len}"
            );
        }

        // The column count says 2^32 - 1, the message has two columns.
        let mut forged = data[..23].to_vec();
        forged.extend_from_slice(b"\xdd\xff\xff\xff\xff");
        forged.extend_from_slice(&data[24..]);
        assert!(DecodedDqlCacheMissPacket::decode(&forged).is_err());
    }
}
