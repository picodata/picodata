use crate::dql_encoder::{ColumnType, DQLOptions, DqlCacheMissPacket, DqlPacket, MsgpackEncode};
use crate::error::ProtocolError;
use crate::iterators::{MsgpackMapIterator, TupleIterator};
use crate::message_type::write_request_header;
use crate::message_type::MessageType::DQL;
use crate::msgpack::{shift_pos, skip_values, ByteCounter};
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
        // A field appended after the parameters would be read as parameters.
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
    let data = skip_values(raw_payload, 2 * l as u64)?;
    Ok(MsgpackMapIterator::new(
        data,
        l,
        |r| Ok(read_int(r)?),
        |r| Ok(read_int(r)?),
    ))
}

pub(crate) fn get_index_schema_info<'a>(
    raw_payload: &mut Cursor<&'a [u8]>,
) -> Result<MsgpackMapIterator<'a, [u32; 2], u64>, ProtocolError> {
    let l = read_map_len(raw_payload)?;
    let data = skip_values(raw_payload, 2 * l as u64)?;

    let index_schema_decoder = |r: &mut Cursor<&'a [u8]>| -> Result<[u32; 2], ProtocolError> {
        let l = read_array_len(r)?;
        if l < 2 {
            return Err(ProtocolError::DecodeError(format!(
                "DQL package is invalid: expected to have index key array length at least 2, got {l}"
            )));
        }
        let table_id = read_int(r)?;
        let index_id = read_int(r)?;
        // A newer version may append elements.
        skip_values(r, u64::from(l - 2))?;

        let pk = [table_id, index_id];
        Ok(pk)
    };

    Ok(MsgpackMapIterator::new(
        data,
        l,
        index_schema_decoder,
        |r| Ok(read_int(r)?),
    ))
}

pub(crate) fn get_vtables<'a>(
    raw_payload: &mut Cursor<&'a [u8]>,
) -> Result<MsgpackMapIterator<'a, &'a str, TupleIterator<'a>>, ProtocolError> {
    let l = read_map_len(raw_payload)?;
    let data = skip_values(raw_payload, 2 * l as u64)?;
    Ok(MsgpackMapIterator::new(data, l, read_str, get_tuples))
}

pub(crate) fn get_tuples<'a>(
    raw_payload: &mut Cursor<&'a [u8]>,
) -> Result<TupleIterator<'a>, ProtocolError> {
    let rows = read_array_len(raw_payload)?;
    let data = skip_values(raw_payload, rows as u64)?;
    Ok(TupleIterator::new(data, rows as usize))
}

pub(crate) fn get_options(raw_payload: &mut Cursor<&[u8]>) -> Result<DQLOptions, ProtocolError> {
    let options = read_array_len(raw_payload)?;
    if options < 2 {
        return Err(ProtocolError::DecodeError(format!(
            "DQL package is invalid: expected to have options array length at least 2, got {options}"
        )));
    }
    let sql_motion_row_max = read_int(raw_payload)?;
    let sql_vdbe_opcode_max = read_int(raw_payload)?;
    // A newer version may append options.
    skip_values(raw_payload, u64::from(options - 2))?;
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
    M: ExactSizeIterator<Item = (&'a str, C, &'a [usize])> + Clone,
    C: ExactSizeIterator<Item = (&'a str, ColumnType)>,
{
    fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
        write_array_len(w, DQL_CACHE_MISS_PACKET_FIELD_COUNT as u32)?;
        write_schema_info(w, self.table_schema_info.clone())?;
        write_index_schema_info(w, self.index_schema_info.clone())?;

        write_map_len(w, self.vtables_metadata.len() as u32)?;
        for (key, columns, temp_table_key) in self.vtables_metadata.clone() {
            write_str(w, key)?;
            write_array_len(w, columns.len() as u32)?;
            let mut key_columns = 0;
            for (position, (column, ty)) in columns.enumerate() {
                // A key column appends its index in the key, so that an older
                // version reads the column and skips the index.
                let key_index = temp_table_key.iter().position(|&p| p == position);
                write_array_len(w, if key_index.is_some() { 3 } else { 2 })?;
                write_str(w, column)?;
                rmp::encode::write_pfix(w, ty as u8)?;
                if let Some(index) = key_index {
                    write_uint(w, index as u64)?;
                    key_columns += 1;
                }
            }
            // A key position past the columns or a repeated one is lost.
            debug_assert_eq!(key_columns, temp_table_key.len(), "{key}");
        }

        write_str(w, self.sql)?;

        Ok(())
    }
}

const DQL_CACHE_MISS_PACKET_FIELD_COUNT: usize = 4;

/// A virtual table as the storage creates it.
#[derive(Debug, PartialEq, Eq)]
pub struct VTableMetadata<'a> {
    /// Column names and types.
    pub columns: Vec<(&'a str, ColumnType)>,
    /// The positions of the columns that are unique together and not NULL:
    /// the primary key of the temporary table. Empty if there are none.
    pub temp_table_key: Vec<usize>,
}

/// The virtual tables, decoded one table at a time.
pub type VTablesMetadata<'a> = MsgpackMapIterator<'a, &'a str, VTableMetadata<'a>>;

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
        // A newer version may append fields after the SQL; they are not read.
        if l < DQL_CACHE_MISS_PACKET_FIELD_COUNT as u32 {
            return Err(ProtocolError::DecodeError(format!(
                "DQL package is invalid: expected to have package array length at least {DQL_CACHE_MISS_PACKET_FIELD_COUNT}, got {l}"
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
    let data = skip_values(raw_payload, 2 * l as u64)?;

    Ok(MsgpackMapIterator::new(data, l, read_str, read_vtable))
}

/// Reads the columns of a table: `[name, type]`, or `[name, type, index]`
/// for a column of the temp table key, where `index` is its place in the key.
/// An older router sends no index, and the table gets no key.
fn read_vtable<'a>(r: &mut Cursor<&'a [u8]>) -> Result<VTableMetadata<'a>, ProtocolError> {
    let l = read_array_len(r)? as usize;
    // The values were skipped above, so `l` does not exceed the message.
    let mut columns = Vec::with_capacity(l);
    // The index in the key and the position of each key column.
    let mut key: Vec<(u64, usize)> = Vec::new();
    for position in 0..l {
        let l = read_array_len(r)?;
        if l < 2 {
            return Err(ProtocolError::DecodeError(format!(
                "DQL Cache Miss package is invalid: expected to have array length at least 2, got {l}"
            )));
        }
        let column_name = read_str(r)?;
        let ct = rmp::decode::read_pfix(r)?;
        let ct =
            ColumnType::try_from(ct).map_err(|err| ProtocolError::DecodeError(err.to_string()))?;
        columns.push((column_name, ct));
        if l > 2 {
            // This version never writes nil here: it reserves the place of the
            // index for a newer version that appends elements to a column
            // outside the key.
            if r.get_ref().get(r.position() as usize) == Some(&rmp::Marker::Null.to_u8()) {
                shift_pos(r, 1)?;
            } else {
                key.push((read_int(r)?, position));
            }
            // A newer version may append elements.
            skip_values(r, u64::from(l - 3))?;
        }
    }
    key.sort_unstable();
    if key.iter().zip(0..).any(|(&(index, _), i)| index != i) {
        let indexes: Vec<_> = key.iter().map(|(index, _)| index).collect();
        return Err(ProtocolError::DecodeError(format!(
            "DQL Cache Miss package is invalid: expected key indexes 0..{}, got {indexes:?}",
            key.len()
        )));
    }
    Ok(VTableMetadata {
        columns,
        temp_table_key: key.into_iter().map(|(_, position)| position).collect(),
    })
}

fn read_str<'a>(raw_payload: &mut Cursor<&'a [u8]>) -> Result<&'a str, ProtocolError> {
    let l = read_str_len(raw_payload)?;
    let start = raw_payload.position() as usize;
    shift_pos(raw_payload, l as u64)?;
    let end = raw_payload.position() as usize;
    from_utf8(&raw_payload.get_ref()[start..end])
        .map_err(|err| ProtocolError::DecodeError(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::{ProtocolMessage, ProtocolMessageType};
    use crate::dql_encoder::test::{
        assert_test_dql_packet, test_dql_builder, TestDQLEncoderBuilder,
    };
    use crate::dql_encoder::ColumnType;

    use std::collections::HashMap;

    #[test]
    fn test_encode_dql() {
        let data = test_dql_builder(5264743718663535479)
            .set_request_id("14e84334-71df-4e69-8c85-dc2707a390c6".to_string())
            .build();

        let mut writer = Vec::new();

        data.packet().encode(&mut writer, &data.request_id).unwrap();
        let expected: &[u8] = b"\x93\xd9$14e84334-71df-4e69-8c85-dc2707a390c6\x00\x97\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\xcfI\x10 \x84\xb0h\xbbw\x2a\x81\xaa_tmp_1302_\x92\xc4\x05\x94\x01\x02\x03\x00\xc4\x05\x94\x03\x02\x01\x01\x92{\xcd\x01\xc8\x93\xcc\x8a{\xcd\x01\xb0";

        assert_eq!(writer, expected);
    }

    #[test]
    fn test_execute_dql_cache_hit() {
        let data: &[u8] = b"\x93\xd9$14e84334-71df-4e69-8c85-dc2707a390c6\x00\x97\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\xcfI\x10 \x84\xb0h\xbbw\x2a\x81\xaa_tmp_1302_\x92\xc4\x05\x94\x01\x02\x03\x00\xc4\x05\x94\x03\x02\x01\x01\x92{\xcd\x01\xc8\x93\xcc\x8a{\xcd\x01\xb0";

        let msg = ProtocolMessage::decode_from_bytes(data).unwrap();
        assert_eq!(msg.request_id, "14e84334-71df-4e69-8c85-dc2707a390c6");
        assert_eq!(msg.msg_type, ProtocolMessageType::Dql);
        let packet = DecodedDqlPacket::decode(msg.payload).unwrap();
        assert_test_dql_packet(packet, 5264743718663535479);
    }

    #[test]
    fn test_encode_dql_cache_miss() {
        let data = TestDQLEncoderBuilder::new()
            .set_schema_info((HashMap::from([(12, 138)]), HashMap::from([([12, 12], 138)])))
            .set_meta(HashMap::from([(
                "_tmp_1302_".to_string(),
                (
                    vec![
                        ("a".to_string(), ColumnType::Integer),
                        ("b".to_string(), ColumnType::Integer),
                    ],
                    vec![1, 0],
                ),
            )]))
            .set_sql("select * from _tmp_1302_;".to_string())
            .build();

        // The router counts the bytes and then writes them, from one packet.
        let packet = data.cache_miss_packet();
        let mut counter = ByteCounter::default();
        packet.encode_into(&mut counter).unwrap();
        let mut writer = Vec::new();
        packet.encode_into(&mut writer).unwrap();
        // Column a is the second in the key, b the first.
        let expected: &[u8] = b"\x94\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\x81\xaa_tmp_1302_\x92\x93\xa1a\x05\x01\x93\xa1b\x05\x00\xb9select * from _tmp_1302_;";
        assert_eq!(writer, expected);
        assert_eq!(counter.bytes(), expected.len());
        assert_eq!(temp_table_key(expected).unwrap(), [1, 0]);
    }

    #[test]
    fn test_handle_dql_cache_miss() {
        let data: &[u8] = b"\x94\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\x81\xaa_tmp_1302_\x92\x93\xa1a\x05\x00\x93\xa1b\x05\x01\xb9select * from _tmp_1302_;";
        // The same reply as a newer version may send it: a field after the SQL
        // and an element appended to the index key and to each column.
        let appended = [
            &b"\x95\x81\x0c\xcc\x8a\x81\x93\x0c\x0c\x07\xcc\x8a"[..],
            b"\x81\xaa_tmp_1302_\x92\x94\xa1a\x05\x00\xc0\x94\xa1b\x05\x01\x92\x01\x02",
            b"\xb9select * from _tmp_1302_;\xa3new",
        ]
        .concat();

        for data in [data, &appended] {
            let packet = DecodedDqlCacheMissPacket::decode(data).unwrap();

            let tables = packet.table_schema_info.map(Result::unwrap);
            assert_eq!(tables.collect::<Vec<_>>(), [(12, 138)]);
            let indexes = packet.index_schema_info.map(Result::unwrap);
            assert_eq!(indexes.collect::<Vec<_>>(), [([12, 12], 138)]);
            let expected = VTableMetadata {
                columns: vec![("a", ColumnType::Integer), ("b", ColumnType::Integer)],
                temp_table_key: vec![0, 1],
            };
            let metadata = packet.vtables_metadata.map(Result::unwrap);
            assert_eq!(metadata.collect::<Vec<_>>(), [("_tmp_1302_", expected)]);
            assert_eq!(packet.sql, "select * from _tmp_1302_;");
        }
    }

    /// A cache-miss reply with one table `_tmp_1302_` of the given columns.
    fn cache_miss_reply(columns: &[u8]) -> Vec<u8> {
        let head = b"\x94\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\x81\xaa_tmp_1302_";
        [&head[..], columns, b"\xb9select * from _tmp_1302_;"].concat()
    }

    fn temp_table_key(data: &[u8]) -> Result<Vec<usize>, ProtocolError> {
        let mut tables = DecodedDqlCacheMissPacket::decode(data)?.vtables_metadata;
        let (_, table) = tables.next().unwrap()?;
        Ok(table.temp_table_key)
    }

    #[test]
    fn test_dql_cache_miss_temp_table_key() {
        // A router of a version before the key sends no indexes.
        let reply = cache_miss_reply(b"\x92\x92\xa1a\x05\x92\xa1b\x05");
        assert_eq!(temp_table_key(&reply).unwrap(), []);
        // Nil in place of the index: the column is not in the key.
        let reply = cache_miss_reply(b"\x92\x93\xa1a\x05\xc0\x93\xa1b\x05\x00");
        assert_eq!(temp_table_key(&reply).unwrap(), [1]);

        // Two columns at one place, a gap, an index that is not an integer.
        let broken: [&[u8]; 3] = [
            b"\x92\x93\xa1a\x05\x00\x93\xa1b\x05\x00",
            b"\x92\x92\xa1a\x05\x93\xa1b\x05\x01",
            b"\x92\x93\xa1a\x05\xa1x\x92\xa1b\x05",
        ];
        for columns in broken {
            assert!(temp_table_key(&cache_miss_reply(columns)).is_err());
        }
    }

    #[test]
    fn test_dql_packet_appended_elements() {
        // The packet of test_execute_dql_cache_hit with an element appended to
        // the index key and to the options.
        let data = [
            &b"\x97\x81\x0c\xcc\x8a\x81\x93\x0c\x0c\x07\xcc\x8a\xcfI\x10 \x84\xb0h\xbbw\x2a"[..],
            b"\x81\xaa_tmp_1302_\x92\xc4\x05\x94\x01\x02\x03\x00\xc4\x05\x94\x03\x02\x01\x01",
            b"\x93{\xcd\x01\xc8\xc0\x93\xcc\x8a{\xcd\x01\xb0",
        ]
        .concat();
        let packet = DecodedDqlPacket::decode(&data).unwrap();
        assert_test_dql_packet(packet, 5264743718663535479);

        // A field appended after the parameters would be read as parameters.
        let mut data = data;
        data[0] = 0x98;
        data.push(0xc0);
        assert!(DecodedDqlPacket::decode(&data).is_err());
    }

    #[test]
    fn test_dql_cache_miss_broken_reply() {
        let data: &[u8] = b"\x94\x81\x0c\xcc\x8a\x81\x92\x0c\x0c\xcc\x8a\x81\xaa_tmp_1302_\x92\x93\xa1a\x05\x00\x93\xa1b\x05\x01\xb9select * from _tmp_1302_;";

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
