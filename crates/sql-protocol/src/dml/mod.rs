pub mod delete;
pub mod dml_type;
pub mod insert;
pub mod update;

use crate::dql_encoder::ColumnType;
use crate::error::ProtocolError;
use crate::iterators::MsgpackArrayIterator;
use crate::msgpack::skip_values;
use rmp::decode::{read_array_len, read_int, read_pfix};
use rmp::encode::{write_array_len, write_pfix};
use std::io::{Cursor, Write};

/// A DML message with only its target table decoded. Each DML message starts
/// with the table id and its version; the storage checks them against its
/// schema and only then decodes the rest with the `decode` function of the
/// packet, so on an outdated schema it does not read the rows.
pub struct RawDmlPacket<'a> {
    pub table_id: u32,
    pub table_version: u64,
    field_count: usize,
    rest: Cursor<&'a [u8]>,
}

impl<'a> RawDmlPacket<'a> {
    /// The last field of a local DML message, the DQL packet, takes the
    /// remaining bytes, so `raw_payload` must end where the message ends.
    pub fn decode(raw_payload: &'a [u8]) -> Result<Self, ProtocolError> {
        let mut rest = Cursor::new(raw_payload);
        let field_count = read_array_len(&mut rest)? as usize;
        Ok(Self {
            table_id: read_int(&mut rest)?,
            table_version: read_int(&mut rest)?,
            field_count,
            rest,
        })
    }

    /// Checks that the packet has the `field_count` fields this version reads
    /// and returns the cursor after the table version. A newer version may
    /// append fields; they are not read.
    fn rest(
        &mut self,
        field_count: usize,
        name: &str,
    ) -> Result<&mut Cursor<&'a [u8]>, ProtocolError> {
        if self.field_count < field_count {
            return Err(ProtocolError::DecodeError(format!(
                "Invalid {name} payload: expected array length at least {field_count}, got {}",
                self.field_count
            )));
        }
        Ok(&mut self.rest)
    }

    /// As [`Self::rest`] for a packet whose last field, the DQL packet, takes
    /// the remaining bytes: a field appended after it would be read as a part
    /// of it, so the count must match.
    fn rest_before_dql(
        &mut self,
        field_count: usize,
        name: &str,
    ) -> Result<&mut Cursor<&'a [u8]>, ProtocolError> {
        if self.field_count != field_count {
            return Err(ProtocolError::DecodeError(format!(
                "Invalid {name} payload: expected array length {field_count}, got {}",
                self.field_count
            )));
        }
        Ok(&mut self.rest)
    }
}

/// The bytes after the cursor: the DQL packet at the end of a local DML.
fn remaining<'a>(rest: &Cursor<&'a [u8]>) -> &'a [u8] {
    let data: &'a [u8] = rest.get_ref();
    &data[rest.position() as usize..]
}

fn write_column_types(
    w: &mut impl Write,
    column_types: impl ExactSizeIterator<Item = ColumnType>,
) -> std::io::Result<()> {
    write_array_len(w, column_types.len() as u32)?;
    for ty in column_types {
        write_pfix(w, ty as u8)?;
    }
    Ok(())
}

fn get_column_types<'a>(
    raw_payload: &mut Cursor<&'a [u8]>,
) -> Result<MsgpackArrayIterator<'a, ColumnType>, ProtocolError> {
    let size = read_array_len(raw_payload)?;
    let payload = skip_values(raw_payload, size as u64)?;
    Ok(MsgpackArrayIterator::new(payload, size, |cur| {
        read_pfix(cur)?
            .try_into()
            .map_err(ProtocolError::DecodeError)
    }))
}

/// Keeps the array header: the storage decodes the bytes as a
/// `TupleBuilderPattern`.
fn get_builder<'a>(raw_payload: &mut Cursor<&'a [u8]>) -> Result<&'a [u8], ProtocolError> {
    let start = raw_payload.position() as usize;
    let size = read_array_len(raw_payload)?;
    skip_values(raw_payload, size as u64)?;
    let data: &'a [u8] = raw_payload.get_ref();
    Ok(&data[start..raw_payload.position() as usize])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dml::delete::DeleteFullPacket;
    use crate::dml::insert::DecodedInsertPacket;

    #[test]
    fn test_raw_dml_packet_reads_only_the_target_table() {
        // [128, 1, "x", []]: the plan id is not an integer.
        let payload: &[u8] = b"\x94\xcc\x80\x01\xa1x\x90";

        let raw = RawDmlPacket::decode(payload).unwrap();
        assert_eq!((raw.table_id, raw.table_version), (128, 1));
        assert!(DeleteFullPacket::decode(raw).is_err());
    }

    #[test]
    fn test_dml_packet_appended_fields() {
        // The packets of test_decode_insert and test_decode_delete_full with a
        // field appended, and an option appended to the options.
        let insert = b"\x95\xcc\x80\x01\x01\x92\xc4\x03\x92\x01\x02\xc4\x03\x92\x03\x04\xc0";
        let packet = DecodedInsertPacket::decode(RawDmlPacket::decode(insert).unwrap()).unwrap();
        assert_eq!(packet.tuples.len(), 2);
        let delete =
            b"\x95\xcc\x80\x01\xcf\xc5\x8e\xfc\xb9\x15\xb0\x8b\x1f\x93{\xcd\x01\xc8\xc0\xc0";
        let packet = DeleteFullPacket::decode(RawDmlPacket::decode(delete).unwrap()).unwrap();
        let options = packet.options;
        assert_eq!(
            (options.sql_motion_row_max, options.sql_vdbe_opcode_max),
            (123, 456)
        );
    }
}
