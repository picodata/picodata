pub mod delete;
pub mod dml_type;
pub mod insert;
pub mod update;

use crate::dql_encoder::ColumnType;
use crate::error::ProtocolError;
use crate::iterators::{MsgpackArrayIterator, TupleIterator};
use crate::msgpack::skip_value;
use rmp::decode::{read_array_len, read_int, read_pfix};
use std::io::Cursor;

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

    /// Checks the field count of the packet and returns the cursor after the
    /// table version.
    fn rest(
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

fn get_tuples<'a>(raw_payload: &mut Cursor<&'a [u8]>) -> Result<TupleIterator<'a>, ProtocolError> {
    let rows = read_array_len(raw_payload)? as usize;
    let start = raw_payload.position() as usize;
    for _ in 0..rows {
        skip_value(raw_payload).map_err(|err| ProtocolError::DecodeError(err.to_string()))?;
    }
    let end = raw_payload.position() as usize;
    Ok(TupleIterator::new(&raw_payload.get_ref()[start..end], rows))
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

/// Keeps the array header: the storage decodes the bytes as a
/// `TupleBuilderPattern`.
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
    use crate::dml::delete::DeleteFullPacket;

    #[test]
    fn test_raw_dml_packet_reads_only_the_target_table() {
        // [128, 1, "x", []]: the plan id is not an integer.
        let payload: &[u8] = b"\x94\xcc\x80\x01\xa1x\x90";

        let raw = RawDmlPacket::decode(payload).unwrap();
        assert_eq!((raw.table_id, raw.table_version), (128, 1));
        assert!(DeleteFullPacket::decode(raw).is_err());
    }
}
