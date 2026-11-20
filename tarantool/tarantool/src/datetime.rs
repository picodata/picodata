use crate::ffi::datetime as ffi;
use crate::msgpack;
use crate::msgpack::{Context, Decode, DecodeError, Encode, EncodeError};
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use std::convert::{TryFrom, TryInto};
use std::fmt::Display;
use std::io::Write;
use time::{Date, UtcOffset};

type Inner = time::OffsetDateTime;

#[derive(thiserror::Error, Debug)]
pub enum Error {
    /// Tarantool supports a much wider range of years than [`Datetime`] does.
    #[error(
        "datetime is out of range: only years from {} to {} are supported, \
         both in UTC and in its own time zone",
        Date::MIN.year(),
        Date::MAX.year()
    )]
    OutOfRange,
    /// Tarantool stores offsets from -12:00 to +14:00 only.
    #[error(
        "datetime offset is out of range: only offsets from -12:00 to +14:00 \
         are supported, got {0} minutes"
    )]
    OffsetOutOfRange(i16),
    #[error("incorrect offset value")]
    WrongUtcOffset(time::error::ComponentRange),
}

/// A Datetime type implemented using the builtin tarantool api. **Note** that
/// this api is not available in all versions of tarantool.
/// Use [`tarantool::ffi::has_datetime`] to check if it is supported in your
/// case.
/// If `has_datetime` return `false`, using functions from this module
/// may result in a **panic**.
///
/// [`tarantool::ffi::has_datetime`]: crate::ffi::has_datetime
#[derive(Debug, Copy, Clone, Eq)]
pub struct Datetime {
    inner: Inner,
}

// Not derived: `time` moves one value to the offset of the other, which panics
// in a debug build if that takes the year out of -9999..=9999.
impl PartialEq for Datetime {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.inner.unix_timestamp_nanos() == other.inner.unix_timestamp_nanos()
    }
}

impl PartialOrd for Datetime {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Datetime {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let nanos = other.inner.unix_timestamp_nanos();
        self.inner.unix_timestamp_nanos().cmp(&nanos)
    }
}

impl std::hash::Hash for Datetime {
    #[inline]
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.inner.unix_timestamp_nanos().hash(state);
    }
}

impl Datetime {
    #[inline(always)]
    pub fn now_utc() -> Self {
        Self::from_inner(Inner::now_utc())
    }

    #[inline(always)]
    pub fn from_inner(inner: Inner) -> Self {
        inner.into()
    }

    #[inline(always)]
    pub fn into_inner(self) -> Inner {
        self.into()
    }

    /// Convert an array of bytes (internal tarantool msgpack ext)
    /// in the little endian order into a `DateTime`.
    #[inline(always)]
    fn from_bytes_tt(bytes: &[u8]) -> Result<Self, Error> {
        let mut sec_bytes: [u8; 8] = [0; 8];
        sec_bytes.copy_from_slice(&bytes[0..8]);

        let mut nsec_bytes: [u8; 4] = [0; 4];
        let mut tzoffest_bytes: [u8; 2] = [0; 2];
        if bytes.len() == 16 {
            nsec_bytes.copy_from_slice(&bytes[8..12]);
            tzoffest_bytes.copy_from_slice(&bytes[12..14]);
        }

        let secs = i64::from_le_bytes(sec_bytes);
        let nsecs = u32::from_le_bytes(nsec_bytes);
        let tzoffset = i16::from_le_bytes(tzoffest_bytes);

        Self::from_parts(secs, nsecs.into(), tzoffset)
    }

    fn from_parts(secs: i64, nsecs: i64, tzoffset: i16) -> Result<Self, Error> {
        // Tarantool rejects other offsets in a request and on recovery.
        if !(-12 * 60..=14 * 60).contains(&tzoffset) {
            return Err(Error::OffsetOutOfRange(tzoffset));
        }
        let utc_offset = UtcOffset::from_whole_seconds(i32::from(tzoffset) * 60)
            .map_err(Error::WrongUtcOffset)?;
        let nanos = i128::from(secs) * 1_000_000_000 + i128::from(nsecs);
        let local_nanos = nanos + i128::from(utc_offset.whole_seconds()) * 1_000_000_000;
        // Not `checked_to_offset`: in a debug build it panics if the local
        // year is below -9999.
        Inner::from_unix_timestamp_nanos(local_nanos).map_err(|_| Error::OutOfRange)?;
        let dt = Inner::from_unix_timestamp_nanos(nanos).map_err(|_| Error::OutOfRange)?;

        Ok(dt.to_offset(utc_offset).into())
    }

    /// Return an array of bytes (internal tarantool msgpack ext) in the little endian order.
    #[inline(always)]
    fn as_bytes_tt(&self) -> [u8; 16] {
        let mut buf: [u8; 16] = [0; 16];

        buf[0..8].copy_from_slice(&self.inner.unix_timestamp().to_le_bytes());
        buf[8..12].copy_from_slice(&self.inner.nanosecond().to_le_bytes());
        buf[12..14].copy_from_slice(&self.inner.offset().whole_minutes().to_le_bytes());

        buf
    }

    #[inline(always)]
    pub fn from_ffi_dt(inner: ffi::datetime) -> Result<Self, Error> {
        Self::from_parts(inner.epoch as i64, inner.nsec.into(), inner.tzoffset)
    }

    #[inline(always)]
    pub fn as_ffi_dt(&self) -> ffi::datetime {
        ffi::datetime {
            epoch: self.inner.unix_timestamp() as f64,
            nsec: self.inner.nanosecond() as i32,
            tzoffset: self.inner.offset().whole_minutes(),
            tzindex: 0,
        }
    }

    fn msgpack_bytes(&self) -> ([u8; 16], usize) {
        let data = self.as_bytes_tt();
        let mut len = data.len();
        if data[8..] == [0, 0, 0, 0, 0, 0, 0, 0] {
            len = 8;
        }
        (data, len)
    }

    fn from_ext_structure(tag: i8, bytes: &[u8]) -> Result<Self, String> {
        if tag != ffi::MP_DATETIME {
            return Err(format!("Expected Datetime, found msgpack ext #{tag}"));
        }

        if bytes.len() != 8 && bytes.len() != 16 {
            return Err(format!(
                "Unexpected number of bytes for Datetime: expected 8 or 16, got {}",
                bytes.len()
            ));
        }

        Self::from_bytes_tt(bytes).map_err(|e| e.to_string())
    }
}

impl<'a> TryFrom<msgpack::ExtStruct<'a>> for Datetime {
    type Error = String;

    #[inline(always)]
    fn try_from(value: msgpack::ExtStruct<'a>) -> Result<Self, Self::Error> {
        Self::from_ext_structure(value.tag, value.data)
    }
}

impl From<Inner> for Datetime {
    #[inline(always)]
    fn from(inner: Inner) -> Self {
        Self { inner }
    }
}

impl From<Datetime> for Inner {
    #[inline(always)]
    fn from(dt: Datetime) -> Self {
        dt.inner
    }
}

impl Display for Datetime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.inner.fmt(f)
    }
}

////////////////////////////////////////////////////////////////////////////////
// Tuple
////////////////////////////////////////////////////////////////////////////////

impl Encode for Datetime {
    fn encode(&self, w: &mut impl Write, context: &Context) -> Result<(), EncodeError> {
        let (data, len) = self.msgpack_bytes();
        msgpack::ExtStruct::new(ffi::MP_DATETIME, &data[..len]).encode(w, context)
    }
}
impl<'de> Decode<'de> for Datetime {
    fn decode(r: &mut &'de [u8], context: &Context) -> Result<Self, DecodeError> {
        msgpack::ExtStruct::decode(r, context)?
            .try_into()
            .map_err(DecodeError::new::<Self>)
    }
}

impl serde::Serialize for Datetime {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        #[derive(Serialize)]
        struct _ExtStruct<'a>((i8, &'a serde_bytes::Bytes));

        let (data, len) = self.msgpack_bytes();

        _ExtStruct((ffi::MP_DATETIME, serde_bytes::Bytes::new(&data[..len]))).serialize(serializer)
    }
}

impl<'de> serde::Deserialize<'de> for Datetime {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct _ExtStruct((i8, serde_bytes::ByteBuf));

        let _ExtStruct((kind, bytes)) = serde::Deserialize::deserialize(deserializer)?;

        Self::from_ext_structure(kind, bytes.as_slice()).map_err(serde::de::Error::custom)
    }
}

////////////////////////////////////////////////////////////////////////////////
// Lua
////////////////////////////////////////////////////////////////////////////////

static CTID_DATETIME: Lazy<u32> = Lazy::new(|| {
    if !crate::ffi::has_datetime() {
        panic!("datetime is not supported in current tarantool version")
    }
    use tlua::AsLua;
    let lua = crate::global_lua();
    let ctid_datetime =
        unsafe { tlua::ffi::luaL_ctypeid(lua.as_lua(), crate::c_ptr!("struct datetime")) };
    ctid_datetime
});

unsafe impl tlua::AsCData for ffi::datetime {
    fn ctypeid() -> tlua::ffi::CTypeID {
        *CTID_DATETIME
    }
}

impl<L> tlua::LuaRead<L> for Datetime
where
    L: tlua::AsLua,
{
    fn lua_read_at_position(lua: L, index: std::num::NonZeroI32) -> tlua::ReadResult<Self, L> {
        let res = tlua::LuaRead::lua_read_at_position(&lua, index);
        let tlua::CData(datetime) = crate::unwrap_ok_or!(res,
            Err((_, e)) => {
                return Err((lua, e));
            }
        );
        match Self::from_ffi_dt(datetime) {
            Ok(v) => Ok(v),
            Err(err) => {
                let e = tlua::WrongType::info("reading tarantool datetime")
                    .expected_type::<Self>()
                    .actual(format!("datetime failing to convert: {err}"));
                Err((lua, e))
            }
        }
    }
}

impl<L: tlua::AsLua> tlua::Push<L> for Datetime {
    type Err = tlua::Void;

    fn push_to_lua(&self, lua: L) -> Result<tlua::PushGuard<L>, (Self::Err, L)> {
        Ok(lua.push_one(tlua::CData(self.as_ffi_dt())))
    }
}

impl<L: tlua::AsLua> tlua::PushOne<L> for Datetime {}

impl<L: tlua::AsLua> tlua::PushInto<L> for Datetime {
    type Err = tlua::Void;

    fn push_into_lua(self, lua: L) -> Result<tlua::PushGuard<L>, (Self::Err, L)> {
        Ok(lua.push_one(tlua::CData(self.as_ffi_dt())))
    }
}

impl<L: tlua::AsLua> tlua::PushOneInto<L> for Datetime {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::msgpack;
    use time_macros::datetime;

    #[test]
    fn serialize() {
        let datetime: Datetime = datetime!(2023-11-11 2:03:19.35421 -3).into();
        let data = rmp_serde::to_vec(&datetime).unwrap();
        let expected = b"\xd8\x04\x17\x0b\x4f\x65\x00\x00\x00\x00\xd0\xd0\x1c\x15\x4c\xff\x00\x00";
        assert_eq!(data, expected);

        let only_date: Datetime = datetime!(1993-05-19 0:00:0.0000 +0).into();
        let data = rmp_serde::to_vec(&only_date).unwrap();
        let expected = b"\xd7\x04\x80\x78\xf9\x2b\x00\x00\x00\x00";
        assert_eq!(data, expected);
    }

    #[test]
    fn deserialize() {
        let data = b"\xd8\x04\x46\x9f\r\x66\x00\x00\x00\x00\x50\x41\x7e\x3b\x4c\xff\x00\x00";
        let datetime: Datetime = rmp_serde::from_slice(data).unwrap();
        let expected: Datetime = datetime!(2024-04-03 15:26:14.99813 -3).into();
        assert_eq!(datetime, expected);

        let data = b"\xd7\x04\x00\xc4\x4e\x65\x00\x00\x00\x00";
        let only_date: Datetime = rmp_serde::from_slice(data).unwrap();
        let expected: Datetime = datetime!(2023-11-11 0:00:0.0000 -0).into();
        assert_eq!(only_date, expected);
    }

    #[test]
    fn encode() {
        let datetime: Datetime = datetime!(2023-11-11 2:03:19.35421 -3).into();
        let data = msgpack::encode(&datetime);
        let expected = b"\xd8\x04\x17\x0b\x4f\x65\x00\x00\x00\x00\xd0\xd0\x1c\x15\x4c\xff\x00\x00";
        assert_eq!(data, expected);

        let only_date: Datetime = datetime!(1993-05-19 0:00:0.0000 +0).into();
        let data = msgpack::encode(&only_date);
        let expected = b"\xd7\x04\x80\x78\xf9\x2b\x00\x00\x00\x00";
        assert_eq!(data, expected);
    }

    #[test]
    fn decode() {
        let data = b"\xd8\x04\x46\x9f\r\x66\x00\x00\x00\x00\x50\x41\x7e\x3b\x4c\xff\x00\x00";
        let datetime: Datetime = msgpack::decode(data).unwrap();
        let expected: Datetime = datetime!(2024-04-03 15:26:14.99813 -3).into();
        assert_eq!(datetime, expected);

        let data = b"\xd7\x04\x00\xc4\x4e\x65\x00\x00\x00\x00";
        let only_date: Datetime = msgpack::decode(data).unwrap();
        let expected: Datetime = datetime!(2023-11-11 0:00:0.0000 -0).into();
        assert_eq!(only_date, expected);
    }

    #[test]
    fn decode_inside_structure() {
        let expected = (
            123,
            datetime!(2023-11-11 0:00:0.0000 -0).into(),
            "foobar".into(),
        );
        let data = b"\x93{\xd7\x04\x00\xc4Ne\x00\x00\x00\x00\xa6foobar";
        let actual: (i32, Datetime, String) = msgpack::decode(data).unwrap();
        assert_eq!(expected, actual);
    }

    #[test]
    fn compare_far_from_utc() {
        use std::cmp::Ordering;
        use std::hash::{BuildHasher, RandomState};

        let state = RandomState::new();
        // The second one is in year -10000 at -12:00.
        let a = Datetime::from(datetime!(1970-01-01 0:00 -12));
        let b = Datetime::from(datetime!(-9999-01-01 0:00 UTC));
        assert_eq!(a.cmp(&b), Ordering::Greater);
        assert_eq!(b.cmp(&a), Ordering::Less);
        assert_ne!(a, b);
        // The UTC year is -10000.
        state.hash_one(Datetime::from(datetime!(-9999-01-01 0:00 +1)));

        let c = Datetime::from(datetime!(2000-01-01 3:00 +3));
        let d = Datetime::from(datetime!(2000-01-01 0:00 UTC));
        assert_eq!(c.cmp(&d), Ordering::Equal);
        assert_eq!(c, d);
        assert_eq!(state.hash_one(c), state.hash_one(d));
    }

    #[test]
    fn from_ffi_dt_far_from_utc() {
        // Offsets beyond ±09:06 used to overflow `i16` when converted to seconds.
        for (tzoffset, expected) in [
            (840, datetime!(2023-11-11 2:03:19.35421 +14)),
            (570, datetime!(2023-11-11 2:03:19.35421 +9:30)),
            (-570, datetime!(2023-11-11 2:03:19.35421 -9:30)),
            (-720, datetime!(2023-11-11 2:03:19.35421 -12)),
        ] {
            let ffi_datetime = ffi::datetime {
                epoch: expected.unix_timestamp() as f64,
                nsec: expected.nanosecond() as i32,
                tzoffset,
                tzindex: 0,
            };
            let actual = Datetime::from_ffi_dt(ffi_datetime).unwrap().into_inner();
            assert_eq!(actual, expected);
            assert_eq!(actual.offset(), expected.offset());
        }
    }

    #[test]
    fn out_of_range() {
        let max_secs = datetime!(9999-12-31 23:59:59 UTC).unix_timestamp();
        // The last second that is still in year 9999 at +14:00.
        let local_max_secs = max_secs - 14 * 3600;

        let decode = |secs: i64, nsec: u32, tzoffset: i16| {
            let mut data = vec![0xd8, ffi::MP_DATETIME as u8];
            data.extend(secs.to_le_bytes());
            data.extend(nsec.to_le_bytes());
            data.extend(tzoffset.to_le_bytes());
            data.extend([0, 0]);
            let datetime = msgpack::decode::<Datetime>(&data);
            assert_eq!(
                datetime.is_ok(),
                rmp_serde::from_slice::<Datetime>(&data).is_ok()
            );
            datetime
        };
        decode(max_secs, 999_999_999, 0).unwrap();
        decode(local_max_secs, 999_999_999, 840).unwrap();

        let err = decode(max_secs + 1, 0, 0).unwrap_err().to_string();
        assert!(
            err.contains("datetime is out of range: only years from -9999 to 9999 are supported"),
            "{err}"
        );
        decode(local_max_secs + 1, 0, 840).unwrap_err();
        // 9999-12-31T23:00:00-01:00 is in range, but not in UTC.
        decode(max_secs, 1_000_000_000, -60).unwrap_err();

        let min_secs = datetime!(-9999-01-01 0:00 UTC).unix_timestamp();
        // The first second that is already in year -9999 at -12:00.
        let local_min_secs = min_secs + 12 * 3600;
        decode(min_secs, 0, 0).unwrap();
        decode(local_min_secs, 0, -720).unwrap();
        decode(min_secs - 1, 999_999_999, 0).unwrap_err();
        decode(local_min_secs - 1, 999_999_999, -720).unwrap_err();
        // -9999-01-01T00:00:00+14:00 is in range, but not in UTC.
        decode(min_secs - 14 * 3600, 0, 840).unwrap_err();

        let from_ffi = |epoch: i64, nsec: i32, tzoffset: i16| {
            Datetime::from_ffi_dt(ffi::datetime {
                epoch: epoch as f64,
                nsec,
                tzoffset,
                tzindex: 0,
            })
        };
        from_ffi(local_max_secs, 0, 840).unwrap();
        assert!(matches!(
            from_ffi(local_max_secs + 1, 0, 840),
            Err(Error::OutOfRange)
        ));
        assert!(matches!(
            from_ffi(max_secs + 1, 0, 0),
            Err(Error::OutOfRange)
        ));
        assert!(matches!(
            from_ffi(max_secs, 1_000_000_000, -60),
            Err(Error::OutOfRange)
        ));

        from_ffi(min_secs, 0, -1).unwrap_err();

        decode(0, 0, 840).unwrap();
        decode(0, 0, -720).unwrap();
        for tzoffset in [841, -721, 902, i16::MAX] {
            let err = decode(0, 0, tzoffset).unwrap_err().to_string();
            assert!(err.contains("datetime offset is out of range"), "{err}");
            assert!(matches!(
                from_ffi(0, 0, tzoffset),
                Err(Error::OffsetOutOfRange(v)) if v == tzoffset
            ));
        }

        for dt in [
            datetime!(9999-12-31 23:59:59 -1),
            datetime!(-9999-01-01 0:00 +1),
        ] {
            assert!(matches!(
                Datetime::from_ffi_dt(Datetime::from(dt).as_ffi_dt()),
                Err(Error::OutOfRange)
            ));
        }
    }
}

#[cfg(feature = "internal_test")]
mod test {
    use super::*;

    unsafe fn encode_via_ffi(datetime: &Datetime) -> Vec<u8> {
        let ffi_datetime = datetime.as_ffi_dt();
        let capacity = crate::ffi::datetime::tnt_mp_sizeof_datetime(&ffi_datetime);
        let mut buffer = Vec::with_capacity(capacity as _);
        let end = crate::ffi::datetime::tnt_mp_encode_datetime(buffer.as_mut_ptr(), &ffi_datetime);
        buffer.set_len(end.offset_from(buffer.as_ptr()) as _);
        buffer
    }

    #[crate::test(tarantool = "crate")]
    fn datetime_encoding_matches() {
        if !crate::ffi::has_datetime() {
            return;
        }

        let datetime: Datetime = Inner::UNIX_EPOCH
            .replace_date(time::Date::from_ordinal_date(2000, 1).unwrap())
            .replace_time(time::Time::from_hms_micro(1, 2, 3, 4).unwrap())
            .replace_offset(time::UtcOffset::from_whole_seconds(42069).unwrap())
            .into();

        let tnt_data = unsafe { encode_via_ffi(&datetime) };
        assert_eq!(tnt_data.len(), 18);

        let our_data = rmp_serde::to_vec(&datetime).unwrap();
        assert_eq!(tnt_data, our_data);

        let datetime: Datetime = Inner::UNIX_EPOCH
            .replace_date(time::Date::from_ordinal_date(1968, 158).unwrap())
            .into();

        let tnt_data = unsafe { encode_via_ffi(&datetime) };
        assert_eq!(tnt_data.len(), 10);

        let our_data = rmp_serde::to_vec(&datetime).unwrap();
        assert_eq!(tnt_data, our_data);
    }
}
