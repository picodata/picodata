use super::error::DynError;
use crate::pgproto::error::{DecodingError, EncodingError, PgError, PgResult};
use crate::util::MpValueAsJson;
use bytes::{BufMut, BytesMut};
use core::fmt::NumBuffer;
use pgwire::types::{format::FormatOptions, FromSqlText, ToSqlText};
use postgres_types::{to_sql_checked, FromSql, IsNull, Kind, Oid, ToSql, Type};
use rmpv::ValueRef;
use serde::Deserialize;
use smol_str::{format_smolstr, ToSmolStr};
use sql::{
    frontend::sql::{try_parse_bool, try_parse_datetime},
    ir::value::{json::Json as SbroadJson, Value as SbroadValue},
};
use std::{
    borrow::Cow,
    fmt::{Debug, Write},
    io::Cursor,
    str::{self, FromStr},
};
use tarantool::ffi::json::MP_JSON;
use time::macros::format_description;

/// This type is used to send Format over the wire.
pub type RawFormat = i16;
pub type FieldFormat = pgwire::api::results::FieldFormat;

/// Bool wrapper for smooth encoding & decoding.
#[derive(Debug, Copy, Clone, serde::Deserialize)]
#[repr(transparent)]
pub struct Bool(bool);

impl FromStr for Bool {
    type Err = Box<DynError>;

    #[inline(always)]
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        try_parse_bool(s)
            .map(Self)
            .ok_or_else(|| DecodingError::bad_lit_of_type(s, "bool").into())
    }
}

impl<'a> FromSql<'a> for Bool {
    #[inline(always)]
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<DynError>> {
        bool::from_sql(ty, raw).map(Bool)
    }

    postgres_types::accepts!(BOOL);
}

impl ToSqlText for Bool {
    #[inline(always)]
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        options: &FormatOptions,
    ) -> Result<IsNull, Box<DynError>> {
        self.0.to_sql_text(&Type::TEXT, out, options)
    }
}

impl ToSql for Bool {
    #[inline(always)]
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, Box<DynError>> {
        self.0.to_sql(ty, out)
    }

    postgres_types::accepts!(BOOL);
    postgres_types::to_sql_checked!();
}

/// UUID wrapper for smooth encoding & decoding.
#[derive(Debug, Copy, Clone, serde::Deserialize)]
#[repr(transparent)]
pub struct Uuid(tarantool::uuid::Uuid);

impl FromStr for Uuid {
    type Err = <tarantool::uuid::Uuid as FromStr>::Err;

    #[inline(always)]
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        tarantool::uuid::Uuid::from_str(s).map(Self)
    }
}

impl<'a> FromSql<'a> for Uuid {
    #[inline(always)]
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<DynError>> {
        let uuid = uuid::Uuid::from_sql(ty, raw)?;
        Ok(Uuid(uuid.into()))
    }

    postgres_types::accepts!(UUID);
}

impl ToSqlText for Uuid {
    #[inline(always)]
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        _options: &FormatOptions,
    ) -> Result<IsNull, Box<DynError>> {
        write!(out, "{}", self.0)?;
        Ok(IsNull::No)
    }
}

impl ToSql for Uuid {
    #[inline(always)]
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, Box<DynError>> {
        self.0.into_inner().to_sql(ty, out)
    }

    postgres_types::accepts!(UUID);
    postgres_types::to_sql_checked!();
}

/// Decimal wrapper for smooth encoding & decoding.
#[derive(Debug, Copy, Clone, serde::Deserialize)]
#[repr(transparent)]
pub struct Decimal(tarantool::decimal::Decimal);

impl FromStr for Decimal {
    type Err = Box<DynError>;

    #[inline(always)]
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let decimal = tarantool::decimal::Decimal::from_str(s)
            .map_err(|_| format!("failed to parse `{s}` as decimal"))?;

        Ok(Self(decimal))
    }
}

impl<'a> FromSql<'a> for Decimal {
    #[inline(always)]
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<DynError>> {
        let decimal = rust_decimal::Decimal::from_sql(ty, raw)?;
        Self::from_str(&decimal.to_smolstr())
    }

    postgres_types::accepts!(NUMERIC);
}

impl ToSqlText for Decimal {
    #[inline(always)]
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        _options: &FormatOptions,
    ) -> Result<IsNull, Box<DynError>> {
        write!(out, "{}", self.0)?;
        Ok(IsNull::No)
    }
}

impl ToSql for Decimal {
    #[inline(always)]
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, Box<DynError>> {
        let string = self.0.to_smolstr();
        let decimal = rust_decimal::Decimal::from_str_exact(&string)?;
        decimal.to_sql(ty, out)
    }

    postgres_types::accepts!(NUMERIC);
    postgres_types::to_sql_checked!();
}

/// A native `json` document, sent with the JSONB oid.
///
/// Values of `any`, `map` and untyped `array` columns are sent with the JSON
/// oid instead, see [`MsgpackAsJson`].
#[derive(Debug, Clone)]
#[repr(transparent)]
pub struct Json(SbroadJson);

impl FromStr for Json {
    type Err = Box<DynError>;

    #[inline(always)]
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(SbroadJson::parse_text(s)?))
    }
}

impl<'a> FromSql<'a> for Json {
    #[inline(always)]
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<DynError>> {
        // Binary json is the text itself, and binary jsonb is a version byte
        // followed by the text. Parse that text as in the text format, so a
        // value does not depend on the format the client picked.
        let text = if *ty == Type::JSONB {
            match raw.split_first() {
                Some((1, text)) => text,
                _ => return Err("unsupported JSONB encoding version".into()),
            }
        } else {
            raw
        };
        std::str::from_utf8(text)?.parse()
    }

    postgres_types::accepts!(JSON, JSONB);
}

impl ToSqlText for Json {
    #[inline(always)]
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        _options: &FormatOptions,
    ) -> Result<IsNull, Box<DynError>> {
        // The text form of both json and jsonb is the plain document; the
        // jsonb version byte lives only in the binary format.
        self.to_sql(&Type::JSON, out)
    }
}

impl ToSql for Json {
    #[inline(always)]
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, Box<DynError>> {
        // In the binary format a jsonb value is prefixed with a one-byte
        // version header, and only version 1 is defined. Plain json (oid 114)
        // carries no such header: its binary form is the document text
        // verbatim.
        if *ty == Type::JSONB {
            out.put_u8(1);
        }
        write!(out, "{}", self.0)?;
        Ok(IsNull::No)
    }

    postgres_types::accepts!(JSON, JSONB);
    postgres_types::to_sql_checked!();
}

/// A value of an `any`, `map` or untyped `array` column, e.g.
/// `_pico_index.opts`, sent with the JSON oid. Msgpack extensions (decimal,
/// uuid, datetime) are rendered as strings by [`MpValueAsJson`].
///
/// Output only: a json parameter is always a native [`Json`].
#[derive(Debug, Clone)]
pub struct MsgpackAsJson(rmpv::Value);

impl std::fmt::Display for MsgpackAsJson {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let string = serde_json::to_string(&MpValueAsJson(&self.0)).map_err(|_| {
            crate::tlog!(Warning, "failed to print `{self:?}` as json");
            std::fmt::Error
        })?;
        f.write_str(&string)
    }
}

impl ToSqlText for MsgpackAsJson {
    #[inline(always)]
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        _options: &FormatOptions,
    ) -> Result<IsNull, Box<DynError>> {
        // Note: json text representation is the same as binary
        self.to_sql(&Type::JSON, out)
    }
}

impl ToSql for MsgpackAsJson {
    #[inline(always)]
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, Box<DynError>> {
        postgres_types::Json(MpValueAsJson(&self.0)).to_sql(ty, out)
    }

    postgres_types::accepts!(JSON);
    postgres_types::to_sql_checked!();
}

/// Datetime wrapper for smooth encoding & decoding.
#[derive(Debug, Copy, Clone, serde::Deserialize)]
#[repr(transparent)]
pub struct Timestamptz(tarantool::datetime::Datetime);

impl FromStr for Timestamptz {
    type Err = Box<DynError>;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        try_parse_datetime(s)
            .map(Self)
            .ok_or_else(|| DecodingError::bad_lit_of_type(s, "datetime").into())
    }
}

impl<'a> FromSql<'a> for Timestamptz {
    #[inline(always)]
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<DynError>> {
        let datetime = time::OffsetDateTime::from_sql(ty, raw)?;
        Ok(Self(datetime.into()))
    }

    postgres_types::accepts!(TIMESTAMPTZ);
}

impl ToSqlText for Timestamptz {
    /// Date formats based on [EncodeDateTime](https://github.com/postgres/postgres/blob/ba8f00eef6d/src/interfaces/ecpg/pgtypeslib/dt_common.c#L767-L798) from PostgreSQL.
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        _options: &FormatOptions,
    ) -> Result<IsNull, Box<DynError>> {
        let datetime = self.0.into_inner();
        let fmt = match (datetime.microsecond(), datetime.offset().minutes_past_hour()) {
            (0, 0) => format_description!(
                "[year]-[month]-[day] [hour]:[minute]:[second][offset_hour sign:mandatory]"
            ),
            (_, 0) => format_description!(
                "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond digits:6][offset_hour sign:mandatory]"
            ),
            (0, _) => format_description!(
                "[year]-[month]-[day] [hour]:[minute]:[second][offset_hour sign:mandatory]:[offset_minute]"
            ),
            _ => format_description!(
                "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond digits:6][offset_hour sign:mandatory]:[offset_minute]"
            ),
        };
        self.0.into_inner().format_into(&mut out.writer(), &fmt)?;

        Ok(IsNull::No)
    }
}

impl ToSql for Timestamptz {
    #[inline(always)]
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, Box<DynError>> {
        // postgres-types converts to UTC with `to_offset`, which panics if the
        // UTC year is out of range. `checked_to_offset` panics in a debug build.
        let nanos = self.0.into_inner().unix_timestamp_nanos();
        let utc = time::OffsetDateTime::from_unix_timestamp_nanos(nanos)
            .map_err(|_| tarantool::datetime::Error::OutOfRange)?;
        utc.to_sql(ty, out)
    }

    postgres_types::accepts!(TIMESTAMPTZ);
    postgres_types::to_sql_checked!();
}

/// A decoded postgres value.
#[derive(Debug, Clone)]
pub enum PgValue<'mp> {
    Float(f64),
    Integer(i64),
    Boolean(Bool),
    /// Note: a [`Cow`], because array parameters can't borrow - pgwire
    /// unescapes their elements into a buffer of its own.
    Text(Cow<'mp, str>),
    Timestamptz(Timestamptz),
    Json(Json),
    MsgpackAsJson(MsgpackAsJson),
    Uuid(Uuid),
    Numeric(Decimal),
    /// Homogeneous list of typed values.
    Array(Vec<PgValue<'mp>>),
    Null,
}

impl TryFrom<PgValue<'_>> for SbroadValue {
    type Error = PgError;

    fn try_from(value: PgValue<'_>) -> Result<Self, Self::Error> {
        match value {
            PgValue::Float(v) => Ok(SbroadValue::from(v)),
            PgValue::Boolean(v) => Ok(SbroadValue::from(v.0)),
            PgValue::Integer(v) => Ok(SbroadValue::from(v)),
            PgValue::Text(v) => Ok(SbroadValue::from(v.into_owned())),
            PgValue::Numeric(v) => Ok(SbroadValue::from(v.0)),
            PgValue::Uuid(v) => Ok(SbroadValue::from(v.0)),
            PgValue::Timestamptz(v) => Ok(SbroadValue::from(v.0)),
            PgValue::Null => Ok(SbroadValue::Null),
            PgValue::Array(items) => items
                .into_iter()
                .map(SbroadValue::try_from)
                .collect::<Result<Vec<_>, _>>()
                .map(SbroadValue::from),
            PgValue::Json(j) => Ok(SbroadValue::Json(j.0)),
            PgValue::MsgpackAsJson(_) => Err(PgError::FeatureNotSupported(
                "msgpack values cannot be used as parameters".into(),
            )),
        }
    }
}

/// Binary format decoder.
impl<'a> FromSql<'a> for PgValue<'static> {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<DynError>> {
        if matches!(ty.kind(), Kind::Array(_)) {
            return Vec::<Self>::from_sql(ty, raw).map(PgValue::Array);
        }
        let value = match *ty {
            Type::INT8 => PgValue::Integer(i64::from_sql(ty, raw)?),
            Type::INT4 => PgValue::Integer(i32::from_sql(ty, raw)?.into()),
            Type::INT2 => PgValue::Integer(i16::from_sql(ty, raw)?.into()),
            Type::FLOAT8 => PgValue::Float(f64::from_sql(ty, raw)?),
            Type::FLOAT4 => PgValue::Float(f32::from_sql(ty, raw)?.into()),
            Type::BOOL => PgValue::Boolean(Bool::from_sql(ty, raw)?),
            Type::NUMERIC => PgValue::Numeric(Decimal::from_sql(ty, raw)?),
            Type::UUID => PgValue::Uuid(Uuid::from_sql(ty, raw)?),
            Type::TIMESTAMPTZ => PgValue::Timestamptz(Timestamptz::from_sql(ty, raw)?),
            Type::JSON | Type::JSONB => PgValue::Json(Json::from_sql(ty, raw)?),
            Type::TEXT | Type::VARCHAR => PgValue::Text(String::from_sql(ty, raw)?.into()),
            ref other => return Err(format!("unsupported type {other}").into()),
        };
        Ok(value)
    }

    fn from_sql_null(_: &Type) -> Result<Self, Box<DynError>> {
        Ok(PgValue::Null)
    }

    /// We do not need static type checks because `from_sql` itself is a single
    /// point of type validation.
    fn accepts(_: &Type) -> bool {
        true
    }
}

impl ToSql for PgValue<'_> {
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<IsNull, Box<DynError>> {
        match self {
            PgValue::Null => Ok(IsNull::Yes),
            PgValue::Integer(v) => v.to_sql(ty, out),
            PgValue::Float(v) => v.to_sql(ty, out),
            PgValue::Boolean(v) => v.to_sql(ty, out),
            PgValue::Numeric(v) => v.to_sql(ty, out),
            PgValue::Uuid(v) => v.to_sql(ty, out),
            PgValue::Timestamptz(v) => v.to_sql(ty, out),
            PgValue::Json(v) => v.to_sql(ty, out),
            PgValue::MsgpackAsJson(v) => v.to_sql(ty, out),
            PgValue::Text(v) => v.as_ref().to_sql(ty, out),
            PgValue::Array(v) => v.as_slice().to_sql(ty, out),
        }
    }

    /// We do not need static type checks because `to_sql` itself is a single
    /// point of type validation.
    fn accepts(_: &Type) -> bool {
        true
    }
    to_sql_checked!();
}

impl ToSqlText for PgValue<'_> {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        opts: &FormatOptions,
    ) -> Result<IsNull, Box<DynError>> {
        match self {
            PgValue::Null => Ok(IsNull::Yes),
            // The same text as pgwire writes for `i64`, without `core::fmt`.
            PgValue::Integer(v) => {
                out.extend_from_slice(v.format_into(&mut NumBuffer::new()).as_bytes());
                Ok(IsNull::No)
            }
            PgValue::Float(v) => v.to_sql_text(ty, out, opts),
            PgValue::Boolean(v) => v.to_sql_text(ty, out, opts),
            PgValue::Numeric(v) => v.to_sql_text(ty, out, opts),
            PgValue::Uuid(v) => v.to_sql_text(ty, out, opts),
            PgValue::Timestamptz(v) => v.to_sql_text(ty, out, opts),
            PgValue::Json(v) => v.to_sql_text(ty, out, opts),
            PgValue::MsgpackAsJson(v) => v.to_sql_text(ty, out, opts),
            PgValue::Text(v) => v.as_ref().to_sql_text(ty, out, opts),
            PgValue::Array(v) => v.as_slice().to_sql_text(ty, out, opts),
        }
    }
}

/// Text format decoder.
impl<'a> FromSqlText<'a> for PgValue<'static> {
    fn from_sql_text(
        ty: &Type,
        input: &'a [u8],
        _opts: &FormatOptions,
    ) -> Result<Self, Box<DynError>> {
        Self::decode_text(input, ty.clone()).map_err(Into::into)
    }
}

/// These implementations should be kept in sync with types in
/// [`crate::pgproto::backend::describe::Describe`].
/// Further reading: function pg_type_from_sbroad.
impl PgValue<'static> {
    /// Note: this always produces an owning value, which is what a [`MsgpackAsJson`] needs,
    /// as it holds on to the [`rmpv::Value`] it's given - and rmpv can only
    /// serialize that one, there is no `Serialize` for a borrowing `ValueRef`.
    /// The other types that carry a payload borrow it, see [`try_from_rmpv_ref`].
    pub fn try_from_rmpv(value: rmpv::Value, ty: &Type) -> PgResult<Self> {
        use rmpv::Value;

        if let Kind::Array(elem) = ty.kind() {
            if let Value::Array(items) = value {
                return items
                    .into_iter()
                    .map(|it| PgValue::try_from_rmpv(it, elem))
                    .collect::<PgResult<Vec<_>>>()
                    .map(PgValue::Array);
            }
        }

        match (value, ty) {
            (Value::Nil, _) => Ok(PgValue::Null),
            (Value::Boolean(v), &Type::BOOL) => Ok(PgValue::Boolean(Bool(v))),
            (Value::F32(v), &Type::FLOAT8) => Ok(PgValue::Float(v as _)),
            (Value::F64(v), &Type::FLOAT8) => Ok(PgValue::Float(v)),
            (Value::Integer(v), &Type::INT8) => {
                // Note: PgValue::Integer is sent as INT8, so only INT8 is allowed here. Otherwise,
                // we can send 8 bytes integer while the client is expecting 2 or 4 bytes.
                Ok(PgValue::Integer({
                    if let Some(v) = v.as_i64() {
                        v
                    } else if let Some(v) = v.as_u64() {
                        // NOTE: u64::MAX can't be converted into i64
                        i64::try_from(v).map_err(EncodingError::new)?
                    } else {
                        Err(EncodingError::new(format!(
                            "couldn't encode integer: {v:?}"
                        )))?
                    }
                }))
            }
            (Value::Integer(v), &Type::FLOAT8) => {
                // Convert NUMBER value represented as integer to float.
                let v = v.as_f64().ok_or_else(|| {
                    EncodingError::new(format!("couldn't encode NUMBER value {v:?} as FLOAT8"))
                })?;
                Ok(PgValue::Float(v))
            }
            (Value::String(v), &Type::TEXT | &Type::VARCHAR) => {
                if !v.is_str() {
                    return Err(EncodingError::new(format!("couldn't encode string: {v:?}")).into());
                }
                let s = v.into_str().expect("Value is checked as string above");
                Ok(PgValue::Text(s.into()))
            }
            (Value::Ext(1, v), &Type::NUMERIC) => {
                let decimal =
                    rmpv::ext::from_value(Value::Ext(1, v)).map_err(EncodingError::new)?;
                Ok(PgValue::Numeric(decimal))
            }
            (Value::Integer(v), &Type::NUMERIC) => {
                // Decimal values can be represented as integers in msgpack.
                let v = v.as_i64().ok_or_else(|| {
                    EncodingError::new(format!("couldn't encode DECIMAL value {v:?} as NUMERIC"))
                })?;
                Ok(PgValue::Numeric(Decimal(v.into())))
            }
            (Value::F32(v), &Type::NUMERIC) => {
                let decimal =
                    tarantool::decimal::Decimal::try_from(v).map_err(EncodingError::new)?;
                Ok(PgValue::Numeric(Decimal(decimal)))
            }
            (Value::F64(v), &Type::NUMERIC) => {
                let decimal =
                    tarantool::decimal::Decimal::try_from(v).map_err(EncodingError::new)?;
                Ok(PgValue::Numeric(Decimal(decimal)))
            }
            (Value::Ext(2, v), &Type::UUID) => {
                let uuid = rmpv::ext::from_value(Value::Ext(2, v)).map_err(EncodingError::new)?;
                Ok(PgValue::Uuid(uuid))
            }
            (Value::Ext(4, v), &Type::TIMESTAMPTZ) => {
                let datetime =
                    rmpv::ext::from_value(Value::Ext(4, v)).map_err(EncodingError::new)?;
                Ok(PgValue::Timestamptz(datetime))
            }
            (Value::Ext(MP_JSON, payload), &Type::JSONB) => Ok(PgValue::Json(Json(
                SbroadJson::from_inner(payload).map_err(EncodingError::new)?,
            ))),
            // Whatever an `any`, `map` or untyped `array` column holds.
            (any, &Type::JSON) => Ok(PgValue::MsgpackAsJson(MsgpackAsJson(any))),

            (value, ty) => Err(PgError::FeatureNotSupported(format_smolstr!(
                "{value:?} cannot be represented as a value of type {ty:?}"
            ))),
        }
    }
}

impl<'mp> PgValue<'mp> {
    fn decode_text(bytes: &[u8], ty: Type) -> Result<Self, DecodingError> {
        // TODO: rewrite this once rust supports generic closures.
        fn do_parse<T: FromStr>(ty: &Type, s: &str) -> Result<T, DecodingError>
        where
            T::Err: Into<Box<DynError>>,
        {
            // We deliberately ignore the type's own parsing error; std types tend to
            // have unhelpful errors like `invalid digit found in string`.
            T::from_str(s).map_err(|_| DecodingError::bad_lit_of_type(s, ty))
        }

        let s = str::from_utf8(bytes).map_err(DecodingError::bad_utf8)?;

        if let Kind::Array(elem) = ty.kind() {
            let items = Vec::<Option<PgValue<'static>>>::from_sql_text(
                elem,
                bytes,
                &FormatOptions::default(),
            )
            .map_err(|_| DecodingError::bad_lit_of_type(s, &ty))?;
            return Ok(PgValue::Array(
                items
                    .into_iter()
                    .map(|item| item.unwrap_or(PgValue::Null))
                    .collect(),
            ));
        }

        Ok(match ty {
            Type::INT8 | Type::INT4 | Type::INT2 => PgValue::Integer(do_parse(&ty, s)?),
            Type::FLOAT8 | Type::FLOAT4 => PgValue::Float(do_parse(&ty, s)?),
            // Wire text format transmits TEXT verbatim, so decode it as-is.
            Type::TEXT | Type::VARCHAR => PgValue::Text(s.to_owned().into()),
            Type::BOOL => PgValue::Boolean(do_parse(&ty, s)?),
            Type::NUMERIC => PgValue::Numeric(do_parse(&ty, s)?),
            Type::UUID => PgValue::Uuid(do_parse(&ty, s)?),
            Type::JSON | Type::JSONB => PgValue::Json(do_parse(&ty, s)?),
            Type::TIMESTAMPTZ => PgValue::Timestamptz(do_parse(&ty, s)?),
            _ => return Err(DecodingError::unsupported_type(ty)),
        })
    }

    fn decode_binary(bytes: &[u8], ty: Type) -> Result<Self, DecodingError> {
        PgValue::from_sql(&ty, bytes).map_err(|_| DecodingError::bad_bin_of_type(ty))
    }

    pub fn decode(
        bytes: Option<&[u8]>,
        oid: Oid,
        format: FieldFormat,
    ) -> Result<Self, DecodingError> {
        let ty = Type::from_oid(oid).ok_or_else(|| DecodingError::unknown_oid(oid))?;

        let Some(bytes) = bytes else {
            return Ok(PgValue::Null);
        };

        match format {
            FieldFormat::Binary => Self::decode_binary(bytes, ty),
            FieldFormat::Text => Self::decode_text(bytes, ty),
        }
    }

    /// Decode a single value of type `ty` from the msgpack under the `cursor`,
    /// advancing the cursor past it.
    pub fn decode_mp(cursor: &mut Cursor<&'mp [u8]>, ty: &Type) -> PgResult<Self> {
        // Peek at the marker: it tells nulls from values and, more importantly,
        // integers from floats, which are interchangeable for some of our types.
        let position = cursor.position();
        let marker = rmp::decode::read_marker(cursor).map_err(|e| EncodingError::new(e.0))?;
        if let rmp::Marker::Null = marker {
            // Null is the marker itself, there is nothing else to consume.
            return Ok(Self::Null);
        }
        // The typed readers below expect to see the marker themselves.
        cursor.set_position(position);

        if let Kind::Array(elem) = ty.kind() {
            let len = rmp::decode::read_array_len(cursor).map_err(EncodingError::new)?;
            return (0..len)
                .map(|_| Self::decode_mp(cursor, elem))
                .collect::<PgResult<Vec<_>>>()
                .map(Self::Array);
        }

        let value = match *ty {
            // Note: only INT8 is allowed here, see `PgValue::try_from_rmpv`.
            Type::INT8 => Self::Integer(rmp::decode::read_int(cursor).map_err(EncodingError::new)?),
            Type::BOOL => Self::Boolean(Bool(
                rmp::decode::read_bool(cursor).map_err(EncodingError::new)?,
            )),
            Type::FLOAT8 => Self::Float(read_double(cursor, marker)?),
            Type::TEXT | Type::VARCHAR => Self::Text(read_str(cursor)?.into()),
            // A `MsgpackAsJson` holds the value it's given, so read an owning
            // one at once.
            Type::JSON => {
                let value = rmpv::decode::read_value(cursor).map_err(EncodingError::new)?;
                PgValue::try_from_rmpv(value, ty)?
            }
            _ => {
                let value = rmpv::decode::read_value_ref(cursor).map_err(EncodingError::new)?;
                try_from_rmpv_ref(value, ty)?
            }
        };

        Ok(value)
    }
}

/// Decode a value stored as a msgpack extension, reading its payload where it
/// lies instead of copying it out of the buffer like [`rmpv::Value`] does.
fn try_from_rmpv_ref(value: ValueRef<'_>, ty: &Type) -> PgResult<PgValue<'static>> {
    // Note: the extension type ids are the ones tarantool encodes with.
    match (value, ty) {
        (value @ ValueRef::Ext(1, _), &Type::NUMERIC) => {
            Ok(PgValue::Numeric(deserialize_ext(value)?))
        }
        (value @ ValueRef::Ext(2, _), &Type::UUID) => Ok(PgValue::Uuid(deserialize_ext(value)?)),
        (value @ ValueRef::Ext(4, _), &Type::TIMESTAMPTZ) => {
            Ok(PgValue::Timestamptz(deserialize_ext(value)?))
        }
        (ValueRef::Ext(MP_JSON, payload), &Type::JSONB) => Ok(PgValue::Json(Json(
            SbroadJson::from_inner(payload).map_err(EncodingError::new)?,
        ))),
        // Note: a decimal with no fractional part arrives as a plain number,
        // which is what aggregates and window functions tend to produce.
        (value, ty) => PgValue::try_from_rmpv(value.to_owned(), ty),
    }
}

/// Read a msgpack string, borrowing it from the buffer.
fn read_str<'mp>(cursor: &mut Cursor<&'mp [u8]>) -> PgResult<&'mp str> {
    let value = rmpv::decode::read_value_ref(cursor).map_err(EncodingError::new)?;
    let ValueRef::String(string) = value else {
        return Err(EncodingError::new(format!("expected a string, got {value:?}")).into());
    };

    let text = string
        .into_str()
        .ok_or_else(|| EncodingError::new("couldn't encode a non-utf8 string"))?;
    Ok(text)
}

/// Deserialize a value stored as a msgpack extension, reading its payload
/// where it lies instead of copying it out of the buffer.
fn deserialize_ext<'mp, T: Deserialize<'mp>>(value: ValueRef<'mp>) -> PgResult<T> {
    Ok(rmpv::ext::deserialize_from(value).map_err(EncodingError::new)?)
}

/// Read a msgpack float. `NUMBER` values with no fractional part are stored as
/// integers, so those are accepted as well.
fn read_double(cursor: &mut Cursor<&[u8]>, marker: rmp::Marker) -> PgResult<f64> {
    use rmp::Marker;

    match marker {
        Marker::F32 => Ok(rmp::decode::read_f32(cursor).map_err(EncodingError::new)? as f64),
        Marker::F64 => Ok(rmp::decode::read_f64(cursor).map_err(EncodingError::new)?),
        _ => {
            let position = cursor.position();
            if let Ok(v) = rmp::decode::read_int::<i64, _>(cursor) {
                return Ok(v as f64);
            }
            // NOTE: u64::MAX can't be converted into i64.
            cursor.set_position(position);
            let v: u64 = rmp::decode::read_int(cursor).map_err(EncodingError::new)?;
            Ok(v as f64)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::json_ext_tests::encoded_text;
    use super::*;
    use rmpv::Value as MpValue;

    fn as_int_array(pg: PgValue) -> Vec<Option<i64>> {
        let PgValue::Array(items) = pg else {
            panic!("expected PgValue::Array, got {pg:?}");
        };
        items
            .into_iter()
            .map(|e| match e {
                PgValue::Null => None,
                PgValue::Integer(v) => Some(v),
                other => panic!("expected Integer/Null, got {other:?}"),
            })
            .collect()
    }

    fn as_text_array(pg: PgValue) -> Vec<Option<String>> {
        let PgValue::Array(items) = pg else {
            panic!("expected PgValue::Array, got {pg:?}");
        };
        items
            .into_iter()
            .map(|e| match e {
                PgValue::Null => None,
                PgValue::Text(v) => Some(v.into_owned()),
                other => panic!("expected Text/Null, got {other:?}"),
            })
            .collect()
    }

    fn as_bool_array(pg: PgValue) -> Vec<Option<bool>> {
        let PgValue::Array(items) = pg else {
            panic!("expected PgValue::Array, got {pg:?}");
        };
        items
            .into_iter()
            .map(|e| match e {
                PgValue::Null => None,
                PgValue::Boolean(Bool(b)) => Some(b),
                other => panic!("expected Boolean/Null, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn rmpv_int_array_round_trip() {
        let mp = MpValue::Array(vec![
            MpValue::Integer(1.into()),
            MpValue::Nil,
            MpValue::Integer(2.into()),
        ]);
        let pg = PgValue::try_from_rmpv(mp, &Type::INT8_ARRAY).unwrap();
        assert_eq!(as_int_array(pg), vec![Some(1), None, Some(2)]);
    }

    #[test]
    fn rmpv_text_array_round_trip() {
        let mp = MpValue::Array(vec![
            MpValue::String("hi".into()),
            MpValue::Nil,
            MpValue::String("there".into()),
        ]);
        let pg = PgValue::try_from_rmpv(mp, &Type::TEXT_ARRAY).unwrap();
        assert_eq!(
            as_text_array(pg),
            vec![Some("hi".into()), None, Some("there".into())]
        );
    }

    #[test]
    fn rmpv_bool_array_round_trip() {
        let mp = MpValue::Array(vec![
            MpValue::Boolean(true),
            MpValue::Boolean(false),
            MpValue::Nil,
        ]);
        let pg = PgValue::try_from_rmpv(mp, &Type::BOOL_ARRAY).unwrap();
        assert_eq!(as_bool_array(pg), vec![Some(true), Some(false), None]);
    }

    #[test]
    fn decode_text_int_array_with_null() {
        let pg = PgValue::decode_text(b"{1,2,NULL,3}", Type::INT8_ARRAY).unwrap();
        assert_eq!(as_int_array(pg), vec![Some(1), Some(2), None, Some(3)]);
    }

    #[test]
    fn decode_text_empty_array() {
        let pg = PgValue::decode_text(b"{}", Type::INT8_ARRAY).unwrap();
        assert!(as_int_array(pg).is_empty());
    }

    #[test]
    fn decode_text_quoted_text_array() {
        // Quoted strings, including one with embedded comma and escaped backslash.
        let pg = PgValue::decode_text(b"{\"a\",\"b,c\",\"d\\\\e\"}", Type::TEXT_ARRAY).unwrap();
        assert_eq!(
            as_text_array(pg),
            vec![Some("a".into()), Some("b,c".into()), Some("d\\e".into())]
        );
    }

    #[test]
    fn decode_text_array_missing_braces() {
        assert!(PgValue::decode_text(b"1,2,3", Type::INT8_ARRAY).is_err());
    }

    #[test]
    fn decode_text_array_trailing_comma_is_lenient() {
        // pgwire behaviour
        let pg = PgValue::decode_text(b"{1,}", Type::INT8_ARRAY).unwrap();
        assert_eq!(as_int_array(pg), vec![Some(1)]);
    }

    #[test]
    fn decode_text_array_leading_comma_yields_null() {
        // pgwire behaviour
        let pg = PgValue::decode_text(b"{,1}", Type::INT8_ARRAY).unwrap();
        assert_eq!(as_int_array(pg), vec![None, Some(1)]);
    }

    #[test]
    fn decode_text_text_array_quoted_null_and_empty_are_null() {
        // pgwire behaviour
        let pg = PgValue::decode_text(b"{\"NULL\",\"\",NULL}", Type::TEXT_ARRAY).unwrap();
        assert_eq!(as_text_array(pg), vec![None, None, None]);
    }

    fn decode_mp<'mp>(msgpack: &'mp [u8], ty: &Type) -> PgResult<PgValue<'mp>> {
        let mut cursor = Cursor::new(msgpack);
        let value = PgValue::decode_mp(&mut cursor, ty)?;

        // The whole value must have been consumed, no more and no less.
        assert_eq!(cursor.position() as usize, msgpack.len());
        Ok(value)
    }

    #[test]
    fn decode_mp_array_elements_are_borrowed_too() {
        let mut mp = Vec::new();
        rmp::encode::write_array_len(&mut mp, 1).unwrap();
        rmp::encode::write_str(&mut mp, "hello").unwrap();

        let PgValue::Array(items) = decode_mp(&mp, &Type::TEXT_ARRAY).unwrap() else {
            panic!("expected PgValue::Array");
        };
        let [PgValue::Text(Cow::Borrowed(text))] = items.as_slice() else {
            panic!("expected a single borrowed PgValue::Text, got {items:?}");
        };
        assert_eq!(*text, "hello");
    }

    #[test]
    fn pg_array_to_sbroad_tuple() {
        let pg = PgValue::Array(vec![
            PgValue::Integer(7),
            PgValue::Null,
            PgValue::Integer(9),
        ]);
        let sb: SbroadValue = pg.try_into().unwrap();
        match sb {
            SbroadValue::Tuple(_) => assert_eq!(format!("{sb}"), "[7,NULL,9]"),
            other => panic!("expected SbroadValue::Tuple, got {other:?}"),
        }
    }

    /// Decode a `TIMESTAMPTZ` the way a Bind message does.
    fn decode_timestamptz_raw(s: &str) -> Option<time::OffsetDateTime> {
        let pg = PgValue::decode_text(s.as_bytes(), Type::TIMESTAMPTZ).ok()?;
        let PgValue::Timestamptz(v) = pg else {
            panic!("expected PgValue::Timestamptz, got {pg:?}");
        };
        Some(v.0.into_inner())
    }

    /// Decode a `TIMESTAMPTZ` and return its Unix timestamp.
    fn decode_timestamptz(s: &str) -> Option<i64> {
        decode_timestamptz_raw(s).map(|dt| dt.unix_timestamp())
    }

    /// Decode a `TIMESTAMPTZ` and return its UTC offset in whole seconds.
    fn decode_timestamptz_offset(s: &str) -> Option<i32> {
        decode_timestamptz_raw(s).map(|dt| dt.offset().whole_seconds())
    }

    #[test]
    fn decode_text_timestamptz_formats() {
        // 2026-04-29T00:00:00Z and the same instant at +03:00.
        let midnight = Some(1_777_420_800);
        let msk = Some(1_777_410_000);

        // ISO 8601, extended and basic.
        assert_eq!(decode_timestamptz("2026-04-29"), midnight);
        assert_eq!(decode_timestamptz("2026-04-29T00:00:00Z"), midnight);
        assert_eq!(decode_timestamptz("2026-04-29 00:00:00Z"), midnight);
        assert_eq!(decode_timestamptz("2026-04-29t00:00:00z"), midnight);
        assert_eq!(decode_timestamptz("2026-04-29T00:00Z"), midnight);
        assert_eq!(decode_timestamptz("20260429T000000Z"), midnight);

        // Numeric offsets.
        for s in [
            "2026-04-29T00:00:00+03:00",
            "2026-04-29T00:00:00+03",
            "2026-04-29T00:00:00+0300",
            "2026-04-29 00:00:00+03:00",
            "2026-04-29 00:00:00+03",
        ] {
            assert_eq!(decode_timestamptz(s), msk, "{s}");
        }

        // Fractional seconds are rounded to microseconds, as in PostgreSQL.
        assert_eq!(
            decode_timestamptz("2026-04-29T00:00:00.123456789Z"),
            midnight
        );
        assert_eq!(
            decode_timestamptz_raw("2026-04-29T00:00:00.123456789Z").map(|dt| dt.nanosecond()),
            Some(123_457_000)
        );

        // RFC 2822.
        assert_eq!(
            decode_timestamptz("Wed, 29 Apr 2026 00:00:00 +0000"),
            midnight
        );

        // A time without a time zone is taken as UTC.
        for s in [
            "20260429",
            "2026-119",
            "2026-04-29T00:00:00",
            "2026-04-29 00:00:00",
            "2026-04-29t00:00:00",
            "2026-04-29T00:00",
            "20260429T000000",
            "2026-04-28 24:00:00",
            "2026-04-29T00:00:00.123456789",
            "04/29/2026",
            "April 29, 2026",
            "2026-04-29T00:00:00 UTC",
            "2026-04-29T00:00:00 GMT",
        ] {
            assert_eq!(decode_timestamptz(s), midnight, "{s}");
        }

        for s in [
            "2026-04-29T00:00:00+3",
            "2026-04-29T00:00:00+3:00",
            "2026-04-29 00:00:00 +03:00",
            "2026-04-29 00:00:00 +03:00:00",
            "2026-04-29T00:00:00 MSK",
            "2026-04-29T00:00:00MSK",
            "2026-04-29T00:00:00 Europe/Moscow",
        ] {
            assert_eq!(decode_timestamptz(s), msk, "{s}");
        }

        // POSIX sign convention: GMT+3 is west of Greenwich.
        assert_eq!(
            decode_timestamptz("2026-04-29T00:00:00 GMT+3"),
            Some(1_777_431_600)
        );
        assert_eq!(decode_timestamptz("epoch"), Some(0));

        for s in [
            "2026-04-29T00:00:00Z oops",
            "2026-04-29 trailing garbage",
            // PostgreSQL rejects these, although tarantool parses them.
            "2026-W18-3",
            "2026-04-29T12",
            "2021-08-20 22:59:59 +180",
            // Beyond PostgreSQL's limit of +-15:59:59.
            "2026-04-29T00:00:00+16:00",
            // Tarantool's datetime has no value for these.
            "infinity",
            "-infinity",
            "10000-01-01",
            // Not supported: they depend on the current time.
            "now",
            "today",
        ] {
            assert_eq!(decode_timestamptz(s), None, "{s}");
        }
    }

    #[test]
    fn decode_text_timestamptz_preserves_large_offsets() {
        // 2026-04-29T00:00:00Z.
        const MIDNIGHT_UTC: i64 = 1_777_420_800;

        for (s, offset) in [
            ("2026-04-29T00:00:00+09:06", 9 * 3600 + 6 * 60),
            ("2026-04-29T00:00:00+09:30", 9 * 3600 + 30 * 60),
            ("2026-04-29T00:00:00+10:00", 10 * 3600),
            ("2026-04-29T00:00:00+12:00", 12 * 3600),
            ("2026-04-29T00:00:00+12:45", 12 * 3600 + 45 * 60),
            ("2026-04-29T00:00:00+14:00", 14 * 3600),
            ("2026-04-29T00:00:00-09:30", -(9 * 3600 + 30 * 60)),
            ("2026-04-29T00:00:00-10:00", -10 * 3600),
            ("2026-04-29T00:00:00-12:00", -12 * 3600),
            // Time zone names are resolved to their offset at that time.
            ("2026-04-29T00:00:00 Pacific/Kiritimati", 14 * 3600),
            ("2026-04-29T00:00:00 Pacific/Honolulu", -10 * 3600),
        ] {
            assert_eq!(decode_timestamptz_offset(s), Some(offset), "{s}");
            assert_eq!(
                decode_timestamptz(s),
                Some(MIDNIGHT_UTC - i64::from(offset)),
                "{s}"
            );
        }

        // Tarantool only holds whole minutes within [-12:00, +14:00].
        for (s, offset) in [
            ("2026-04-29T00:00:00+15:00", 15 * 3600),
            ("2026-04-29T00:00:00-12:30", -(12 * 3600 + 30 * 60)),
            ("2026-04-29T00:00:00+03:00:30", 3 * 3600 + 30),
        ] {
            assert_eq!(decode_timestamptz_offset(s), Some(0), "{s}");
            assert_eq!(
                decode_timestamptz(s),
                Some(MIDNIGHT_UTC - i64::from(offset)),
                "{s}"
            );
        }
    }

    #[test]
    fn encode_binary_timestamptz_out_of_range_in_utc() {
        use time::macros::datetime;

        for dt in [
            datetime!(9999-12-31 23:59:59 -1),
            datetime!(-9999-01-01 0:00 +1),
        ] {
            let value = Timestamptz(dt.into());
            let Err(err) = value.to_sql(&Type::TIMESTAMPTZ, &mut BytesMut::new()) else {
                panic!("{dt} must be out of range in UTC");
            };
            assert!(
                err.to_string().contains("datetime is out of range"),
                "{err}"
            );
        }
    }

    #[test]
    fn plain_map_under_json_oid_is_unchanged() {
        let content = MpValue::Map(vec![(
            MpValue::String("a".into()),
            MpValue::Integer(1.into()),
        )]);
        let pg = PgValue::try_from_rmpv(content, &Type::JSON).unwrap();
        assert_eq!(encoded_text(&pg, &Type::JSON), r#"{"a":1}"#);
    }

    #[test]
    fn plain_map_under_jsonb_oid_is_rejected() {
        // A JSONB column is a native json one, which only holds MP_JSON.
        let content = MpValue::Map(vec![]);
        assert!(PgValue::try_from_rmpv(content, &Type::JSONB).is_err());
    }
}

/// Rendering of native json documents.
///
/// Note: unlike `tests` above these run under `picodata test` (see
/// `test/inner.rs`), because rendering a document needs tarantool's own
/// symbols.
mod native_json_tests {
    use super::json_ext_tests::encoded_text;
    use super::*;
    use rmpv::Value as MpValue;

    /// Wrap plain MessagePack content into an `MP_JSON` ext, the way a json
    /// value comes back from storage.
    fn json_ext(content: &MpValue) -> MpValue {
        let mut payload = Vec::new();
        rmpv::encode::write_value(&mut payload, content).unwrap();
        MpValue::Ext(MP_JSON, payload)
    }

    #[::tarantool::test]
    fn json_ext_is_unwrapped_to_document() {
        let content = MpValue::Map(vec![(
            MpValue::String("a".into()),
            MpValue::Integer(1.into()),
        )]);
        let pg = PgValue::try_from_rmpv(json_ext(&content), &Type::JSONB).unwrap();
        assert_eq!(encoded_text(&pg, &Type::JSONB), r#"{"a": 1}"#);
    }

    #[::tarantool::test]
    fn json_ext_null_is_unwrapped_to_json_null() {
        let pg = PgValue::try_from_rmpv(json_ext(&MpValue::Nil), &Type::JSONB).unwrap();
        assert_eq!(encoded_text(&pg, &Type::JSONB), "null");
    }

    #[::tarantool::test]
    fn json_ext_scalar_is_unwrapped() {
        let pg = PgValue::try_from_rmpv(json_ext(&MpValue::Integer(42.into())), &Type::JSONB);
        assert_eq!(encoded_text(&pg.unwrap(), &Type::JSONB), "42");
    }

    #[::tarantool::test]
    fn json_ext_preserves_normalized_key_order() {
        // Storage hands back canonical content; unwrapping must not reorder it.
        // Canonical order puts the shorter key first, so it is not the
        // alphabetical order here.
        let content = MpValue::Map(vec![
            (MpValue::String("b".into()), MpValue::Integer(2.into())),
            (MpValue::String("aa".into()), MpValue::Integer(1.into())),
        ]);
        let pg = PgValue::try_from_rmpv(json_ext(&content), &Type::JSONB).unwrap();
        assert_eq!(encoded_text(&pg, &Type::JSONB), r#"{"b": 2, "aa": 1}"#);
    }

    #[::tarantool::test]
    fn json_ext_is_decoded_in_place() {
        let mut mp = Vec::new();
        rmpv::encode::write_value(&mut mp, &json_ext(&MpValue::Integer(7.into()))).unwrap();
        let mut cursor = Cursor::new(mp.as_slice());
        let pg = PgValue::decode_mp(&mut cursor, &Type::JSONB).unwrap();
        assert_eq!(cursor.position() as usize, mp.len());
        assert_eq!(encoded_text(&pg, &Type::JSONB), "7");
    }
}

/// Rendering of msgpack extension values (decimal, uuid, datetime) inside a
/// json column, i.e. a column whose sbroad type is `any`, `map` or `array(any)`
/// - `_pico_index.opts` of a vinyl index, for example.
///
/// Note: unlike `tests` above these run under `picodata test` (see
/// `test/inner.rs`), because decoding a decimal needs tarantool's own symbols.
mod json_ext_tests {
    use super::*;

    pub(super) fn encoded_text(pg: &PgValue, ty: &Type) -> String {
        let mut out = BytesMut::new();
        pg.to_sql_text(ty, &mut out, &FormatOptions::default())
            .unwrap();
        String::from_utf8(out.to_vec()).unwrap()
    }

    /// Decode `msgpack` as a json column and return the bytes we'd put on the wire.
    fn json_wire_text(msgpack: &[u8]) -> String {
        let mut cursor = Cursor::new(msgpack);
        let value = PgValue::decode_mp(&mut cursor, &Type::JSON).unwrap();
        // The whole value must have been consumed.
        assert_eq!(cursor.position() as usize, msgpack.len());

        let PgValue::MsgpackAsJson(json) = value else {
            panic!("expected PgValue::MsgpackAsJson, got {value:?}");
        };

        let mut out = BytesMut::new();
        json.to_sql(&Type::JSON, &mut out).unwrap();
        let wire = String::from_utf8(out.to_vec()).unwrap();

        // `Display` is expected to produce the same thing.
        assert_eq!(wire, json.to_string());
        wire
    }

    /// Wrap `value_mp` into `[{"opt": <value>}]`, the shape of `_pico_index.opts`.
    fn wrap_in_array_of_maps(value_mp: &[u8]) -> Vec<u8> {
        let mut mp = Vec::new();
        rmp::encode::write_array_len(&mut mp, 1).unwrap();
        rmp::encode::write_map_len(&mut mp, 1).unwrap();
        rmp::encode::write_str(&mut mp, "opt").unwrap();
        mp.extend_from_slice(value_mp);
        mp
    }

    fn check(value_mp: &[u8], expected: &str) {
        assert_eq!(json_wire_text(value_mp), expected);
        assert_eq!(
            json_wire_text(&wrap_in_array_of_maps(value_mp)),
            format!(r#"[{{"opt":{expected}}}]"#)
        );
    }

    #[::tarantool::test]
    fn json_decimal_ext_is_rendered_as_number() {
        // This is what `CREATE INDEX .. WITH (bloom_fpr = 0.001)` puts into
        // `_pico_index.opts`. A json number, same as postgres's
        // `to_json(0.001::numeric)`.
        let decimal = tarantool::decimal::Decimal::from_str("0.001").unwrap();
        check(&tarantool::msgpack::encode(&decimal), "0.001");

        // Every digit must survive: this one has more of them than an `f64`
        // could hold, so it also proves we don't use `f64` path here.
        let decimal = tarantool::decimal::Decimal::from_str("12345678901234567890.1200").unwrap();
        check(
            &tarantool::msgpack::encode(&decimal),
            "12345678901234567890.1200",
        );

        // A decimal with no fractional part is stored as a plain integer, so it
        // was not broken - ensure it still works as expected.
        let mut mp = Vec::new();
        rmp::encode::write_uint(&mut mp, 42).unwrap();
        check(&mp, "42");
    }

    #[::tarantool::test]
    fn json_decimal_zero_is_a_valid_number() {
        // Tarantool prints a zero with a positive exponent with leading zeros,
        // `1e5 * 0` as `000000`, which is not a json number. Postgres writes a
        // numeric zero keeping its fractional digits and dropping its sign.
        for (input, expected) in [
            ("0e5", "0"),
            ("0e37", "0"),
            ("-0e3", "0"),
            ("0", "0"),
            ("0.00", "0.00"),
            ("-0.0", "0.0"),
        ] {
            let decimal = tarantool::decimal::Decimal::from_str(input).unwrap();
            check(&tarantool::msgpack::encode(&decimal), expected);
        }
    }

    #[::tarantool::test]
    fn json_decimal_positive_exponent_and_sign() {
        for (input, expected) in [("1e5", "100000"), ("-1.5", "-1.5"), ("-0.001", "-0.001")] {
            let decimal = tarantool::decimal::Decimal::from_str(input).unwrap();
            check(&tarantool::msgpack::encode(&decimal), expected);
        }
    }

    #[::tarantool::test]
    fn json_ext_map_key_is_rendered_as_string() {
        // A json key must be a string, so a decimal key is quoted, same as
        // postgres's `json_build_object(1.5::numeric, 'x')` gives `{"1.5" : "x"}`.
        let datetime: tarantool::datetime::Datetime =
            time::OffsetDateTime::from_unix_timestamp(1_704_164_645)
                .unwrap()
                .into();
        let keys = [
            (
                tarantool::msgpack::encode(&tarantool::decimal::Decimal::from_str("1.5").unwrap()),
                r#""1.5""#,
            ),
            (
                tarantool::msgpack::encode(&tarantool::decimal::Decimal::from_str("0e5").unwrap()),
                r#""0""#,
            ),
            (
                tarantool::msgpack::encode(
                    &tarantool::uuid::Uuid::from_str("00112233-4455-6677-8899-aabbccddeeff")
                        .unwrap(),
                ),
                r#""00112233-4455-6677-8899-aabbccddeeff""#,
            ),
            (
                tarantool::msgpack::encode(&datetime),
                r#""2024-01-02T03:04:05Z""#,
            ),
            // An unknown and a malformed extension keep their raw form.
            (ext_mp(42, &[1, 2, 3]), r#""[42,[1,2,3]]""#),
            (
                ext_mp(tarantool::ffi::decimal::MP_DECIMAL, &[0xff, 0xff]),
                r#""[1,[255,255]]""#,
            ),
        ];

        for (key_mp, expected) in keys {
            let mut mp = Vec::new();
            rmp::encode::write_map_len(&mut mp, 1).unwrap();
            mp.extend_from_slice(&key_mp);
            rmp::encode::write_str(&mut mp, "x").unwrap();
            assert_eq!(json_wire_text(&mp), format!(r#"{{{expected}:"x"}}"#));
        }
    }

    fn ext_mp(tag: i8, payload: &[u8]) -> Vec<u8> {
        let mut mp = Vec::new();
        rmp::encode::write_ext_meta(&mut mp, payload.len() as u32, tag).unwrap();
        mp.extend_from_slice(payload);
        mp
    }

    #[::tarantool::test]
    fn json_uuid_ext_is_rendered_as_string() {
        let uuid = tarantool::uuid::Uuid::from_str("00112233-4455-6677-8899-aabbccddeeff").unwrap();
        check(
            &tarantool::msgpack::encode(&uuid),
            r#""00112233-4455-6677-8899-aabbccddeeff""#,
        );
    }

    #[::tarantool::test]
    fn json_datetime_ext_is_rendered_as_string() {
        let datetime: tarantool::datetime::Datetime =
            time::OffsetDateTime::from_unix_timestamp(1_704_164_645)
                .unwrap()
                .into();
        check(
            &tarantool::msgpack::encode(&datetime),
            r#""2024-01-02T03:04:05Z""#,
        );
    }

    #[::tarantool::test]
    fn json_unknown_ext_keeps_its_raw_form() {
        // Check we print original value for unknown ext type
        check(&ext_mp(42, &[1, 2, 3]), "[42,[1,2,3]]");
    }

    #[::tarantool::test]
    fn json_malformed_ext_keeps_its_raw_form() {
        // Check we print original value for known ext type with malformed payload
        use tarantool::ffi::{datetime::MP_DATETIME, decimal::MP_DECIMAL, uuid::MP_UUID};

        let cases: [(i8, &[u8], &str); 3] = [
            (MP_UUID, &[1, 2, 3, 4], "[2,[1,2,3,4]]"),
            (MP_DATETIME, &[1, 2, 3], "[4,[1,2,3]]"),
            (MP_DECIMAL, &[0xff, 0xff], "[1,[255,255]]"),
        ];

        for (tag, payload, expected) in cases {
            check(&ext_mp(tag, payload), expected);
        }
    }

    #[::tarantool::test]
    fn json_without_extensions_is_unchanged() {
        let mut mp = Vec::new();
        rmp::encode::write_map_len(&mut mp, 4).unwrap();
        rmp::encode::write_str(&mut mp, "unique").unwrap();
        rmp::encode::write_bool(&mut mp, true).unwrap();
        rmp::encode::write_str(&mut mp, "page_size").unwrap();
        rmp::encode::write_uint(&mut mp, 4096).unwrap();
        rmp::encode::write_str(&mut mp, r#"quote"me"#).unwrap();
        rmp::encode::write_nil(&mut mp).unwrap();
        rmp::encode::write_str(&mut mp, "ratio").unwrap();
        rmp::encode::write_f64(&mut mp, 3.5).unwrap();

        assert_eq!(
            json_wire_text(&mp),
            r#"{"unique":true,"page_size":4096,"quote\"me":null,"ratio":3.5}"#
        );
    }
}
