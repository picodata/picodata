//! Value module.

use itertools::Itertools;
use rmp::Marker;
use serde::{Deserialize, Serialize, Serializer};
use smol_str::{format_smolstr, SmolStr, StrExt};
use std::cmp::Ordering;
use std::fmt::{self, Display};
use std::hash::Hash;
use std::io::Write;
use std::str::FromStr;
use tarantool::datetime::Datetime;
use tarantool::decimal::Decimal;
use tarantool::ffi::datetime::MP_DATETIME;
use tarantool::ffi::decimal::MP_DECIMAL;
use tarantool::ffi::json::MP_JSON;
use tarantool::ffi::uuid::MP_UUID;
use tarantool::msgpack::{Context, Decode, DecodeError, Encode, EncodeError, ExtStruct};
use tarantool::uuid::Uuid;

use crate::errors::{Entity, SbroadError};
use crate::ir::types::{DerivedType, NestedType, UnrestrictedType};
use crate::ir::value::double::Double;
use crate::ir::value::json::Json;

/// SQL uses three-valued logic. We need to implement
/// it to compare values with each other.
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub enum Trivalent {
    False,
    True,
    Unknown,
}

impl From<bool> for Trivalent {
    fn from(f: bool) -> Self {
        if f {
            Trivalent::True
        } else {
            Trivalent::False
        }
    }
}

/// Values are used to keep constants in the IR tree
/// or results in the virtual tables.
#[derive(Hash, PartialEq, Debug, Default, Clone, Deserialize, Serialize, PartialOrd, Ord)]
pub enum Value {
    /// Boolean type.
    Boolean(bool),
    /// Fixed point type.
    /// Box here to make the size of Value 32 bytes
    Decimal(Box<Decimal>),
    /// Floating point type.
    Double(Double),
    /// Datetime type,
    Datetime(Datetime),
    /// Signed integer type.
    Integer(i64),
    /// SQL NULL ("unknown" in the terms of three-valued logic).
    #[default]
    Null,
    /// String type.
    String(String),
    /// Tuple type
    Tuple(Vec<Value>),
    /// Uuid type
    Uuid(Uuid),
    /// JSON type.
    Json(Json),
}

impl<'de> Decode<'de> for Value {
    fn decode(r: &mut &'de [u8], context: &Context) -> Result<Self, DecodeError> {
        if r.is_empty() {
            return Err(DecodeError::new::<Self>("empty stream on value decode"));
        }

        // The arms are in helpers: this function is recursive for arrays, and
        // in a debug build its frame holds the temporaries of all arms.
        let marker = Marker::from_u8(r[0]);
        match marker {
            Marker::Null => {
                rmp::decode::read_nil(r).map_err(DecodeError::from_vre::<Self>)?;
                Ok(Value::Null)
            }
            Marker::True | Marker::False => {
                let v = rmp::decode::read_bool(r).map_err(DecodeError::from_vre::<Self>)?;
                Ok(Value::Boolean(v))
            }
            Marker::FixPos(_)
            | Marker::FixNeg(_)
            | Marker::U8
            | Marker::U16
            | Marker::U32
            | Marker::U64
            | Marker::I8
            | Marker::I16
            | Marker::I32
            | Marker::I64 => Ok(Value::from(decode_integer(r, context, marker)?)),
            Marker::F32 => Ok(Value::from(f32::decode(r, context)? as f64)),
            Marker::F64 => Ok(Value::from(f64::decode(r, context)?)),
            Marker::FixStr(_) | Marker::Str8 | Marker::Str16 | Marker::Str32 => {
                Ok(Value::String(String::decode(r, context)?))
            }
            Marker::FixArray(_) | Marker::Array16 | Marker::Array32 => {
                Ok(Vec::decode(r, context)?.into())
            }
            Marker::FixExt1
            | Marker::FixExt2
            | Marker::FixExt4
            | Marker::FixExt8
            | Marker::FixExt16
            | Marker::Ext8
            | Marker::Ext16
            | Marker::Ext32 => decode_ext(r, context),
            Marker::FixMap(_)
            | Marker::Map16
            | Marker::Map32
            | Marker::Bin8
            | Marker::Bin16
            | Marker::Bin32
            | Marker::Reserved => Err(decode_unsupported(r, marker)),
        }
    }
}

fn decode_integer(r: &mut &[u8], context: &Context, marker: Marker) -> Result<i64, DecodeError> {
    let v = match marker {
        Marker::FixPos(val) => {
            rmp::decode::read_pfix(r).map_err(DecodeError::from_vre::<Value>)?;
            val as i64
        }
        Marker::FixNeg(val) => {
            rmp::decode::read_nfix(r).map_err(DecodeError::from_vre::<Value>)?;
            val as i64
        }
        Marker::U8 => u8::decode(r, context)? as i64,
        Marker::U16 => u16::decode(r, context)? as i64,
        Marker::U32 => u32::decode(r, context)? as i64,
        Marker::U64 => i64::try_from(u64::decode(r, context)?)
            .map_err(|err| DecodeError::new::<i64>(err.to_string()))?,
        Marker::I8 => i8::decode(r, context)? as i64,
        Marker::I16 => i16::decode(r, context)? as i64,
        Marker::I32 => i32::decode(r, context)? as i64,
        Marker::I64 => i64::decode(r, context)?,
        _ => unreachable!("not an integer marker: {marker:?}"),
    };
    Ok(v)
}

fn decode_ext(r: &mut &[u8], context: &Context) -> Result<Value, DecodeError> {
    let ext: ExtStruct = Decode::decode(r, context)?;

    match ext.tag {
        MP_DECIMAL => {
            let value: Decimal = ext.try_into().map_err(DecodeError::new::<Value>)?;
            Ok(value.into())
        }
        MP_UUID => Ok(Value::Uuid(
            ext.try_into().map_err(DecodeError::new::<Value>)?,
        )),
        MP_DATETIME => Ok(Value::Datetime(
            ext.try_into().map_err(DecodeError::new::<Value>)?,
        )),
        MP_JSON => {
            let json = Json::from_inner(ext.data).map_err(DecodeError::new::<Value>)?;
            Ok(Value::Json(json))
        }
        tag => Err(DecodeError::new::<Value>(format_smolstr!(
            "value with an unknown tag {tag}"
        ))),
    }
}

/// Skips a map, binary or reserved value and returns the error for it.
fn decode_unsupported(r: &mut &[u8], marker: Marker) -> DecodeError {
    if let Marker::Reserved = marker {
        if let Err(e) = rmp::decode::read_marker(r) {
            return DecodeError::new::<Value>(e.0);
        }
        return DecodeError::new::<Value>("shouldn't be used");
    }
    match rmpv::decode::read_value(r) {
        Ok(value) => DecodeError::new::<Value>(format_smolstr!("unexpected value: {value:?}")),
        Err(e) => DecodeError::new::<Value>(e),
    }
}

impl Encode for Value {
    fn encode(&self, w: &mut impl Write, context: &Context) -> Result<(), EncodeError> {
        match self {
            Value::Boolean(v) => v.encode(w, context),
            Value::Decimal(v) => v.encode(w, context),
            Value::Double(v) => v.encode(w, context),
            Value::Datetime(v) => v.encode(w, context),
            Value::Integer(v) => v.encode(w, context),
            Value::Null => ().encode(w, context),
            Value::String(v) => v.encode(w, context),
            Value::Tuple(v) => v.encode(w, context),
            Value::Uuid(v) => v.encode(w, context),
            Value::Json(v) => v.encode(w, context),
        }
    }
}

pub struct DisplayValues<'a>(pub &'a [Value]);
impl Display for DisplayValues<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[")?;
        let mut iter = self.0.iter();
        if let Some(first) = iter.next() {
            write!(f, "{first}")?;
            for item in iter {
                write!(f, ",{item}")?;
            }
        }
        write!(f, "]")
    }
}

/// Custom Ordering using Trivalent instead of simple Equal.
/// We cannot even derive `PartialOrd` for Values because of Doubles.
#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub enum TrivalentOrdering {
    Less,
    Equal,
    Greater,
    Unknown,
}

impl From<Ordering> for TrivalentOrdering {
    fn from(value: Ordering) -> Self {
        match value {
            Ordering::Less => TrivalentOrdering::Less,
            Ordering::Equal => TrivalentOrdering::Equal,
            Ordering::Greater => TrivalentOrdering::Greater,
        }
    }
}

impl TrivalentOrdering {
    /// Transforms `TrivalentOrdering` to Ordering.
    ///
    /// # Errors
    /// Unacceptable `TrivalentOrdering` to transform
    pub fn to_ordering(&self) -> Result<Ordering, SbroadError> {
        match self {
            Self::Less => Ok(Ordering::Less),
            Self::Equal => Ok(Ordering::Equal),
            Self::Greater => Ok(Ordering::Greater),
            Self::Unknown => Err(SbroadError::Invalid(
                Entity::Value,
                Some("Can not cast Unknown to Ordering".into()),
            )),
        }
    }
}

/// As a side effect, `NaN == NaN` is true.
/// We should manually care about this case in the code.
impl Eq for Value {}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Value::Boolean(v) => write!(f, "{v}"),
            Value::Null => write!(f, "NULL"),
            Value::Integer(v) => write!(f, "{v}"),
            Value::Datetime(v) => write!(f, "'{v}'"),
            Value::Double(v) => fmt::Display::fmt(&v, f),
            Value::Decimal(v) => fmt::Display::fmt(v, f),
            Value::String(v) => write!(f, "'{v}'"),
            Value::Tuple(v) => {
                write!(f, "[{}]", v.iter().join(","))
            }
            Value::Uuid(v) => fmt::Display::fmt(v, f),
            Value::Json(v) => fmt::Display::fmt(v, f),
        }
    }
}

impl AsRef<Value> for Value {
    fn as_ref(&self) -> &Value {
        self
    }
}

impl From<bool> for Value {
    fn from(f: bool) -> Self {
        Value::Boolean(f)
    }
}

impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Value::Integer(v)
    }
}

impl From<i32> for Value {
    fn from(v: i32) -> Self {
        Value::Integer(i64::from(v))
    }
}

impl From<Double> for Value {
    fn from(v: Double) -> Self {
        Value::Double(v)
    }
}

impl From<Datetime> for Value {
    fn from(v: Datetime) -> Self {
        Value::Datetime(v)
    }
}

impl From<Decimal> for Value {
    fn from(v: Decimal) -> Self {
        Value::Decimal(Box::new(v))
    }
}

impl From<String> for Value {
    fn from(v: String) -> Self {
        Value::String(v)
    }
}

impl From<SmolStr> for Value {
    fn from(v: SmolStr) -> Self {
        Value::String(v.to_string())
    }
}

impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Value::String(v.to_string())
    }
}

impl From<f64> for Value {
    fn from(v: f64) -> Self {
        // A NaN that skips local SQL, e.g. in a sharding key, would be stored
        // as is, and SQL reads it back as NULL.
        if v.is_nan() {
            return Value::Null;
        }
        Value::Double(v.into())
    }
}

impl From<Vec<Value>> for Value {
    fn from(v: Vec<Value>) -> Self {
        Value::Tuple(v)
    }
}

impl From<Trivalent> for Value {
    fn from(f: Trivalent) -> Self {
        match f {
            Trivalent::False => Value::Boolean(false),
            Trivalent::True => Value::Boolean(true),
            Trivalent::Unknown => Value::Null,
        }
    }
}

impl From<Uuid> for Value {
    fn from(v: Uuid) -> Self {
        Value::Uuid(v)
    }
}

/// Helper function to extract inner numerical value from `value` and cast it to `Decimal`.
///
/// # Errors
/// - Inner `value` field is not numerical.
pub(crate) fn value_to_decimal_or_error(value: &Value) -> Result<Decimal, SbroadError> {
    match value {
        Value::Integer(s) => Ok(Decimal::from(*s)),
        Value::Double(s) => {
            let from_string_cast = Decimal::from_str(&format!("{s}"));
            if let Ok(d) = from_string_cast {
                Ok(d)
            } else {
                Err(SbroadError::Invalid(
                    Entity::Value,
                    Some(format_smolstr!("Can't cast {value:?} to decimal")),
                ))
            }
        }
        Value::Decimal(s) => Ok(**s),
        _ => Err(SbroadError::Invalid(
            Entity::Value,
            Some(format_smolstr!(
                "Only numerical values can be casted to Decimal. {value:?} was met"
            )),
        )),
    }
}

impl Value {
    /// Adding. Applicable only to numerical values.
    ///
    /// # Errors
    /// - Passed values are not numerical.
    #[allow(dead_code)]
    pub(crate) fn add(&self, other: &Value) -> Result<Value, SbroadError> {
        let self_decimal = value_to_decimal_or_error(self)?;
        let other_decimal = value_to_decimal_or_error(other)?;

        Ok(Value::from(self_decimal + other_decimal))
    }

    /// Subtraction. Applicable only to numerical values.
    ///
    /// # Errors
    /// - Passed values are not numerical.
    #[allow(dead_code)]
    pub(crate) fn sub(&self, other: &Value) -> Result<Value, SbroadError> {
        let self_decimal = value_to_decimal_or_error(self)?;
        let other_decimal = value_to_decimal_or_error(other)?;

        Ok(Value::from(self_decimal - other_decimal))
    }

    /// Multiplication. Applicable only to numerical values.
    ///
    /// # Errors
    /// - Passed values are not numerical.
    #[allow(dead_code)]
    pub(crate) fn mult(&self, other: &Value) -> Result<Value, SbroadError> {
        let self_decimal = value_to_decimal_or_error(self)?;
        let other_decimal = value_to_decimal_or_error(other)?;

        Ok(Value::from(self_decimal * other_decimal))
    }

    /// Division. Applicable only to numerical values.
    ///
    /// # Errors
    /// - Passed values are not numerical.
    #[allow(dead_code)]
    pub(crate) fn div(&self, other: &Value) -> Result<Value, SbroadError> {
        let self_decimal = value_to_decimal_or_error(self)?;
        let other_decimal = value_to_decimal_or_error(other)?;

        if other_decimal == 0 {
            Err(SbroadError::Invalid(
                Entity::Value,
                Some(format_smolstr!("Can not divide {self:?} by zero {other:?}")),
            ))
        } else {
            Ok(Value::from(self_decimal / other_decimal))
        }
    }

    /// Negation of a number, of the same type. `None` if the value is not a
    /// number or the type cannot hold the result (`i64::MIN`).
    pub(crate) fn negate(&self) -> Option<Value> {
        match self {
            Value::Integer(value) => value.checked_neg().map(Value::from),
            Value::Decimal(value) => Some(Value::from(-**value)),
            Value::Double(value) => Some(Value::from(-value.value)),
            _ => None,
        }
    }

    /// Concatenation. Applicable only to `Value::String`.
    ///
    /// # Errors
    /// - Passed values are not `Value::String`.
    #[allow(dead_code)]
    pub(crate) fn concat(&self, other: &Value) -> Result<Value, SbroadError> {
        let (Value::String(s), Value::String(o)) = (self, other) else {
            return Err(SbroadError::Invalid(
                Entity::Value,
                Some(format_smolstr!(
                    "{self:?} and {other:?} must be strings to be concatenated"
                )),
            ));
        };

        Ok(Value::from(format!("{s}{o}")))
    }

    /// Logical AND. Applicable only to `Value::Boolean`.
    ///
    /// # Errors
    /// - Passed values are not `Value::Boolean`.
    #[allow(dead_code)]
    pub(crate) fn and(&self, other: &Value) -> Result<Value, SbroadError> {
        let (Value::Boolean(s), Value::Boolean(o)) = (self, other) else {
            return Err(SbroadError::Invalid(
                Entity::Value,
                Some(format_smolstr!(
                    "{self:?} and {other:?} must be booleans to be applied to AND operation"
                )),
            ));
        };

        Ok(Value::from(*s && *o))
    }

    /// Logical OR. Applicable only to `Value::Boolean`.
    ///
    /// # Errors
    /// - Passed values are not `Value::Boolean`.
    #[allow(dead_code)]
    pub(crate) fn or(&self, other: &Value) -> Result<Value, SbroadError> {
        let (Value::Boolean(s), Value::Boolean(o)) = (self, other) else {
            return Err(SbroadError::Invalid(
                Entity::Value,
                Some(format_smolstr!(
                    "{self:?} and {other:?} must be booleans to be applied to OR operation"
                )),
            ));
        };

        Ok(Value::from(*s || *o))
    }

    /// Checks equality of the two values.
    /// The result uses three-valued logic.
    #[allow(clippy::too_many_lines)]
    #[must_use]
    pub fn eq(&self, other: &Value) -> Trivalent {
        match self {
            Value::Boolean(s) => match other {
                Value::Boolean(o) => (s == o).into(),
                Value::Null => Trivalent::Unknown,
                Value::Integer(_)
                | Value::Datetime(_)
                | Value::Decimal(_)
                | Value::Double(_)
                | Value::String(_)
                | Value::Uuid(_)
                | Value::Tuple(_)
                | Value::Json(_) => Trivalent::False,
            },
            Value::Null => Trivalent::Unknown,
            Value::Integer(s) => match other {
                Value::Boolean(_)
                | Value::String(_)
                | Value::Uuid(_)
                | Value::Tuple(_)
                | Value::Json(_)
                | Value::Datetime(_) => Trivalent::False,
                Value::Null => Trivalent::Unknown,
                Value::Integer(o) => (s == o).into(),
                Value::Decimal(o) => (Decimal::from(*s) == **o).into(),
                // If double can't be converted to decimal without error then it is not equal to integer.
                Value::Double(o) => (Decimal::from_str(&format!("{s}"))
                    == Decimal::from_str(&format!("{o}")))
                .into(),
            },
            Value::Double(s) => match other {
                Value::Boolean(_)
                | Value::String(_)
                | Value::Tuple(_)
                | Value::Uuid(_)
                | Value::Json(_)
                | Value::Datetime(_) => Trivalent::False,
                Value::Null => Trivalent::Unknown,
                Value::Integer(o) => (*s == Double::from(*o)).into(),
                // If double can't be converted to decimal without error then it is not equal to decimal.
                Value::Decimal(o) => (Decimal::from_str(&format!("{s}")) == Ok(**o)).into(),
                Value::Double(o) => (s == o).into(),
                // If double can't be converted to decimal without error then it is not equal to unsigned.
            },
            Value::Decimal(s) => match other {
                Value::Boolean(_)
                | Value::String(_)
                | Value::Tuple(_)
                | Value::Uuid(_)
                | Value::Json(_)
                | Value::Datetime(_) => Trivalent::False,
                Value::Null => Trivalent::Unknown,
                Value::Integer(o) => (**s == Decimal::from(*o)).into(),
                Value::Decimal(o) => (s == o).into(),
                // If double can't be converted to decimal without error then it is not equal to decimal.
                Value::Double(o) => (Ok(**s) == Decimal::from_str(&format!("{o}"))).into(),
            },
            Value::String(s) => match other {
                Value::Boolean(_)
                | Value::Integer(_)
                | Value::Datetime(_)
                | Value::Decimal(_)
                | Value::Double(_)
                | Value::Uuid(_)
                | Value::Tuple(_)
                | Value::Json(_) => Trivalent::False,
                Value::Null => Trivalent::Unknown,
                Value::String(o) => s.eq(o).into(),
            },
            Value::Tuple(_) => match other {
                Value::Boolean(_)
                | Value::Integer(_)
                | Value::Datetime(_)
                | Value::Decimal(_)
                | Value::Double(_)
                | Value::String(_)
                | Value::Uuid(_)
                | Value::Json(_)
                | Value::Tuple(_) => Trivalent::False,
                Value::Null => Trivalent::Unknown,
            },
            Value::Uuid(s) => match other {
                Value::Boolean(_)
                | Value::Integer(_)
                | Value::Datetime(_)
                | Value::Decimal(_)
                | Value::Double(_)
                | Value::String(_)
                | Value::Json(_)
                | Value::Tuple(_) => Trivalent::False,
                Value::Null => Trivalent::Unknown,
                Value::Uuid(o) => s.eq(o).into(),
            },
            Value::Datetime(s) => match other {
                Value::Boolean(_)
                | Value::Integer(_)
                | Value::String(_)
                | Value::Decimal(_)
                | Value::Double(_)
                | Value::Uuid(_)
                | Value::Json(_)
                | Value::Tuple(_) => Trivalent::False,
                Value::Null => Trivalent::Unknown,
                Value::Datetime(o) => s.eq(o).into(),
            },
            Value::Json(s) => match other {
                Value::Json(o) => s.value_cmp(o).is_eq().into(),
                Value::Null => Trivalent::Unknown,
                Value::Boolean(_)
                | Value::Integer(_)
                | Value::Datetime(_)
                | Value::Decimal(_)
                | Value::Double(_)
                | Value::String(_)
                | Value::Uuid(_)
                | Value::Tuple(_) => Trivalent::False,
            },
        }
    }

    /// Compares two values.
    /// The result uses four-valued logic (standard `Ordering` variants and
    /// `Unknown` in case `Null` was met).
    ///
    /// Returns `None` in case of
    /// * String casting Error or types mismatch.
    /// * Float `NaN` comparison occurred.
    #[must_use]
    #[allow(clippy::too_many_lines)]
    pub fn partial_cmp(&self, other: &Value) -> Option<TrivalentOrdering> {
        match self {
            Value::Boolean(s) => match other {
                Value::Boolean(o) => TrivalentOrdering::from(s.cmp(o)).into(),
                Value::Null => TrivalentOrdering::Unknown.into(),
                Value::Integer(_)
                | Value::Datetime(_)
                | Value::Decimal(_)
                | Value::Double(_)
                | Value::String(_)
                | Value::Uuid(_)
                | Value::Tuple(_)
                | Value::Json(_) => None,
            },
            Value::Null => TrivalentOrdering::Unknown.into(),
            Value::Integer(s) => match other {
                Value::Boolean(_)
                | Value::Datetime(_)
                | Value::String(_)
                | Value::Uuid(_)
                | Value::Tuple(_)
                | Value::Json(_) => None,
                Value::Null => TrivalentOrdering::Unknown.into(),
                Value::Integer(o) => TrivalentOrdering::from(s.cmp(o)).into(),
                Value::Decimal(o) => TrivalentOrdering::from(Decimal::from(*s).cmp(o)).into(),
                // If double can't be converted to decimal without error then it is not equal to integer.
                Value::Double(o) => {
                    let self_converted = Decimal::from_str(&format!("{s}"));
                    let other_converted = Decimal::from_str(&format!("{o}"));
                    match (self_converted, other_converted) {
                        (Ok(d1), Ok(d2)) => TrivalentOrdering::from(d1.cmp(&d2)).into(),
                        _ => None,
                    }
                }
            },
            Value::Datetime(s) => match other {
                Value::Boolean(_)
                | Value::Integer(_)
                | Value::Decimal(_)
                | Value::Double(_)
                | Value::Uuid(_)
                | Value::String(_)
                | Value::Tuple(_)
                | Value::Json(_) => None,
                Value::Null => TrivalentOrdering::Unknown.into(),
                Value::Datetime(o) => TrivalentOrdering::from(s.cmp(o)).into(),
            },
            Value::Double(s) => match other {
                Value::Boolean(_)
                | Value::Datetime(_)
                | Value::String(_)
                | Value::Tuple(_)
                | Value::Uuid(_)
                | Value::Json(_) => None,
                Value::Null => TrivalentOrdering::Unknown.into(),
                Value::Integer(o) => {
                    if let Some(ord) = s.partial_cmp(&Double::from(*o)) {
                        TrivalentOrdering::from(ord).into()
                    } else {
                        None
                    }
                }
                // If double can't be converted to decimal without error then it is not equal to decimal.
                Value::Decimal(o) => {
                    if let Ok(d) = Decimal::from_str(&format!("{s}")) {
                        TrivalentOrdering::from(d.cmp(o)).into()
                    } else {
                        None
                    }
                }
                Value::Double(o) => {
                    if let Some(ord) = s.partial_cmp(o) {
                        TrivalentOrdering::from(ord).into()
                    } else {
                        None
                    }
                }
            },
            Value::Decimal(s) => match other {
                Value::Boolean(_)
                | Value::Datetime(_)
                | Value::String(_)
                | Value::Uuid(_)
                | Value::Tuple(_)
                | Value::Json(_) => None,
                Value::Null => TrivalentOrdering::Unknown.into(),
                Value::Integer(o) => TrivalentOrdering::from((**s).cmp(&Decimal::from(*o))).into(),
                Value::Decimal(o) => TrivalentOrdering::from(s.cmp(o)).into(),
                // If double can't be converted to decimal without error then it is not equal to decimal.
                Value::Double(o) => {
                    if let Ok(d) = Decimal::from_str(&format!("{o}")) {
                        TrivalentOrdering::from((**s).cmp(&d)).into()
                    } else {
                        None
                    }
                }
            },
            Value::String(s) => match other {
                Value::Boolean(_)
                | Value::Integer(_)
                | Value::Datetime(_)
                | Value::Decimal(_)
                | Value::Double(_)
                | Value::Uuid(_)
                | Value::Tuple(_)
                | Value::Json(_) => None,
                Value::Null => TrivalentOrdering::Unknown.into(),
                Value::String(o) => TrivalentOrdering::from(s.cmp(o)).into(),
            },
            Value::Uuid(u) => match other {
                Value::Boolean(_)
                | Value::Integer(_)
                | Value::Datetime(_)
                | Value::Decimal(_)
                | Value::Double(_)
                | Value::String(_)
                | Value::Tuple(_)
                | Value::Json(_) => None,
                Value::Null => TrivalentOrdering::Unknown.into(),
                Value::Uuid(o) => TrivalentOrdering::from(u.cmp(o)).into(),
            },
            Value::Tuple(_) => match other {
                Value::Boolean(_)
                | Value::Integer(_)
                | Value::Datetime(_)
                | Value::Decimal(_)
                | Value::Double(_)
                | Value::String(_)
                | Value::Uuid(_)
                | Value::Tuple(_)
                | Value::Json(_) => None,
                Value::Null => TrivalentOrdering::Unknown.into(),
            },
            Value::Json(s) => match other {
                Value::Null => TrivalentOrdering::Unknown.into(),
                Value::Json(o) => TrivalentOrdering::from(s.value_cmp(o)).into(),
                Value::Boolean(_)
                | Value::Integer(_)
                | Value::Datetime(_)
                | Value::Decimal(_)
                | Value::Double(_)
                | Value::String(_)
                | Value::Uuid(_)
                | Value::Tuple(_) => None,
            },
        }
    }

    /// Cast a value to a different type.
    #[allow(clippy::too_many_lines)]
    pub fn cast(self, column_type: UnrestrictedType) -> Result<Self, SbroadError> {
        fn cast_error(value: &Value, column_type: UnrestrictedType) -> SbroadError {
            SbroadError::Invalid(
                Entity::Value,
                Some(format_smolstr!("Failed to cast {value} to {column_type}.")),
            )
        }

        match column_type {
            UnrestrictedType::Any => Ok(self),
            UnrestrictedType::Array(nested) => match self {
                Value::Null => Ok(Value::Null),
                Value::Tuple(t) => {
                    let elem_type = UnrestrictedType::from(nested);
                    if matches!(elem_type, UnrestrictedType::Any) {
                        return Ok(Value::Tuple(t));
                    }
                    let casted = t
                        .into_iter()
                        .map(|v| v.cast(elem_type))
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok(Value::Tuple(casted))
                }
                _ => Err(cast_error(&self, column_type)),
            },
            UnrestrictedType::Map => match self {
                Value::Null => Ok(Value::Null),
                _ => Err(cast_error(&self, column_type)),
            },
            UnrestrictedType::Json => match self {
                Value::Json(_) => Ok(self),
                Value::Null => Ok(Value::Null),
                Value::String(ref s) => {
                    parse_str_as(s, column_type).map_err(|_| cast_error(&self, column_type))
                }
                _ => Err(cast_error(&self, column_type)),
            },
            UnrestrictedType::Boolean => match self {
                Value::Boolean(_) => Ok(self),
                Value::Null => Ok(Value::Null),
                Value::String(ref s) => {
                    parse_str_as(s, column_type).map_err(|_| cast_error(&self, column_type))
                }
                _ => Err(cast_error(&self, column_type)),
            },
            UnrestrictedType::Datetime => match self {
                Value::Null => Ok(Value::Null),
                Value::Datetime(_) => Ok(self),
                Value::String(ref s) => {
                    parse_str_as(s, column_type).map_err(|_| cast_error(&self, column_type))
                }
                _ => Err(cast_error(&self, column_type)),
            },
            UnrestrictedType::Decimal => match self {
                Value::Decimal(_) => Ok(self),
                Value::Double(ref v) => Ok(Value::Decimal(
                    Decimal::from_str(&format!("{v}"))
                        .map_err(|_| cast_error(&self, column_type))?
                        .into(),
                )),
                Value::Integer(v) => Ok(Value::Decimal(Decimal::from(v).into())),
                Value::String(ref v) => {
                    parse_str_as(v, column_type).map_err(|_| cast_error(&self, column_type))
                }
                Value::Null => Ok(Value::Null),
                _ => Err(cast_error(&self, column_type)),
            },
            UnrestrictedType::Double => match self {
                Value::Double(_) => Ok(self),
                Value::Decimal(v) => Ok(Value::Double(Double::from_str(&format!("{v}"))?)),
                Value::Integer(v) => Ok(Value::Double(Double::from(v))),
                Value::String(ref v) => {
                    parse_str_as(v, column_type).map_err(|_| cast_error(&self, column_type))
                }
                Value::Null => Ok(Value::Null),
                _ => Err(cast_error(&self, column_type)),
            },
            UnrestrictedType::Integer => match self {
                Value::Integer(_) => Ok(self),
                Value::Decimal(ref v) => {
                    let int = v
                        .floor()
                        .to_i64()
                        .ok_or_else(|| cast_error(&self, column_type))?;
                    Ok(Value::Integer(int))
                }
                Value::Double(ref v) => v
                    .value
                    .trunc()
                    .to_string()
                    .parse::<i64>()
                    .map(Value::Integer)
                    .map_err(|_| cast_error(&self, column_type)),
                Value::String(ref v) => {
                    parse_str_as(v, column_type).map_err(|_| cast_error(&self, column_type))
                }
                Value::Null => Ok(Value::Null),
                _ => Err(cast_error(&self, column_type)),
            },
            UnrestrictedType::String => match self {
                Value::String(_) => Ok(self),
                // Serialize the document, matching both `CAST(json AS TEXT)` on
                // storage and PostgreSQL's jsonb-to-text assignment cast.
                Value::Json(ref j) => Ok(Value::String(j.to_string())),
                Value::Null => Ok(Value::Null),
                _ => Err(cast_error(&self, column_type)),
            },
            UnrestrictedType::Uuid => match self {
                Value::Uuid(_) => Ok(self),
                Value::String(ref v) => {
                    parse_str_as(v, column_type).map_err(|_| cast_error(&self, column_type))
                }
                Value::Null => Ok(Value::Null),
                _ => Err(cast_error(&self, column_type)),
            },
        }
    }

    /// Cast an array value element-wise to the array whose element type is `nested`.
    pub fn cast_array(self, nested: NestedType) -> Result<Self, SbroadError> {
        let elem_type = UnrestrictedType::from(nested);
        match self {
            Value::Null => Ok(Value::Null),
            Value::Tuple(t) => {
                if matches!(elem_type, UnrestrictedType::Any) {
                    return Ok(Value::Tuple(t));
                }
                let casted = t
                    .into_iter()
                    .map(|v| v.cast(elem_type))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Value::Tuple(casted))
            }
            other => Err(SbroadError::Invalid(
                Entity::Value,
                Some(format_smolstr!("Failed to cast {other} to {elem_type}[].")),
            )),
        }
    }

    /// Cast a value to a different type and wrap into encoded value.
    /// If the target type is the same as the current type, the value
    /// is returned by reference. Otherwise, the value is cloned.
    ///
    /// # Errors
    /// - the value cannot be cast to the given type.
    #[allow(clippy::too_many_lines)]
    pub fn cast_and_encode(
        &self,
        column_type: &DerivedType,
    ) -> Result<EncodedValue<'_>, SbroadError> {
        let Some(column_type) = column_type.get() else {
            return Ok(self.into());
        };

        /// Returns `true` when casting every element of `t` to `nested` is a no-op.
        fn tuple_matches_nested(t: &[Value], nested: NestedType) -> bool {
            t.iter().all(|v| match v {
                Value::Null => true,
                Value::Boolean(_) => nested == NestedType::Boolean,
                Value::Datetime(_) => nested == NestedType::Datetime,
                Value::Decimal(_) => nested == NestedType::Numeric,
                Value::Double(_) => nested == NestedType::Double,
                Value::Integer(_) => nested == NestedType::Integer,
                Value::String(_) => nested == NestedType::Text,
                Value::Uuid(_) => nested == NestedType::Uuid,
                // There is no array of json.
                Value::Json(_) => false,
                // Nested arrays are not supported.
                Value::Tuple(_) => false,
            })
        }

        // First, try variants returning EncodedValue::Ref to avoid cloning.
        match (column_type, self) {
            (UnrestrictedType::Any, value) => return Ok(value.into()),
            (UnrestrictedType::Boolean, Value::Boolean(_)) => return Ok(self.into()),
            (UnrestrictedType::Datetime, Value::Datetime(_)) => return Ok(self.into()),
            (UnrestrictedType::Decimal, Value::Decimal(_)) => return Ok(self.into()),
            (UnrestrictedType::Double, Value::Double(_)) => return Ok(self.into()),
            (UnrestrictedType::Integer, Value::Integer(_)) => return Ok(self.into()),
            (UnrestrictedType::String, Value::String(_)) => return Ok(self.into()),
            (UnrestrictedType::Uuid, Value::Uuid(_)) => return Ok(self.into()),
            (UnrestrictedType::Array(nested), Value::Tuple(t))
                if *nested == NestedType::Any || tuple_matches_nested(t, *nested) =>
            {
                return Ok(self.into())
            }
            (UnrestrictedType::Json, Value::Json(_)) => return Ok(self.into()),
            _ => (),
        }

        // Then, apply cast with clone.
        self.clone().cast(*column_type).map(Into::into)
    }

    #[must_use]
    pub fn get_type(&self) -> DerivedType {
        let ty = match self {
            Value::Integer(_) => UnrestrictedType::Integer,
            Value::Datetime(_) => UnrestrictedType::Datetime,
            Value::Decimal(_) => UnrestrictedType::Decimal,
            Value::Double(_) => UnrestrictedType::Double,
            Value::Boolean(_) => UnrestrictedType::Boolean,
            Value::String(_) => UnrestrictedType::String,
            Value::Tuple(_) => UnrestrictedType::Array(NestedType::Any),
            Value::Uuid(_) => UnrestrictedType::Uuid,
            Value::Json(_) => UnrestrictedType::Json,
            Value::Null => return DerivedType::unknown(),
        };
        DerivedType::new(ty)
    }
}

pub trait ToHashString {
    fn to_hash_string(&self) -> String;
}

impl<T: ToHashString> ToHashString for &T {
    fn to_hash_string(&self) -> String {
        T::to_hash_string(self)
    }
}

impl ToHashString for Value {
    fn to_hash_string(&self) -> String {
        match self {
            Value::Integer(v) => v.to_string(),
            Value::Datetime(v) => v.to_string(),
            // It is important to trim trailing zeros when converting to string.
            // Otherwise, the hash from `1.000` and `1` would be different,
            // though the values are the same.
            // We don't use internal hash function because we calculate the hash
            // from the string representation for all other types.
            Value::Decimal(v) => v.trim().to_string(),
            Value::Double(v) => v.to_string(),
            Value::Boolean(v) => v.to_string(),
            Value::String(v) => v.to_string(),
            Value::Tuple(_) => self.to_string(),
            Value::Uuid(v) => v.to_string(),
            Value::Json(v) => v.to_string(),
            Value::Null => "NULL".to_string(),
        }
    }
}

/// A helper enum to encode values into `MessagePack`.
#[allow(clippy::module_name_repetitions)]
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum EncodedValue<'v> {
    Ref(MsgPackValue<'v>),
    #[serde(serialize_with = "serialize_owned_as_msgpack")]
    Owned(Value),
}

fn serialize_owned_as_msgpack<S>(value: &Value, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    MsgPackValue::from(value).serialize(serializer)
}

impl Encode for EncodedValue<'_> {
    fn encode(&self, w: &mut impl Write, context: &Context) -> Result<(), EncodeError> {
        match self {
            EncodedValue::Ref(v) => v.encode(w, context),
            EncodedValue::Owned(v) => v.encode(w, context),
        }
    }
}

impl EncodedValue<'_> {
    /// Try to convert to double underlying value.
    pub fn double(&self) -> Option<f64> {
        match &self {
            EncodedValue::Ref(MsgPackValue::Double(value)) => Some(**value),
            EncodedValue::Owned(Value::Double(value)) => Some(value.value),
            _ => None,
        }
    }

    pub fn integer(&self) -> Option<i64> {
        match &self {
            EncodedValue::Ref(MsgPackValue::Integer(value)) => Some(**value),
            EncodedValue::Owned(Value::Integer(value)) => Some(*value),
            _ => None,
        }
    }

    pub fn bool(&self) -> Option<bool> {
        match &self {
            EncodedValue::Ref(MsgPackValue::Boolean(value)) => Some(**value),
            EncodedValue::Owned(Value::Boolean(value)) => Some(*value),
            _ => None,
        }
    }
}

impl<'v> From<MsgPackValue<'v>> for EncodedValue<'v> {
    fn from(value: MsgPackValue<'v>) -> Self {
        EncodedValue::Ref(value)
    }
}

impl<'v> From<&'v Value> for EncodedValue<'v> {
    fn from(value: &'v Value) -> Self {
        EncodedValue::from(MsgPackValue::from(value))
    }
}

impl From<Value> for EncodedValue<'_> {
    fn from(value: Value) -> Self {
        EncodedValue::Owned(value)
    }
}

#[allow(clippy::module_name_repetitions)]
#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum MsgPackValue<'v> {
    Boolean(&'v bool),
    Datetime(&'v Datetime),
    Decimal(&'v Decimal),
    Double(&'v f64),
    Integer(&'v i64),
    String(&'v String),
    #[serde(serialize_with = "serialize_tuple_as_msgpack")]
    Tuple(&'v Vec<Value>),
    Uuid(&'v Uuid),
    Json(&'v Json),
    Null(()),
}

fn serialize_tuple_as_msgpack<S>(t: &[Value], serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    use serde::ser::SerializeSeq;
    let mut seq = serializer.serialize_seq(Some(t.len()))?;
    for elem in t.iter() {
        seq.serialize_element(&MsgPackValue::from(elem))?;
    }
    seq.end()
}

impl<'v> From<&'v Value> for MsgPackValue<'v> {
    fn from(value: &'v Value) -> Self {
        match value {
            Value::Boolean(v) => MsgPackValue::Boolean(v),
            Value::Datetime(v) => MsgPackValue::Datetime(v),
            Value::Decimal(v) => MsgPackValue::Decimal(v),
            Value::Double(v) => MsgPackValue::Double(&v.value),
            Value::Integer(v) => MsgPackValue::Integer(v),
            Value::Null => MsgPackValue::Null(()),
            Value::String(v) => MsgPackValue::String(v),
            Value::Tuple(v) => MsgPackValue::Tuple(v),
            Value::Uuid(v) => MsgPackValue::Uuid(v),
            Value::Json(v) => MsgPackValue::Json(v),
        }
    }
}

impl Encode for MsgPackValue<'_> {
    fn encode(&self, w: &mut impl Write, context: &Context) -> Result<(), EncodeError> {
        match self {
            MsgPackValue::Boolean(v) => v.encode(w, context),
            MsgPackValue::Datetime(v) => v.encode(w, context),
            MsgPackValue::Decimal(v) => v.encode(w, context),
            MsgPackValue::Double(v) => v.encode(w, context),
            MsgPackValue::Integer(v) => v.encode(w, context),
            MsgPackValue::String(v) => v.encode(w, context),
            MsgPackValue::Tuple(v) => v.encode(w, context),
            MsgPackValue::Uuid(v) => v.encode(w, context),
            MsgPackValue::Json(v) => v.encode(w, context),
            MsgPackValue::Null(v) => v.encode(w, context),
        }
    }
}

pub mod double;
pub mod json;
#[cfg(test)]
mod tests;

/// Parse `s` as a value of type `ty`, the way `CAST(<text> AS ty)` does.
///
/// # Errors
/// The text is not a valid input for `ty`. The error holds the reason when
/// the parser gives one: only the json parser does.
///
/// This is the single place that knows how a string becomes a typed value:
/// [`Value::cast`] routes all of its `Value::String` arms here, and the new AST
/// analyzer calls it directly to fold a text literal during type derivation
/// without having to build a `Value::String` first.
pub fn parse_str_as(s: &str, ty: UnrestrictedType) -> Result<Value, Option<String>> {
    let value = match ty {
        UnrestrictedType::Boolean => try_parse_bool(s).map(Value::Boolean),
        UnrestrictedType::Datetime => try_parse_datetime(s).map(Value::Datetime),
        UnrestrictedType::Decimal => Decimal::from_str(s).ok().map(Value::from),
        UnrestrictedType::Double => Double::from_str(s).ok().map(Value::Double),
        UnrestrictedType::Integer => s.parse::<i64>().ok().map(Value::Integer),
        // A string is already a string, and `any` imposes no restriction.
        UnrestrictedType::String | UnrestrictedType::Any => Some(Value::String(s.to_string())),
        UnrestrictedType::Uuid => Uuid::parse_str(s).ok().map(Value::Uuid),
        UnrestrictedType::Json => return Json::parse_text(s).map(Value::Json).map_err(Some),
        // There is no text input syntax for these in this dialect.
        UnrestrictedType::Array(_) | UnrestrictedType::Map => None,
    };
    value.ok_or(None)
}

/// Parse boolean values in text format.
/// It supports the same formats as PostgreSQL (grep `parse_bool_with_len`).
pub fn try_parse_bool(s: &str) -> Option<bool> {
    match s.to_lowercase_smolstr().as_str() {
        "t" | "true" | "yes" | "on" | "1" => Some(true),
        "f" | "false" | "no" | "off" | "0" => Some(false),
        _ => None,
    }
}

/// Parse datetime values in text format, the way PostgreSQL's
/// [timestamptz_in](https://github.com/postgres/postgres/blob/ba8f00eef6d/src/backend/utils/adt/timestamp.c#L416)
/// does.
///
/// Unlike PostgreSQL, the value keeps the UTC offset within [-12:00, +14:00].
pub fn try_parse_datetime(s: &str) -> Option<Datetime> {
    use pgdatetime::{DateOrder, TimeZone, TimestampTz};
    use time::{OffsetDateTime, UtcOffset};

    /// Microseconds from the Unix epoch to PostgreSQL's one, 2000-01-01.
    const POSTGRES_EPOCH_USECS: i128 = 946_684_800_000_000;
    /// Minimum and maximum UTC offsets tarantool accepts, in seconds.
    const MIN_TZOFFSET: i32 = -12 * 3600;
    const MAX_TZOFFSET: i32 = 14 * 3600;

    let (timestamp, offset) =
        TimestampTz::try_from_str_with_offset(s, -1, DateOrder::MDY, &TimeZone::gmt()).ok()?;
    if timestamp.is_infinite() {
        return None;
    }

    let usecs = i128::from(i64::from(timestamp)) + POSTGRES_EPOCH_USECS;
    let datetime = OffsetDateTime::from_unix_timestamp_nanos(usecs * 1000).ok()?;
    let offset = Some(offset)
        .filter(|offset| offset % 60 == 0 && (MIN_TZOFFSET..=MAX_TZOFFSET).contains(offset))
        .and_then(|offset| UtcOffset::from_whole_seconds(offset).ok())
        .unwrap_or(UtcOffset::UTC);

    datetime.checked_to_offset(offset).map(Datetime::from)
}
