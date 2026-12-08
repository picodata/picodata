use hash32::{Hasher, Murmur3Hasher};

use crate::ir::value::Value;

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

#[must_use]
/// A simple function to calculate the bucket id from a string slice.
/// `(MurMur3 hash at str) % bucket_count + 1`
pub fn str_to_bucket_id(s: &str, bucket_count: u64) -> u64 {
    let mut hasher = Murmur3Hasher::default();
    hasher.write(s.as_bytes());
    u64::from(hasher.finish()) % bucket_count + 1
}

#[must_use]
pub fn bucket_id_by_tuple<T>(sharding_val: impl IntoIterator<Item = T>, bucket_count: u64) -> u64
where
    T: ToHashString,
{
    let hash_str = sharding_val
        .into_iter()
        .map(|v| v.to_hash_string())
        .collect::<String>();
    str_to_bucket_id(&hash_str, bucket_count)
}

#[cfg(test)]
mod tests;
