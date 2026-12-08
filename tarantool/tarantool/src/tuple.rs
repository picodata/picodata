//! Tuples
//!
//! The `tuple` submodule provides read-only access for the tuple userdata type.
//! It allows, for a single tuple: selective retrieval of the field contents, retrieval of information about size,
//! iteration over all the fields, and conversion from/to rust structures
//!
//! See also:
//! - [Tuples](https://www.tarantool.io/en/doc/2.2/book/box/data_model/#tuples)
//! - [Lua reference: Submodule box.tuple](https://www.tarantool.io/en/doc/2.2/reference/reference_lua/box_tuple/)
//! - [C API reference: Module tuple](https://www.tarantool.io/en/doc/2.2/dev_guide/reference_capi/tuple/)
use std::borrow::Cow;
use std::cmp::Ordering;
use std::convert::TryFrom;
use std::ffi::{CStr, CString};
use std::fmt::{self, Debug, Formatter};
use std::io::Write;
use std::ops::Range;
use std::os::raw::{c_char, c_int};
use std::ptr::{null, NonNull};

use rmp::Marker;
use serde::Serialize;

use crate::error::{self, Error, Result, TarantoolError};
#[cfg(feature = "picodata")]
use crate::ffi::sql::PortC;
use crate::ffi::tarantool as ffi;
use crate::index;
#[cfg(feature = "picodata")]
use crate::space::SpaceId;
use crate::tlua;

/// Tuple
///
/// # JSON values
/// Every JSON value (MP_EXT with the MP_JSON subtype) in the data a tuple is
/// built from must be in normal form, as for `box_insert()`. You cannot rely
/// on tarantool checking this when building a tuple. While debug tarantool
/// will check this precondition and abort on non-normal JSON, release build
/// will accept it as-is. This applies to every
/// constructor that takes raw data, including [`Tuple::new`],
/// [`Tuple::try_from_slice`], `TupleBuilder` and the `From` and [`Decode`]
/// impls built on them. A tuple from `TupleBuilder::rust_allocated()`
/// is not checked even in a debug tarantool build. The same rule applies to
/// [`FunctionCtx::return_mp`] and [`FunctionCtx::return_bytes`]. Tarantool
/// does not check their data when they return it, and a debug build aborts
/// only if the result goes into SQL. A stored value that is not in normal form
/// gives incorrect results when it is compared, for example in SQL `ORDER BY`
/// or `DISTINCT`.
pub struct Tuple {
    ptr: NonNull<ffi::BoxTuple>,
}

impl Debug for Tuple {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        if let Ok(v) = self.decode::<rmpv::Value>() {
            if let Ok(s) = serde_json::to_string(&v) {
                write!(f, "Tuple!({s})")
            } else {
                f.debug_tuple("Tuple").field(&v).finish()
            }
        } else {
            // Probably will never happen but better safe than sorry
            f.debug_tuple("Tuple").field(&self.to_vec()).finish()
        }
    }
}

impl Tuple {
    /// Create a new tuple from `value` implementing [`ToTupleBuffer`].
    #[inline]
    pub fn new<T>(value: &T) -> Result<Self>
    where
        T: ToTupleBuffer + ?Sized,
    {
        Ok(Self::from(&value.to_tuple_buffer()?))
    }

    /// # Safety
    /// `data` must point to a buffer containing `len` bytes representing a
    /// valid messagepack array
    ///
    /// # Panics
    /// If tarantool is out of memory for the tuple.
    #[inline(always)]
    pub unsafe fn from_raw_data(data: *mut c_char, len: u32) -> Self {
        let format = TupleFormat::default();
        let tuple_ptr = ffi::box_tuple_new(format.inner, data as _, data.add(len as _) as _);

        Self::try_from_ptr(tuple_ptr).expect("out of memory for a tuple")
    }

    /// # Safety
    /// `data` must represent a valid messagepack array
    ///
    /// # Panics
    /// If tarantool is out of memory for the tuple.
    #[inline(always)]
    pub unsafe fn from_slice(data: &[u8]) -> Self {
        Self::new_from_slice(data).expect("out of memory for a tuple")
    }

    /// # Safety
    /// `data` must represent a valid messagepack array
    unsafe fn new_from_slice(data: &[u8]) -> Result<Self> {
        let format = TupleFormat::default();
        let Range { start, end } = data.as_ptr_range();
        let tuple_ptr = ffi::box_tuple_new(format.inner, start as _, end as _);
        // NULL when tarantool is out of memory.
        Self::try_from_ptr(tuple_ptr).ok_or_else(|| TarantoolError::last().into())
    }

    /// Returns an error if `data` is not a messagepack array or tarantool is
    /// out of memory for the tuple.
    #[inline]
    pub fn try_from_slice(data: &[u8]) -> Result<Self> {
        let data = validate_msgpack(data)?;
        unsafe { Self::new_from_slice(data) }
    }

    #[inline(always)]
    pub fn from_ptr(mut ptr: NonNull<ffi::BoxTuple>) -> Self {
        unsafe { ffi::box_tuple_ref(ptr.as_mut()) };
        Tuple { ptr }
    }

    #[inline(always)]
    pub fn try_from_ptr(ptr: *mut ffi::BoxTuple) -> Option<Self> {
        NonNull::new(ptr).map(Self::from_ptr)
    }

    /// Wraps the `ptr` in a `Tuple` without adding a new reference.
    ///
    /// # Safety
    /// `ptr` must be a valid pointer.
    ///
    /// Tuple pointed to by `ptr` must have at least one reference.
    /// When `self` is dropped it will call `box_tuple_unref` which expects
    /// there to be at least one reference.
    #[inline]
    pub unsafe fn try_from_ptr_dont_ref(ptr: *mut ffi::BoxTuple) -> Option<Self> {
        let ptr = NonNull::new(ptr)?;

        #[cfg(feature = "picodata")]
        debug_assert_ne!(ptr.as_ref().refs, 0);

        Some(Self { ptr })
    }

    /// Return the number of fields in tuple (the size of MsgPack Array).
    #[inline(always)]
    pub fn len(&self) -> u32 {
        unsafe { ffi::box_tuple_field_count(self.ptr.as_ptr()) }
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Will return the number of bytes in the tuple.
    ///
    /// With both the memtx storage engine and the vinyl storage engine the default maximum is one megabyte
    /// (`memtx_max_tuple_size` or `vinyl_max_tuple_size`). Every field has one or more "length" bytes preceding the
    /// actual contents, so `bsize()` returns a value which is slightly greater than the sum of the lengths of the
    /// contents.
    ///
    /// The value does not include the size of "struct tuple"
    /// (for the current size of this structure look in the tuple.h file in Tarantool’s source code).
    #[inline(always)]
    pub fn bsize(&self) -> usize {
        unsafe { self.ptr.as_ref().bsize() }
    }

    /// Return the associated format.
    #[inline(always)]
    pub fn format(&self) -> TupleFormat {
        // Safety: safe because `self.ptr` is valid
        let inner = unsafe { ffi::box_tuple_format(self.ptr.as_ptr()) };

        // Safety: safe because `inner` is valid
        unsafe {
            if inner != ffi::box_tuple_format_default() {
                ffi::box_tuple_format_ref(inner)
            }
        }

        TupleFormat { inner }
    }

    /// Allocate and initialize a new `Tuple` iterator. The `Tuple` iterator
    /// allow to iterate over fields at root level of MsgPack array.
    ///
    /// Example:
    /// ```no_run
    /// # fn foo<T: serde::de::DeserializeOwned>(tuple: tarantool::tuple::Tuple) {
    /// let mut it = tuple.iter().unwrap();
    ///
    /// while let Some(field) = it.next::<T>().unwrap() {
    ///     // process data
    /// }
    ///
    /// // rewind iterator to first position
    /// it.rewind();
    /// assert!(it.position() == 0);
    ///
    /// // rewind iterator to first position
    /// let field = it.seek::<T>(3).unwrap();
    /// assert!(it.position() == 4);
    /// }
    /// ```
    #[inline]
    pub fn iter(&self) -> Result<TupleIterator> {
        let inner = unsafe { ffi::box_tuple_iterator(self.ptr.as_ptr()) };
        if inner.is_null() {
            Err(TarantoolError::last().into())
        } else {
            Ok(TupleIterator { inner })
        }
    }

    /// Deserialize a tuple field specified by zero-based array index.
    ///
    /// - `fieldno` - zero-based index in MsgPack array.
    ///
    /// Returns:
    /// - `Ok(None)` if `fieldno >= self.len()`
    /// - `Err(e)` if deserialization failed
    /// - `Ok(Some(field value))` otherwise
    ///
    /// See also [`Tuple::try_get`], [`Tuple::get`].
    #[inline(always)]
    pub fn field<'a, T>(&'a self, fieldno: u32) -> Result<Option<T>>
    where
        T: Decode<'a>,
    {
        unsafe {
            let field_ptr = ffi::box_tuple_field(self.ptr.as_ptr(), fieldno);
            field_value_from_ptr(field_ptr as _)
        }
    }

    /// Deserialize a tuple field specified by an index implementing
    /// [`TupleIndex`] trait.
    ///
    /// Currently 2 types of indexes are supported:
    /// - `u32` - zero-based index in MsgPack array (See also [`Tuple::field`])
    /// - `&str` - JSON path for tuples with non default formats
    ///
    /// **NOTE**: getting tuple fields by JSON paths is not supported in all
    /// tarantool versions. Use [`tarantool::ffi::has_tuple_field_by_path`] to
    /// check whether it's supported in your case.
    /// If `has_tuple_field_by_path` returns `false` this function will always
    /// return `Err`.
    ///
    /// Returns:
    /// - `Ok(None)` if index wasn't found
    /// - `Err(e)` if deserialization failed (or api not supported)
    /// - `Ok(Some(field value))` otherwise
    ///
    /// See also [`Tuple::get`].
    ///
    /// [`tarantool::ffi::has_tuple_field_by_path`]:
    /// crate::ffi::has_tuple_field_by_path
    #[inline(always)]
    pub fn try_get<'a, I, T>(&'a self, key: I) -> Result<Option<T>>
    where
        I: TupleIndex,
        T: Decode<'a>,
    {
        key.get_field(self)
    }

    /// Deserialize a tuple field specified by an index implementing
    /// [`TupleIndex`] trait.
    ///
    /// Currently 2 types of indexes are supported:
    /// - `u32` - zero-based index in MsgPack array (See also [`Tuple::field`])
    /// - `&str` - JSON path for tuples with non default formats
    ///
    /// **NOTE**: getting tuple fields by JSON paths is not supported in all
    /// tarantool versions. Use [`tarantool::ffi::has_tuple_field_by_path`] to
    /// check whether it's supported in your case.
    /// If `has_tuple_field_by_path` returns `false` this function will always
    /// **panic**.
    ///
    /// Returns:
    /// - `None` if index wasn't found
    /// - **panics** if deserialization failed (or api not supported)
    /// - `Some(field value)` otherwise
    ///
    /// See also [`Tuple::get`].
    ///
    /// [`tarantool::ffi::has_tuple_field_by_path`]:
    /// crate::ffi::has_tuple_field_by_path
    #[inline(always)]
    #[track_caller]
    pub fn get<'a, I, T>(&'a self, key: I) -> Option<T>
    where
        I: TupleIndex,
        T: Decode<'a>,
    {
        self.try_get(key).expect("Error during getting tuple field")
    }

    /// Decode tuple contents as `T`.
    ///
    /// **NOTE**: Because [`Tuple`] implements [`DecodeOwned`], you can do
    /// something like this
    /// ```no_run
    /// use tarantool::tuple::{Decode, Tuple};
    /// let tuple: Tuple;
    /// # tuple = Tuple::new(&[1, 2, 3]).unwrap();
    /// let deep_copy: Tuple = tuple.decode().unwrap();
    /// let inc_ref_count: Tuple = tuple.clone();
    /// ```
    /// "Decoding" a `Tuple` into a `Tuple` will basically perform a **deep
    /// copy** of its contents, while `tuple.clone()` will just increase tuple's
    /// reference count. There's probably no use case for deep copying the
    /// tuple, because there's actully no way to move data out of it, so keep
    /// this in mind.
    #[inline]
    pub fn decode<T>(&self) -> Result<T>
    where
        T: DecodeOwned,
    {
        #[cfg(feature = "picodata")]
        return Decode::decode(self.data());
        #[cfg(not(feature = "picodata"))]
        return Decode::decode(&self.to_vec());
    }

    /// Get tuple contents as a vector of raw bytes.
    ///
    /// Returns tuple bytes in msgpack encoding.
    #[inline]
    pub fn to_vec(&self) -> Vec<u8> {
        let size = self.bsize();
        let mut buf = Vec::with_capacity(size);

        unsafe {
            let actual_size = ffi::box_tuple_to_buf(self.ptr.as_ptr(), buf.as_ptr() as _, size);
            buf.set_len(actual_size as usize);
        }

        buf
    }

    /// Return pointer to underlying tuple.
    #[inline(always)]
    pub fn as_ptr(&self) -> *mut ffi::BoxTuple {
        self.ptr.as_ptr()
    }

    /// Checks whether a tuple of `size` bytes would fit into `space`.
    ///
    /// Returns an error both when the tuple is too big for the space's
    /// engine and when `space` itself doesn't exist, since both cases
    /// set the same diagnostics and are indistinguishable through the
    /// return code alone.
    #[cfg(feature = "picodata")]
    pub fn check_size(space: SpaceId, size: usize) -> Result<()> {
        // SAFETY: It just compares `size` against a limit, so
        // any value of `size` is safe, as well as `space` values
        // because it is checked at the C side and returns an error.
        let rc = unsafe { ffi::box_tuple_check_size(space, size) };
        if rc != 0 {
            return Err(TarantoolError::last().into());
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////
// TupleIndex
////////////////////////////////////////////////////////////////////////////////

/// Types implementing this trait can be used as arguments for the
/// [`Tuple::get`] method.
///
/// This is a helper trait, so you don't want to use it directly.
pub trait TupleIndex {
    fn get_field<'a, T>(self, tuple: &'a Tuple) -> Result<Option<T>>
    where
        T: Decode<'a>;
}

impl TupleIndex for u32 {
    #[inline(always)]
    fn get_field<'a, T>(self, tuple: &'a Tuple) -> Result<Option<T>>
    where
        T: Decode<'a>,
    {
        tuple.field(self)
    }
}

impl TupleIndex for &str {
    #[inline(always)]
    fn get_field<'a, T>(self, tuple: &'a Tuple) -> Result<Option<T>>
    where
        T: Decode<'a>,
    {
        use once_cell::sync::Lazy;
        use std::io::{Error as IOError, ErrorKind};
        static API: Lazy<std::result::Result<Api, libloading::Error>> = Lazy::new(|| unsafe {
            let lib = libloading::os::unix::Library::this();
            let err = match lib.get(ffi::TUPLE_FIELD_BY_PATH_NEW_API.as_bytes()) {
                Ok(api) => return Ok(Api::New(*api)),
                Err(e) => e,
            };
            if let Ok(api) = lib.get(ffi::TUPLE_FIELD_BY_PATH_OLD_API.as_bytes()) {
                return Ok(Api::Old(*api));
            }
            Err(err)
        });

        return match API.as_ref() {
            Ok(Api::New(api)) => unsafe {
                let field_ptr = api(tuple.ptr.as_ptr(), self.as_ptr() as _, self.len() as _, 1);
                field_value_from_ptr(field_ptr as _)
            },
            Ok(Api::Old(api)) => unsafe {
                let data_offset = tuple.ptr.as_ref().data_offset() as _;
                let data = tuple.ptr.as_ptr().cast::<c_char>().add(data_offset);
                let field_ptr = api(
                    tuple.format().inner,
                    data,
                    data as _,
                    self.as_ptr() as _,
                    self.len() as _,
                    tlua::util::hash(self),
                );
                field_value_from_ptr(field_ptr as _)
            },
            Err(e) => Err(Error::IO(IOError::new(ErrorKind::Unsupported, e))),
        };

        enum Api {
            /// Before 2.10 private api `tuple_field_raw_by_full_path`
            Old(
                extern "C" fn(
                    format: *const ffi::BoxTupleFormat,
                    tuple: *const c_char,
                    field_map: *const u32,
                    path: *const c_char,
                    path_len: u32,
                    path_hash: u32,
                ) -> *const c_char,
            ),
            /// After 2.10 public api `box_tuple_field_by_path`
            New(
                extern "C" fn(
                    tuple: *const ffi::BoxTuple,
                    path: *const c_char,
                    path_len: u32,
                    index_base: i32,
                ) -> *const c_char,
            ),
        }
    }
}

impl From<&TupleBuffer> for Tuple {
    #[inline(always)]
    fn from(buf: &TupleBuffer) -> Self {
        unsafe { Self::from_raw_data(buf.as_ptr() as _, buf.len() as _) }
    }
}

impl Drop for Tuple {
    #[inline(always)]
    fn drop(&mut self) {
        unsafe { ffi::box_tuple_unref(self.ptr.as_ptr()) };
    }
}

impl Clone for Tuple {
    #[inline(always)]
    fn clone(&self) -> Self {
        unsafe { ffi::box_tuple_ref(self.ptr.as_ptr()) };
        Tuple { ptr: self.ptr }
    }
}

impl<'de> serde_bytes::Deserialize<'de> for Tuple {
    #[inline]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let data: &[u8] = serde_bytes::Deserialize::deserialize(deserializer)?;
        Self::try_from_slice(data).map_err(serde::de::Error::custom)
    }
}

////////////////////////////////////////////////////////////////////////////////
// ToTupleBuffer
////////////////////////////////////////////////////////////////////////////////

/// Types implementing this trait can be converted to tarantool tuple (msgpack
/// array).
pub trait ToTupleBuffer {
    #[inline]
    fn to_tuple_buffer(&self) -> Result<TupleBuffer> {
        let mut buf = Vec::with_capacity(128);
        self.write_tuple_data(&mut buf)?;
        TupleBuffer::try_from_vec(buf)
    }

    /// Returns a slice of bytes represeting the underlying tarantool tuple.
    ///
    /// Returns `None` if `Self` doesn't contain the data, in which case the
    /// [`ToTupleBuffer::to_tuple_buffer`] should be used.
    ///
    /// This method exists as an optimization for wrapper types to eliminate
    /// extra copies, in cases where the implementing type already contains the
    /// tuple data (e.g. [`TupleBuffer`], [`RawBytes`], etc.).
    #[inline(always)]
    fn tuple_data(&self) -> Option<&[u8]> {
        None
    }

    fn write_tuple_data(&self, w: &mut impl Write) -> Result<()>;
}

impl ToTupleBuffer for Tuple {
    #[inline(always)]
    fn to_tuple_buffer(&self) -> Result<TupleBuffer> {
        Ok(TupleBuffer::from(self))
    }

    #[cfg(feature = "picodata")]
    #[inline(always)]
    fn tuple_data(&self) -> Option<&[u8]> {
        Some(self.data())
    }

    #[inline]
    fn write_tuple_data(&self, w: &mut impl Write) -> Result<()> {
        #[cfg(feature = "picodata")]
        w.write_all(self.data())?;
        #[cfg(not(feature = "picodata"))]
        w.write_all(&self.to_vec())?;
        Ok(())
    }
}

impl<T> ToTupleBuffer for T
where
    T: ?Sized,
    T: Encode,
{
    #[inline(always)]
    fn write_tuple_data(&self, w: &mut impl Write) -> Result<()> {
        self.encode(w)
    }
}

////////////////////////////////////////////////////////////////////////////////
// Encode
////////////////////////////////////////////////////////////////////////////////

/// Types implementing this trait can be serialized into a valid tarantool tuple
/// (msgpack array).
// TODO: remove this trait when `specialization` feature is stabilized
// https://github.com/rust-lang/rust/issues/31844
pub trait Encode: Serialize {
    #[inline(always)]
    fn encode(&self, w: &mut impl Write) -> Result<()> {
        rmp_serde::encode::write(w, self).map_err(Into::into)
    }
}

impl<T> Encode for &'_ T
where
    T: Encode,
{
    #[inline(always)]
    fn encode(&self, w: &mut impl Write) -> Result<()> {
        T::encode(*self, w)
    }
}

impl Encode for () {
    #[inline(always)]
    fn encode(&self, w: &mut impl Write) -> Result<()> {
        rmp_serde::encode::write(w, &Vec::<()>::new()).map_err(Into::into)
    }
}

impl<T> Encode for [T] where T: Serialize {}
impl<T> Encode for Vec<T> where T: Serialize {}

macro_rules! impl_array {
    ($($n:literal)+) => {
        $(
            #[allow(clippy::zero_prefixed_literal)]
            impl<T> Encode for [T; $n] where T: Serialize {}
        )+
    }
}

impl_array! {
    00 01 02 03 04 05 06 07 08 09 10 11 12 13 14 15
    16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32
}

macro_rules! impl_tuple {
    () => {};
    ($h:ident $($t:ident)*) => {
        impl<$h, $($t),*> Encode for ($h, $($t),*)
        where
            $h: Serialize,
            $($t: Serialize,)*
        {}

        impl_tuple! { $($t)* }
    }
}

impl_tuple! { A B C D E F G H I J K L M N O P }

////////////////////////////////////////////////////////////////////////////////
// TupleBuffer
////////////////////////////////////////////////////////////////////////////////

/// Buffer containing tuple contents (MsgPack array)
#[derive(Clone, PartialEq, Eq)]
pub struct TupleBuffer(
    // TODO(gmoshkin): previously TupleBuffer would use tarantool's transaction
    // scoped memory allocator, but it would do so in a confusingly inefficient
    // and error prone manner (redundant copies and use after free).
    //
    // This doesn't mean however that there's no point in using box_txn_alloc,
    // but at this time I don't see an easy way to leave it within the current
    // state of TupleBuffer.
    //
    // There might be a use for box_txn_alloc from within
    // transaction::start_transaction, but a well thought through api is needed.
    //
    // TODO(gmoshkin): use smallvec::SmallVec instead
    Vec<u8>,
);

impl TupleBuffer {
    /// Get raw pointer to buffer.
    #[inline(always)]
    pub fn as_ptr(&self) -> *const u8 {
        self.0.as_ptr()
    }

    /// Return the number of bytes used in memory by the tuple.
    #[inline(always)]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// # Safety
    /// `buf` must be a valid message pack array
    #[track_caller]
    #[inline(always)]
    pub unsafe fn from_vec_unchecked(buf: Vec<u8>) -> Self {
        Self(buf)
    }

    #[inline]
    pub fn try_from_vec(data: Vec<u8>) -> Result<Self> {
        let data = validate_msgpack(data)?;
        unsafe { Ok(Self::from_vec_unchecked(data)) }
    }
}

impl AsRef<[u8]> for TupleBuffer {
    #[inline(always)]
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl From<TupleBuffer> for Vec<u8> {
    #[inline(always)]
    fn from(b: TupleBuffer) -> Self {
        b.0
    }
}

impl TryFrom<Vec<u8>> for TupleBuffer {
    type Error = Error;

    #[inline(always)]
    fn try_from(data: Vec<u8>) -> Result<Self> {
        Self::try_from_vec(data)
    }
}

impl From<Tuple> for TupleBuffer {
    #[inline(always)]
    fn from(t: Tuple) -> Self {
        Self(t.to_vec())
    }
}

impl From<&Tuple> for TupleBuffer {
    #[inline(always)]
    fn from(t: &Tuple) -> Self {
        Self(t.to_vec())
    }
}

impl Debug for TupleBuffer {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        if let Ok(v) = rmpv::Value::decode(&self.0) {
            if let Ok(s) = serde_json::to_string(&v) {
                write!(f, "TupleBuffer!({s})")
            } else {
                f.debug_tuple("TupleBuffer").field(&v).finish()
            }
        } else {
            f.debug_tuple("TupleBuffer").field(&self.0).finish()
        }
    }
}

impl ToTupleBuffer for TupleBuffer {
    #[inline(always)]
    fn to_tuple_buffer(&self) -> Result<TupleBuffer> {
        Ok(self.clone())
    }

    #[inline(always)]
    fn tuple_data(&self) -> Option<&[u8]> {
        Some(&self.0)
    }

    #[inline(always)]
    fn write_tuple_data(&self, w: &mut impl Write) -> Result<()> {
        w.write_all(self.as_ref()).map_err(Into::into)
    }
}

impl serde_bytes::Serialize for TupleBuffer {
    #[inline(always)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serde_bytes::Serialize::serialize(&self.0, serializer)
    }
}

impl<'de> serde_bytes::Deserialize<'de> for TupleBuffer {
    #[inline]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let tmp: Vec<u8> = serde_bytes::Deserialize::deserialize(deserializer)?;
        Self::try_from(tmp).map_err(serde::de::Error::custom)
    }
}

////////////////////////////////////////////////////////////////////////////////
// TupleFormat
////////////////////////////////////////////////////////////////////////////////

/// Tuple format
///
/// Each Tuple has associated format (class). Default format is used to
/// create tuples which are not attach to any particular space.
pub struct TupleFormat {
    // FIXME: If this was a NonNull then rust can use it's layout optimizations,
    // for example Option<TupleFormat> will have the same size as TupleFormat.
    inner: *mut ffi::BoxTupleFormat,
}

impl TupleFormat {
    #[inline(always)]
    pub fn as_ptr(&self) -> *mut ffi::BoxTupleFormat {
        self.inner
    }
}

impl Default for TupleFormat {
    #[inline(always)]
    fn default() -> Self {
        TupleFormat {
            inner: unsafe { ffi::box_tuple_format_default() },
        }
    }
}

impl Drop for TupleFormat {
    fn drop(&mut self) {
        // Don't unref default format as it's not dynamically allocated
        unsafe {
            if self.inner != ffi::box_tuple_format_default() {
                ffi::box_tuple_format_unref(self.inner)
            }
        }
    }
}

impl Debug for TupleFormat {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        if self.inner == Self::default().inner {
            f.write_str("TupleFormat::default()")
        } else {
            f.debug_tuple("TupleFormat").field(&self.inner).finish()
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// TupleIterator
////////////////////////////////////////////////////////////////////////////////

/// Tuple iterator
pub struct TupleIterator {
    inner: *mut ffi::BoxTupleIterator,
}

impl Debug for TupleIterator {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        f.debug_struct("TupleIterator")
            .field("position", &self.position())
            .finish()
    }
}

impl TupleIterator {
    /// Return zero-based next position in iterator.
    ///
    /// That is, this function return the field id of field that will be
    /// returned by the next call to `box_tuple_next(it)`. Returned value is zero
    /// after initialization or rewind and `box_tuple_field_count(Tuple)`
    /// after the end of iteration.
    #[inline(always)]
    pub fn position(&self) -> u32 {
        unsafe { ffi::box_tuple_position(self.inner) }
    }

    /// Rewind iterator to the initial position.
    #[inline(always)]
    pub fn rewind(&mut self) {
        unsafe { ffi::box_tuple_rewind(self.inner) }
    }

    /// Seek the Tuple iterator.
    ///
    /// Requested fieldno returned by next call to `box_tuple_next(it)`.
    ///
    /// - `fieldno` - zero-based position in MsgPack array.
    ///
    /// After call:
    /// - `box_tuple_position(it) == fieldno` if returned value is not `None`
    /// - `box_tuple_position(it) == box_tuple_field_count(Tuple)` if returned value is `None`.
    #[inline]
    pub fn seek<'t, T>(&'t mut self, fieldno: u32) -> Result<Option<T>>
    where
        T: Decode<'t>,
    {
        unsafe { field_value_from_ptr(ffi::box_tuple_seek(self.inner, fieldno) as _) }
    }

    /// Return the next Tuple field from Tuple iterator.
    ///
    /// Returns:
    /// - `None` if `i >= box_tuple_field_count(Tuple)` or if field has a non primitive type
    /// - field value otherwise
    ///
    /// After call:
    /// - `box_tuple_position(it) == fieldno` if returned value is not `None`
    /// - `box_tuple_position(it) == box_tuple_field_count(Tuple)` if returned value is `None`.
    #[allow(clippy::should_implement_trait)]
    #[inline]
    pub fn next<'t, T>(&'t mut self) -> Result<Option<T>>
    where
        T: Decode<'t>,
    {
        unsafe { field_value_from_ptr(ffi::box_tuple_next(self.inner) as _) }
    }

    pub fn update(&mut self) {}
}

impl Drop for TupleIterator {
    #[inline(always)]
    fn drop(&mut self) {
        unsafe { ffi::box_tuple_iterator_free(self.inner) }
    }
}

impl TupleIterator {}

////////////////////////////////////////////////////////////////////////////////
// FieldType
////////////////////////////////////////////////////////////////////////////////

crate::define_str_enum! {
    pub enum FieldType {
        Any       = "any",
        Unsigned  = "unsigned",
        String    = "string",
        Number    = "number",
        Double    = "double",
        Integer   = "integer",
        Boolean   = "boolean",
        Varbinary = "varbinary",
        Scalar    = "scalar",
        Decimal   = "decimal",
        Uuid      = "uuid",
        Datetime  = "datetime",
        Array     = "array",
        Map       = "map",
        Json      = "json",
    }
}

impl Default for FieldType {
    #[inline(always)]
    fn default() -> Self {
        Self::Any
    }
}

impl From<index::FieldType> for FieldType {
    #[rustfmt::skip]
    fn from(t: index::FieldType) -> Self {
        match t {
            // "any" type is not supported as index part,
            // that's the only reason we need 2 enums.
            index::FieldType::Unsigned  => Self::Unsigned,
            index::FieldType::String    => Self::String,
            index::FieldType::Number    => Self::Number,
            index::FieldType::Double    => Self::Double,
            index::FieldType::Integer   => Self::Integer,
            index::FieldType::Boolean   => Self::Boolean,
            index::FieldType::Varbinary => Self::Varbinary,
            index::FieldType::Scalar    => Self::Scalar,
            index::FieldType::Decimal   => Self::Decimal,
            index::FieldType::Uuid      => Self::Uuid,
            index::FieldType::Datetime  => Self::Datetime,
            index::FieldType::Array     => Self::Array,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// KeyDef
////////////////////////////////////////////////////////////////////////////////

/// An object which describes how to extract a key for a given tarantool index
/// from a tuple. Basically it contains information the parts of the key,
/// specifically location of the parts within the tuple, their types, their
/// nullability and collation.
///
/// Can be used to
/// - compare tuples ([`Self::compare`])
/// - extract a key from a tuple ([`Self::extract_key`])
/// - check if a tuple has the expected format ([`Self::validate_tuple`])
/// - etc.
///
/// You can construct one of these from an explicit list of key part definitions
/// using [`Self::new`], or automtically from an index's metadata like so:
/// ```no_run
/// # use tarantool::index::{Index, KeyDefOrder};
/// # use tarantool::space::Space;
/// # use tarantool::tuple::KeyDef;
/// let space = Space::find("some_space").unwrap();
/// let index = space.index("some_index").unwrap();
/// let meta = index.meta().unwrap();
/// let key_def: KeyDef = meta.to_key_def(KeyDefOrder::Natural);
/// ```
#[derive(Debug)]
pub struct KeyDef {
    inner: NonNull<ffi::BoxKeyDef>,
    #[cfg(all(feature = "picodata", debug_assertions))]
    part_count: u32,
}

#[derive(Default, Debug, PartialEq, Eq, Hash)]
pub struct KeyDefPart<'a> {
    pub field_no: u32,
    pub field_type: FieldType,
    pub collation: Option<Cow<'a, CStr>>,
    pub is_nullable: bool,
    pub path: Option<Cow<'a, CStr>>,
    #[cfg(feature = "picodata")]
    pub sort_order: Option<index::SortOrder>,
}

impl<'a> KeyDefPart<'a> {
    fn as_tt(&self) -> ffi::box_key_part_def_t {
        let mut flags = 0;
        if self.is_nullable {
            flags |= ffi::BoxKeyDefPartFlag::IS_NULLABLE.bits();
        }
        #[cfg(feature = "picodata")]
        if self.sort_order == Some(index::SortOrder::Desc) {
            flags |= ffi::BoxKeyDefPartFlag::SORT_ORDER_DESC.bits();
        }
        ffi::box_key_part_def_t {
            meat: ffi::BoxKeyDefPart {
                fieldno: self.field_no,
                field_type: self.field_type.as_cstr().as_ptr(),
                flags,
                collation: self
                    .collation
                    .as_deref()
                    .map(CStr::as_ptr)
                    .unwrap_or(null()),
                path: self.path.as_deref().map(CStr::as_ptr).unwrap_or(null()),
            },
        }
    }

    pub fn from_index_part(p: &'a index::Part<u32>, order: index::KeyDefOrder) -> Self {
        #[cfg(not(feature = "picodata"))]
        let _ = order;

        let collation = p.collation.as_deref().map(|s| {
            CString::new(s)
                .expect("it's your fault if you put '\0' in collation")
                .into()
        });
        let path = p.path.as_deref().map(|s| {
            CString::new(s)
                .expect("it's your fault if you put '\0' in collation")
                .into()
        });
        Self {
            field_no: p.field,
            field_type: p.r#type.map(From::from).unwrap_or(FieldType::Any),
            is_nullable: p.is_nullable.unwrap_or(false),
            collation,
            path,
            #[cfg(feature = "picodata")]
            sort_order: match order {
                index::KeyDefOrder::Natural => None,
                index::KeyDefOrder::Index => p.sort_order,
            },
        }
    }
}

impl KeyDef {
    /// Create key definition with key fields with passed typed on passed positions.
    /// May be used for tuple format creation and/or tuple comparison.
    ///
    /// - `items` - array with key field identifiers and key field types (see [FieldType](struct.FieldType.html))
    #[inline]
    pub fn new<'a>(parts: impl IntoIterator<Item = &'a KeyDefPart<'a>>) -> Result<Self> {
        let mut tt_parts = parts.into_iter().map(KeyDefPart::as_tt).collect::<Vec<_>>();
        let ptr = unsafe { ffi::box_key_def_new_v2(tt_parts.as_mut_ptr(), tt_parts.len() as _) };
        let inner = NonNull::new(ptr).ok_or_else(TarantoolError::last)?;
        Ok(KeyDef {
            inner,
            #[cfg(all(feature = "picodata", debug_assertions))]
            part_count: tt_parts.len() as _,
        })
    }

    /// Compare tuples using the key definition.
    ///
    /// - `tuple_a` - first tuple
    /// - `tuple_b` - second tuple
    ///
    /// Returns:
    /// - `Ordering::Equal`   if `key_fields(tuple_a) == key_fields(tuple_b)`
    /// - `Ordering::Less`    if `key_fields(tuple_a) < key_fields(tuple_b)`
    /// - `Ordering::Greater` if `key_fields(tuple_a) > key_fields(tuple_b)`
    #[inline(always)]
    pub fn compare(&self, tuple_a: &Tuple, tuple_b: &Tuple) -> Ordering {
        unsafe {
            ffi::box_tuple_compare(
                tuple_a.ptr.as_ptr(),
                tuple_b.ptr.as_ptr(),
                self.inner.as_ptr(),
            )
            .cmp(&0)
        }
    }

    /// Compare tuple with key using the key definition.
    ///
    /// - `tuple` - tuple
    /// - `key` - key with MessagePack array header
    ///
    /// Returns:
    /// - `Ordering::Equal`   if `key_fields(tuple) == parts(key)`
    /// - `Ordering::Less`    if `key_fields(tuple) < parts(key)`
    /// - `Ordering::Greater` if `key_fields(tuple) > parts(key)`
    #[inline]
    pub fn compare_with_key<K>(&self, tuple: &Tuple, key: &K) -> Ordering
    where
        K: ToTupleBuffer + ?Sized,
    {
        let key_buf = key.to_tuple_buffer().unwrap();
        let key_buf_ptr = key_buf.as_ptr() as _;
        unsafe {
            ffi::box_tuple_compare_with_key(tuple.ptr.as_ptr(), key_buf_ptr, self.inner.as_ptr())
                .cmp(&0)
        }
    }

    /// Checks if `tuple` satisfies the key definition's format, i.e. do the
    /// tuple's fields described the `self`'s key parts have the same types.
    /// Note that the tuple may still not satisfy the full format of the space,
    /// this function only checks if it contains a part which could be used as
    /// a key of an index.
    ///
    /// There's currently no good way of checking if the tuple satisfies the
    /// format of the space other than trying to insert into that space.
    ///
    /// This function is used internally by [`Self::extract_key`] to check if
    /// it's safe to extract the key described by this `KeyDef` from a given tuple.
    #[inline]
    pub fn validate_tuple(&self, tuple: &Tuple) -> Result<()> {
        // SAFETY: safe as long as both pointers are valid.
        let rc =
            unsafe { ffi::box_key_def_validate_tuple(self.inner.as_ptr(), tuple.ptr.as_ptr()) };
        if rc != 0 {
            return Err(TarantoolError::last().into());
        }
        Ok(())
    }

    /// Extracts the key described by this `KeyDef` from `tuple`.
    /// Returns an error if `tuple` doesn't satisfy this `KeyDef`.
    #[inline]
    pub fn extract_key(&self, tuple: &Tuple) -> Result<TupleBuffer> {
        self.validate_tuple(tuple)?;
        let res;
        // SAFETY: safe, because we only truncate the region to where it was
        // before the call to this function.
        unsafe {
            let used_before = ffi::box_region_used();
            let data = self.extract_key_raw(tuple, -1)?;
            res = TupleBuffer::from_vec_unchecked(data.into());
            ffi::box_region_truncate(used_before);
        }
        Ok(res)
    }

    /// Extracts the key described by this `KeyDef` from `tuple`.
    ///
    /// TODO: what is `multikey_idx`? Pass a `-1` as the default value.
    ///
    /// Returns an error in case memory runs out.
    ///
    /// # Safety
    /// `tuple` must satisfy the key definition's format.
    /// Use [`Self::extract_key`] if you want the tuple to be validated automatically,
    /// or use [`Self::validate_tuple`] to validate the tuple explicitly.
    #[inline]
    pub unsafe fn extract_key_raw<'box_region>(
        &self,
        tuple: &Tuple,
        multikey_idx: i32,
    ) -> Result<&'box_region [u8]> {
        let slice;
        // SAFETY: safe as long as both pointers are valid.
        unsafe {
            let mut size = 0;
            let data = ffi::box_key_def_extract_key(
                self.inner.as_ptr(),
                tuple.ptr.as_ptr(),
                multikey_idx,
                &mut size,
            );
            if data.is_null() {
                return Err(TarantoolError::last().into());
            }
            slice = std::slice::from_raw_parts(data as _, size as _);
        }
        Ok(slice)
    }

    /// Calculate a tuple hash for a given key definition.
    /// At the moment 32-bit murmur3 hash is used but it may
    /// change in future.
    ///
    /// - `tuple` - tuple
    ///
    /// Returns:
    /// - 32-bit murmur3 hash value
    #[cfg(feature = "picodata")]
    pub fn hash(&self, tuple: &Tuple) -> u32 {
        unsafe { ffi::box_tuple_hash(tuple.ptr.as_ptr(), self.inner.as_ptr()) }
    }

    /// Calculate a key hash for a given key definition without creating a tuple.
    ///
    /// Unlike [`Self::hash`], this function never sees a tuple: it reads the key
    /// fields one after another, so it ignores the field numbers and the paths
    /// of the key parts. The caller extracts the fields beforehand and puts them
    /// in the order of the parts; then the result is the same as [`Self::hash`]
    /// of the tuple they come from. For parts on fields 2 and 0 of the tuple
    /// `[1, 2, 3]` the key is `3, 1`; for a part with the path `x` on the field
    /// `{"x": 1}` the key is `1`, not the map. A nullable field missing from the
    /// tuple is hashed as nil, so the key must hold an explicit nil for it.
    /// [`Self::hash`] does not support multikey parts (`[*]` in a path), so for
    /// them there is nothing to compare with.
    ///
    /// - `key` - MsgPack fields of the key without an array header, one per key part
    ///
    /// Returns:
    /// - 32-bit murmur3 hash value
    ///
    /// # Safety
    /// `key` must hold exactly one valid MsgPack field for every part of the key
    /// definition: tarantool reads them without bounds checks. Each field must be
    /// shorter than `i32::MAX` bytes, as for [`Self::hash`].
    #[cfg(feature = "picodata")]
    #[inline]
    pub unsafe fn hash_key_raw(&self, key: &[u8]) -> u32 {
        #[cfg(debug_assertions)]
        {
            let mut cur = std::io::Cursor::new(key);
            for _ in 0..self.part_count {
                crate::msgpack::skip_value(&mut cur).expect("a MsgPack field per key part");
            }
            debug_assert_eq!(
                cur.position(),
                key.len() as u64,
                "extra bytes after the key"
            );
        }
        unsafe { ffi::key_hash(key.as_ptr() as _, self.inner.as_ptr()) }
    }
}

impl Drop for KeyDef {
    #[inline(always)]
    fn drop(&mut self) {
        unsafe { ffi::box_key_def_delete(self.inner.as_ptr()) }
    }
}

unsafe fn field_value_from_ptr<'de, T>(field_ptr: *mut u8) -> Result<Option<T>>
where
    T: Decode<'de>,
{
    if field_ptr.is_null() {
        return Ok(None);
    }

    // Theoretically this is an exploit point, which would allow reading up to
    // 2gigs of memory in case `value_ptr` happens to point to memory which
    // isn't a field of a tuple, but is a valid messagepack value
    let max_len = u32::MAX >> 1;
    let rough_slice = std::slice::from_raw_parts(field_ptr, max_len as _);
    let mut cursor = std::io::Cursor::new(rough_slice);
    let start = cursor.position() as usize;
    // There's overhead for iterating over the whole msgpack value, but this is
    // necessary.
    crate::msgpack::skip_value(&mut cursor)?;
    let value_range = start..(cursor.position() as usize);
    let rough_slice = cursor.into_inner();
    let value_slice = &rough_slice[value_range];
    Ok(Some(T::decode(value_slice)?))
}

////////////////////////////////////////////////////////////////////////////////
// FunctionCtx
////////////////////////////////////////////////////////////////////////////////

#[repr(C)]
#[derive(Debug)]
pub struct FunctionCtx {
    inner: *mut ffi::BoxFunctionCtx,
}

impl FunctionCtx {
    /// Return a Tuple from stored procedure.
    ///
    /// Returned Tuple is automatically reference counted by Tarantool.
    ///
    /// - `tuple` - a Tuple to return
    #[inline]
    pub fn return_tuple(&self, tuple: &Tuple) -> Result<c_int> {
        let result = unsafe { ffi::box_return_tuple(self.inner, tuple.ptr.as_ptr()) };
        if result < 0 {
            Err(TarantoolError::last().into())
        } else {
            Ok(result)
        }
    }

    /// Return a value encoded as MessagePack from a stored procedure.
    ///
    /// MessagePack is not validated, for the sake of speed. It is
    /// expected to be a single encoded object. An attempt to encode
    /// and return multiple objects without wrapping them into an
    /// `MP_ARRAY` or `MP_MAP` is undefined behaviour.
    ///
    /// - `value` - value to be encoded to MessagePack
    #[inline]
    pub fn return_mp<T>(&self, value: &T) -> Result<c_int>
    where
        T: Serialize + ?Sized,
    {
        let buf = rmp_serde::to_vec_named(value)?;
        self.return_bytes(&buf)
    }

    /// Return raw bytes representing a MessagePack value from a stored
    /// procedure.
    ///
    /// MessagePack is not validated, for the sake of speed. It is
    /// expected to be a single encoded object. An attempt to encode
    /// and return multiple objects without wrapping them into an
    /// `MP_ARRAY` or `MP_MAP` is undefined behaviour.
    ///
    /// - `bytes` - raw msgpack bytes to be returned
    #[inline]
    pub fn return_bytes(&self, bytes: &[u8]) -> Result<c_int> {
        let Range { start, end } = bytes.as_ptr_range();
        let result = unsafe { ffi::box_return_mp(self.inner, start as _, end as _) };

        if result < 0 {
            Err(TarantoolError::last().into())
        } else {
            Ok(result)
        }
    }

    #[cfg(feature = "picodata")]
    #[inline]
    pub fn mut_port_c(&mut self) -> &mut PortC {
        unsafe {
            let mut ctx = NonNull::new_unchecked(self.inner);
            NonNull::new_unchecked(ctx.as_mut().port)
                .as_mut()
                .as_mut_port_c()
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// FunctionArgs
////////////////////////////////////////////////////////////////////////////////

#[repr(C)]
pub struct FunctionArgs {
    pub start: *const u8,
    pub end: *const u8,
}

impl Debug for FunctionArgs {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        f.debug_tuple("FunctionArgs")
            .field(&Tuple::from(self))
            .finish()
    }
}

impl From<FunctionArgs> for Tuple {
    #[inline(always)]
    fn from(args: FunctionArgs) -> Tuple {
        Tuple::from(&args)
    }
}

impl From<&FunctionArgs> for Tuple {
    #[inline(always)]
    fn from(args: &FunctionArgs) -> Tuple {
        unsafe { Tuple::from_raw_data(args.start as _, args.end.offset_from(args.start) as _) }
    }
}

impl FunctionArgs {
    /// Decode the msgpack value represented by the function args.
    #[inline(always)]
    pub fn decode<'a, T>(&'a self) -> Result<T>
    where
        T: Decode<'a>,
    {
        let slice = unsafe {
            std::slice::from_raw_parts(self.start, self.end.offset_from(self.start) as _)
        };
        T::decode(slice)
    }
}

/// Push MessagePack data into a session data channel - socket,
/// console or whatever is behind the session. Note, that
/// successful push does not guarantee delivery in case it was sent
/// into the network. Just like with `write()`/`send()` system calls.
#[inline]
pub fn session_push<T>(value: &T) -> Result<()>
where
    T: ToTupleBuffer + ?Sized,
{
    let buf = value.to_tuple_buffer().unwrap();
    let buf_ptr = buf.as_ptr() as *const c_char;
    if unsafe { ffi::box_session_push(buf_ptr, buf_ptr.add(buf.len())) } < 0 {
        Err(TarantoolError::last().into())
    } else {
        Ok(())
    }
}

#[inline]
fn validate_msgpack<T>(data: T) -> Result<T>
where
    T: AsRef<[u8]> + Into<Vec<u8>>,
{
    let mut slice = data.as_ref();
    let m = rmp::decode::read_marker(&mut slice)?;
    if !matches!(m, Marker::FixArray(_) | Marker::Array16 | Marker::Array32) {
        return Err(error::EncodeError::InvalidMP(data.into()).into());
    }
    Ok(data)
}

impl<L> tlua::Push<L> for Tuple
where
    L: tlua::AsLua,
{
    type Err = tlua::Void;

    #[inline(always)]
    fn push_to_lua(&self, lua: L) -> tlua::PushResult<L, Self> {
        unsafe {
            ffi::luaT_pushtuple(tlua::AsLua::as_lua(&lua), self.ptr.as_ptr());
            Ok(tlua::PushGuard::new(lua, 1))
        }
    }
}

impl<L> tlua::PushOne<L> for Tuple where L: tlua::AsLua {}

impl<L> tlua::PushInto<L> for Tuple
where
    L: tlua::AsLua,
{
    type Err = tlua::Void;

    #[inline(always)]
    fn push_into_lua(self, lua: L) -> tlua::PushResult<L, Self> {
        unsafe {
            ffi::luaT_pushtuple(tlua::AsLua::as_lua(&lua), self.ptr.as_ptr());
            Ok(tlua::PushGuard::new(lua, 1))
        }
    }
}

impl<L> tlua::PushOneInto<L> for Tuple where L: tlua::AsLua {}

impl<L> tlua::LuaRead<L> for Tuple
where
    L: tlua::AsLua,
{
    fn lua_read_at_position(lua: L, index: std::num::NonZeroI32) -> tlua::ReadResult<Self, L> {
        let lua_ptr = tlua::AsLua::as_lua(&lua);
        let mut ptr = unsafe { ffi::luaT_istuple(lua_ptr, index.get()) };
        if ptr.is_null() {
            let format = TupleFormat::default();
            ptr = unsafe { ffi::luaT_tuple_new(lua_ptr, index.get(), format.inner) };
        }
        Self::try_from_ptr(ptr).ok_or_else(|| {
            let e = tlua::WrongType::info("reading tarantool tuple")
                .expected_type::<Self>()
                .actual_single_lua(&lua, index);
            (lua, e)
        })
    }
}

impl<L> tlua::LuaRead<L> for TupleBuffer
where
    L: tlua::AsLua,
{
    fn lua_read_at_position(lua: L, index: std::num::NonZeroI32) -> tlua::ReadResult<Self, L> {
        unsafe {
            let svp = ffi::box_region_used();
            let lua_ptr = tlua::AsLua::as_lua(&lua);
            let ptr = ffi::luaT_istuple(lua_ptr, index.get());
            if let Some(tuple) = Tuple::try_from_ptr(ptr) {
                return Ok(Self::from(tuple));
            }
            let mut len = 0;
            let data = ffi::luaT_tuple_encode(lua_ptr, index.get(), &mut len);
            if data.is_null() {
                let e = tlua::WrongType::info("converting Lua value to tarantool tuple")
                    .expected("msgpack array")
                    .actual(format!("error: {}", TarantoolError::last().message()));
                return Err((lua, e));
            }
            let data = std::slice::from_raw_parts(data, len);
            let data = Vec::from(data);
            ffi::box_region_truncate(svp);
            Ok(Self::from_vec_unchecked(data))
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// Decode
////////////////////////////////////////////////////////////////////////////////

/// Types implementing this trait can be decoded from msgpack.
///
/// [`Tuple`] also implements [`Decode`] with an implementation which just
/// copies the bytes as is (and validates them).
pub trait Decode<'de>: Sized {
    fn decode(data: &'de [u8]) -> Result<Self>;
}

impl<'de, T> Decode<'de> for T
where
    T: serde::Deserialize<'de>,
{
    #[inline(always)]
    fn decode(data: &'de [u8]) -> Result<Self> {
        rmp_serde::from_slice(data).map_err(|e| Error::decode::<T>(e, data.into()))
    }
}

impl Decode<'_> for Tuple {
    #[inline(always)]
    fn decode(data: &[u8]) -> Result<Self> {
        Self::try_from_slice(data)
    }
}

/// Types implementing this trait can be decoded from msgpack by value.
///
/// `DecodeOwned` is to [`Decode`] what [`DeserializeOwned`] is to
/// [`Deserialize`].
///
/// [`Deserialize`]: serde::Deserialize
/// [`DeserializeOwned`]: serde::de::DeserializeOwned
pub trait DecodeOwned: for<'de> Decode<'de> {}
impl<T> DecodeOwned for T where T: for<'de> Decode<'de> {}

////////////////////////////////////////////////////////////////////////////////
// RawBytes
////////////////////////////////////////////////////////////////////////////////

/// A wrapper type for reading raw bytes from a tuple.
///
/// Can be used to read a field of a tuple as raw bytes:
/// ```no_run
/// use tarantool::{tuple::Tuple, tuple::RawBytes};
/// let tuple = Tuple::new(&(1, (2, 3, 4), 5)).unwrap();
/// let second_field: &RawBytes = tuple.get(1).unwrap();
/// assert_eq!(&**second_field, &[0x93, 2, 3, 4]);
/// ```
///
/// This type also implements [`ToTupleBuffer`] such that `to_tuple_buffer`
/// returns `Ok` only if the underlying bytes represent a valid tuple (msgpack
/// array).
#[derive(Debug)]
#[repr(transparent)]
pub struct RawBytes(pub [u8]);

impl RawBytes {
    /// Convert a slice of bytes `data` into a `&RawBytes`.
    #[inline(always)]
    pub fn new(data: &[u8]) -> &Self {
        // SAFETY: this is safe, because `RawBytes` has `#[repr(transparent)]`
        unsafe { &*(data as *const [u8] as *const RawBytes) }
    }
}

impl<'a> From<&'a [u8]> for &'a RawBytes {
    #[inline(always)]
    fn from(data: &'a [u8]) -> Self {
        RawBytes::new(data)
    }
}

impl<'de> Decode<'de> for &'de RawBytes {
    #[inline(always)]
    fn decode(data: &'de [u8]) -> Result<Self> {
        // TODO: only read msgpack bytes
        Ok(RawBytes::new(data))
    }
}

impl ToTupleBuffer for RawBytes {
    #[inline(always)]
    fn write_tuple_data(&self, w: &mut impl Write) -> Result<()> {
        let data = &**self;
        validate_msgpack(data)?;
        w.write_all(data).map_err(Into::into)
    }

    #[inline(always)]
    fn tuple_data(&self) -> Option<&[u8]> {
        let data = &**self;
        validate_msgpack(data).ok()?;
        Some(data)
    }
}

impl std::ops::Deref for RawBytes {
    type Target = [u8];
    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::borrow::ToOwned for RawBytes {
    type Owned = RawByteBuf;
    #[inline(always)]
    fn to_owned(&self) -> Self::Owned {
        self.0.to_vec().into()
    }
}

////////////////////////////////////////////////////////////////////////////////
// RawByteBuf
////////////////////////////////////////////////////////////////////////////////

/// A wrapper type for reading raw bytes from a tuple.
///
/// The difference between [`TupleBuffer`] and `RawByteBuf` is that the former
/// can only contain a valid tarantool tuple (msgpack array), while the latter
/// can contain any sequence of bytes.
///
/// This type also implements [`ToTupleBuffer`] such that `to_tuple_buffer`
/// returns `Ok` only if the underlying bytes represent a valid tuple.
#[derive(Debug, PartialEq, Eq, Clone)]
pub struct RawByteBuf(pub Vec<u8>);

impl serde_bytes::Serialize for RawByteBuf {
    #[inline(always)]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serde_bytes::Serialize::serialize(&self.0, serializer)
    }
}

impl<'de> serde_bytes::Deserialize<'de> for RawByteBuf {
    #[inline(always)]
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        serde_bytes::Deserialize::deserialize(deserializer).map(Self)
    }
}

impl From<Vec<u8>> for RawByteBuf {
    #[inline(always)]
    fn from(b: Vec<u8>) -> Self {
        Self(b)
    }
}

impl Decode<'_> for RawByteBuf {
    #[inline(always)]
    fn decode(data: &[u8]) -> Result<Self> {
        // TODO: only read msgpack bytes
        Ok(Self(data.into()))
    }
}

impl ToTupleBuffer for RawByteBuf {
    #[inline(always)]
    fn write_tuple_data(&self, w: &mut impl Write) -> Result<()> {
        let data = self.as_slice();
        validate_msgpack(data)?;
        w.write_all(data).map_err(Into::into)
    }

    #[inline(always)]
    fn tuple_data(&self) -> Option<&[u8]> {
        let data = self.as_slice();
        validate_msgpack(data).ok()?;
        Some(data)
    }
}

impl std::ops::Deref for RawByteBuf {
    type Target = Vec<u8>;
    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for RawByteBuf {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl std::borrow::Borrow<RawBytes> for RawByteBuf {
    #[inline(always)]
    fn borrow(&self) -> &RawBytes {
        RawBytes::new(self.0.as_slice())
    }
}

#[cfg(feature = "picodata")]
mod picodata {
    use super::*;
    use crate::static_ref;

    ////////////////////////////////////////////////////////////////////////////
    // Tuple picodata extensions
    ////////////////////////////////////////////////////////////////////////////

    impl Tuple {
        /// !!!
        /// WARNING:
        /// NO LONGER SUPPORTED - PANICS WHEN USED!
        /// !!!
        ///
        /// Returns messagepack encoded tuple with named fields (messagepack map).
        ///
        /// Returned map has only numeric keys if tuple has default tuple format (see [TupleFormat](struct.TupleFormat.html)),
        /// for example when tuple dont belongs to any space. If tuple has greater fields than named
        /// fields in tuple format - then additional fields are  presents in the map with numeric keys.
        ///
        /// This function is useful if there is no information about tuple fields in program runtime.
        #[deprecated = "did not find its use"]
        #[inline(always)]
        pub fn as_named_buffer(&self) -> Result<Vec<u8>> {
            crate::say_error!("Tuple::as_named_buffer is no longer supported");
            panic!("Tuple::as_named_buffer is no longer supported");
        }

        /// Returns a slice of data contained in the tuple.
        #[inline]
        pub fn data(&self) -> &[u8] {
            unsafe {
                // Safety: safe because we only construct `Tuple` from valid pointers to `box_tuple_t`.
                let tuple = self.ptr.as_ref();
                tuple.data()
            }
        }
    }

    impl PartialEq for Tuple {
        #[inline]
        fn eq(&self, other: &Self) -> bool {
            if self.ptr == other.ptr {
                return true;
            }

            if self.bsize() != other.bsize() {
                return false;
            }

            self.data() == other.data()
        }
    }

    impl serde_bytes::Serialize for Tuple {
        #[inline(always)]
        fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            serde_bytes::Serialize::serialize(self.data(), serializer)
        }
    }

    ////////////////////////////////////////////////////////////////////////////
    // TupleFormat picodata extensions
    ////////////////////////////////////////////////////////////////////////////

    impl TupleFormat {
        /// Returns a tuple format with a custom **experimental** virtual table implementation
        /// for creating tuples with the rust allocator.
        #[inline]
        pub fn with_rust_allocator() -> &'static Self {
            static mut SINGLETON: Option<TupleFormat> = None;

            // Safety: only makes sense to call this from tx thread
            if unsafe { static_ref!(mut SINGLETON) }.is_none() {
                // Safety: this code is valid for picodata's tarantool-2.11.2-137-ga0f7c15f75.
                unsafe {
                    let inner = ffi::box_tuple_format_new(std::ptr::null_mut(), 0);
                    (*inner).vtab.tuple_new = vtab_impl::tuple_new_rust_allocator;
                    (*inner).vtab.tuple_delete = vtab_impl::tuple_delete_rust_allocator;
                    SINGLETON = Some(Self { inner });
                }
            }

            unsafe { static_ref!(const SINGLETON) }
                .as_ref()
                .expect("just made sure it's there")
        }

        /// !!!
        /// WARNING:
        /// NO LONGER SUPPORTED - PANICS WHEN USED!
        /// !!!
        ///
        /// Return tuple field names count.
        #[deprecated = "did not find its use"]
        pub fn name_count(&self) -> u32 {
            crate::say_error!("TupleFormat::name_count is no longer supported");
            panic!("TupleFormat::name_count is no longer supported");
        }

        /// !!!
        /// WARNING:
        /// NO LONGER SUPPORTED - PANICS WHEN USED!
        /// !!!
        ///
        /// Return tuple field names.
        #[deprecated = "did not find its use"]
        pub fn names(&self) -> impl Iterator<Item = &str> {
            crate::say_error!("TupleFormat::names is no longer supported");
            // weird hack over "never type does not implement all traits".
            // if we just panic, it will infer the type of a function as a never type
            // and it won't compile because `!` does not implement `Iterator` trait.
            // wrapping in a closure will make it behave like `unwrap` on a failure
            (|| panic!("TupleFormat::names is no longer supported"))();
            // this is also part of a hack because we need correct type inference
            Vec::new().into_iter()
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// TupleBuilder (picodata only)
////////////////////////////////////////////////////////////////////////////////

#[cfg(feature = "picodata")]
pub struct TupleBuilder {
    // Note: currently this is always `true` but we may want to support the
    // other case in the future.
    // The code is already written anyway, but not yet tested.
    is_rust_allocated: bool,
    buffer: Vec<u8>,
}

#[cfg(feature = "picodata")]
impl TupleBuilder {
    const TUPLE_HEADER_PADDING: &'static [u8] = &[0; std::mem::size_of::<ffi::BoxTuple>()];

    /// Returns a `TupleBuilder` which will construct tuples with a special
    /// **experimental** implementation based on the rust memory allocator.
    ///
    /// **USE AT YOUR OWN RISK.**
    #[inline(always)]
    pub fn rust_allocated() -> Self {
        Self {
            is_rust_allocated: true,
            buffer: Vec::new(),
        }
    }

    #[inline(always)]
    pub fn buffer(&self) -> &[u8] {
        &self.buffer
    }

    /// Reserve at least `capacity` more bytes.
    ///
    /// Note that this will also make sure there's enough data for the unrelying tuple header.
    #[inline]
    pub fn reserve(&mut self, mut capacity: usize) {
        if self.is_rust_allocated && self.buffer.capacity() == 0 {
            capacity += std::mem::size_of::<ffi::BoxTuple>();
        }
        self.buffer.reserve(capacity);
    }

    #[inline]
    pub fn append(&mut self, data: &[u8]) {
        if self.is_rust_allocated && self.buffer.is_empty() {
            if self.buffer.capacity() == 0 {
                self.buffer
                    .reserve(Self::TUPLE_HEADER_PADDING.len() + data.len());
            }
            self.buffer.extend_from_slice(Self::TUPLE_HEADER_PADDING);
        }
        self.buffer.extend_from_slice(data);
    }

    #[inline]
    pub fn into_tuple(self) -> Result<Tuple> {
        if self.is_rust_allocated {
            self.into_tuple_rust_allocated()
        } else {
            Tuple::try_from_slice(&self.buffer)
        }
    }

    fn into_tuple_rust_allocated(self) -> Result<Tuple> {
        use crate::error::BoxError;
        use crate::error::TarantoolErrorCode;

        if self.buffer.is_empty() {
            #[rustfmt::skip]
            return Err(BoxError::new(TarantoolErrorCode::IllegalParams, "cannot construct an empty tuple").into());
        }

        if self.buffer.len() < Self::TUPLE_HEADER_PADDING.len() {
            #[rustfmt::skip]
            return Err(BoxError::new(TarantoolErrorCode::IllegalParams, "buffer is corrupted").into());
        }

        let tuple_chunk = self.buffer;
        let data_offset = Self::TUPLE_HEADER_PADDING.len();
        let data_len = tuple_chunk.len() - data_offset;
        validate_msgpack(&tuple_chunk[data_offset..])?;

        let format = TupleFormat::with_rust_allocator();

        // Convert to Box<[u8]> BEFORE capturing the raw pointer.
        // Vec::into_boxed_slice() calls shrink_to_fit() internally, which may
        // reallocate the buffer. Capturing the pointer first and shrinking after
        // would leave a dangling pointer (heap-use-after-free).
        // See: https://git.picodata.io/core/picodata/-/issues/2845
        let mut tuple_chunk = tuple_chunk.into_boxed_slice();

        let tuple = tuple_chunk.as_mut_ptr().cast::<ffi::BoxTuple>();
        unsafe {
            std::ptr::write(
                tuple,
                // Analogous to `tuple_create(tuple, 0, tuple_format_id(format), data_offset, data_len, make_compact = false)`
                ffi::BoxTuple {
                    refs: 0,
                    flags: 0,
                    format_id: (*format.inner).id,
                    data_offset: data_offset as _,
                    bsize: data_len as _,
                },
            );
        }
        // The new tuple references the format
        unsafe {
            ffi::box_tuple_format_ref(format.inner);
        }

        // Forget the Box, it will be deallocated in `tuple_delete_rust_allocator`
        _ = Box::into_raw(tuple_chunk);

        // Safety: tuple points into tuple_chunk which we forgot (memory is still alive)
        let tuple = unsafe { NonNull::new_unchecked(tuple) };
        let tuple = Tuple::from_ptr(tuple);
        return Ok(tuple);
    }
}

#[cfg(feature = "picodata")]
impl std::io::Write for TupleBuilder {
    #[inline(always)]
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.append(data);
        Ok(data.len())
    }

    #[inline(always)]
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// Note: this code is valid for picodata's tarantool-2.11.2-137-ga0f7c15f75.
// TODO: we should export some things from tarantool which would make this code
// more safe, for example a constructor for box_tuple_format which accepts the
// new & delete callbacks for the virtual table.
#[cfg(feature = "picodata")]
mod vtab_impl {
    use super::*;

    /// Adapted from `runtime_tuple_new` in src/box/tuple.c
    pub unsafe extern "C" fn tuple_new_rust_allocator(
        format: *mut ffi::BoxTupleFormat,
        data: *const u8,
        end: *const u8,
    ) -> *mut ffi::BoxTuple {
        const TUPLE_HEADER_SIZE: usize = std::mem::size_of::<ffi::BoxTuple>();
        let data_offset = TUPLE_HEADER_SIZE;
        // Skipping field map calculations, as we don't support them yet

        let data_len = end.offset_from(data);
        debug_assert!(data_len >= 0);
        let data_len = data_len as usize;
        debug_assert!(data_len <= u32::MAX as usize);

        // Allocate memory for the tuple header and data
        let total_size = data_offset + data_len;
        let mut tuple_chunk: Vec<u8> = Vec::with_capacity(total_size);

        let tuple = tuple_chunk.as_mut_ptr().cast::<ffi::BoxTuple>();
        std::ptr::write(
            tuple,
            // Analogous to `tuple_create(tuple, 0, tuple_format_id(format), data_offset, data_len, make_compact = false)`
            ffi::BoxTuple {
                refs: 0,
                flags: 0,
                format_id: (*format).id,
                data_offset: data_offset as _,
                bsize: data_len as _,
            },
        );
        ffi::box_tuple_format_ref(format);

        let data_slice = std::slice::from_raw_parts(data, data_len);
        tuple_chunk.set_len(total_size);
        let tuple_data = &mut tuple_chunk[data_offset..];
        debug_assert_eq!(data_slice.len(), tuple_data.len());
        tuple_data.copy_from_slice(data_slice);

        // Forget the Vec, it will be deallocated in `tuple_delete_rust_allocator`
        let tuple_chunk: Box<[u8]> = tuple_chunk.into_boxed_slice();
        _ = Box::into_raw(tuple_chunk);

        return tuple;
    }

    /// Adapted from `runtime_tuple_delete` in src/box/tuple.c
    pub unsafe extern "C" fn tuple_delete_rust_allocator(
        format: *mut ffi::BoxTupleFormat,
        tuple: *mut ffi::BoxTuple,
    ) {
        debug_assert!(tuple != 0 as _);
        debug_assert_eq!((*tuple).refs, 0);
        const FLAG_TUPLE_HAS_UPLOADED_REFS: u8 = 1 << 0;
        debug_assert_eq!(((*tuple).flags & FLAG_TUPLE_HAS_UPLOADED_REFS), 0);

        ffi::box_tuple_format_unref(format);

        let total_size = (*tuple).data_offset() as usize + (*tuple).bsize();

        let tuple_chunk_start = tuple.cast::<u8>();
        let tuple_chunk_slice = std::slice::from_raw_parts_mut(tuple_chunk_start, total_size);
        // Drop the memory allocated in `tuple_new_rust_allocator`
        let tuple_chunk: Box<[u8]> = Box::from_raw(tuple_chunk_slice);
        drop(tuple_chunk);
    }
}

#[cfg(feature = "internal_test")]
mod test {
    #![allow(clippy::redundant_clone)]
    use super::*;
    use crate::space;
    use crate::space::Space;
    use pretty_assertions::assert_eq;

    #[crate::test(tarantool = "crate")]
    fn tuple_buffer_from_lua() {
        let svp = unsafe { ffi::box_region_used() };

        let lua = crate::lua_state();
        let t: TupleBuffer = lua
            .eval("return { 3, 'foo', { true, box.NIL, false } }")
            .unwrap();

        #[derive(::serde::Deserialize, PartialEq, Eq, Debug)]
        struct S {
            i: i32,
            s: String,
            t: [Option<bool>; 3],
        }

        let s = S::decode(t.as_ref()).unwrap();
        assert_eq!(
            s,
            S {
                i: 3,
                s: "foo".into(),
                t: [Some(true), None, Some(false)]
            }
        );

        let res = lua.eval::<TupleBuffer>("return 1, 2, 3");
        assert_eq!(
            res.unwrap_err().to_string(),
            "failed converting Lua value to tarantool tuple: msgpack array expected, got error: A tuple or a table expected, got number
    while reading value(s) returned by Lua: tarantool::tuple::TupleBuffer expected, got (number, number, number)"
        );

        let res = lua.eval::<TupleBuffer>("return { 1, 2, foo = 'bar' }");
        assert_eq!(
            res.unwrap_err().to_string(),
            "failed converting Lua value to tarantool tuple: msgpack array expected, got error: Tuple/Key must be MsgPack array
    while reading value(s) returned by Lua: tarantool::tuple::TupleBuffer expected, got table"
        );

        let res = lua.eval::<TupleBuffer>(
            "ffi = require 'ffi';
            local cdata = ffi.new('struct { int x; int y; }', { x = -1, y = 2 })
            return { 1, cdata }",
        );
        assert_eq!(
            res.unwrap_err().to_string(),
            "failed converting Lua value to tarantool tuple: msgpack array expected, got error: unsupported Lua type 'cdata'
    while reading value(s) returned by Lua: tarantool::tuple::TupleBuffer expected, got table"
        );

        assert_eq!(svp, unsafe { ffi::box_region_used() });
    }

    #[crate::test(tarantool = "crate")]
    fn decode_error() {
        use super::*;

        let buf = (1, 2, 3).to_tuple_buffer().unwrap();
        let err = <(String, String)>::decode(buf.as_ref()).unwrap_err();
        assert_eq!(
            err.to_string(),
            r#"failed to decode tuple: invalid type: integer `1`, expected a string when decoding msgpack b"\x93\x01\x02\x03" into rust type (alloc::string::String, alloc::string::String)"#
        );

        let buf = ("hello", [1, 2, 3], "goodbye").to_tuple_buffer().unwrap();
        let err = <(String, (i32, String, i32), String)>::decode(buf.as_ref()).unwrap_err();
        assert_eq!(
            err.to_string(),
            r#"failed to decode tuple: invalid type: integer `2`, expected a string when decoding msgpack b"\x93\xa5hello\x93\x01\x02\x03\xa7goodbye" into rust type (alloc::string::String, (i32, alloc::string::String, i32), alloc::string::String)"#
        )
    }

    #[crate::test(tarantool = "crate")]
    fn key_def_extract_key() {
        let space = Space::builder(&crate::temp_space_name!())
            .field(("id", space::FieldType::Unsigned))
            .field(("not-key", space::FieldType::Array(space::TypedArray::Any)))
            .field(("s", space::FieldType::String))
            .field(("nested", space::FieldType::Any))
            .create()
            .unwrap();

        let index = space
            .index_builder("pk")
            .part("id")
            .part("s")
            .part(
                index::Part::<String>::field("nested")
                    .field_type(index::FieldType::Unsigned)
                    .path("[2].blabla"),
            )
            .create()
            .unwrap();

        let key_def = index
            .meta()
            .unwrap()
            .to_key_def(index::KeyDefOrder::Natural);

        let tuple = Tuple::new(&["foo"]).unwrap();
        let e = key_def.extract_key(&tuple).unwrap_err();
        assert_eq!(e.to_string(), "box error: KeyPartType: Supplied key type of part 0 does not match index part type: expected unsigned");

        let tuple = Tuple::new(&[1]).unwrap();
        let e = key_def.extract_key(&tuple).unwrap_err();
        // XXX: notice how this error message shows the 1-based index, but the
        // previous one showed the 0-based index. You can thank tarantool devs
        // for that.
        assert_eq!(
            e.to_string(),
            "box error: FieldMissing: Tuple field [3] required by space format is missing"
        );

        let tuple = Tuple::new(&(1, [1, 2, 3], "foo")).unwrap();
        let e = key_def.extract_key(&tuple).unwrap_err();
        assert_eq!(
            e.to_string(),
            "box error: FieldMissing: Tuple field [4][2].blabla required by space format is missing"
        );

        let raw_data = b"\x94\x69\x93\x01\x02\x03\xa3foo\x93\xc0\x81\xa6blabla\x42\x07"; // [0x69, [1, 2, 3], "foo", [null, {blabla: 0x42}, 7]]
        let tuple = Tuple::new(RawBytes::new(raw_data)).unwrap();
        let key = key_def.extract_key(&tuple).unwrap();
        assert_eq!(key.as_ref(), b"\x93\x69\xa3foo\x42"); // [0x69, "foo", 0x42]

        let raw_data = b"\x94\x13\xa9not-array\xa3bar\x92\xc0\x81\xa6blabla\x37"; // [0x13, "not-array", "bar", [null, {blabla: 0x37}]]

        // Even though the tuple doesn't actually satisfy the space's format,
        // the key def only know about the locations & types of the key parts,
        // so it doesn't care.
        let tuple = Tuple::new(RawBytes::new(raw_data)).unwrap();
        let key = key_def.extract_key(&tuple).unwrap();
        assert_eq!(key.as_ref(), b"\x93\x13\xa3bar\x37");

        // This tuple can't be inserted into the space.
        let e = space.insert(&tuple).unwrap_err();
        assert_eq!(e.to_string(), "box error: FieldType: Tuple field 2 (not-key) type does not match one required by operation: expected array, got string");
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    fn tuple_data() {
        // Check getting tuple data from a "runtime" tuple.
        let tuple = Tuple::new(&(69, "nice", [3, 2, 1])).unwrap();
        // \x93 -- array of length 3
        // \x45 -- number 0x45 == 69
        // \xa4nice -- string of length 4 "nice"
        // \x93\x03\x02\x01 -- array [3, 2, 1], do you see the pattern yet?
        assert_eq!(tuple.data(), b"\x93\x45\xa4nice\x93\x03\x02\x01");

        // Check getting tuple data from a memtx tuple stored in a space.
        let space = Space::builder(&crate::temp_space_name!())
            .field(("id", space::FieldType::Unsigned))
            .field(("name", space::FieldType::String))
            .create()
            .unwrap();

        space.index_builder("pk").create().unwrap();

        let tuple = space.insert(&(13, "37")).unwrap();
        assert_eq!(tuple.data(), b"\x92\x0d\xa237");
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    fn compare_tuples() {
        // \x92 -- array of length 2
        // \xa3foo, \xa3bar -- strings of length 3 "foo" & "bar" respectively
        let data = b"\x92\xa3foo\xa3bar";
        let tuple_1 = Tuple::try_from_slice(data).unwrap();

        // Tuples with the same underlying pointer are equal.
        let tuple_1_clone = tuple_1.clone();
        assert_eq!(tuple_1_clone.as_ptr(), tuple_1.as_ptr());
        assert_eq!(tuple_1_clone, tuple_1);

        // Tuple with same data but different underlying pointer (the slowest case).
        let tuple_1_equivalent = Tuple::try_from_slice(data).unwrap();
        assert_ne!(tuple_1_equivalent.as_ptr(), tuple_1.as_ptr());
        assert_eq!(tuple_1_equivalent, tuple_1);

        // Tuple with different data (optimized case for different length).
        // \x93 -- array of length 3
        // \x10, \x20, \x30 -- numbers 0x10, 0x20, 0x30 respectively
        let other_data = b"\x93\x10\x20\x30";
        let tuple_2 = Tuple::try_from_slice(other_data).unwrap();
        assert_ne!(data.len(), other_data.len());
        assert_ne!(tuple_1, tuple_2);

        // Tuple with different data (slow case for same length).
        // \x92 -- array of length 2
        // \xa3foo, \xa3baz -- strings of length 3 "foo" & "baz" respectively
        let other_data_same_len = b"\x92\xa3foo\xa3baz";
        assert_eq!(data.len(), other_data_same_len.len());
        let tuple_3 = Tuple::try_from_slice(other_data_same_len).unwrap();
        assert_ne!(tuple_2, tuple_3);
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    fn serialize_deserialize() {
        #[derive(Debug, serde::Serialize, serde::Deserialize)]
        struct Wrapper {
            #[serde(with = "serde_bytes")]
            tuple: Tuple,
        }

        // Serialize tuple to msgpack
        let data = rmp_serde::to_vec_named(&Wrapper {
            tuple: Tuple::new(&(0x77, "hello", 0x77)).unwrap(),
        })
        .unwrap();
        // \x81 -- mapping with 1 entry
        // \xa5tuple -- key "tuple"
        // \xc4\x09 -- header for string of binary data with length 9
        // \x93\x77\xa5hello\x77 -- this is the binary data payload
        assert_eq!(&data, b"\x81\xa5tuple\xc4\x09\x93\x77\xa5hello\x77");

        // Deserialize tuple from msgpack.
        // Task for the reader, decode this msgpack in your mind.
        let data = b"\x81\xa5tuple\xc4\x0c\x94\xa7numbers\x03\x01\x04";
        let w: Wrapper = rmp_serde::from_slice(data).unwrap();
        let s: &str = w.tuple.field(0).unwrap().unwrap();
        assert_eq!(s, "numbers");
        let n: i32 = w.tuple.field(1).unwrap().unwrap();
        assert_eq!(n, 3);
        let n: i32 = w.tuple.field(2).unwrap().unwrap();
        assert_eq!(n, 1);
        let n: i32 = w.tuple.field(3).unwrap().unwrap();
        assert_eq!(n, 4);

        // Fail to deserialize tuple from msgpack.
        let data = b"\x81\xa5tuple\xc4\x01\x45";
        let e = rmp_serde::from_slice::<Wrapper>(data).unwrap_err();
        assert_eq!(e.to_string(), "failed to encode tuple: invalid msgpack value (expected array, found Integer(PosInt(69)))");
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    fn rust_allocated_tuples() {
        let mut builder = TupleBuilder::rust_allocated();
        // Array of length 1
        builder.append(b"\x91");
        // Binary string with 1-bytes length = 0x10 (16)
        builder.append(b"\xc4\x10");
        builder.append(b"0123456789abcdef");
        let tuple = builder.into_tuple().unwrap();

        // Make sure all of the tuple APIs work with this tuple.
        assert_eq!(tuple.len(), 1);
        assert_eq!(tuple.bsize(), 19);
        assert_eq!(tuple.data(), b"\x91\xc4\x100123456789abcdef");
        assert_eq!(tuple.to_vec(), b"\x91\xc4\x100123456789abcdef");

        let (value,): (serde_bytes::ByteBuf,) = tuple.decode().unwrap();
        assert_eq!(value, b"0123456789abcdef");

        let value: &serde_bytes::Bytes = tuple.field(0).unwrap().unwrap();
        assert_eq!(value, b"0123456789abcdef");

        let mut iter = tuple.iter().unwrap();
        let value: &serde_bytes::Bytes = iter.next().unwrap().unwrap();
        assert_eq!(value, b"0123456789abcdef");
        assert_eq!(iter.next::<()>().unwrap(), None);

        #[rustfmt::skip]
        assert_eq!(tuple.format().as_ptr(), TupleFormat::with_rust_allocator().as_ptr());

        // Check error case
        let mut builder = TupleBuilder::rust_allocated();
        // String of length 1
        builder.append(b"\xa1!");
        let e = builder.into_tuple().unwrap_err();
        assert_eq!(e.to_string(), "failed to encode tuple: invalid msgpack value (expected array, found String(Utf8String { s: Ok(\"!\") }))");

        // Check that reserve also works
        let mut builder = TupleBuilder::rust_allocated();
        builder.reserve(4);
        builder.append(b"\x93");
        builder.append(b"\x01");
        builder.append(b"\x02");
        builder.append(b"\x03");
        let tuple = builder.into_tuple().unwrap();
        let value: (i32, i32, i32) = tuple.decode().unwrap();
        assert_eq!(value, (1, 2, 3));

        // Check that insufficient reserve also works
        let mut builder = TupleBuilder::rust_allocated();
        builder.reserve(0);
        builder.append(b"\x91");
        builder.append(b"\xa5");
        builder.append(b"hell");
        builder.append(b"o");
        let tuple = builder.into_tuple().unwrap();
        let (value,): (String,) = tuple.decode().unwrap();
        assert_eq!(value, "hello");

        // Check Write for TupleBuilder
        let mut builder = TupleBuilder::rust_allocated();
        rmp_serde::encode::write(&mut builder, &(1, "two", 3.14)).unwrap();
        let tuple = builder.into_tuple().unwrap();
        let value: (i32, String, f32) = tuple.decode().unwrap();
        assert_eq!(value, (1, "two".to_owned(), 3.14));
    }

    #[cfg(feature = "picodata")]
    #[crate::test(tarantool = "crate")]
    fn tuple_format_no_use_after_free() {
        let mut builder = TupleBuilder::rust_allocated();
        // Empty array
        builder.append(b"\x90");
        let tuple = builder.into_tuple().unwrap();

        let original_ref_count = unsafe { (*TupleFormat::with_rust_allocator().as_ptr()).refs };
        assert!(original_ref_count > 0);

        let f1 = tuple.format();

        // XXX: not sure if this is undefined behaviour or not, but we're
        // getting `.refs` from the same static immutable reference everytime, but the value changes.
        // Let's just hope rust thinks this is a different reference after each function call
        // (even though the pointer is definitely the same).
        let ref_count = unsafe { (*TupleFormat::with_rust_allocator().as_ptr()).refs };
        assert_eq!(ref_count, original_ref_count + 1);

        let f2 = tuple.format();

        let ref_count = unsafe { (*TupleFormat::with_rust_allocator().as_ptr()).refs };
        assert_eq!(ref_count, original_ref_count + 2);

        drop(f1);

        let ref_count = unsafe { (*TupleFormat::with_rust_allocator().as_ptr()).refs };
        assert_eq!(ref_count, original_ref_count + 1);

        drop(f2);

        let ref_count = unsafe { (*TupleFormat::with_rust_allocator().as_ptr()).refs };
        assert_eq!(ref_count, original_ref_count);
    }
}
