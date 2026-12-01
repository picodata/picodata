use crate::config::SbroadType;
use crate::pico_service::pico_service_password;
use crate::schema::{ADMIN_ID, PICO_SERVICE_USER_NAME};
use crate::traft::error::Error;
use ::sql::ir::value::{EncodedValue, Value};
use std::any::{Any, TypeId};
use std::cell::Cell;
use std::mem::replace;
use std::panic::Location;
use std::path::Path;
use std::time::Duration;
use tarantool::fiber::NoYieldsGuard;
use tarantool::network::Config;
use tarantool::session::{self, UserId};

pub mod define_smolstr_newtype;
pub mod define_str_enum;

pub const INFINITY: Duration = Duration::from_secs(30 * 365 * 24 * 60 * 60);

/// Converts `secs` to `Duration`. If `secs` is negative, it's clamped to zero.
/// If `secs` overflows the `Duration` it's clamped to [`INFINITY`].
///
/// Panics if `secs` is NaN.
#[inline(always)]
pub fn duration_from_secs_f64_clamped(secs: f64) -> Duration {
    if secs <= 0.0 {
        Duration::ZERO
    } else if secs.is_nan() {
        panic!("attempt to construct a Duration from NaN of seconds");
    } else if let Ok(d) = Duration::try_from_secs_f64(secs) {
        d
    } else {
        INFINITY
    }
}

////////////////////////////////////////////////////////////////////////////////
// macros
////////////////////////////////////////////////////////////////////////////////

#[macro_export]
macro_rules! unwrap_some_or {
    ($o:expr, $($else:tt)+) => {
        match $o {
            Some(v) => v,
            None => $($else)+,
        }
    }
}

#[macro_export]
macro_rules! unwrap_ok_or {
    ($o:expr, $err:pat => $($else:tt)+) => {
        match $o {
            Ok(v) => v,
            $err => $($else)+,
        }
    }
}

#[macro_export]
macro_rules! warn_or_panic {
    ($($arg:tt)*) => {{
        $crate::tlog!(Warning, $($arg)*);
        if cfg!(debug_assertions) {
            panic!($($arg)*);
        }
    }};
}

/// Like [`eprintln!`], but uses a [`std::io::LineWriter`] to buffer each line and
/// guarantee one `write(2)` syscall per line. This prevents interleaving with
/// concurrent writers on the same stderr fd (e.g. the `tee` child spawned by the
/// Tarantool log destination `"|tee -a FILE >&2"` which writes to the same fd
/// concurrently). Plain `eprintln!` with a multi-segment format string makes one
/// `write(2)` call per segment, so the tee child can split the output across
/// separate lines.
#[macro_export]
macro_rules! eprintln_buffered {
    ($($arg:tt)*) => {{
        use ::std::io::Write as _;
        let mut writer = ::std::io::LineWriter::new(::std::io::stderr().lock());
        let _ = ::std::writeln!(writer, $($arg)*);
    }};
}

#[macro_export]
macro_rules! error_or_panic {
    ($($arg:tt)*) => {{
        $crate::tlog_ratelimited!(Error, $($arg)*);
        if cfg!(debug_assertions) {
            panic!($($arg)*);
        }
    }};
}

#[macro_export]
macro_rules! stringify_debug {
    ($t:ty) => {{
        fn _check_debug<T: std::fmt::Debug>() {}
        _check_debug::<$t>();
        ::std::stringify!($t)
    }};
}

////////////////////////////////////////////////////////////////////////////////
/// A wrapper around `String` that garantees the string is uppercase by
/// converting it to uppercase (if needed) on construction.
// TODO: this is too much boilerplate for such a simple feature. We should
// simplify and get rid of this struct, just use `String`, make sure it's
// uppercase after we get it from the user (arguments, config, env, etc.)
// and sprinkle `debug_assert` in places where it matters (when comparing values)
#[derive(Default, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Clone, serde::Serialize)]
pub struct Uppercase(String);

impl<'de> serde::Deserialize<'de> for Uppercase {
    fn deserialize<D>(de: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Ok(String::deserialize(de)?.into())
    }
}

impl<L: ::tarantool::tlua::AsLua> ::tarantool::tlua::Push<L> for Uppercase {
    type Err = ::tarantool::tlua::Void;

    fn push_to_lua(&self, lua: L) -> Result<tarantool::tlua::PushGuard<L>, (Self::Err, L)> {
        self.0.push_to_lua(lua)
    }
}

impl<L: ::tarantool::tlua::AsLua> ::tarantool::tlua::PushOne<L> for Uppercase {}

impl<L: ::tarantool::tlua::AsLua> ::tarantool::tlua::PushInto<L> for Uppercase {
    type Err = ::tarantool::tlua::Void;

    fn push_into_lua(self, lua: L) -> Result<tarantool::tlua::PushGuard<L>, (Self::Err, L)> {
        self.0.push_into_lua(lua)
    }
}

impl<L: ::tarantool::tlua::AsLua> ::tarantool::tlua::PushOneInto<L> for Uppercase {}

impl<L: ::tarantool::tlua::AsLua> ::tarantool::tlua::LuaRead<L> for Uppercase {
    fn lua_read_at_position(
        lua: L,
        index: std::num::NonZeroI32,
    ) -> ::tarantool::tlua::ReadResult<Self, L> {
        Ok(String::lua_read_at_position(lua, index)?.into())
    }
}

impl From<String> for Uppercase {
    fn from(s: String) -> Self {
        if s.chars().all(char::is_uppercase) {
            Self(s)
        } else {
            Self(s.to_uppercase())
        }
    }
}

impl From<&str> for Uppercase {
    fn from(s: &str) -> Self {
        Self(s.to_uppercase())
    }
}

impl From<Uppercase> for String {
    fn from(u: Uppercase) -> Self {
        u.0
    }
}

impl std::ops::Deref for Uppercase {
    type Target = String;

    fn deref(&self) -> &String {
        &self.0
    }
}

impl std::fmt::Display for Uppercase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::borrow::Borrow<str> for Uppercase {
    fn borrow(&self) -> &str {
        &self.0
    }
}

////////////////////////////////////////////////////////////////////////////////
// test_rng_seed
////////////////////////////////////////////////////////////////////////////////

/// Returns the seed for the seeded pseudo-random number generator for use in
/// tests. **DO NOT USE IN PRODUCTION CODE**.
///
/// If the `PICODATA_TEST_SEED` env is set it's value will be returned, which is
/// useful to reproduce test failures.
pub fn test_rng_seed() -> u64 {
    if let Some(seed) = get_env("PICODATA_TEST_SEED") {
        crate::tlog!(Info, "test_rng_seed: seed={seed} (env PICODATA_TEST_SEED)");
        return seed;
    }

    let time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock is not before the unix epoch");

    // Number of micro seconds since UNIX epoch
    let seed = (time.as_secs_f64() * 1_000_000.0) as u64;

    crate::tlog!(Info, "test_rng_seed: seed={seed}");

    seed
}

/// Get's the value of `name` environment variable and converts it to `T`.
/// Returns `None` if variable is not set.
///
/// # Panicking
///
/// Panics if the value fails to convert to the expected type.
///
/// This function is mainly for use in test.
pub fn get_env<T: std::str::FromStr>(name: &str) -> Option<T> {
    let v = std::env::var(name).ok()?;
    let Ok(v) = v.parse() else {
        panic!(
            "Failed to parse {name}: expected a {}, got '{v}'",
            std::any::type_name::<T>()
        );
    };
    Some(v)
}

////////////////////////////////////////////////////////////////////////////////
/// Compare string literals at compile time.
#[allow(dead_code)] // suppress the warning since it's only used at compile time
pub const fn str_eq(lhs: &str, rhs: &str) -> bool {
    let lhs = lhs.as_bytes();
    let rhs = rhs.as_bytes();
    if lhs.len() != rhs.len() {
        return false;
    }
    let mut i = 0;
    loop {
        if i == lhs.len() {
            return true;
        }
        if lhs[i] != rhs[i] {
            return false;
        }
        i += 1;
    }
}

////////////////////////////////////////////////////////////////////////////////
/// Return terminal screen size in rows, columns.
pub fn screen_size() -> (i32, i32) {
    let mut rows = std::mem::MaybeUninit::uninit();
    let mut cols = std::mem::MaybeUninit::uninit();
    unsafe {
        rl_get_screen_size(rows.as_mut_ptr(), cols.as_mut_ptr());
        return (rows.assume_init() as _, cols.assume_init() as _);
    }

    use std::os::raw::c_int;
    extern "C" {
        pub fn rl_get_screen_size(rows: *mut c_int, cols: *mut c_int);
    }
}

////////////////////////////////////////////////////////////////////////////////
/// An extention for [`std::any::Any`] that includes a `type_name` method for
/// getting the type name from a `dyn AnyWithTypeName`.
pub trait AnyWithTypeName: Any {
    fn type_name(&self) -> &'static str;

    fn into_box_dyn_any(self) -> Box<dyn AnyWithTypeName>
    where
        Self: Sized,
    {
        Box::new(self)
    }
}

impl<T: Any> AnyWithTypeName for T {
    #[inline]
    fn type_name(&self) -> &'static str {
        std::any::type_name::<T>()
    }
}

#[inline]
pub fn downcast<T: 'static>(any: Box<dyn AnyWithTypeName>) -> Result<T, Error> {
    if TypeId::of::<T>() != (*any).type_id() {
        return Err(Error::DowncastError {
            expected: std::any::type_name::<T>(),
            actual: (*any).type_name(),
        });
    }

    unsafe {
        let raw: *mut dyn AnyWithTypeName = Box::into_raw(any);
        Ok(*Box::from_raw(raw as *mut T))
    }
}

////////////////////////////////////////////////////////////////////////////////
/// A helper struct for displaying transitions between 2 values.
pub struct Transition<T, U> {
    pub from: T,
    pub to: U,
}

impl<T, U> std::fmt::Display for Transition<T, U>
where
    T: std::fmt::Display,
    U: std::fmt::Display,
    T: PartialEq<U>,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.from == self.to {
            write!(f, "{}", self.to)
        } else {
            write!(f, "{} -> {}", self.from, self.to)
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// PrettyDuration
////////////////////////////////////////////////////////////////////////////////

/// A helper struct for displaying durations in a more human friendly way. Will
/// only show at most one decimal after the comma.
pub struct PrettyDuration(pub Duration);
impl std::fmt::Display for PrettyDuration {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{:.1?}", self.0)
    }
}

////////////////////////////////////////////////////////////////////////////////
/// Returns a unix socket uri from the given file path.
///
/// Non-absolute paths are prepended with `./`.
///
/// Returns and error in case validation using lua `uri` module fails.
pub fn validate_and_complete_unix_socket_path(
    socket_path: impl AsRef<Path>,
) -> Result<String, Error> {
    let l = ::tarantool::lua_state();
    let path = socket_path.as_ref();
    let path_str = path.to_str().ok_or_else(|| {
        Error::other(format!(
            "socket_path {} is not encoded in UTF-8",
            socket_path.as_ref().to_string_lossy()
        ))
    })?;
    let path_str = if path.is_absolute() {
        format!("unix/:{path_str}")
    } else {
        format!("unix/:./{path_str}")
    };

    // Check that Lua can correctly parse the unix socket path
    l.exec_with(
        "local u = require('uri').parse(...); assert(u and u.unix)",
        &path_str,
    )
    .map_err(|_| Error::other(format!("invalid socket path: {}", path.display())))?;

    Ok(path_str)
}

////////////////////////////////////////////////////////////////////////////////
// IsSameType
////////////////////////////////////////////////////////////////////////////////

pub trait IsSameType<L, R> {
    type Void;
}

impl<T> IsSameType<T, T> for T {
    type Void = ();
}

#[allow(unused)]
pub type CheckIsSameType<L, R> = <L as IsSameType<L, R>>::Void;

////////////////////////////////////////////////////////////////////////////////
// NoYieldsRefCell
////////////////////////////////////////////////////////////////////////////////

/// A `RefCell` wrapper which also enforces that the wrapped value is never
/// borrowed across fiber yields.
#[derive(Debug)]
pub struct NoYieldsRefCell<T> {
    inner: std::cell::RefCell<T>,
    loc: Cell<&'static Location<'static>>,
}

impl<T> Default for NoYieldsRefCell<T>
where
    T: Default,
{
    #[inline(always)]
    #[track_caller]
    fn default() -> Self {
        Self {
            inner: Default::default(),
            loc: Cell::new(Location::caller()),
        }
    }
}

impl<T> NoYieldsRefCell<T> {
    #[inline(always)]
    #[track_caller]
    pub fn new(inner: T) -> Self {
        Self {
            inner: std::cell::RefCell::new(inner),
            loc: Cell::new(Location::caller()),
        }
    }

    #[inline(always)]
    #[track_caller]
    pub fn borrow(&self) -> NoYieldsRef<'_, T> {
        self.loc.set(Location::caller());
        let inner = self.inner.borrow();
        let guard =
            NoYieldsGuard::with_message("yield detected while NoYieldsRefCell was borrowed");
        NoYieldsRef { inner, guard }
    }

    #[inline(always)]
    #[track_caller]
    pub fn borrow_mut(&self) -> NoYieldsRefMut<'_, T> {
        let Ok(inner) = self.inner.try_borrow_mut() else {
            panic!("already borrowed at {}", self.loc.get());
        };
        self.loc.set(Location::caller());
        let guard =
            NoYieldsGuard::with_message("yield detected while NoYieldsRefCell was borrowed");
        NoYieldsRefMut { inner, guard }
    }

    #[inline]
    #[track_caller]
    pub fn with<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&T) -> R,
        R: 'static,
    {
        f(&*self.borrow())
    }

    #[inline]
    #[track_caller]
    pub fn with_mut<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&mut T) -> R,
        R: 'static,
    {
        f(&mut *self.borrow_mut())
    }
}

pub struct NoYieldsRef<'a, T> {
    inner: std::cell::Ref<'a, T>,
    /// This is only needed for it's `Drop` implementation.
    #[allow(unused)]
    guard: NoYieldsGuard,
}

impl<T> std::ops::Deref for NoYieldsRef<'_, T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

pub struct NoYieldsRefMut<'a, T> {
    inner: std::cell::RefMut<'a, T>,
    /// This is only needed for it's `Drop` implementation.
    #[allow(unused)]
    guard: NoYieldsGuard,
}

impl<T> std::ops::Deref for NoYieldsRefMut<'_, T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<T> std::ops::DerefMut for NoYieldsRefMut<'_, T> {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

////////////////////////////////////////////////////////////////////////////////
// DebugDiff
////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct DebugDiff<'a, T>(pub &'a T, pub &'a T);

impl<T> std::fmt::Display for DebugDiff<'_, T>
where
    T: std::fmt::Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let old_text = format!("{:#?}", self.0);
        let new_text = format!("{:#?}", self.1);
        let diff = diff::lines(&old_text, &new_text);

        for a in diff {
            match a {
                diff::Result::Left(l) => writeln!(f, "\x1b[31m-{l}\x1b[0m")?,
                diff::Result::Both(a, _) => writeln!(f, " {a}")?,
                diff::Result::Right(r) => writeln!(f, "\x1b[32m+{r}\x1b[0m")?,
            }
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////
// ScopeGuard
////////////////////////////////////////////////////////////////////////////////
// TODO: this one is copied from tarantool-module, it should instead be export from there

#[derive(Debug)]
#[must_use = "The callback is invoked when the `ScopeGuard` is dropped"]
pub struct ScopeGuard<F>
where
    F: FnOnce(),
{
    cb: Option<F>,
}

impl<F> Drop for ScopeGuard<F>
where
    F: FnOnce(),
{
    #[inline(always)]
    fn drop(&mut self) {
        if let Some(cb) = self.cb.take() {
            cb()
        }
    }
}

#[inline(always)]
pub fn on_scope_exit<F>(cb: F) -> ScopeGuard<F>
where
    F: FnOnce(),
{
    ScopeGuard { cb: Some(cb) }
}

////////////////////////////////////////////////////////////////////////////////
// Lexer
////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Default, PartialEq, Eq)]
pub enum QuoteEscapingStyle {
    /// "quote\"in string"for 'single\'quote'
    #[default]
    Backslash,
    /// 'this is a '' single quote'
    DoubleSingleQuote,
}

pub struct Lexer<'a> {
    input: &'a str,
    utf8_stream: std::iter::Peekable<std::str::CharIndices<'a>>,
    last_token: Option<TokenInfo<'a>>,
    last_token_was_peeked: bool,
    quote_escaping_style: QuoteEscapingStyle,
    pub token_counter: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TokenInfo<'a> {
    pub text: &'a str,
    pub start: usize,
    pub end: usize,
    pub utf8_count: usize,
}

impl<'a> Lexer<'a> {
    #[inline(always)]
    pub fn new(input: &'a str) -> Self {
        Self {
            utf8_stream: input.char_indices().peekable(),
            input,
            last_token: None,
            last_token_was_peeked: false,
            quote_escaping_style: QuoteEscapingStyle::Backslash,
            token_counter: 0,
        }
    }

    #[inline(always)]
    pub fn set_quote_escaping_style(&mut self, quote_escaping_style: QuoteEscapingStyle) {
        self.quote_escaping_style = quote_escaping_style;
    }

    #[inline(always)]
    pub fn peek_token(&mut self) -> Option<&TokenInfo<'a>> {
        if !self.last_token_was_peeked {
            self.next_token();
            self.last_token_was_peeked = true;
        }
        self.last_token.as_ref()
    }

    pub fn next_token(&mut self) -> Option<&TokenInfo<'a>> {
        if self.last_token_was_peeked {
            self.last_token_was_peeked = false;
            return self.last_token.as_ref();
        }

        // skip leading whitespace
        while let Some(&(_, c)) = self.utf8_stream.peek() {
            if !c.is_whitespace() {
                break;
            }
            _ = self.utf8_stream.next();
        }

        let Some((i, c)) = self.utf8_stream.next() else {
            self.last_token = None;
            return None;
        };

        let start = i;
        let mut utf8_count = 1;

        match c {
            c if is_alphanumeric_or_underscore(c) => {
                while let Some(&(i, c)) = self.utf8_stream.peek() {
                    if !is_alphanumeric_or_underscore(c) {
                        return Some(self.update_last_token(start, i, utf8_count));
                    }
                    utf8_count += 1;
                    _ = self.utf8_stream.next().expect("peek returned Some");
                }
                // in case stream ended, fall through to handled it at the end
            }
            '"' | '\'' if self.quote_escaping_style == QuoteEscapingStyle::Backslash => {
                let openning_quote = c;
                while let Some((i, c)) = self.utf8_stream.next() {
                    utf8_count += 1;
                    if c == '\\' {
                        // next character is escaped, so always added to the token
                        if self.utf8_stream.next().is_some() {
                            utf8_count += 1;
                        } else {
                            // end of input
                        }
                    } else if c == openning_quote {
                        let end = i + c.len_utf8();
                        return Some(self.update_last_token(start, end, utf8_count));
                    }
                }
                // in case stream ended, fall through to handled it at the end
            }
            '\'' if self.quote_escaping_style == QuoteEscapingStyle::DoubleSingleQuote => {
                while let Some((i, c)) = self.utf8_stream.next() {
                    utf8_count += 1;
                    if c == '\'' {
                        if let Some((_, '\'')) = self.utf8_stream.peek() {
                            // an escaped single quote character
                            utf8_count += 1;
                            _ = self.utf8_stream.next().expect("peek returned Some");
                        } else {
                            // not a quote or input ended => string literal ended
                            let end = i + c.len_utf8();
                            return Some(self.update_last_token(start, end, utf8_count));
                        }
                    }
                }
                // in case stream ended, fall through to handled it at the end
            }
            _ => { /* a single character token, handled bellow */ }
        }

        let end = if let Some(&(i, _)) = self.utf8_stream.peek() {
            i
        } else {
            self.input.len()
        };
        return Some(self.update_last_token(start, end, utf8_count));
    }

    #[inline(always)]
    fn update_last_token(&mut self, start: usize, end: usize, utf8_count: usize) -> &TokenInfo<'a> {
        self.token_counter += 1;
        self.last_token.insert(TokenInfo {
            text: &self.input[start..end],
            start,
            end,
            utf8_count,
        })
    }
}

#[inline(always)]
fn is_alphanumeric_or_underscore(c: char) -> bool {
    c == '_' || c.is_alphanumeric()
}

////////////////////////////////////////////////////////////////////////////////
// ...
////////////////////////////////////////////////////////////////////////////////

#[inline(always)]
pub fn file_exists(path: impl AsRef<Path>) -> bool {
    std::fs::metadata(path).is_ok()
}

#[inline]
pub(crate) fn effective_user_id() -> UserId {
    session::euid().expect("infallible in picodata")
}

/// Switch to the admin user for the duration of `f`, like
/// [`tarantool::session::with_su`], but panic instead of returning an
/// error.
///
/// The switch fails only when box is not configured or the admin user
/// is missing from the user cache. Every caller runs on a bootstrapped
/// instance, where admin always exists, so a failure means the
/// instance state is broken.
///
/// Use [`tarantool::session::with_su`] instead at the boundaries of the
/// public API, where a failed switch must be reported to the caller
/// rather than abort the instance; this helper is for internal paths,
/// where the elevation is an implementation detail.
pub(crate) fn with_su_admin<T>(f: impl FnOnce() -> T) -> T {
    session::with_su(ADMIN_ID, f).unwrap_or_else(|e| panic!("failed to switch to admin: {e}"))
}

#[cfg(test)]
use tarantool::space::Field;

#[cfg(test)]
#[track_caller]
pub fn check_tuple_matches_format(tuple: &[u8], format: &[Field], what_to_fix: &str) {
    use tarantool::space::FieldType;
    use tarantool::tuple::Decode;

    let value = rmpv::Value::decode(tuple).unwrap();
    let fields = value.as_array().unwrap();
    assert_eq!(
        fields.len(),
        format.len(),
        "don't forget to update {what_to_fix}!"
    );

    for i in 0..fields.len() {
        let field = &fields[i];
        let field_type = &format[i].field_type;
        let field_name = &format[i].name;
        let ok = match field_type {
            FieldType::Any => true,
            FieldType::Unsigned => field.is_u64(),
            FieldType::String => field.is_str(),
            FieldType::Double => field.is_f32() || field.is_f64(),
            FieldType::Integer => field.is_i64(),
            FieldType::Boolean => field.is_bool(),
            FieldType::Varbinary => todo!(),
            FieldType::Decimal | FieldType::Uuid | FieldType::Datetime | FieldType::Interval => {
                field.is_ext()
            }
            FieldType::Array(_) => field.is_array(),
            FieldType::Map => field.is_map(),
            FieldType::Json => field.is_ext(),
            FieldType::Number | FieldType::Scalar => unreachable!(),
        };
        if !ok {
            panic!("expected field '{field_name}' to be {field_type:?}, but got {field:?}");
        }
    }
}

/// Attempts to cast and encode a Value into a specified SbroadType.
///
/// This is an extended version of a similar function from sbroad that performs additional
/// validation for unsigned types, since `Unsigned` isn't in Sbroad types anymore. The function
/// checks if the value matches the target type
/// and performs necessary conversions where applicable.
///
/// For unsigned types (SbroadType::Unsigned), additional validation is performed:
/// - For Decimal, Double, Integer values: checks if non-negative
///
/// Returns:
/// - Some(EncodedValue) if the value matches or can be safely converted to the target type
/// - None if:
///   - The value is Null
///   - The value cannot be converted to the target type
///   - For unsigned types, if the value is negative
///
/// Note: It's the caller's responsibility to handle the None case appropriately (e.g. by
/// returning pretty error to the user).
pub fn cast_and_encode<'a>(value: &'a Value, column_type: &SbroadType) -> Option<EncodedValue<'a>> {
    if matches!(value, Value::Null) {
        return None;
    }

    match (column_type, value) {
        (SbroadType::Any, value) => return Some(value.into()),
        (SbroadType::Boolean, Value::Boolean(_)) => return Some(value.into()),
        (SbroadType::Datetime, Value::Datetime(_)) => return Some(value.into()),
        (SbroadType::Decimal, Value::Decimal(_)) => return Some(value.into()),
        (SbroadType::Double, Value::Double(_)) => return Some(value.into()),
        (SbroadType::Integer, Value::Integer(_)) => return Some(value.into()),
        (SbroadType::String, Value::String(_)) => return Some(value.into()),
        (SbroadType::Uuid, Value::Uuid(_)) => return Some(value.into()),
        // Manually check for non-negativeness of underlying value if possible.
        (SbroadType::Unsigned, Value::Decimal(decimal)) => {
            // Return None in case of bad value, otherwise try to cast.
            let _ = decimal.to_i64().filter(|x| *x >= 0)?;
        }
        (SbroadType::Unsigned, Value::Double(double)) => {
            if double.value < 0.0 {
                return None;
            }
        }
        (SbroadType::Unsigned, Value::Integer(integer)) => {
            if *integer < 0 {
                return None;
            }

            // Cast is unnecessary since upper bound already checked by sbroad
            // and lower checked above.
            return Some(value.into());
        }
        _ => (),
    }

    value.clone().cast(column_type.into()).map(Into::into).ok()
}

// TODO: this should be in sbroad
pub fn check_msgpack_matches_type(
    msgpack: &[u8],
    expected_type: SbroadType,
) -> crate::traft::Result<()> {
    use rmp::Marker;

    let mut cursor = msgpack;
    let marker = rmp::decode::read_marker(&mut cursor).map_err(|e|
        // XXX: here format the error using Debug because rmp doesn't implement Display for the error type.
        // This is very bad. You should always implement Display for error types and format them using Display, not Debug!
        Error::other(format!("{e:?}")))?;
    let ok = match expected_type {
        SbroadType::Array(_) => is_array(marker),
        SbroadType::Any => true,
        SbroadType::Boolean => matches!(marker, Marker::True | Marker::False),
        SbroadType::Integer => is_int(marker),
        SbroadType::Unsigned => is_uint(marker),
        SbroadType::Double => is_int(marker) || is_float(marker),
        SbroadType::Decimal => {
            is_ext(msgpack, tarantool::ffi::decimal::MP_DECIMAL)
                || is_int(marker)
                || is_float(marker)
        }
        SbroadType::String => is_str(marker) || is_bin(marker),
        SbroadType::Uuid => is_ext(msgpack, tarantool::ffi::uuid::MP_UUID),
        SbroadType::Datetime => is_ext(msgpack, tarantool::ffi::datetime::MP_DATETIME),
        SbroadType::Json => is_ext(msgpack, tarantool::ffi::json::MP_JSON),
    };

    if !ok {
        return Err(Error::other(format!(
            "invalid type: expected {expected_type}, got {}",
            mp_type_name(marker),
        )));
    }

    return Ok(());

    #[inline(always)]
    fn is_array(marker: Marker) -> bool {
        matches!(
            marker,
            Marker::FixArray { .. } | Marker::Array16 | Marker::Array32
        )
    }

    #[inline(always)]
    fn is_ext(msgpack: &[u8], typeid: i8) -> bool {
        let Ok(meta) = rmp::decode::read_ext_meta(&mut &*msgpack) else {
            return false;
        };
        meta.typeid == typeid
    }

    #[inline(always)]
    fn is_int(marker: Marker) -> bool {
        matches!(
            marker,
            Marker::FixPos { .. }
                | Marker::FixNeg { .. }
                | Marker::U8
                | Marker::U16
                | Marker::U32
                | Marker::U64
                | Marker::I8
                | Marker::I16
                | Marker::I32
                | Marker::I64
        )
    }

    #[inline(always)]
    fn is_uint(marker: Marker) -> bool {
        matches!(
            marker,
            Marker::FixPos { .. } | Marker::U8 | Marker::U16 | Marker::U32 | Marker::U64
        )
    }

    #[inline(always)]
    fn is_float(marker: Marker) -> bool {
        matches!(marker, Marker::F32 | Marker::F64)
    }

    #[inline(always)]
    fn is_str(marker: Marker) -> bool {
        matches!(
            marker,
            Marker::FixStr { .. } | Marker::Str8 | Marker::Str16 | Marker::Str32
        )
    }

    #[inline(always)]
    fn is_bin(marker: Marker) -> bool {
        matches!(marker, Marker::Bin8 | Marker::Bin16 | Marker::Bin32)
    }

    #[rustfmt::skip]
    fn mp_type_name(marker: Marker) -> &'static str {
        match marker {
            Marker::Null => "null",
            Marker::True | Marker::False => "boolean",
            Marker::FixPos { .. }
            | Marker::U8
            | Marker::U16
            | Marker::U32
            | Marker::U64 => "unsigned",
            Marker::FixNeg { .. }
            | Marker::I8
            | Marker::I16
            | Marker::I32
            | Marker::I64 => "integer",
            Marker::F32 | Marker::F64 => "double",
            Marker::FixStr { .. }
            | Marker::Str8
            | Marker::Str16
            | Marker::Str32 => "string",
            Marker::Bin8
            | Marker::Bin16
            | Marker::Bin32 => "binary",
            Marker::FixArray { .. }
            | Marker::Array16
            | Marker::Array32 => "array",
            Marker::FixMap { .. }
            | Marker::Map16
            | Marker::Map32 => "map",
            Marker::FixExt1
            | Marker::FixExt2
            | Marker::FixExt4
            | Marker::FixExt8
            | Marker::FixExt16
            | Marker::Ext8
            | Marker::Ext16
            | Marker::Ext32 => "msgpack extension",
            Marker::Reserved => "<reserved>",
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// msgpack extensions as json
////////////////////////////////////////////////////////////////////////////////

/// How a tarantool msgpack extension value is written into json.
enum MpExtAsJson {
    /// Written as a json number. Json numbers technically can carry arbitrary
    /// precision, so every digit is written directly, same as postgres does for a numeric:
    ///
    /// ```text
    /// postgres=# SELECT to_json(0.001::numeric);
    /// 0.001
    /// ```
    Number(String),
    /// Written as a json string, because json has no standard type to represent the value.
    Text(String),
}

impl MpExtAsJson {
    #[inline(always)]
    fn into_inner(self) -> String {
        match self {
            Self::Number(text) | Self::Text(text) => text,
        }
    }
}

/// Render a tarantool msgpack extension value into json taking Postgres semantics into account.
///
/// Returns `None` if the extension type is unknown, or if the payload
/// is malformed. Callers are expected to fall back to the original value in that
/// case, so we give original payload for possible troubleshooting - see [`MpValueAsJson`].
fn mp_ext_to_json(tag: i8, data: &[u8]) -> Option<MpExtAsJson> {
    use tarantool::ffi;
    use tarantool::msgpack::ExtStruct;
    use time::format_description::well_known::Rfc3339;

    let ext = ExtStruct::new(tag, data);
    match tag {
        ffi::decimal::MP_DECIMAL => tarantool::decimal::Decimal::try_from(ext)
            .ok()
            .map(|v| MpExtAsJson::Number(decimal_to_json(v))),
        ffi::uuid::MP_UUID => tarantool::uuid::Uuid::try_from(ext)
            .ok()
            .map(|v| MpExtAsJson::Text(v.to_string())),
        ffi::datetime::MP_DATETIME => tarantool::datetime::Datetime::try_from(ext)
            .ok()
            // Note: rfc3339, same as tarantool's own datetime tostring.
            // Postgres renders a timestamptz inside json in a similar way.
            // It writes zero offset as `+00:00` instead of `Z`, but both conform to the rfc:
            //     postgres=# SELECT to_json(TIMESTAMPTZ '2024-01-02 03:04:05+00');
            //     "2024-01-02T03:04:05+00:00"
            .and_then(|v| v.into_inner().format(&Rfc3339).ok())
            .map(MpExtAsJson::Text),
        _ => None,
    }
}

/// Convert tarantool `Decimal` to a valid json text representation.
///
/// Note: tarantool's text of a decimal is already a valid json number, with one
/// exception. Tarantool prints decimals without an exponent, so a zero with a
/// positive exponent, `1e5 * 0`, comes out as `000000`, and json forbids
/// leading zeros. NaN and infinity, which are not supported by the json standard
/// can't occur because tarantool restricts that. A zero is written the same way
/// as in postgres, keeping its fractional digits and dropping its sign:
///
/// ```text
/// postgres=# SELECT to_json('1e5'::numeric * 0);  -- 0
/// postgres=# SELECT to_json('-0e3'::numeric);     -- 0
/// postgres=# SELECT to_json('0.00'::numeric);     -- 0.00
/// ```
fn decimal_to_json(v: tarantool::decimal::Decimal) -> String {
    if v != tarantool::decimal::Decimal::zero() {
        return v.to_string();
    }
    match v.scale() {
        0 => "0".into(),
        scale => format!("0.{}", "0".repeat(scale as usize)),
    }
}

/// Serializes an [`rmpv::Value`] similar to `serde_json`, except that tarantool
/// extension values are rendered the way postgres renders the matching type
/// inside json - a decimal as a number, a uuid or a datetime as a string -
/// instead of rmpv's raw `[tag, [bytes]]` fallback. An extension used as a map
/// key is always written as a string, since json keys are always strings, see
/// `MpKeyAsJson`.
///
/// Extension types we don't know about keep the `[tag, [bytes]]` form, to allow
/// troubleshooting which would be difficult if we swallowed the data.
#[derive(Debug)]
pub struct MpValueAsJson<'a>(pub &'a rmpv::Value);

impl serde::Serialize for MpValueAsJson<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use rmpv::Value;
        use serde::ser::{SerializeMap, SerializeSeq};
        use serde_json::value::RawValue;

        match self.0 {
            Value::Array(items) => {
                let mut seq = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    seq.serialize_element(&Self(item))?;
                }
                seq.end()
            }
            Value::Map(entries) => {
                let mut map = serializer.serialize_map(Some(entries.len()))?;
                for (key, value) in entries {
                    map.serialize_entry(&MpKeyAsJson(key), &Self(value))?;
                }
                map.end()
            }
            Value::Ext(tag, data) => match mp_ext_to_json(*tag, data) {
                // `RawValue` writes the digits as is, keeping all 38 significant
                // digits a tarantool decimal supports.
                Some(MpExtAsJson::Number(text)) => match RawValue::from_string(text) {
                    Ok(number) => number.serialize(serializer),
                    // Unreachable, see the note in `decimal_to_json`. In case of a failure write
                    // the raw `[tag, [bytes]]` form instead of failing to serialize the whole value.
                    Err(e) => {
                        crate::warn_or_panic!("decimal {data:?} is not a valid json number: {e}");
                        self.0.serialize(serializer)
                    }
                },
                Some(MpExtAsJson::Text(text)) => serializer.serialize_str(&text),
                None => self.0.serialize(serializer),
            },
            // Everything else is serialized by rmpv itself, so that string
            // escaping, number formatting & error handling stay exactly the same.
            other => other.serialize(serializer),
        }
    }
}

/// Serializes a map key the way [`MpValueAsJson`] serializes a value, except
/// that an extension is always written as a string, since json keys are always
/// strings. A decimal key is quoted the way postgres quotes a numeric one:
///
/// ```text
/// postgres=# SELECT json_build_object(1.5::numeric, 'x');
/// {"1.5" : "x"}
/// ```
pub(crate) struct MpKeyAsJson<'a>(pub &'a rmpv::Value);

impl serde::Serialize for MpKeyAsJson<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            rmpv::Value::Ext(tag, data) => match mp_ext_to_json(*tag, data) {
                Some(json) => serializer.serialize_str(&json.into_inner()),
                // An unknown or malformed extension keeps its raw `[tag, [bytes]]`
                // form, but as a string, since serde_json rejects any other key.
                None => {
                    let raw = serde_json::to_string(self.0).map_err(serde::ser::Error::custom)?;
                    serializer.serialize_str(&raw)
                }
            },
            key => MpValueAsJson(key).serialize(serializer),
        }
    }
}

/// Connection config for inter-instance communication
/// via `pico_service` user with `ChapSha1` auth method.
pub fn relay_connection_config() -> Config {
    let mut config = Config::default();
    config.auth_method = tarantool::auth::AuthMethod::ChapSha1;
    config.creds = Some((
        PICO_SERVICE_USER_NAME.into(),
        pico_service_password().into(),
    ));
    // If local iproto cluster uuid is known, pass it via IPROTO_ID.
    {
        use ::tarantool::ffi::uuid::tt_uuid;
        unsafe extern "C" {
            fn iproto_get_cluster_uuid() -> *const tt_uuid;
        }
        // SAFETY: FFI returns pointer to global `tt_uuid`; not dereferenced here.
        let ptr = unsafe { iproto_get_cluster_uuid() };
        if !ptr.is_null() {
            // SAFETY: `ptr` is non-null, points to static data; we copy by value.
            let tt: tt_uuid = unsafe { *ptr };
            let u = ::tarantool::uuid::Uuid::from_tt_uuid(tt);
            config.cluster_uuid = Some(u.to_hyphenated().to_string());
        }
    }
    config
}

/// Returns the number of character edit operations needed to convert `lhs` to `rhs`.
///
/// By operations we mean
/// - insert character
/// - remove character
/// - replace one character with another
///
/// # Examples
/// ```rust
/// # use picodata::util::edit_distance;
/// assert_eq!(edit_distance("instance-name", "instance_name"), 1);
/// assert_eq!(edit_distance("foo", "bar"), 3);
/// assert_eq!(edit_distance("care", "scar"), 2);
/// ```
pub fn edit_distance(lhs: &str, rhs: &str) -> usize {
    let mut l_size = lhs.chars().count();
    let mut r_size = rhs.chars().count();

    if l_size == 0 {
        return r_size;
    } else if r_size == 0 {
        return l_size;
    }

    // Make rhs always be the shorter string, to minimize memory allocation.
    let (lhs, rhs) = if l_size < r_size {
        std::mem::swap(&mut l_size, &mut r_size);
        (rhs, lhs)
    } else {
        (lhs, rhs)
    };

    let n = r_size + 1;
    // In the regular Damerau-Levenshtein algorithm we need to compute the
    // matrix of distances between all the string prefixes of `lhs` and `rhs`.
    // Our particular implementation has an optimization where we only store at
    // most 1 row of that distance_matrix.
    // For full algorithm definition see <https://en.wikipedia.org/wiki/Damerau-Levenshtein_distance>
    let mut current_row = vec![0; n];
    // This warning bellow in this case is the stupidest suggestion by clippy yet
    #[allow(clippy::needless_range_loop)]
    for i in 0..n {
        current_row[i] = i;
    }

    for (l_char, i) in lhs.chars().zip(1..) {
        // On the previous iteration of this loop (if any) `current_row` was
        // assigned the values for the previous row of "distance_matrix",
        // so this value is equivalent to distance_matrix[i - 1][0]
        let mut previous_row = replace(&mut current_row[0], i);

        for (r_char, j) in rhs.chars().zip(1..) {
            let d = if l_char != r_char { 1 } else { 0 };

            // Equivalent to distance_matrix[i - 1][j - 1]
            let previous_diagonal = previous_row;
            let substitute_cost = previous_diagonal + d;

            // Equivalent to distance_matrix[i - 1][j]
            previous_row = current_row[j];
            let delete_cost = previous_row + 1;

            // Equivalent to distance_matrix[i][j - 1]
            let previous_column = current_row[j - 1];
            let insert_cost = previous_column + 1;

            let distance = substitute_cost.min(delete_cost).min(insert_cost);
            // Equivalent to distance_matrix[i][j]
            current_row[j] = distance;
        }
    }

    current_row[current_row.len() - 1]
}

pub fn gzip_compress(decompressed: &[u8]) -> std::io::Result<Vec<u8>> {
    use std::io::Write;

    let mut encoder = flate2::write::GzEncoder::new(vec![], flate2::Compression::best());
    encoder.write_all(decompressed)?;
    encoder.flush()?;
    let compressed = encoder.finish()?;

    Ok(compressed)
}

pub fn gzip_decompress(compressed: &[u8]) -> std::io::Result<Vec<u8>> {
    use std::io::Read;

    let mut decoder = flate2::read::GzDecoder::new(compressed);
    let mut decompressed = vec![];
    decoder.read_to_end(&mut decompressed)?;

    Ok(decompressed)
}

////////////////////////////////////////////////////////////////////////////////
/// tests
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uppercase() {
        use super::Uppercase;
        assert_eq!(&*Uppercase::from(""), "");
        assert_eq!(&*Uppercase::from("hello"), "HELLO");
        assert_eq!(&*Uppercase::from("HELLO"), "HELLO");
        assert_eq!(&*Uppercase::from("123-?!"), "123-?!");
        assert_eq!(&*Uppercase::from(String::from("hello")), "HELLO");
        assert_eq!(&*Uppercase::from(String::from("HELLO")), "HELLO");
    }

    #[test]
    fn str_eq() {
        use super::str_eq;
        assert!(str_eq("", ""));
        assert!(str_eq("a", "a"));
        assert!(str_eq("\0b", "\0b"));
        assert!(str_eq("foobar", concat!("foo", "bar")));

        assert!(!str_eq("", "x"));
        assert!(!str_eq("x", ""));
        assert!(!str_eq("x", "y"));
        assert!(!str_eq("ы", "Ы"));
        assert!(!str_eq("\0x", "\0y"));
        assert!(!str_eq("foo1", "bar1"));
        assert!(!str_eq("foo1", "foo2"));
    }

    #[test]
    fn downcast() {
        assert_eq!(super::downcast::<u8>(Box::new(13_u8)).unwrap(), 13);
        let err = super::downcast::<i8>(Box::new(13_u8)).unwrap_err();
        assert_eq!(
            err.to_string(),
            r#"downcast error: expected "i8", actual: "u8""#
        );
    }

    #[test]
    fn check_edit_distance() {
        assert_eq!(edit_distance("", ""), 0);
        assert_eq!(edit_distance("", "a"), 1);
        assert_eq!(edit_distance("aba", ""), 3);
        assert_eq!(edit_distance("abba", "baba"), 2);
        assert_eq!(edit_distance("instance-name", "instance_name"), 1);
        assert_eq!(edit_distance("буква-w", "буква-ю"), 1);
        assert_eq!(edit_distance("thouroughness", "abandonment"), 11);
        assert_eq!(edit_distance("lonesome", "somebody"), 5);
    }

    #[test]
    fn lexer() {
        //
        //
        //

        let mut lexer = Lexer::new(
            r##"foo bar1   3baz " \" ' "  'single\'quotes' 'double"in singles',,) "unfinished"##,
        );

        let mut tokens = vec![];
        while let Some(token) = lexer.next_token().copied() {
            assert_eq!(token.text, &lexer.input[token.start..token.end]);
            assert_eq!(token.utf8_count, dbg!(token.text).chars().count());
            tokens.push(token.text);
        }

        assert_eq!(
            tokens,
            [
                "foo",
                "bar1",
                "3baz",
                "\" \\\" ' \"",
                "'single\\'quotes'",
                "'double\"in singles'",
                ",",
                ",",
                ")",
                "\"unfinished"
            ]
        );

        //
        //
        //
        let mut lexer = Lexer::new("   alphanumeric");

        let mut tokens = vec![];
        while let Some(token) = lexer.next_token().copied() {
            assert_eq!(token.text, &lexer.input[token.start..token.end]);
            assert_eq!(token.utf8_count, dbg!(token.text).chars().count());
            tokens.push(token.text);
        }

        assert_eq!(tokens, ["alphanumeric"]);

        //
        //
        //
        let mut lexer = Lexer::new("quotes_at_the_end''");

        let mut tokens = vec![];
        while let Some(token) = lexer.next_token().copied() {
            assert_eq!(token.text, &lexer.input[token.start..token.end]);
            assert_eq!(token.utf8_count, dbg!(token.text).chars().count());
            tokens.push(token.text);
        }

        assert_eq!(tokens, ["quotes_at_the_end", "''"]);

        //
        //
        //
        let mut lexer = Lexer::new("backslash_at_the_end'\\");

        let mut tokens = vec![];
        while let Some(token) = lexer.next_token().copied() {
            assert_eq!(token.text, &lexer.input[token.start..token.end]);
            assert_eq!(token.utf8_count, dbg!(token.text).chars().count());
            tokens.push(token.text);
        }

        assert_eq!(tokens, ["backslash_at_the_end", "'\\"]);

        //
        //
        //
        let mut lexer = Lexer::new("foo bar");
        assert_eq!(lexer.next_token().unwrap().text, "foo");
        assert_eq!(lexer.peek_token().unwrap().text, "bar");
        assert_eq!(lexer.peek_token().unwrap().text, "bar");
        assert_eq!(lexer.next_token().unwrap().text, "bar");

        assert!(lexer.peek_token().is_none());
        assert!(lexer.peek_token().is_none());
        assert!(lexer.next_token().is_none());

        //
        //
        //
        let mut lexer =
            Lexer::new("single_quote '''' double_single_quote '''''' apostrophe 'parsn''t' end ''");
        lexer.set_quote_escaping_style(QuoteEscapingStyle::DoubleSingleQuote);

        let mut tokens = vec![];
        while let Some(token) = lexer.next_token().copied() {
            assert_eq!(token.text, &lexer.input[token.start..token.end]);
            assert_eq!(token.utf8_count, dbg!(token.text).chars().count());
            tokens.push(token.text);
        }

        assert_eq!(
            tokens,
            [
                "single_quote",
                "''''",
                "double_single_quote",
                "''''''",
                "apostrophe",
                "'parsn''t'",
                "end",
                "''",
            ]
        );
    }
}
