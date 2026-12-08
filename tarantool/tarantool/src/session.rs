//! Box: session
//!
//! A session is an object associated with each client connection.
//! box.session submodule provides functions to query session state.
//!
//! See also:
//! - [Lua reference: Submodule box.session](https://www.tarantool.io/en/doc/1.10/reference/reference_lua/box_session/)

pub type UserId = u32;

#[cfg(not(feature = "picodata"))]
mod vanilla {
    use std::convert::TryFrom;
    use std::ffi::CString;
    use tlua::{AsLua as _, LuaError};

    use crate::error::{Error, TarantoolError};
    use crate::ffi::lua as ffi_lua;
    use crate::ffi::tarantool::luaT_call;

    use super::UserId;

    fn user_id_from_lua(id: isize) -> UserId {
        // id in box.space._user has type unsigned
        // user_by_id in user.h uses uint32_t as parameter type
        u32::try_from(id).expect("user id is always valid u32")
    }

    /// Get the user ID from the current session.
    pub fn uid() -> Result<UserId, Error> {
        unsafe {
            // Create new stack (just in case - in order no to mess things
            // in current stack).
            let lua = crate::lua_state();
            let uid_state = lua.as_lua();

            // Push box.session.uid function on the stack.
            let name_box = CString::new("box").unwrap();
            ffi_lua::lua_getglobal(uid_state, name_box.as_ptr());
            let name_session = CString::new("session").unwrap();
            ffi_lua::lua_getfield(uid_state, -1, name_session.as_ptr());
            let name_uid = CString::new("uid").unwrap();
            ffi_lua::lua_getfield(uid_state, -1, name_uid.as_ptr());

            if luaT_call(uid_state, 0, 1) == 1 {
                Err(TarantoolError::last().into())
            } else {
                Ok(user_id_from_lua(ffi_lua::lua_tointeger(uid_state, -1)))
            }

            // No need to clean uid_state. It will be gc'ed.
        }
    }

    /// Get the effective user ID of the current session.
    pub fn euid() -> Result<UserId, Error> {
        unsafe {
            // Create new stack (just in case - in order no to mess things
            // in current stack).
            let lua = crate::lua_state();
            let euid_state = lua.as_lua();

            // Push box.session.euid on the stack.
            let name = CString::new("box").unwrap();
            ffi_lua::lua_getglobal(euid_state, name.as_ptr());
            let name_session = CString::new("session").unwrap();
            ffi_lua::lua_getfield(euid_state, -1, name_session.as_ptr());
            let name_euid = CString::new("euid").unwrap();
            ffi_lua::lua_getfield(euid_state, -1, name_euid.as_ptr());

            if luaT_call(euid_state, 0, 1) == 1 {
                Err(TarantoolError::last().into())
            } else {
                Ok(user_id_from_lua(ffi_lua::lua_tointeger(euid_state, -1)))
            }

            // No need to clean euid_state. It will be gc'ed.
        }
    }

    pub(super) fn su_impl(uid: UserId) -> Result<(), Error> {
        let lua = crate::lua_state();
        lua.exec_with("box.session.su(...)", uid)
            .map_err(LuaError::from)?;

        Ok(())
    }
}

#[cfg(feature = "picodata")]
mod picodata {
    use crate::{
        error::{Error, TarantoolError},
        ffi::tarantool::{
            box_effective_user_id, box_effective_user_name, box_session_su, box_session_user_id,
            box_session_user_name, box_user_id_by_name,
        },
    };

    use super::UserId;

    /// Get the user ID of the current user.
    #[inline]
    pub fn uid() -> Result<UserId, Error> {
        unsafe {
            let mut ret: u32 = 0;
            let err = box_session_user_id(&mut ret);
            if err < 0 {
                return Err(Error::Tarantool(TarantoolError::last()));
            }
            Ok(ret)
        }
    }

    /// Get the effective user ID of the current user.
    #[inline]
    pub fn euid() -> Result<UserId, Error> {
        // In picodata this is actually infallible.
        unsafe { Ok(box_effective_user_id()) }
    }

    pub(super) fn su_impl(uid: UserId) -> Result<(), Error> {
        let err = unsafe { box_session_su(uid) };
        if err < 0 {
            return Err(Error::Tarantool(TarantoolError::last()));
        }
        Ok(())
    }

    #[inline]
    pub fn user_id_by_name(name: &str) -> Result<UserId, Error> {
        let name_range = name.as_bytes().as_ptr_range();
        let mut uid: u32 = 0;
        let err = unsafe {
            box_user_id_by_name(name_range.start.cast(), name_range.end.cast(), &mut uid)
        };
        if err < 0 {
            return Err(Error::Tarantool(TarantoolError::last()));
        }
        Ok(uid)
    }

    /// Get the name of the session user. It differs from the effective user
    /// inside `box.session.su(user, func)`, see [`effective_user_name`].
    #[inline]
    pub fn user_name() -> Result<String, Error> {
        // SAFETY: absence of session and the user are handled in the C code, so the output of this
        // function is always valid. It might be NULL, but this case is handled in `user_name_from_ptr`
        user_name_from_ptr(unsafe { box_session_user_name() })
    }

    /// Get the name of the effective user, i.e. the one whose privileges are
    /// checked.
    #[inline]
    pub fn effective_user_name() -> Result<String, Error> {
        // SAFETY: absence of the user is handled in the C code, so the output of this function is
        // always valid. It might be NULL, but this case is handled in `user_name_from_ptr`
        user_name_from_ptr(unsafe { box_effective_user_name() })
    }

    fn user_name_from_ptr(user_ptr: *const std::ffi::c_char) -> Result<String, Error> {
        if user_ptr.is_null() {
            return Err(Error::Tarantool(TarantoolError::last()));
        }
        // SAFETY: the ptr is not null, the string is allocated in continuous memory, the string is
        // NULL-terminated because the `user_def`'s name is allocated via `grp_alloc_create_str` in
        // `user_def_new`, so it is safe
        let user = unsafe { std::ffi::CStr::from_ptr(user_ptr) }
            .to_str()
            .map_err(Error::Unicode)?
            .to_owned();
        Ok(user)
    }
}

use crate::error::Error;
#[cfg(feature = "picodata")]
use crate::error::TarantoolError;
#[cfg(feature = "picodata")]
use std::mem::ManuallyDrop;

#[cfg(feature = "picodata")]
pub use picodata::*;

#[cfg(not(feature = "picodata"))]
pub use vanilla::*;

/// A guard restoring the original session user on drop.
///
/// Returned by [`su`]: the session user is switched immediately and restored
/// when the guard is dropped.
#[derive(Debug)]
pub struct SuGuard {
    pub original_user_id: UserId,
}

impl Drop for SuGuard {
    fn drop(&mut self) {
        su_impl(self.original_user_id).expect("failed to switch back to original user");
    }
}

/// Change the user of the current **session** to `target_uid` and return a
/// guard restoring it on drop.
///
/// This is the equivalent of the one-argument form of `box.session.su(user)`:
/// the switch affects the whole session, so all requests of the same
/// connection (including the ones served concurrently by other fibers, which
/// is possible in picodata) run as `target_uid` until the guard is dropped.
/// Prefer [`with_su`] unless a session-wide switch is intended.
#[inline]
pub fn su(target_uid: UserId) -> Result<SuGuard, Error> {
    let original_user_id = uid()?;
    su_impl(target_uid)?;

    Ok(SuGuard { original_user_id })
}

/// Temporarily change the **effective** user of the current fiber to `uid`,
/// run `f`, then restore the previously effective user. This is the
/// equivalent of the two-argument form of `box.session.su(user, func)`: only
/// the current fiber is affected, the session user is not, so concurrent
/// requests of the same session (possible in picodata) keep their own
/// effective user. See [`su`] for the session-wide variant.
///
/// The previous effective user is restored before this function returns,
/// no matter how `f` returns: if the fiber is cancelled while `f` waits,
/// the wait fails with the `FiberIsCancelled` error, which `f` observes as
/// an ordinary return value, so the restore in the C code always runs.
///
/// Unwinding from the callback is prohibited and terminates the process.
/// A panic out of `f` is not caught and does not propagate to the caller:
/// the callback has the `C` ABI, so the process aborts. Under picodata the
/// panic hook aborts it even before any unwinding starts. The same holds
/// for an error raised by Lua code called from `f`.
#[cfg(feature = "picodata")]
#[inline]
pub fn with_su<T, F>(uid: UserId, f: F) -> Result<T, Error>
where
    F: FnOnce() -> T,
{
    let mut out = None;
    with_su_impl(uid, || out = Some(f()))?;
    // A panic out of `f` does not come back here, so `out` is set.
    Ok(out.expect("with_su: closure did not run"))
}

/// Call [`box_session_su_fiber`] with `f` as the closure of the callback.
///
/// This is a separate function because the type of a closure cannot be
/// written: here the type of `f` is the generic parameter `C`, thus the
/// trampoline can cast `ctx` to it.
///
/// [`box_session_su_fiber`]: crate::ffi::tarantool::box_session_su_fiber
#[cfg(feature = "picodata")]
#[inline]
fn with_su_impl<C: FnOnce()>(uid: UserId, f: C) -> Result<(), Error> {
    extern "C" fn trampoline<C: FnOnce()>(ctx: *mut std::ffi::c_void) {
        // SAFETY: `ctx` points to the `ManuallyDrop` of the caller, which
        // is live for the whole call. `box_session_su_fiber` calls the
        // callback one time, so the closure is still in it.
        let f = unsafe { ManuallyDrop::take(&mut *ctx.cast::<ManuallyDrop<C>>()) };
        // A panic out of the call of `f` drops `f` here, thus the
        // destructors of its captures run one time.
        f();
    }
    let mut f = ManuallyDrop::new(f);
    // SAFETY: `ctx` points to `f`, which is live for the whole call.
    // `box_session_su_fiber` calls the callback one time.
    let rc = unsafe {
        crate::ffi::tarantool::box_session_su_fiber(uid, trampoline::<C>, (&raw mut f).cast())
    };
    if rc < 0 {
        let err = TarantoolError::last();
        // SAFETY: the C code returned an error before it called the
        // callback, so the closure is still in `f`. `ManuallyDrop` does not
        // drop it: do it here.
        unsafe { ManuallyDrop::drop(&mut f) };
        return Err(Error::Tarantool(err));
    }
    Ok(())
}
