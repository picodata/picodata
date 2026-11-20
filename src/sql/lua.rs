use crate::vshard::VshardErrorCode;
use ::tarantool::error::{BoxError, Error as TntError, TarantoolError, TarantoolErrorCode};
use ::tarantool::ffi::json::{luaT_pushjson, MP_JSON};
use ::tarantool::ffi::sql::{ibuf_reinit, Ibuf, Port, PortC};
use ::tarantool::tlua;
use ::tarantool::tlua::ffi as lua;
use ::tarantool::tlua::ffi::lua_State;
use ::tarantool::tlua::{
    AsLua, CDataOnStack, LuaError, LuaFunction, LuaRead, LuaState, LuaTable, LuaThread, PushGuard,
    PushInto, StringInLua, Void,
};
use rmp::decode::{read_array_len, read_int, read_marker, RmpRead};
use rmp::Marker;
use sql_protocol::iterators::ExplainIter;
use std::cell::{Cell, RefCell};
use std::fmt::Write;
use std::io::Cursor;
use std::ops::Deref;
use std::os::raw::{c_char, c_int};
use std::ptr::NonNull;
use std::rc::Rc;
use std::time::Duration;
use tarantool::error::IntoBoxError;
use tarantool::fiber;
use tarantool::time::Instant;

pub(crate) unsafe extern "C" fn dispatch_explain_dump_lua(
    port: *mut Port,
    l: *mut lua_State,
    _is_flat: bool,
) {
    let port_c: &mut PortC = NonNull::new_unchecked(port as *mut PortC).as_mut();

    // It should never happen that the port is empty, but let's be defensive.
    if port_c.size() == 0 {
        lua::lua_pushnil(l);
        return;
    }

    let len = port_c.size() as usize;
    lua::lua_createtable(l, len as i32, 0);

    let iter = ExplainIter::new(port_c.iter());

    for (idx, line) in iter.enumerate() {
        let mp_bytes = rmp_serde::to_vec(&line).expect("failed to encode string as msgpack");
        let mut cur = Cursor::new(mp_bytes.as_slice());
        push_mp_value_to_lua(l, &mut cur).unwrap_or_else(|_| {
            panic!(
                "Failed to decode explain row, msgpack: {}",
                escape_bytes(&mp_bytes)
            )
        });
        lua::lua_rawseti(l, -2, idx as i32 + 1);
    }
}

pub(crate) unsafe extern "C" fn dispatch_dml_dump_lua(
    port: *mut Port,
    l: *mut lua_State,
    _is_flat: bool,
) {
    let port_c: &mut PortC = NonNull::new_unchecked(port as *mut PortC).as_mut();

    // It should never happen that the port is empty, but let's be defensive.
    if port_c.size() == 0 {
        lua::lua_pushnil(l);
        return;
    }

    let mut iter = port_c.iter();

    let mp = iter.next().expect("DML port must contain a single msgpack");

    // Decode affected rows.
    let row_count: u64 = read_int(&mut Cursor::new(mp)).unwrap_or_else(|_| {
        panic!(
            "Failed to decode changed rows from DML port, msgpack: {}",
            escape_bytes(mp)
        )
    });

    // result = {"row_count": u64}
    lua::lua_createtable(l, 0, 1);
    lua::luaL_pushuint64(l, row_count);
    lua::lua_setfield(l, -2, c"row_count".as_ptr() as *const c_char);
}

pub(crate) unsafe extern "C" fn dispatch_dql_dump_lua(
    port: *mut Port,
    l: *mut lua_State,
    _is_flat: bool,
) {
    let port_c: &mut PortC = NonNull::new_unchecked(port as *mut PortC).as_mut();

    // It should never happen that the port is empty, but let's be defensive.
    if port_c.size() == 0 {
        lua::lua_pushnil(l);
        return;
    }

    let mut iter = port_c.iter();
    let first_mp = iter.next().expect("DML port must contain a single msgpack");
    let top = lua::lua_gettop(l);

    // Build the resulting Lua table.
    lua::lua_createtable(l, 0, 2);

    // Push metadata field.
    lua::lua_pushstring(l, c"metadata".as_ptr() as *const c_char);
    push_metadata_to_lua(l, first_mp).unwrap_or_else(|_| {
        panic!(
            "Failed to push metadata, msgpack: {}",
            escape_bytes(first_mp)
        )
    });
    lua::lua_settable(l, -3);

    // Build tuples.
    let rows_cnt = port_c.size() as usize - 1;
    lua::lua_pushstring(l, c"rows".as_ptr() as *const c_char);
    lua::lua_createtable(l, rows_cnt as i32, 0);

    for (idx, mp_bytes) in iter.enumerate() {
        if let Err(e) = push_mp_value_to_lua(l, &mut Cursor::new(mp_bytes)) {
            return push_error_to_lua(l, top, e);
        }
        lua::lua_rawseti(l, -2, idx as i32 + 1);
    }

    // Set tuples into result table.
    lua::lua_settable(l, -3);
}

pub(crate) unsafe extern "C" fn execute_dql_dump_lua(
    port: *mut Port,
    l: *mut lua_State,
    _is_flat: bool,
) {
    let port_c: &mut PortC = NonNull::new_unchecked(port as *mut PortC).as_mut();
    if port_c.size() == 0 {
        lua::lua_createtable(l, 0, 1);
        lua::lua_pushstring(l, c"dql".as_ptr() as *const c_char);
        lua::lua_createtable(l, 0, 1);
        lua::lua_pushnil(l);
        lua::lua_rawseti(l, -2, 1);
        lua::lua_settable(l, -3);
        return;
    }

    // Inspect the first msgpack packet to determine the amount of columns in the table.
    let mut iter = port_c.iter();
    let first_mp = iter
        .next()
        .expect("DQL port must contain at least one msgpack");
    let mut cur = Cursor::new(first_mp);
    let columns =
        read_array_len(&mut cur).expect("Failed to read the amount of columns in the tuple") as i32;
    let top = lua::lua_gettop(l);

    lua::lua_createtable(l, 0, 1);
    lua::lua_pushstring(l, c"dql".as_ptr() as *const c_char);
    lua::lua_createtable(l, columns, port_c.size());

    for (idx, mp_bytes) in (1..).zip(std::iter::once(first_mp).chain(iter)) {
        if let Err(e) = push_mp_value_to_lua(l, &mut Cursor::new(mp_bytes)) {
            return push_error_to_lua(l, top, e);
        }
        lua::lua_rawseti(l, -2, idx);
    }

    lua::lua_settable(l, -3);
}

pub(crate) unsafe extern "C" fn execute_dml_dump_lua(
    port: *mut Port,
    l: *mut lua_State,
    _is_flat: bool,
) {
    let port_c: &mut PortC = NonNull::new_unchecked(port as *mut PortC).as_mut();
    let first_mp = port_c.iter().next().unwrap_or(b"\x91\xcc\x00");
    let mut cur = Cursor::new(first_mp);
    let _ = read_array_len(&mut cur).unwrap_or_else(|_| {
        panic!(
            "Failed to decode changed rows, msgpack: {}",
            escape_bytes(first_mp)
        )
    });
    lua::lua_createtable(l, 0, 1);
    lua::lua_pushstring(l, c"dml".as_ptr() as *const c_char);
    push_mp_value_to_lua(l, &mut cur).expect("Failed to push DML result to Lua");
    lua::lua_settable(l, -3);
}

pub(crate) unsafe extern "C" fn execute_miss_dump_lua(
    _port: *mut Port,
    l: *mut lua_State,
    _is_flat: bool,
) {
    lua::lua_createtable(l, 0, 1);
    lua::lua_pushstring(l, c"miss".as_ptr() as *const c_char);
    lua::lua_pushinteger(l, 0);
    lua::lua_settable(l, -3);
}

extern "C-unwind" {
    /// Push `NULL` onto the stack
    /// *[-0, +1, -]*
    fn luaL_pushnull(l: *mut lua_State);
}

type Result<T> = std::result::Result<T, ::tarantool::error::Error>;

/// Replaces everything pushed above `top` with `nil, error`, for a row that
/// can't be decoded, e.g. a datetime `to_date` made out of the range tarantool
/// itself supports. Not a Lua error: `lbox_func_call` frees the ports only
/// after `dump_lua` returns.
unsafe fn push_error_to_lua(l: *mut lua_State, top: c_int, e: TntError) {
    e.set_last_error();
    lua::lua_settop(l, top);
    lua::lua_pushnil(l);
    lua::lua_getglobal(l, c"box".as_ptr());
    lua::lua_getfield(l, -1, c"error".as_ptr());
    lua::lua_getfield(l, -1, c"last".as_ptr());
    lua::lua_pcall(l, 0, 1, 0);
    lua::lua_remove(l, -2);
    lua::lua_remove(l, -2);
}

/// Recursively read a MessagePack value from the given cursor and push it to the provided Lua
/// state using Tarantool small allocator. The implementation purposefully avoids any heap
/// allocations in Rust, relying instead on Lua to allocate memory for the produced values.
unsafe fn push_mp_value_to_lua(l: *mut lua_State, cur: &mut Cursor<&[u8]>) -> Result<()> {
    let marker = read_marker(cur)?;
    match marker {
        // Use NULL (Tarantool's null) instead of Lua nil, because assigning
        // nil to a table index removes the key. This would silently drop trailing
        // nulls in result rows when the caller does lua_rawseti(table, i, value).
        Marker::Null => luaL_pushnull(l),
        Marker::True => lua::lua_pushboolean(l, 1),
        Marker::False => lua::lua_pushboolean(l, 0),

        // Positive fixint
        // Negative fixint

        // Unsigned ints
        Marker::FixPos(val) => lua::luaL_pushuint64(l, val as u64),
        Marker::U8 => lua::luaL_pushuint64(l, cur.read_data_u8()? as u64),
        Marker::U16 => lua::luaL_pushuint64(l, cur.read_data_u16()? as u64),
        Marker::U32 => lua::luaL_pushuint64(l, cur.read_data_u32()? as u64),
        Marker::U64 => lua::luaL_pushuint64(l, cur.read_data_u64()?),

        // Signed ints
        Marker::FixNeg(val) => lua::luaL_pushint64(l, val as i64),
        Marker::I8 => lua::luaL_pushint64(l, cur.read_data_i8()? as i64),
        Marker::I16 => lua::luaL_pushint64(l, cur.read_data_i16()? as i64),
        Marker::I32 => lua::luaL_pushint64(l, cur.read_data_i32()? as i64),
        Marker::I64 => lua::luaL_pushint64(l, cur.read_data_i64()?),

        // Floats
        Marker::F32 => lua::lua_pushnumber(l, cur.read_data_f32()? as f64),
        Marker::F64 => lua::lua_pushnumber(l, cur.read_data_f64()?),

        // Strings
        Marker::FixStr(len) => {
            let start = cur.position() as usize;
            let bytes = &cur.get_ref()[start..start + len as usize];
            cur.set_position((start + len as usize) as u64);
            lua::lua_pushlstring(l, bytes.as_ptr() as *const c_char, bytes.len());
        }
        Marker::Str8 | Marker::Str16 | Marker::Str32 => {
            let len = match marker {
                Marker::Str8 => cur.read_data_u8()? as usize,
                Marker::Str16 => cur.read_data_u16()? as usize,
                Marker::Str32 => cur.read_data_u32()? as usize,
                _ => unreachable!(),
            };
            let start = cur.position() as usize;
            let bytes = &cur.get_ref()[start..start + len];
            cur.set_position((start + len) as u64);
            lua::lua_pushlstring(l, bytes.as_ptr() as *const c_char, bytes.len());
        }

        // Binary — treat as Lua string as well
        Marker::Bin8 | Marker::Bin16 | Marker::Bin32 => {
            let len = match marker {
                Marker::Bin8 => cur.read_data_u8()? as usize,
                Marker::Bin16 => cur.read_data_u16()? as usize,
                Marker::Bin32 => cur.read_data_u32()? as usize,
                _ => unreachable!(),
            };
            let start = cur.position() as usize;
            let bytes = &cur.get_ref()[start..start + len];
            cur.set_position((start + len) as u64);
            lua::lua_pushlstring(l, bytes.as_ptr() as *const c_char, bytes.len());
        }

        // Arrays
        Marker::FixArray(_) | Marker::Array16 | Marker::Array32 => {
            let len = match marker {
                Marker::FixArray(len) => len as usize,
                Marker::Array16 => cur.read_data_u16()? as usize,
                Marker::Array32 => cur.read_data_u32()? as usize,
                _ => unreachable!(),
            };
            lua::lua_createtable(l, len as i32, 0);
            for idx in 0..len {
                push_mp_value_to_lua(l, cur)?;
                lua::lua_rawseti(l, -2, idx as i32 + 1);
            }

            // Set a serializing metatable.
            lua::lua_createtable(l, 0, 0);
            lua::lua_pushstring(l, c"__serialize".as_ptr() as *const c_char);
            lua::lua_pushstring(l, c"seq".as_ptr() as *const c_char);
            lua::lua_settable(l, -3);
            lua::lua_setmetatable(l, -2);
        }

        // Maps
        Marker::FixMap(_) | Marker::Map16 | Marker::Map32 => {
            let len = match marker {
                Marker::FixMap(len) => len as usize,
                Marker::Map16 => cur.read_data_u16()? as usize,
                Marker::Map32 => cur.read_data_u32()? as usize,
                _ => unreachable!(),
            };
            lua::lua_createtable(l, 0, len as i32);
            for _ in 0..len {
                push_mp_value_to_lua(l, cur)?; // key
                push_mp_value_to_lua(l, cur)?; // value
                lua::lua_settable(l, -3);
            }

            // Set a serializing metatable.
            lua::lua_createtable(l, 0, 0);
            lua::lua_pushstring(l, c"__serialize".as_ptr() as *const c_char);
            lua::lua_pushstring(l, c"map".as_ptr() as *const c_char);
            lua::lua_settable(l, -3);
            lua::lua_setmetatable(l, -2);
        }

        Marker::FixExt1
        | Marker::FixExt2
        | Marker::FixExt4
        | Marker::FixExt8
        | Marker::FixExt16
        | Marker::Ext8
        | Marker::Ext16
        | Marker::Ext32 => {
            let start = cur.position() as usize - 1;
            let len = read_ext_len(marker, cur)?;
            let ext_type = cur.read_data_i8()?;
            let data_start = cur.position() as usize;
            let end = data_start + len;
            let bytes = &cur.get_ref()[data_start..end];
            cur.set_position(end as u64);

            match ext_type {
                1 => {
                    // MP_DECIMAL
                    extern "C" {
                        fn luaT_newdecimal(L: *mut lua_State) -> *mut std::ffi::c_void;
                        fn decimal_unpack(
                            data: *mut *const u8,
                            len: u32,
                            dec: *mut std::ffi::c_void,
                        ) -> *mut std::ffi::c_void;
                    }

                    let dec = luaT_newdecimal(l);
                    let mut p = bytes.as_ptr();

                    if decimal_unpack(&mut p, len as u32, dec).is_null() {
                        return Err(TarantoolError::new(
                            TarantoolErrorCode::ProcC,
                            "Failed to decode decimal".to_string(),
                        )
                        .into());
                    }
                }
                2 => {
                    // MP_UUID
                    extern "C" {
                        fn luaT_newuuid(L: *mut lua_State) -> *mut std::ffi::c_void;
                        fn mp_decode_uuid(
                            data: *mut *const u8,
                            uuid: *mut std::ffi::c_void,
                        ) -> *mut std::ffi::c_void;
                    }
                    let uuid = luaT_newuuid(l);
                    // mp_decode_uuid consumes the buffer pointer, so give it a local.
                    let mut ptr = cur.get_ref()[start..end].as_ptr();
                    if mp_decode_uuid(&mut ptr, uuid).is_null() {
                        return Err(TarantoolError::new(
                            TarantoolErrorCode::ProcC,
                            "Failed to decode UUID".to_string(),
                        )
                        .into());
                    }
                }

                4 => {
                    // MP_DATETIME
                    use ::tarantool::ffi::datetime::datetime;
                    extern "C" {
                        fn luaT_pushdatetime(
                            L: *mut lua_State,
                            dt: *const datetime,
                        ) -> *mut std::ffi::c_void;
                        fn datetime_unpack(
                            data: *mut *const u8,
                            len: u32,
                            date: *mut datetime,
                        ) -> *mut datetime;
                    }

                    // Not `tarantool::datetime::Datetime`: it holds only years
                    // from -9999 to 9999, tarantool supports far more.
                    let mut raw = datetime {
                        epoch: 0.0,
                        nsec: 0,
                        tzoffset: 0,
                        tzindex: 0,
                    };
                    // datetime_unpack() checks the UTC epoch only. Tarantool
                    // clamps a local day out of its range, e.g. the one of the
                    // minimal epoch at -12:00, as it does in `d::text`.
                    let mut p = bytes.as_ptr();
                    if datetime_unpack(&mut p, len as u32, &mut raw).is_null() {
                        return Err(TarantoolError::new(
                            TarantoolErrorCode::ProcC,
                            format!(
                                "Failed to decode datetime: out of range or malformed, msgpack: {}",
                                escape_bytes(&cur.get_ref()[start..end])
                            ),
                        )
                        .into());
                    }
                    luaT_pushdatetime(l, &raw);
                }

                6 => {
                    // MP_INTERVAL
                    extern "C" {
                        fn luaT_newinterval(L: *mut lua_State) -> *mut std::ffi::c_void;
                        fn interval_unpack(
                            data: *const u8,
                            len: u32,
                            itv: *mut std::ffi::c_void,
                        ) -> *mut std::ffi::c_void;
                    }
                    let itv = luaT_newinterval(l);
                    if interval_unpack(bytes.as_ptr(), len as u32, itv).is_null() {
                        return Err(TarantoolError::new(
                            TarantoolErrorCode::ProcC,
                            "Failed to decode interval".to_string(),
                        )
                        .into());
                    }
                }
                MP_JSON => {
                    // `bytes` holds the inner value (plain MessagePack, without
                    // the MP_EXT/MP_JSON header), which is what luaT_pushjson
                    // expects.
                    luaT_pushjson(l, bytes.as_ptr() as *const c_char, bytes.len() as u32);
                }
                _ => {
                    return Err(TarantoolError::new(
                        TarantoolErrorCode::Unsupported,
                        format!("Unsupported msgpack extension type: {ext_type:?}"),
                    )
                    .into());
                }
            }
        }

        // Anything else
        _ => {
            return Err(TarantoolError::new(
                TarantoolErrorCode::IllegalParams,
                format!("Unsupported msgpack type: {marker:?}"),
            )
            .into());
        }
    }

    Ok(())
}

fn read_ext_len(marker: Marker, cur: &mut Cursor<&[u8]>) -> Result<usize> {
    Ok(match marker {
        Marker::FixExt1 => 1,
        Marker::FixExt2 => 2,
        Marker::FixExt4 => 4,
        Marker::FixExt8 => 8,
        Marker::FixExt16 => 16,
        Marker::Ext8 => cur.read_data_u8()? as usize,
        Marker::Ext16 => cur.read_data_u16()? as usize,
        Marker::Ext32 => cur.read_data_u32()? as usize,
        _ => unreachable!(),
    })
}

/// Push metadata (an array of maps) stored as MessagePack bytes onto the Lua stack.
unsafe fn push_metadata_to_lua(l: *mut lua_State, metadata_mp: &[u8]) -> Result<()> {
    let mut cur = Cursor::new(metadata_mp);
    // Expect an array.
    let len = read_array_len(&mut cur)? as usize;
    lua::lua_createtable(l, len as i32, 0);
    for idx in 0..len {
        // Expect that each element is a map with correct
        // metadata for serializing format.
        push_mp_value_to_lua(l, &mut cur)?;
        lua::lua_rawseti(l, -2, idx as i32 + 1);
    }
    Ok(())
}

pub(crate) type IbufTable<'lua> = LuaTable<PushGuard<SqlFunction<'lua>>>;
/// A pinned Lua function pushed from the registry, see [`sql_lua_function`].
pub(crate) type SqlFunction<'lua> = LuaFunction<PushGuard<&'lua LuaThread>>;

pub(crate) struct LuaInputBuffer<'lua> {
    // Input buffer pointer.
    ibuf_ptr: *mut Ibuf,
    // Reference to lua table, where ibuf was created (destruction guard).
    _guard: Rc<IbufTable<'lua>>,
}

impl LuaInputBuffer<'_> {
    pub(crate) fn data(&self) -> Result<&[u8]> {
        let ibuf: &Ibuf = unsafe {
            NonNull::new(self.ibuf_ptr)
                .ok_or_else(|| {
                    TarantoolError::new(TarantoolErrorCode::IllegalParams, "Ibuf pointer is null")
                })?
                .as_ref()
        };
        let data = unsafe {
            std::slice::from_raw_parts(ibuf.rpos, ibuf.wpos.offset_from(ibuf.rpos) as usize)
        };
        Ok(data)
    }
}

impl Drop for LuaInputBuffer<'_> {
    fn drop(&mut self) {
        unsafe {
            ibuf_reinit(self.ibuf_ptr);
        }
    }
}

pub(crate) fn lua_decode_rs_ibufs<'lua>(
    table: &Rc<IbufTable<'lua>>,
    len: usize,
) -> Result<Vec<(String, LuaInputBuffer<'lua>)>> {
    let mut ibufs = Vec::with_capacity(len);
    let iter = table.iter::<StringInLua<_>, CDataOnStack<_>>();
    for item in iter {
        let (rs, mut ibuf_raw) = item.map_err(|e| TntError::other(format!("{e}")))?;
        let ibuf = LuaInputBuffer {
            ibuf_ptr: ibuf_raw.data_mut().as_mut_ptr() as *mut Ibuf,
            _guard: Rc::clone(table),
        };
        ibufs.push(((*rs).to_string(), ibuf));
    }
    Ok(ibufs)
}

/// The pool never keeps more free Lua threads than this, even when
/// `sql_runtime_concurrency_max` is set huge to lift the limit.
const SQL_LUA_POOL_CAPACITY_MAX: u64 = 1024;

/// Free Lua threads the pool keeps between SQL calls into Lua.
///
/// `sql_runtime_concurrency_max` bounds concurrent SQL queries, and a query
/// usually holds one Lua thread at a time, so once warmed up the pool creates
/// no threads while the busy ones fit in its capacity. The pool does not limit
/// concurrent calls: without a free thread a call creates one, and a thread
/// returned to a full pool is dropped, as `tarantool::lua_state()` does.
fn sql_lua_pool_capacity() -> usize {
    crate::sql::concurrency::sql_runtime_concurrency_max().min(SQL_LUA_POOL_CAPACITY_MAX) as usize
}

#[derive(Default)]
struct SqlLuaPool {
    idle: Vec<LuaThread>,
    busy: usize,
    created: u64,
}

thread_local! {
    // SQL and Lua run only in the TX thread.
    static SQL_LUA_POOL: RefCell<SqlLuaPool> = RefCell::default();
}

/// A Lua thread for SQL calls into Lua, taken from the pool.
///
/// A new Lua thread per call costs an allocation, a registry slot and garbage
/// for the collector. A fiber keeps its thread while a call yields, so unlike
/// the main Lua stack, the thread is never shared by two pending calls.
pub(crate) struct PooledLua(Option<LuaThread>);

impl Deref for PooledLua {
    type Target = LuaThread;

    fn deref(&self) -> &LuaThread {
        self.0.as_ref().expect("taken only on drop")
    }
}

impl Drop for PooledLua {
    fn drop(&mut self) {
        let thread = self.0.take().expect("dropped once");
        // Values left on the stack mean the thread was used other than through
        // tlua's `lua_pcall`. A panic needs no check: the picodata panic hook
        // aborts the process before any unwinding.
        // SAFETY: the thread is alive, and Lua runs only in the TX thread.
        let clean = unsafe { lua::lua_gettop(thread.as_lua()) == 0 };
        let capacity = sql_lua_pool_capacity();
        // Dropping a thread here is safe: `luaL_unref` runs no Lua code.
        SQL_LUA_POOL.with_borrow_mut(|pool| {
            pool.busy -= 1;
            if clean {
                pool.idle.push(thread);
            }
            // The capacity shrinks when `sql_runtime_concurrency_max` is lowered.
            pool.idle.truncate(capacity);
        });
    }
}

/// Take a free Lua thread from the pool or create a new one.
pub(crate) fn sql_lua_state() -> PooledLua {
    let thread = SQL_LUA_POOL.with_borrow_mut(|pool| {
        pool.busy += 1;
        let thread = pool.idle.pop();
        if thread.is_none() {
            pool.created += 1;
        }
        thread
    });
    // Created outside the borrow: `lua_newthread` can run the GC and its finalizers.
    PooledLua(Some(thread.unwrap_or_else(tarantool::lua_state)))
}

#[derive(tlua::PushInto)]
pub(crate) struct SqlLuaPoolStats {
    /// Free threads in the pool.
    pub idle: usize,
    /// Threads taken by calls now.
    pub busy: usize,
    /// Threads created since the start.
    pub created: u64,
}

pub(crate) fn sql_lua_pool_stats() -> SqlLuaPoolStats {
    SQL_LUA_POOL.with_borrow(|pool| SqlLuaPoolStats {
        idle: pool.idle.len(),
        busy: pool.busy,
        created: pool.created,
    })
}

pub(crate) fn lua_single_plan_dispatch<'lua, T>(
    lua: &'lua LuaThread,
    args: T,
    replicasets: &[String],
    timeout: Duration,
    tier: Option<&str>,
    read_preference: &str,
    do_two_step: bool,
) -> Result<Rc<IbufTable<'lua>>>
where
    T: PushInto<LuaState>,
    T::Err: std::fmt::Debug,
    Void: From<<T as PushInto<*mut lua_State>>::Err>,
{
    let tier = tier.map(|s| s.to_string());
    let func = sql_lua_function(lua, SqlLuaFn::SinglePlanDispatch)?;

    let call_res = func.into_call_with_args::<LuaTable<_>, _>((
        args,
        replicasets,
        timeout.as_secs_f64(),
        tier,
        read_preference,
        do_two_step,
    ));
    match call_res {
        Ok(v) => Ok(Rc::new(v)),
        Err(e) => Err(TarantoolError::new(
            TarantoolErrorCode::ProcLua,
            format!("{}", LuaError::from(e)),
        )
        .into()),
    }
}

pub(crate) fn lua_custom_plan_dispatch<'lua, T>(
    lua: &'lua LuaThread,
    args: T,
    timeout: Duration,
    tier: Option<&str>,
    read_preference: &str,
    do_two_step: bool,
) -> Result<Rc<IbufTable<'lua>>>
where
    T: PushInto<LuaState>,
    T::Err: std::fmt::Debug,
    Void: From<<T as PushInto<*mut lua_State>>::Err>,
{
    let tier = tier.map(|s| s.to_string());
    let func = sql_lua_function(lua, SqlLuaFn::CustomPlanDispatch)?;

    let call_res = func.into_call_with_args::<IbufTable, _>((
        args,
        timeout.as_secs_f64(),
        tier,
        read_preference,
        do_two_step,
    ));
    match call_res {
        Ok(v) => Ok(Rc::new(v)),
        Err(e) => Err(TarantoolError::new(
            TarantoolErrorCode::ProcLua,
            format!("{}", LuaError::from(e)),
        )
        .into()),
    }
}

pub(crate) fn bucket_into_rs(
    lua: &LuaThread,
    bucket_id: u64,
    tier: Option<&str>,
    deadline: ::tarantool::time::Instant,
) -> Result<String> {
    let timeout = deadline.duration_since(Instant::now_fiber()).as_secs_f64();
    let mut percent = [0.001, 0.01, 0.03, 0.06, 0.1, 0.2, 0.3].into_iter();
    loop {
        match bucket_into_rs_impl(lua, bucket_id, tier) {
            Ok(rs) => return Ok(rs),
            Err(err) => {
                let box_err = err.into_box_error();
                if !is_bucket_route_retriable(&box_err) {
                    return Err(box_err.into());
                }
                // Storage may be restarting, or a newly-promoted master's
                // connection may not be established yet during a handover.
                let Some(percent) = percent.next() else {
                    return Err(box_err.into());
                };
                if fiber::clock() > deadline {
                    return Err(box_err.into());
                }
                ::tarantool::fiber::sleep(Duration::from_secs_f64(timeout * percent));
            }
        }
    }
}

fn is_bucket_route_retriable(error: &BoxError) -> bool {
    let code = error.error_code();
    code == VshardErrorCode::UnreachableReplicaset as u32
        || code == VshardErrorCode::NoRouteToBucket as u32
        // Mirror vshard's `error_is_timeout`: a route/discovery `callrw` can time
        // out (fixed 0.5s `CALL_TIMEOUT_MIN`) while the master connection is being
        // (re)established during a handover. This is as transient as the vshard
        // codes above and must self-heal within the query deadline, not fail.
        || code == TarantoolErrorCode::Timeout as u32
        || error.error_type() == "TimedOut"
        || error.message() == "timed out"
        || (code == TarantoolErrorCode::ProcLua as u32 && error.message() == "Timeout exceeded")
}

fn bucket_into_rs_impl(lua: &LuaThread, bucket_id: u64, tier: Option<&str>) -> Result<String> {
    let func = sql_lua_function(lua, SqlLuaFn::BucketIntoRs)?;

    match func.call_with_args::<(Option<String>, Option<BoxError>), _>((bucket_id, tier)) {
        Ok((Some(rs), _)) => Ok(rs),
        Ok((None, Some(err))) => Err(err.into()),
        Ok((None, None)) => Err(TarantoolError::new(
            TarantoolErrorCode::ProcLua,
            "Getting a bucket replicaset: unexpected empty result from vshard".to_string(),
        )
        .into()),
        Err(e) => Err(TarantoolError::new(
            TarantoolErrorCode::ProcLua,
            format!("{}", LuaError::from(e)),
        )
        .into()),
    }
}

pub(crate) fn reference_add(rid: i64, sid: &str, timeout: Duration) -> Result<()> {
    let lua = sql_lua_state();
    let func = sql_lua_function(&lua, SqlLuaFn::RefAdd)?;

    match func.call_with_args::<(Option<bool>, Option<VshardError>), _>((
        rid,
        sid,
        timeout.as_secs_f64(),
    )) {
        Ok((Some(_), _)) => Ok(()),
        Ok((None, Some(err))) => Err(err.to_tarantool_error().into()),
        Ok((None, None)) => Err(TarantoolError::new(
            TarantoolErrorCode::ProcLua,
            "Adding a storage reference: unexpected empty result from vshard".to_string(),
        )
        .into()),
        Err(e) => Err(TarantoolError::new(
            TarantoolErrorCode::ProcLua,
            format!("{}", LuaError::from(e)),
        )
        .into()),
    }
}

pub(crate) fn reference_use(rid: i64, sid: &str) -> Result<()> {
    let lua = sql_lua_state();
    let func = sql_lua_function(&lua, SqlLuaFn::RefUse)?;

    match func.call_with_args::<(Option<bool>, Option<VshardError>), _>((rid, sid)) {
        Ok((Some(_), _)) => Ok(()),
        Ok((None, Some(err))) => Err(err.to_tarantool_error().into()),
        Ok((None, None)) => Err(TarantoolError::new(
            TarantoolErrorCode::ProcLua,
            "Using a storage reference: unexpected empty result from vshard".to_string(),
        )
        .into()),
        Err(e) => Err(TarantoolError::new(
            TarantoolErrorCode::ProcLua,
            format!("{}", LuaError::from(e)),
        )
        .into()),
    }
}

/// Release `count` storage refs taken without Lua, waking up a waiting bucket
/// move when they were the last ones (`sched.ref_end` of vshard).
pub(crate) fn sched_ref_end(count: u32) -> Result<()> {
    let lua = sql_lua_state();
    let func = sql_lua_function(&lua, SqlLuaFn::SchedRefEnd)?;
    func.call_with_args::<(), _>(count).map_err(|e| {
        TarantoolError::new(
            TarantoolErrorCode::ProcLua,
            format!("{}", LuaError::from(e)),
        )
        .into()
    })
}

pub(crate) fn reference_del(rid: i64, sid: &str) -> Result<()> {
    let lua = sql_lua_state();
    let func = sql_lua_function(&lua, SqlLuaFn::RefDel)?;

    match func.call_with_args((rid, sid)) {
        Ok(()) => Ok(()),
        Err(e) => Err(TarantoolError::new(
            TarantoolErrorCode::ProcLua,
            format!("{}", LuaError::from(e)),
        )
        .into()),
    }
}

#[derive(Debug, LuaRead)]
struct VshardError {
    message: String,
    r#type: String,
    code: i64,
    name: String,
}

impl VshardError {
    fn to_tarantool_error(&self) -> TarantoolError {
        TarantoolError::new(
            TarantoolErrorCode::ProcLua,
            format!(
                "vshard error: {} (type: {}, code: {}, name: {})",
                self.message, self.r#type, self.code, self.name
            ),
        )
    }
}

::tarantool::define_enum_with_introspection! {
    /// Lua functions that SQL calls, pinned in the Lua registry on the first call.
    enum SqlLuaFn {
        SinglePlanDispatch,
        CustomPlanDispatch,
        BucketIntoRs,
        SchedRefEnd,
        RefAdd,
        RefUse,
        RefDel,
    }
}

impl SqlLuaFn {
    /// The name in `pico.dispatch`, or in `pico.dispatch.lref` for the storage references.
    fn name(self) -> &'static str {
        match self {
            Self::SinglePlanDispatch => "single_plan_dispatch",
            Self::CustomPlanDispatch => "custom_plan_dispatch",
            Self::BucketIntoRs => "bucket_into_rs",
            Self::SchedRefEnd => "sched_ref_end",
            Self::RefAdd => "add",
            Self::RefUse => "use",
            Self::RefDel => "del",
        }
    }

    fn in_lref(self) -> bool {
        matches!(self, Self::RefAdd | Self::RefUse | Self::RefDel)
    }
}

thread_local! {
    /// Registry references to the pinned functions, `LUA_NOREF` until the first call.
    static SQL_LUA_FUNCTIONS: [Cell<std::ffi::c_int>; SqlLuaFn::MAX as usize + 1] =
        const { [const { Cell::new(lua::LUA_NOREF) }; SqlLuaFn::MAX as usize + 1] };
}

/// Push a Lua function that SQL calls. The first call finds it in
/// `pico.dispatch` and pins it in the Lua registry, later calls skip the lookup.
///
/// `pico.dispatch` is set once at startup, and its functions never change. If
/// one is redefined at runtime anyway, SQL keeps calling the pinned one.
fn sql_lua_function<'lua>(lua: &'lua LuaThread, f: SqlLuaFn) -> Result<SqlFunction<'lua>> {
    let l = lua.as_lua();
    let mut reference = SQL_LUA_FUNCTIONS.with(|refs| refs[f as usize].get());
    if reference == lua::LUA_NOREF {
        // The lookup does not yield, so another call could pin `f` meanwhile only
        // from a Lua finalizer the lookup runs; one registry slot leaks then.
        reference = pin_sql_lua_function(lua, f)?;
        SQL_LUA_FUNCTIONS.with(|refs| refs[f as usize].set(reference));
    }
    // SAFETY: `reference` pins a function; the guard pops it.
    let guard = unsafe {
        lua::lua_rawgeti(l, lua::LUA_REGISTRYINDEX, reference);
        PushGuard::new(lua, 1)
    };
    LuaFunction::lua_read(guard).map_err(|(_, e)| {
        TarantoolError::new(
            TarantoolErrorCode::ProcLua,
            format!("pinned function '{}': {e}", f.name()),
        )
        .into()
    })
}

/// Find `f` by the chain `pico.dispatch[.lref].<name>` and pin it in the registry.
fn pin_sql_lua_function(lua: &LuaThread, f: SqlLuaFn) -> Result<std::ffi::c_int> {
    fn pin<L: AsLua + std::fmt::Debug>(table: LuaTable<L>, name: &str) -> Result<std::ffi::c_int> {
        let func: LuaFunction<_> = table.into_get(name).map_err(|e| {
            TarantoolError::new(
                TarantoolErrorCode::NoSuchFunction,
                format!("no function '{name}': {e:?}"),
            )
        })?;
        let l = func.as_lua();
        // SAFETY: the lookup leaves the function on top of the stack. `luaL_ref`
        // pops its copy, and `func` pops the rest of the chain when dropped.
        unsafe {
            lua::lua_pushvalue(l, -1);
            Ok(lua::luaL_ref(l, lua::LUA_REGISTRYINDEX))
        }
    }

    let Some(pico): Option<LuaTable<_>> = lua.get("pico") else {
        return Err(TarantoolError::new(TarantoolErrorCode::NoSuchModule, "no module pico").into());
    };
    let dispatch: LuaTable<_> = pico.into_get("dispatch").map_err(|e| {
        TarantoolError::new(
            TarantoolErrorCode::NoSuchModule,
            format!("no module pico.dispatch: {e:?}"),
        )
    })?;
    if !f.in_lref() {
        return pin(dispatch, f.name());
    }
    let lref: LuaTable<_> = dispatch.into_get("lref").map_err(|e| {
        TarantoolError::new(
            TarantoolErrorCode::NoSuchModule,
            format!("no module pico.dispatch.lref: {e:?}"),
        )
    })?;
    pin(lref, f.name())
}

pub(crate) fn escape_bytes(data: &[u8]) -> String {
    let mut out = String::from("b\"");
    for &b in data {
        if b.is_ascii_graphic() || b == b' ' {
            out.push(b as char);
        } else {
            write!(&mut out, "\\x{b:02x}").unwrap();
        }
    }
    out.push('"');
    out
}

#[allow(clippy::manual_c_str_literals)]
mod tarantool_tests {
    use super::*;
    use std::ffi::c_char;
    use tarantool::tlua::{ffi as lua, AsLua};

    #[tarantool::test]
    fn test_dispatch_dml_dump_lua() {
        // Prepare msgpack with row_count = 5
        let mp = b"\xcc\x05";

        // Create port and add msgpack
        let mut port = Port::new_port_c();
        let port_c = unsafe { port.as_mut_port_c() };
        unsafe { port_c.add_mp(mp) };

        // Create temporary Lua state
        let lua_state = tarantool::tlua::TempLua::new();

        // Call dump_lua
        unsafe {
            dispatch_dml_dump_lua(port_c.as_mut_ptr(), lua_state.as_lua(), false);
        }

        unsafe {
            // Stack: [ result_table ]
            lua::lua_getfield(
                lua_state.as_lua(),
                -1,
                b"row_count\0".as_ptr() as *const c_char,
            );
            let val = lua::lua_tointeger(lua_state.as_lua(), -1);
            assert_eq!(val as u64, 5);

            // Pop value and table
            lua::lua_pop(lua_state.as_lua(), 2);
        }
    }

    #[tarantool::test]
    fn test_dispatch_explain_dump_lua() {
        // Prepare msgpack string "plan"
        const EXPLAIN_MP: &[u8] = b"\x91\xa4plan";

        let mut port = Port::new_port_c();
        let port_c = unsafe { port.as_mut_port_c() };
        unsafe { port_c.add_mp(EXPLAIN_MP) };

        let lua_state = tarantool::tlua::TempLua::new();
        let l = lua_state.as_lua();

        unsafe {
            dispatch_explain_dump_lua(port_c.as_mut_ptr(), l, false);

            assert!(!lua::lua_isnil(l, -1), "Explain row must exist");
            lua::lua_rawgeti(l, -1, 1);
            let s_ptr = lua::lua_tostring(l, -1);
            let s = std::ffi::CStr::from_ptr(s_ptr)
                .to_str()
                .expect("Failed to convert CStr to str");
            assert_eq!(s, "plan", "Expected 'plan' string");

            lua::lua_pop(l, 1);
        }
    }

    #[tarantool::test]
    fn test_dispatch_dql_dump_lua() {
        // [{"name":"id","type":"integer"}]
        const META_MP: &[u8] = b"\x91\x82\xa4name\xa2id\xa4type\xa7integer";
        // [7]
        const ROW_MP: &[u8] = b"\x91\x07";

        let mut port = Port::new_port_c();
        let port_c = unsafe { port.as_mut_port_c() };

        unsafe {
            port_c.add_mp(META_MP);
            port_c.add_mp(ROW_MP);
        }

        let lua_state = tarantool::tlua::TempLua::new();
        let l = lua_state.as_lua();

        unsafe {
            dispatch_dql_dump_lua(port_c.as_mut_ptr(), l, false);

            // Check metadata exists
            lua::lua_getfield(l, -1, b"metadata\0".as_ptr() as *const c_char);
            assert!(!lua::lua_isnil(l, -1), "metadata must exist");
            lua::lua_pop(l, 1);

            // Check rows and value
            lua::lua_getfield(l, -1, b"rows\0".as_ptr() as *const c_char);
            assert!(!lua::lua_isnil(l, -1), "rows must exist");

            // Get first row
            lua::lua_rawgeti(l, -1, 1);
            assert!(!lua::lua_isnil(l, -1), "first row must exist");

            // Get first value from row
            lua::lua_rawgeti(l, -1, 1);
            assert_eq!(lua::lua_tointeger(l, -1), 7, "row value must be 7");
            lua::lua_pop(l, 1);

            lua::lua_pop(l, 3);
        }
    }

    #[tarantool::test]
    fn test_dispatch_dql_dump_lua_decode_error() {
        // [{"name":"d","type":"datetime"}]
        const META_MP: &[u8] = b"\x91\x82\xa4name\xa1d\xa4type\xa8datetime";
        // [1970-01-01T00:00:00Z]
        const ROW_MP: &[u8] = b"\x91\xd7\x04\x00\x00\x00\x00\x00\x00\x00\x00";
        // A datetime out of the range tarantool supports.
        const BAD_ROW_MP: &[u8] = b"\x91\xd7\x04\xff\xff\xff\xff\xff\xff\xff\x7f";

        let mut port = Port::new_port_c();
        let port_c = unsafe { port.as_mut_port_c() };
        unsafe {
            port_c.add_mp(META_MP);
            port_c.add_mp(ROW_MP);
            port_c.add_mp(ROW_MP);
            port_c.add_mp(BAD_ROW_MP);
        }

        let lua = tarantool::lua_state();
        let l = lua.as_lua();
        unsafe {
            let top = lua::lua_gettop(l);
            dispatch_dql_dump_lua(port_c.as_mut_ptr(), l, false);
            assert_eq!(lua::lua_gettop(l), top + 2);
            assert!(lua::lua_isnil(l, -2));
        }
        let err: BoxError = (&lua).read_at(-1).map_err(|(_, e)| e).unwrap();
        assert!(err.message().contains("Failed to decode datetime"), "{err}");
    }

    #[tarantool::test]
    fn test_execute_dml_dump_lua() {
        let mp = b"\x91\xcc\x05"; // [5]
        let mut port = Port::new_port_c();
        let port_c = unsafe { port.as_mut_port_c() };
        unsafe { port_c.add_mp(mp) };

        let lua_state = tarantool::tlua::TempLua::new();
        let l = lua_state.as_lua();
        unsafe {
            execute_dml_dump_lua(port_c.as_mut_ptr(), l, false);
        }

        unsafe {
            lua::lua_getfield(l, -1, b"dml\0".as_ptr() as *const c_char);
            assert!(!lua::lua_isnil(l, -1), "dml must exist");
        }
    }

    #[tarantool::test]
    fn sql_lua_pool_drops_dirty_thread() {
        let lua = sql_lua_state();
        unsafe { lua::lua_pushinteger(lua.as_lua(), 1) };
        drop(lua);
        let stats = sql_lua_pool_stats();
        assert_eq!((stats.busy, stats.idle), (0, 0));
    }

    #[tarantool::test]
    fn sql_lua_pool_does_not_limit_concurrent_calls() {
        let capacity = sql_lua_pool_capacity();
        let threads: Vec<_> = (0..=capacity).map(|_| sql_lua_state()).collect();
        let distinct: std::collections::HashSet<_> = threads.iter().map(|l| l.as_lua()).collect();
        assert_eq!(distinct.len(), capacity + 1);
        assert_eq!(sql_lua_pool_stats().busy, capacity + 1);

        drop(threads);
        let stats = sql_lua_pool_stats();
        assert_eq!((stats.busy, stats.idle), (0, capacity));
    }

    #[tarantool::test]
    fn sql_lua_pool_thread_held_across_yield() {
        crate::tarantool::exec(
            "rawset(_G, 'sql_lua_pool_sleep', function(x) require('fiber').sleep(0.01) return x end)",
        )
        .unwrap();
        let call = |x: i64| {
            let lua = sql_lua_state();
            let f: LuaFunction<_> = lua.get("sql_lua_pool_sleep").unwrap();
            let res: i64 = f.into_call_with_args(x).unwrap();
            (res, lua.as_lua() as usize)
        };
        // `fiber::start` runs the fiber until it yields inside its Lua call.
        let first = fiber::start(move || call(1));
        let second = call(2);
        let first = first.join();
        assert_eq!((first.0, second.0), (1, 2));
        assert_ne!(first.1, second.1);
    }

    #[tarantool::test]
    fn sql_lua_pool_reuses_thread_after_errors() {
        crate::tarantool::exec("rawset(_G, 'sql_lua_pool_fail', function() error('boom') end)")
            .unwrap();
        crate::tarantool::exec("rawset(_G, 'sql_lua_pool_text', function() return 'text' end)")
            .unwrap();
        let lua = sql_lua_state();
        let l = lua.as_lua();
        let f: LuaFunction<_> = lua.get("sql_lua_pool_fail").unwrap();
        assert!(f.into_call::<()>().is_err());
        let f: LuaFunction<_> = lua.get("sql_lua_pool_text").unwrap();
        assert!(
            f.into_call::<i64>().is_err(),
            "a string is not read as a number"
        );
        drop(lua);
        assert_eq!(sql_lua_pool_stats().idle, 1);

        let lua = sql_lua_state();
        assert_eq!(lua.as_lua(), l);
        let f: LuaFunction<_> = lua.get("sql_lua_pool_text").unwrap();
        assert_eq!(f.into_call::<String>().unwrap(), "text");
    }

    #[tarantool::test]
    fn sql_lua_pool_reuses_thread_after_cancel() {
        crate::tarantool::exec(
            "rawset(_G, 'sql_lua_pool_sleep', function(x) require('fiber').sleep(x) return x end)",
        )
        .unwrap();
        let waiting = fiber::start(|| {
            let lua = sql_lua_state();
            let f: LuaFunction<_> = lua.get("sql_lua_pool_sleep").unwrap();
            f.into_call_with_args::<f64, _>(100.0).is_err()
        });
        assert_eq!(sql_lua_pool_stats().busy, 1);
        waiting.cancel();
        assert!(waiting.join(), "a cancelled fiber's Lua call fails");
        let stats = sql_lua_pool_stats();
        assert_eq!((stats.busy, stats.idle), (0, 1));

        let lua = sql_lua_state();
        let f: LuaFunction<_> = lua.get("sql_lua_pool_sleep").unwrap();
        assert_eq!(f.into_call_with_args::<f64, _>(0.0).unwrap(), 0.0);
    }

    const PICO_STUB: &str = "rawset(_G, 'pico', {dispatch = {
        sched_ref_end = function(count)
            rawset(_G, 'sched_ref_ended', (rawget(_G, 'sched_ref_ended') or 0) + count)
        end,
        lref = {use = function() return true end},
    }})";

    #[tarantool::test]
    fn sql_lua_function_is_called_by_pin() {
        crate::tarantool::exec(PICO_STUB).unwrap();
        crate::tarantool::exec("rawset(_G, 'sched_ref_ended', 0)").unwrap();
        sched_ref_end(1).unwrap();
        reference_use(1, "sid").unwrap();

        // Pinned functions no longer need `pico.dispatch`.
        crate::tarantool::exec("rawset(_G, 'pico', nil)").unwrap();
        sched_ref_end(2).unwrap();
        reference_use(1, "sid").unwrap();
        // The pinned function ran both times and got the count.
        let ended: u32 = crate::tarantool::eval("return sched_ref_ended").unwrap();
        assert_eq!(ended, 3);

        // Each call left the stack clean, so one thread served them all.
        let stats = sql_lua_pool_stats();
        assert_eq!((stats.idle, stats.created), (1, 1));
    }

    #[tarantool::test]
    fn sql_lua_function_lookup_failure_is_not_pinned() {
        crate::tarantool::exec("rawset(_G, 'pico', nil)").unwrap();
        let err = sched_ref_end(1).unwrap_err().to_string();
        assert!(err.contains("no module pico"), "{err}");

        crate::tarantool::exec(PICO_STUB).unwrap();
        let err = reference_del(1, "sid").unwrap_err().to_string();
        assert!(err.contains("no function 'del'"), "{err}");
        sched_ref_end(1).unwrap();

        // Failed lookups left the stack clean too.
        let stats = sql_lua_pool_stats();
        assert_eq!((stats.idle, stats.created), (1, 1));
    }
}
