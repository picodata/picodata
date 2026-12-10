use tarantool::session;

#[cfg(feature = "picodata")]
use tarantool::{
    auth::AuthMethod,
    error::{Error, TarantoolErrorCode},
    fiber,
    fiber::channel::Channel,
    net_box::{Conn, ConnOptions, Options},
    test::util::listen_port,
};

const GUEST_UID: u32 = 0;
const ADMIN_UID: u32 = 1;

#[tarantool::test]
pub fn uid() {
    let uid = session::uid().unwrap();
    assert_eq!(uid, ADMIN_UID);
}

#[tarantool::test]
pub fn euid() {
    let euid = session::euid().unwrap();
    assert_eq!(euid, ADMIN_UID);
}

fn cur() -> u32 {
    session::uid().unwrap()
}

#[tarantool::test]
pub fn su() {
    assert_eq!(cur(), ADMIN_UID);

    let su = session::su(GUEST_UID).unwrap();
    assert_eq!(cur(), GUEST_UID);

    drop(su);

    assert_eq!(cur(), ADMIN_UID);
}

/// `with_su` switches only the effective user of the current fiber: the
/// session user (`uid`) must stay unchanged inside the closure, `euid` must
/// reflect the switch, and both must be restored afterwards.
#[cfg(feature = "picodata")]
#[tarantool::test]
pub fn with_su() {
    assert_eq!(cur(), ADMIN_UID);

    session::with_su(GUEST_UID, || {
        assert_eq!(cur(), ADMIN_UID);
        assert_eq!(session::euid().unwrap(), GUEST_UID);
    })
    .unwrap();

    assert_eq!(cur(), ADMIN_UID);
    assert_eq!(session::euid().unwrap(), ADMIN_UID);
}

/// A nested `with_su` must restore the previously *effective* user on drop,
/// not the session user.
#[cfg(feature = "picodata")]
#[tarantool::test]
pub fn with_su_nested() {
    assert_eq!(cur(), ADMIN_UID);

    session::with_su(GUEST_UID, || {
        assert_eq!(session::euid().unwrap(), GUEST_UID);
        session::with_su(ADMIN_UID, || {
            assert_eq!(session::euid().unwrap(), ADMIN_UID);
        })
        .unwrap();
        assert_eq!(session::euid().unwrap(), GUEST_UID);
    })
    .unwrap();

    assert_eq!(session::euid().unwrap(), ADMIN_UID);
    assert_eq!(cur(), ADMIN_UID);
}

/// Regression test: `with_su` used to restore the *session* user on drop,
/// silently ending a fiber-local switch made by `box.session.su(user, func)`.
/// After a `with_su` returns inside the Lua callback, the effective user must
/// still be the one set by the Lua `su`.
#[cfg(feature = "picodata")]
#[tarantool::test]
pub fn with_su_preserves_lua_su() {
    let lua = tarantool::lua_state();
    let (effective_user, session_user): (String, String) = lua
        .eval_with(
            "return box.session.su('guest', ...)",
            tarantool::tlua::function0(|| {
                session::with_su(ADMIN_UID, || {
                    assert_eq!(session::euid().unwrap(), ADMIN_UID);
                })
                .unwrap();
                // The with_su switch must not end the surrounding Lua su.
                (
                    session::effective_user_name().unwrap(),
                    session::user_name().unwrap(),
                )
            }),
        )
        .unwrap();
    assert_eq!(effective_user, "guest");
    assert_eq!(session_user, "admin");
    // The two-argument Lua su form restores the effective user on return.
    assert_eq!(session::euid().unwrap(), ADMIN_UID);
}

/// An error returned by the closure propagates through `with_su` with the
/// credentials already restored.
#[cfg(feature = "picodata")]
#[tarantool::test]
pub fn with_su_propagates_closure_error() {
    let res: Result<Result<(), String>, Error> = session::with_su(GUEST_UID, || -> Result<
        (),
        String,
    > {
        assert_eq!(session::euid().unwrap(), GUEST_UID);
        Err("expected error".into())
    });
    assert_eq!(res.unwrap().unwrap_err(), "expected error");
    assert_eq!(session::euid().unwrap(), ADMIN_UID);
    assert_eq!(cur(), ADMIN_UID);
}

// A panic out of the closure aborts the process: the callback has the `C`
// ABI, so it cannot unwind through the C caller. There is no test for it
// here: an expected abort needs a child process, and this suite runs in one.

/// `with_su` as the first thing a fresh fiber does. A fresh fiber has
/// neither a session nor credentials, so `with_su` must give it credentials
/// before saving them. Otherwise the first use of the session in the
/// closure cancels the switch, and after the return the fiber is left with
/// a session and no credentials, which gives it a second session.
#[cfg(feature = "picodata")]
#[tarantool::test]
pub fn with_su_in_fiber_without_session() {
    let (euid_at_entry, euid_inside, euid_after, id_inside, id_after) =
        fiber::Builder::new()
            .func(|| {
                let lua = tarantool::lua_state();
                let session_id = || -> u64 { lua.eval("return box.session.id()").unwrap() };

                let inside = session::with_su(GUEST_UID, || {
                    let euid_at_entry = session::euid().unwrap();
                    // The first use of the session gives the fiber one.
                    let id_inside = session_id();
                    let euid_inside = session::euid().unwrap();
                    (euid_at_entry, id_inside, euid_inside)
                })
                .unwrap();
                let (euid_at_entry, id_inside, euid_inside) = inside;

                let euid_after = session::euid().unwrap();
                let id_after = session_id();
                (euid_at_entry, euid_inside, euid_after, id_inside, id_after)
            })
            .start()
            .unwrap()
            .join();

    // The session created in the closure does not cancel the switch.
    assert_eq!(euid_at_entry, GUEST_UID);
    assert!(id_inside > 0);
    assert_eq!(euid_inside, GUEST_UID);
    // The restore gives the fiber the user of that same session.
    assert_eq!(euid_after, ADMIN_UID);
    assert_eq!(id_after, id_inside);
}

/// Previously, `su()` assumed that reading the current user ID was infallible
/// and called `Result::expect` on `uid()`. If another session deleted the
/// authenticated user, `uid()` returned an error and `su()` panicked even
/// though its API returns `Result`. Instead, `su()` should propagate that
/// error to its caller without changing the session.
///
/// To verify this, switch this session to `user_name`, then delete that user
/// through the separate `dropper` connection (Tarantool prevents a session from
/// dropping its own active user). Check that both `uid()` and `su()` return
/// errors, then drop the original `SuGuard` and verify that it restores the
/// admin user and leaves the session usable.
#[cfg(feature = "picodata")]
#[tarantool::test]
pub fn su_after_current_user_is_dropped() {
    let lua = tarantool::lua_state();
    let user_name = "test_su_dropped_user";
    lua.exec_with("box.schema.user.create(...)", user_name)
        .unwrap();
    let user_id = session::user_id_by_name(user_name).unwrap();
    let dropper = Conn::new(
        ("127.0.0.1", listen_port()),
        ConnOptions {
            user: "test_user".into(),
            password: "password".into(),
            auth_method: AuthMethod::ChapSha1,
            ..ConnOptions::default()
        },
        None,
    )
    .unwrap();

    let temporary_user = session::su(user_id).unwrap();
    dropper
        .eval(
            "box.schema.user.drop(...)",
            &(user_name,),
            &Options::default(),
        )
        .unwrap();

    let expected_code = TarantoolErrorCode::NoSuchUser as u32;
    assert!(matches!(
        session::uid(),
        Err(Error::Tarantool(error)) if error.error_code() == expected_code
    ));
    assert!(matches!(
        session::su(ADMIN_UID),
        Err(Error::Tarantool(error)) if error.error_code() == expected_code
    ));

    drop(temporary_user);
    assert_eq!(cur(), ADMIN_UID);
}

#[cfg(feature = "picodata")]
#[tarantool::test]
pub fn user_id_by_name() {
    assert_eq!(session::user_id_by_name("guest").unwrap(), GUEST_UID);
    assert_eq!(session::user_id_by_name("admin").unwrap(), ADMIN_UID);
}

#[cfg(feature = "picodata")]
#[tarantool::test]
pub fn effective_user_name() {
    assert_eq!(session::user_name().unwrap(), "admin");
    assert_eq!(session::effective_user_name().unwrap(), "admin");

    // Unlike `session::su`, `box.session.su(user, func)` switches only the
    // effective user.
    let lua = tarantool::lua_state();
    let (session_user, effective_user): (String, String) = lua
        .eval_with(
            "return box.session.su('guest', ...)",
            tarantool::tlua::function0(|| {
                (
                    session::user_name().unwrap(),
                    session::effective_user_name().unwrap(),
                )
            }),
        )
        .unwrap();
    assert_eq!(session_user, "admin");
    assert_eq!(effective_user, "guest");
}

/// `with_su` nested inside a session-wide `su()` (the `SuGuard` form): the
/// inner fiber-local switch must restore the *effective* user back to the
/// session-wide target, and dropping the outer guard must restore the
/// original session user.
#[cfg(feature = "picodata")]
#[tarantool::test]
pub fn with_su_inside_session_su() {
    let lua = tarantool::lua_state();
    let name = "test_su_wrapper_in_su_guard";
    lua.exec_with("box.schema.user.create(..., {if_not_exists = true})", name)
        .unwrap();
    let user_id = session::user_id_by_name(name).unwrap();

    let su = session::su(user_id).unwrap();
    assert_eq!(cur(), user_id);
    assert_eq!(session::euid().unwrap(), user_id);

    session::with_su(GUEST_UID, || {
        assert_eq!(session::euid().unwrap(), GUEST_UID);
        // The session user is untouched by the fiber-local switch.
        assert_eq!(cur(), user_id);
    })
    .unwrap();

    // The fiber points at the session credentials again, which hold the
    // outer switch's target.
    assert_eq!(session::euid().unwrap(), user_id);
    assert_eq!(cur(), user_id);

    drop(su);
    assert_eq!(cur(), ADMIN_UID);
    assert_eq!(session::euid().unwrap(), ADMIN_UID);

    lua.exec_with("box.schema.user.drop(..., {if_exists = true})", name)
        .unwrap();
}

/// The session-wide `su()` called from inside `with_su` rewrites the
/// shared session credentials *in place* (`credentials_reset()` keeps the
/// address). `with_su` restores the fiber by pointer, so it lands on
/// whatever the inner session-wide switch left in the session template:
/// after `with_su` returns, the *session* is left switched. This is
/// inherited from the Lua `box.session.su(user, func)` form, which behaves
/// the same way; the lesson is that `with_su` cannot shield the session
/// from a session-wide switch made by code running inside it.
#[cfg(feature = "picodata")]
#[tarantool::test]
pub fn with_su_session_su_inside_pollutes_session_user() {
    let lua = tarantool::lua_state();
    let name = "test_su_pollute_user";
    lua.exec_with("box.schema.user.create(..., {if_not_exists = true})", name)
        .unwrap();
    let user_id = session::user_id_by_name(name).unwrap();

    let original = cur();
    assert_eq!(original, ADMIN_UID);

    session::with_su(GUEST_UID, || {
        assert_eq!(session::euid().unwrap(), GUEST_UID);
        assert_eq!(cur(), original);

        // A session-wide switch left un-restored. (The `session::su()` guard
        // would re-su back to the original user on drop, undoing the change
        // - so call the Lua one-argument form directly.)
        lua.exec_with("box.session.su(...)", user_id).unwrap();
        // The form-1 switch sets this fiber to the session template too.
        assert_eq!(session::euid().unwrap(), user_id);
    })
    .unwrap();

    // The pointer restore lands on the rewritten session template: both
    // the session user and the effective user are now the inner target.
    assert_eq!(cur(), user_id);
    assert_eq!(session::euid().unwrap(), user_id);

    // Restore the session. (Not `session::su()`: the guard captures the
    // current - polluted - session user on creation and would re-su back
    // to it on drop.)
    lua.exec_with("box.session.su(...)", original).unwrap();
    assert_eq!(cur(), original);
    assert_eq!(session::euid().unwrap(), original);

    lua.exec_with("box.schema.user.drop(..., {if_exists = true})", name)
        .unwrap();
}

/// Privilege changes made while `with_su` is active are picked up live by
/// the running closure: the temporary credentials stay linked into the
/// target user's credentials list, and a grant/revoke updates every bound
/// credentials object in place. Here the revocation is performed by a
/// fiber spawned inside the closure, which runs as admin: spawned fibers
/// do not inherit credentials and get an on-demand background session
/// bound to `admin` instead.
#[cfg(feature = "picodata")]
#[tarantool::test]
pub fn with_su_grants_propagate_into_active_switch() {
    let lua = tarantool::lua_state();
    lua.exec("box.schema.space.create('test_su_grants_space', {if_not_exists = true})")
        .unwrap();
    lua.exec("box.space.test_su_grants_space:create_index('pk', {parts = {{field = 1, type = 'unsigned'}}})")
        .unwrap();
    lua.exec("box.space.test_su_grants_space:replace{1}").unwrap();
    lua.exec("box.schema.user.grant('guest', 'read,write', 'space', 'test_su_grants_space', {if_not_exists = true})")
        .unwrap();

    let channel = Channel::new(1);

    let (revoker_euid, denial): (u32, String) = session::with_su(GUEST_UID, || {
        // The switch holds: the closure can read the space as guest.
        let v: i64 = lua
            .eval("return box.space.test_su_grants_space:select()[1][1]")
            .unwrap();
        assert_eq!(v, 1);

        let child_channel = channel.clone();
        fiber::Builder::new()
            .name("su_revoke_child")
            .func(move || {
                // The spawned fiber runs as admin, so it may revoke.
                let euid = session::euid().unwrap();
                let lua = tarantool::lua_state();
                lua.exec("box.schema.user.revoke('guest', 'read', 'space', 'test_su_grants_space')")
                    .unwrap();
                child_channel.send(euid).unwrap();
            })
            .start_non_joinable()
            .unwrap();

        // Wait for the revocation to commit, then read again: the running
        // closure must observe the change (live propagation, no snapshot).
        let revoker_euid = channel.recv().unwrap();
        let denial = lua
            .eval::<i64>("return box.space.test_su_grants_space:select()[1][1]")
            .unwrap_err()
            .to_string();
        (revoker_euid, denial)
    })
    .unwrap();

    // The fiber that did the revocation was not bound to the guest user:
    // it ran as admin (otherwise it could not have revoked at all).
    assert_eq!(revoker_euid, ADMIN_UID);
    assert!(
        denial.contains("denied for user 'guest'"),
        "unexpected error: {denial}"
    );

    // Cleanup, back as admin. Dropping the space removes the remaining
    // _priv rows referencing it.
    lua.exec("box.space.test_su_grants_space:drop()").unwrap();
}

/// The target user of `with_su` being dropped while the closure runs does
/// not disturb the switch and does not corrupt anything: dropping a user
/// unlinks all the credentials bound to it without clearing them
/// (`user_delete()`), and the subsequent `credentials_destroy()` of the
/// already-unlinked temporary credentials is a no-op (`rlist_shift()`
/// leaves the removed node self-linked), so there is no use-after-free.
///
/// Note that the closure does *not* keep working with a stale access mask
/// after the drop: a user can only be dropped once all its privileges are
/// revoked, the revocation propagates live into the bound temporary
/// credentials, so the closure loses its privileges before (or at the
/// moment of) the drop. A failing access check for a dropped user is
/// reported as "User <id> is not found" (`access_check_space()`).
#[cfg(feature = "picodata")]
#[tarantool::test]
pub fn with_su_target_user_dropped_midway() {
    let lua = tarantool::lua_state();
    let user_name = "test_su_dropped_midway_user";
    lua.exec_with("box.schema.user.create(..., {if_not_exists = true})", user_name)
        .unwrap();
    lua.exec("box.schema.space.create('test_su_dropped_midway_space', {if_not_exists = true})")
        .unwrap();
    lua.exec("box.space.test_su_dropped_midway_space:create_index('pk', {parts = {{field = 1, type = 'unsigned'}}})")
        .unwrap();
    lua.exec("box.space.test_su_dropped_midway_space:replace{1}").unwrap();
    lua.exec("box.schema.user.grant('test_su_dropped_midway_user', 'read', 'space', 'test_su_dropped_midway_space')")
        .unwrap();
    let user_id = session::user_id_by_name(user_name).unwrap();

    let channel = Channel::new(1);

    session::with_su(user_id, || {
        // The switch holds: the closure can read the space.
        let v: i64 = lua
            .eval("return box.space.test_su_dropped_midway_space:select()[1][1]")
            .unwrap();
        assert_eq!(v, 1);

        let child_channel = channel.clone();
        fiber::Builder::new()
            .name("su_drop_child")
            .func(move || {
                let lua = tarantool::lua_state();
                // A user can only be dropped once all its privileges are
                // revoked.
                lua.exec("box.schema.user.revoke('test_su_dropped_midway_user', 'read', 'space', 'test_su_dropped_midway_space')")
                    .unwrap();
                lua.exec("box.schema.user.drop('test_su_dropped_midway_user')")
                    .unwrap();
                child_channel.send(()).unwrap();
            })
            .start_non_joinable()
            .unwrap();
        channel.recv().unwrap();

        // The user is gone (and the revoke before the drop propagated into
        // the temporary credentials live), so the closure can no longer
        // read the space - but the error is a plain failure, not a crash:
        // the unlinked credentials are still valid memory until the
        // wrapper returns.
        let err = lua
            .eval::<i64>("return box.space.test_su_dropped_midway_space:select()[1][1]")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("is not found"),
            "unexpected error: {err}"
        );
        assert_eq!(session::euid().unwrap(), user_id);
    })
    .unwrap();

    // After the wrapper: the original user is back...
    assert_eq!(session::euid().unwrap(), ADMIN_UID);
    assert_eq!(cur(), ADMIN_UID);

    // ...and the dropped user can no longer be switched to. The
    // `credentials_destroy()` of the temporary credentials ran on the
    // already-unlinked node above: no crash here means no use-after-free.
    let err = session::with_su(user_id, || ()).unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("not found"),
        "unexpected error: {err}"
    );

    lua.exec("box.space.test_su_dropped_midway_space:drop()").unwrap();
}

/// Which user becomes the owner of a space created inside `with_su()`: the
/// session user or the effective (su target) user?
///
/// The owner cannot be omitted in the `_space` insert: tarantool reads the
/// uid field unconditionally (`space_def_new_from_tuple()`), there is no
/// server-side default, so every creator writes the owner itself. Both APIs
/// must record the *effective* user, like the Lua `box.schema.space.create()`
/// does (`box.session.euid()`): the DDL privilege check is performed against
/// the effective user (`access_check_ddl()`), so the owner is the user whose
/// privileges made the creation possible.
///
/// `create_space()` used to record `session::uid()` - the session user -
/// so a space created under `with_su()` belonged to the caller user
/// instead of the su target, unlike in Lua. The fix switched it to the
/// effective user; this test pins that.
#[cfg(feature = "picodata")]
#[tarantool::test]
pub fn with_su_temporary_space_owner() {
    use tarantool::space::{Space, SpaceType};

    let lua = tarantool::lua_state();
    let user_name = "test_su_space_owner_user";
    lua.exec_with("box.schema.user.create(..., {if_not_exists = true})", user_name)
        .unwrap();
    // A universe grant is the standard DDL mask: the write into `_space`
    // needs write + usage (access_check_space()) and the alter.cc trigger
    // needs create (access_check_ddl()), both against the effective user.
    lua.exec_with("box.schema.user.grant(..., 'read,write,create,drop', 'universe')", user_name)
        .unwrap();
    let user_id = session::user_id_by_name(user_name).unwrap();

    let rust_space = "test_su_space_owner_rust";
    let lua_space = "test_su_space_owner_lua";

    let (rust_owner, lua_owner): (u32, u32) = session::with_su(user_id, || {
        // The session user stays the caller; the DDL below passes on the
        // effective (su target) user's privileges.
        assert_eq!(cur(), ADMIN_UID);
        assert_eq!(session::euid().unwrap(), user_id);

        // The Rust API path: a fully temporary space, as plugin migrations
        // create them.
        let space = Space::builder(rust_space)
            .space_type(SpaceType::Temporary)
            .create()
            .unwrap();
        let rust_owner = space.meta().unwrap().user_id;

        // The Lua API path, for contrast.
        lua.exec_with(
            "box.schema.space.create(..., {type = 'temporary', if_not_exists = true})",
            lua_space,
        )
        .unwrap();
        let lua_owner = Space::find(lua_space).unwrap().meta().unwrap().user_id;

        (rust_owner, lua_owner)
    })
    .unwrap();

    // Both APIs record the EFFECTIVE user: the space created under the su
    // target belongs to the su target, in the Rust API the same way as in
    // Lua.
    assert_eq!(rust_owner, user_id);
    assert_eq!(lua_owner, user_id);

    // Cleanup, back as admin.
    Space::find(rust_space).unwrap().drop().unwrap();
    Space::find(lua_space).unwrap().drop().unwrap();
    lua.exec_with("box.schema.user.revoke(..., 'read,write,create,drop', 'universe')", user_name)
        .unwrap();
    lua.exec_with("box.schema.user.drop(..., {if_exists = true})", user_name)
        .unwrap();
}

