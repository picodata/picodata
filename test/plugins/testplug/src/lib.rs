#![allow(clippy::disallowed_names)]

use picodata_plugin::background;
use picodata_plugin::background::CancellationToken;
use picodata_plugin::internal::types::{Dml, Op, Predicate};
use picodata_plugin::log::rs_log;
use picodata_plugin::plugin::interface::CallbackResult;
use picodata_plugin::plugin::prelude::*;
use picodata_plugin::system::tarantool;
use picodata_plugin::system::tarantool::datetime::Datetime;
use picodata_plugin::system::tarantool::decimal::Decimal;
use picodata_plugin::system::tarantool::error::BoxError;
use picodata_plugin::system::tarantool::index::{IndexOptions, IndexType, Part};
use picodata_plugin::system::tarantool::space::{Field, SpaceCreateOptions, SpaceType, UpdateOps};
use picodata_plugin::system::tarantool::tlua::{
    LuaFunction, LuaRead, LuaState, LuaThread, PushGuard, PushInto,
};
use picodata_plugin::system::tarantool::transaction::{self, TxnEvent};
use picodata_plugin::system::tarantool::trigger::{ReplaceEvent, TriggerGuard};
use picodata_plugin::system::tarantool::tuple::Tuple;
use picodata_plugin::system::tarantool::util::{DisplayAsHexBytes, IntoClones};
use picodata_plugin::system::tarantool::{fiber, index, tlua};
use picodata_plugin::transport::context::Context;
use picodata_plugin::transport::listener::PicoListener;
use picodata_plugin::transport::rpc;
use picodata_plugin::{internal, log, system};
use serde::{Deserialize, Serialize};
use std::cell::Cell;
use std::fmt::Display;
use std::rc::Rc;
use std::str::FromStr;
use std::sync;
use std::time::Duration;
use time_macros::datetime;

struct ErrInjection;

impl ErrInjection {
    pub fn init(services: &[&str]) {
        let lua = tarantool::lua_state();
        lua.exec("if _G['err_inj'] == nil then _G['err_inj'] = {} end")
            .unwrap();

        for &service in services {
            let exec_code = format!(
                r#"
                    if _G['err_inj']['{service}'] == nil then
                        _G['err_inj']['{service}'] = {{}}
                    end
                "#
            );
            lua.exec(&exec_code).unwrap();
        }
    }

    fn get_err_inj<T>(key: &str, service: &str) -> Option<T>
    where
        T: for<'a> LuaRead<PushGuard<LuaFunction<PushGuard<&'a LuaThread>>>>,
    {
        let lua = tarantool::lua_state();
        let code = format!("return _G['err_inj']['{service}']['{key}']");
        lua.eval(&code).unwrap()
    }

    pub fn err_at_on_start(service: &str) -> Option<bool> {
        Self::get_err_inj("on_start", service)
    }

    pub fn err_at_on_stop(service: &str) -> Option<bool> {
        Self::get_err_inj("on_stop", service)
    }

    pub fn err_at_on_leader_change(service: &str) -> Option<bool> {
        Self::get_err_inj("on_leader_change", service)
    }

    pub fn sleep_at_on_start_sec(service: &str) -> Option<u64> {
        Self::get_err_inj("on_start_sleep_sec", service)
    }

    pub fn err_at_on_config_validate(service: &str) -> Option<String> {
        Self::get_err_inj("on_config_validate", service)
    }

    pub fn err_at_on_config_change(service: &str) -> Option<String> {
        Self::get_err_inj("on_config_change", service)
    }
}

fn save_persisted_data(data: &str) {
    static ONCE: sync::Once = sync::Once::new();
    ONCE.call_once(|| {
        let space = tarantool::space::Space::create(
            "persisted_data",
            &SpaceCreateOptions {
                space_type: SpaceType::DataLocal,
                if_not_exists: true,
                format: Some(vec![Field::string("data")]),
                ..Default::default()
            },
        )
        .unwrap();
        let pk_idx = IndexOptions {
            r#type: Some(IndexType::Tree),
            unique: Some(true),
            parts: Some(vec![Part::new("data", index::FieldType::String)]),
            if_not_exists: Some(true),
            ..Default::default()
        };
        space.create_index("pk", &pk_idx).unwrap();
    });

    let space = tarantool::space::Space::find("persisted_data").unwrap();
    tarantool::say_info!("INSERT INTO persisted_data VALUES ('{data}')");
    space.replace(&(data,)).unwrap();
}

fn init_plugin_state_if_need(lua: &LuaThread, service: &str) {
    let exec_code = format!(
        r#"
            if _G['plugin_state'] == nil then
                _G['plugin_state'] = {{}}
            end
            if _G['plugin_state']['{service}'] == nil then
                _G['plugin_state']['{service}'] = {{}}
            end
            if _G['plugin_state']['data'] == nil then
                _G['plugin_state']['data'] = {{}}
            end
        "#
    );
    lua.exec(&exec_code).unwrap();
}

fn inc_callback_calls(service: &str, callback: &str) {
    let lua = tarantool::lua_state();
    init_plugin_state_if_need(&lua, service);
    let exec_code = format!(
        r#"
            if _G['plugin_state']['{service}']['{callback}'] == nil then
                _G['plugin_state']['{service}']['{callback}'] = 0
            end
            _G['plugin_state']['{service}']['{callback}'] = _G['plugin_state']['{service}']['{callback}'] + 1
        "#
    );
    lua.exec(&exec_code).unwrap();
}

fn update_plugin_config(service: &str, config: impl PushInto<LuaState>) {
    let lua = tarantool::lua_state();
    init_plugin_state_if_need(&lua, service);

    _ = lua.eval_with::<_, ()>(
        format!("_G['plugin_state']['{service}']['current_config'] = ...").as_ref(),
        config,
    );
}

fn save_last_seen_context(service: &str, ctx: &PicoContext) {
    let lua = tarantool::lua_state();
    init_plugin_state_if_need(&lua, service);

    lua.eval_with::<_, ()>(
        format!("_G['plugin_state']['{service}']['last_seen_ctx'] = {{ is_master = ... }}")
            .as_ref(),
        ctx.is_master(),
    )
    .unwrap();
}

#[derive(Serialize, Deserialize, Debug, tlua::Push, PartialEq)]
struct Service1Config {
    foo: bool,
    bar: i32,
    baz: Vec<String>,
}

struct Service1 {
    config: Option<Service1Config>,
}

impl Service for Service1 {
    type Config = Service1Config;

    fn on_config_change(
        &mut self,
        ctx: &PicoContext,
        new_config: Self::Config,
        old_config: Self::Config,
    ) -> CallbackResult<()> {
        if !ErrInjection::get_err_inj::<bool>("assert_config_changed", "testservice_1")
            .unwrap_or_default()
        {
            assert_ne!(new_config, old_config);
        }
        if let Some(err_text) = ErrInjection::err_at_on_config_change("testservice_1") {
            return Err(err_text.into());
        }
        save_last_seen_context("testservice_1", ctx);
        inc_callback_calls("testservice_1", "on_config_change");
        update_plugin_config("testservice_1", &new_config);

        Ok(())
    }

    fn on_start(&mut self, ctx: &PicoContext, config: Self::Config) -> CallbackResult<()> {
        if let Some(sleep_secs) = ErrInjection::sleep_at_on_start_sec("testservice_1") {
            fiber::sleep(Duration::from_secs(sleep_secs));
        }

        if ErrInjection::err_at_on_start("testservice_1").unwrap_or(false) {
            return Err("error at `on_start`".into());
        }

        save_last_seen_context("testservice_1", ctx);
        inc_callback_calls("testservice_1", "on_start");
        update_plugin_config("testservice_1", &config);

        self.config = Some(config);
        Ok(())
    }

    fn on_stop(&mut self, ctx: &PicoContext) -> CallbackResult<()> {
        if ErrInjection::err_at_on_stop("testservice_1").unwrap_or(false) {
            return Err("error at `on_stop`".into());
        }

        inc_callback_calls("testservice_1", "on_stop");
        save_last_seen_context("testservice_1", ctx);
        save_persisted_data("testservice_1_stopd");

        Ok(())
    }

    /// Called after replicaset master is changed
    fn on_leader_change(&mut self, ctx: &PicoContext) -> CallbackResult<()> {
        if ErrInjection::err_at_on_leader_change("testservice_1").unwrap_or(false) {
            return Err("error at `on_leader_change`".into());
        }

        save_last_seen_context("testservice_1", ctx);
        inc_callback_calls("testservice_1", "on_leader_change");

        Ok(())
    }
}

impl Service1 {
    pub fn new() -> Self {
        Service1 { config: None }
    }
}

#[derive(Serialize, Deserialize, Debug, tlua::Push, PartialEq)]
struct Service2Config {
    foo: i32,
}

struct Service2 {}

impl Service for Service2 {
    type Config = Service2Config;

    fn on_start(&mut self, ctx: &PicoContext, _: Self::Config) -> CallbackResult<()> {
        if ErrInjection::err_at_on_stop("testservice_2").unwrap_or(false) {
            return Err("error at `on_stop`".into());
        }

        inc_callback_calls("testservice_2", "on_start");
        save_last_seen_context("testservice_2", ctx);

        Ok(())
    }

    fn on_stop(&mut self, ctx: &PicoContext) -> CallbackResult<()> {
        if ErrInjection::err_at_on_stop("testservice_2").unwrap_or(false) {
            return Err("error at `on_stop`".into());
        }

        inc_callback_calls("testservice_2", "on_stop");
        save_last_seen_context("testservice_2", ctx);
        save_persisted_data("testservice_2_stopd");

        Ok(())
    }

    fn on_config_change(
        &mut self,
        _: &PicoContext,
        new_cfg: Self::Config,
        _: Self::Config,
    ) -> CallbackResult<()> {
        inc_callback_calls("testservice_2", "on_config_change");
        update_plugin_config("testservice_2", &new_cfg);
        Ok(())
    }
}

impl Service2 {
    pub fn new() -> Self {
        Self {}
    }
}

struct Service3;

fn save_in_lua(service: &str, key: &str, value: impl Display) {
    let lua = tarantool::lua_state();
    init_plugin_state_if_need(&lua, service);

    let value = value.to_string();
    lua.exec_with(
        "local key, value = ...
        _G['plugin_state']['data'][key] = value",
        (key, value),
    )
    .unwrap();
}

#[derive(Deserialize)]
struct Service3Config {
    test_type: String,
}

/// Parse the "space_id;id;value" request of the `cas` route registered by
/// [`Service3`] when its config has `test_type == "cas_restricted_user"`.
fn parse_cas_request(text: &str) -> Option<(u32, u64, &str)> {
    let mut parts = text.split(';');
    let space = parts.next()?.parse().ok()?;
    let id = parts.next()?.parse().ok()?;
    let value = parts.next()?;
    parts.next().is_none().then_some((space, id, value))
}

impl Service for Service3 {
    type Config = Service3Config;

    fn on_start(&mut self, ctx: &PicoContext, config: Self::Config) -> CallbackResult<()> {
        match config.test_type.as_str() {
            "internal" => {
                let version = internal::picodata_version();
                save_in_lua("testservice_3", "version", version);
                let rpc_version = internal::rpc_version();
                save_in_lua("testservice_3", "rpc_version", rpc_version);

                // get some instance info
                let i_info = internal::instance_info().unwrap();
                save_in_lua("testservice_3", "name", i_info.name());
                save_in_lua("testservice_3", "uuid", i_info.uuid());
                save_in_lua("testservice_3", "replicaset_name", i_info.replicaset_name());
                save_in_lua("testservice_3", "replicaset_uuid", i_info.replicaset_uuid());
                save_in_lua("testservice_3", "cluster_name", i_info.cluster_name());
                save_in_lua("testservice_3", "tier", i_info.tier());

                // get some raft information
                let raft_info = internal::raft_info();
                save_in_lua("testservice_3", "raft_id", raft_info.id());
                save_in_lua("testservice_3", "raft_term", raft_info.term());
                save_in_lua("testservice_3", "raft_index", raft_info.applied());

                let timeout = Duration::from_secs(10);

                // do CAS
                let space = system::tarantool::space::Space::find("author")
                    .unwrap()
                    .id();
                let (idx, term) = internal::cas::compare_and_swap(
                    Op::dml(Dml::insert(
                        space,
                        Tuple::new(&(101, "Alexander Pushkin")).unwrap(),
                        1,
                    )),
                    Predicate::new(raft_info.applied(), raft_info.term(), vec![]),
                    timeout,
                )
                .unwrap();
                internal::cas::wait_index(idx, Duration::from_secs(10)).unwrap();

                let mut ops = UpdateOps::new();
                ops.assign(1, "Alexander Blok").unwrap();
                let (idx, _term) = internal::cas::compare_and_swap(
                    Op::dml(Dml::update(space, &(101,), ops, 1).unwrap()),
                    Predicate::new(idx, term, vec![]),
                    timeout,
                )
                .unwrap();
                internal::cas::wait_index(idx, Duration::from_secs(10)).unwrap();
            }
            "sql" => {
                // DO SQL
                let insert_count = picodata_plugin::sql::query(
                    "INSERT INTO book (id, name, cost, last_buy) VALUES (?, ?, ?, ?)",
                )
                .bind(1)
                .bind("Ruslan and Ludmila")
                .bind(Decimal::from_str("1.1").unwrap())
                .bind(Datetime::from(datetime!(2023-11-11 2:03:19.35421 -3)))
                .execute()
                .unwrap();
                assert_eq!(insert_count, 1);

                let insert_count = picodata_plugin::sql::query(
                    "INSERT INTO book (id, name, cost, last_buy) VALUES (?, ?, ?, ?)",
                )
                .bind(2)
                .bind("Eugene Onegin")
                .bind(Decimal::from_str("2.2").unwrap())
                .bind(Datetime::from(datetime!(2023-11-11 2:03:19.35421 +14)))
                .execute()
                .unwrap();
                assert_eq!(insert_count, 1);

                #[derive(Deserialize, Debug, PartialEq)]
                struct Book {
                    id: u64,
                    name: String,
                    cost: Decimal,
                    last_buy: Datetime,
                }
                let books = picodata_plugin::sql::query("SELECT * from book ORDER BY id")
                    .fetch::<Book>()
                    .unwrap();

                assert_eq!(
                    books,
                    vec![
                        Book {
                            id: 1,
                            name: "Ruslan and Ludmila".to_string(),
                            cost: Decimal::from_str("1.1").unwrap(),
                            last_buy: Datetime::from(datetime!(2023-11-11 2:03:19.35421 -3)),
                        },
                        Book {
                            id: 2,
                            name: "Eugene Onegin".to_string(),
                            cost: Decimal::from_str("2.2").unwrap(),
                            last_buy: Datetime::from(datetime!(2023-11-11 2:03:19.35421 +14)),
                        },
                    ]
                );

                let out_of_range = Datetime::from(datetime!(9999-12-31 23:59:59 -1));
                for param in [out_of_range.into(), vec![out_of_range].into()] {
                    let err = picodata_plugin::sql::query_raw("SELECT ?", vec![param]).unwrap_err();
                    assert!(err.message().contains("datetime is out of range"), "{err}");
                }
                let bad_offset = Datetime::from(datetime!(2020-01-01 0:00 +15));
                let err = picodata_plugin::sql::query_raw("SELECT ?", vec![bad_offset.into()])
                    .unwrap_err();
                assert!(
                    err.message().contains("datetime offset is out of range"),
                    "{err}"
                );

                #[derive(Deserialize, Debug)]
                struct Row {
                    _d: Datetime,
                }
                let err = picodata_plugin::sql::query(
                    "SELECT to_date('10000-01-01 +1400', '%Y-%m-%d %z')",
                )
                .fetch::<Row>()
                .unwrap_err();
                assert!(err.message().contains("datetime is out of range"), "{err}");
            }
            "log" => {
                static TARANTOOL_LOGGER: tarantool::log::TarantoolLogger =
                    tarantool::log::TarantoolLogger::new();
                rs_log::set_logger(&TARANTOOL_LOGGER)
                    .map(|()| rs_log::set_max_level(rs_log::LevelFilter::Info))
                    .unwrap();
                log::info!("TEST MESSAGE");
            }
            "background" => {
                fn my_job(ct: CancellationToken) {
                    while ct.wait_timeout(Duration::from_millis(100)).is_err() {
                        save_persisted_data("background_job_running");
                    }
                    save_persisted_data("background_job_stopped");
                }

                ctx.register_job(my_job).unwrap();

                ctx.set_jobs_shutdown_timeout(Duration::from_secs(3));

                ctx.cancel_tagged_jobs("no-such-tag", Duration::from_secs(10))
                    .unwrap();

                let service = ctx.make_service_id();
                rpc::RouteBuilder::from(ctx)
                    .path("/test_cancel_tagged_basic")
                    .register(move |_, _| {
                        background_tests::test_cancel_tagged_basic(&service);

                        Ok(rpc::Response::empty())
                    })
                    .unwrap();

                let service = ctx.make_service_id();
                rpc::RouteBuilder::from(ctx)
                    .path("/test_cancel_tagged_timeout")
                    .register(move |_, _| {
                        background_tests::test_cancel_tagged_timeout(&service);

                        Ok(rpc::Response::empty())
                    })
                    .unwrap();
            }
            "background_slow_stop" => {
                // This job takes longer than the shutdown timeout to stop,
                // but we must still wait for the fiber to terminate before
                // unloading the library.
                fn slow_stop_job(ct: CancellationToken) {
                    while ct.wait_timeout(Duration::from_millis(50)).is_err() {
                        save_persisted_data("slow_stop_running");
                    }
                    // Sleep for longer than the shutdown timeout.
                    // The wait_job_finished will timeout, but we must still
                    // wait for this fiber to die before unloading the library.
                    fiber::sleep(Duration::from_millis(500));
                    save_persisted_data("slow_stop_done");
                }

                ctx.register_job(slow_stop_job).unwrap();
                // Set a very short timeout - shorter than the job's sleep
                ctx.set_jobs_shutdown_timeout(Duration::from_millis(100));
            }
            "background_concurrent_wait" => {
                // Test that multiple fibers can wait for the same job to finish.
                const JOB_TAG: &str = "concurrent_wait_job";

                // Control channel lets us delay job completion until both waiters are ready.
                let (control_tx, control_rx) = fiber::Channel::<()>::new(1).into_clones();

                background::register_tagged_job(
                    &ctx.make_service_id(),
                    move |ct: CancellationToken| {
                        ct.wait_timeout(tarantool::clock::INFINITY).ok();
                        _ = control_rx.recv(); // Wait for test to unblock us
                    },
                    JOB_TAG,
                )
                .unwrap();

                let service = ctx.make_service_id();
                rpc::RouteBuilder::from(ctx)
                    .path("/test_concurrent_wait")
                    .register(move |_, _| {
                        let n_success = Rc::new(Cell::new(0u32));

                        // Spawn two fibers that both wait on the same job
                        for name in ["waiter_a", "waiter_b"] {
                            let svc = service.clone();
                            let counter = n_success.clone();
                            fiber::Builder::new()
                                .name(name)
                                .func(move || {
                                    let res = background::cancel_jobs_by_tag(
                                        &svc,
                                        JOB_TAG,
                                        Duration::from_secs(5),
                                    );
                                    if res.is_ok_and(|r| r.n_timeouts == 0) {
                                        counter.set(counter.get() + 1);
                                    }
                                })
                                .start_non_joinable()
                                .unwrap();
                            // Small delay to ensure first fiber starts waiting before second
                            fiber::sleep(Duration::from_millis(50));
                        }

                        // Both fibers are now waiting - unblock the job
                        _ = control_tx.send(());

                        // Give fibers time to complete
                        fiber::sleep(Duration::from_millis(100));

                        if n_success.get() != 2 {
                            return Err(BoxError::new(
                                tarantool::error::TarantoolErrorCode::Unknown,
                                format!("expected 2 successes, got {}", n_success.get()),
                            ));
                        }

                        Ok(rpc::Response::empty())
                    })
                    .unwrap();
            }
            "validate_jwt" => {
                rpc::RouteBuilder::from(ctx)
                    .path("/validate_jwt")
                    .register(|input, _| {
                        let token = std::str::from_utf8(input.as_bytes()).unwrap();
                        let result = match picodata_plugin::authentication::validate_jwt(token) {
                            Ok(Some(ctx)) => {
                                format!("ok:{}:{}", ctx.username(), ctx.has_role("login"))
                            }
                            Ok(None) => "disabled".to_string(),
                            Err(e) => format!("err:{}", e.error_code()),
                        };
                        rpc::Response::from_bytes(result.as_bytes())
                    })
                    .unwrap();
            }
            "cas_restricted_user" => {
                // Registers a route that does a cas for the caller, to check
                // that it works for a user without access to the internal
                // `_raft_*` spaces (picodata#3381). The request is
                // "space_id;id;value": the space id is passed instead of the
                // name on purpose, because a name lookup reads `_space` under
                // the caller's credentials. The cas errors are reported to
                // the caller instead of unwrapped: a panic in a plugin
                // aborts the whole process. The only unwrap left is the
                // tuple construction, which cannot fail for the
                // already-parsed scalar values.
                rpc::RouteBuilder::from(ctx)
                    .path("/cas")
                    .register(|input, _| {
                        let request = std::str::from_utf8(input.as_bytes())
                            .ok()
                            .and_then(parse_cas_request);
                        let Some((space, id, value)) = request else {
                            return rpc::Response::from_bytes(b"err: bad request");
                        };
                        let raft_info = internal::raft_info();
                        let res = internal::cas::compare_and_swap(
                            Op::dml(Dml::insert(
                                space,
                                Tuple::new(&(id, value))
                                    .expect("tuple of scalar values is always serializable"),
                                1,
                            )),
                            Predicate::new(raft_info.applied(), raft_info.term(), vec![]),
                            Duration::from_secs(10),
                        );
                        let report = match res {
                            Ok((idx, term)) => format!("ok:{idx}:{term}"),
                            Err(e) => format!("err:{e}"),
                        };
                        rpc::Response::from_bytes(report.as_bytes())
                    })
                    .unwrap();
            }
            "authentication_unknown_user" => {
                // should fail
                picodata_plugin::authentication::authenticate(
                    "He-Who-Must-Not-Be-Named",
                    "wrong password here",
                )
                .expect_err("auth should fail (unknown user)");
            }
            "authentication_classic" => {
                let user = "sdk_auth_user";
                let password = "GreppablePassword1";

                // ok
                picodata_plugin::authentication::authenticate(user, password).unwrap();

                // should fail
                picodata_plugin::authentication::authenticate(user, "wrong password here")
                    .expect_err("auth should fail (incorrect password)");
            }
            "authentication_ldap" => {
                picodata_plugin::authentication::authenticate("ldapuser", "ldappass").unwrap();
            }
            "authentication_as_role" => {
                let error = picodata_plugin::authentication::authenticate("toy", "").unwrap_err();
                assert_eq!(error.error_code(), 47);
                assert_eq!(
                    error.message(),
                    "User not found or supplied credentials are invalid"
                );
            }
            "no_test" => {}
            "metrics" => {
                let drop_check = DropCheck;
                let metrics_closure = move || {
                    let _ = &drop_check;
                    "test_metric_1 1\ntest_metric_2 2".into()
                };

                ctx.register_metrics_callback(metrics_closure.clone())
                    .unwrap();
                // This call is idempotent
                ctx.register_metrics_callback(metrics_closure).unwrap();

                // Unless you try registerring a different callback
                let e = ctx
                    .register_metrics_callback(|| "other_metrics 69".into())
                    .unwrap_err();
                assert_eq!(e.to_string(), "FunctionExists: metrics handler for `testplug_sdk.testservice_3:v0.1.0` is already registered with a different handler");

                #[derive(Clone)]
                struct DropCheck;
                impl Drop for DropCheck {
                    fn drop(&mut self) {
                        save_persisted_data("drop was called for metrics closure");
                    }
                }
            }
            _ => {
                panic!("invalid test type")
            }
        }

        Ok(())
    }
}

#[allow(dead_code)]
#[derive(Deserialize)]
struct Service4Config {
    a: i64,
}

struct Service4 {}

impl Service for Service4 {
    type Config = Service4Config;
}

impl Service4 {
    fn new() -> Self {
        Self {}
    }
}

#[allow(dead_code)]
#[derive(Deserialize)]
struct Service4ConfigExtended {
    a: i64,
    b: i64,
}

struct Service4WithExtendedConfig {}

impl Service for Service4WithExtendedConfig {
    type Config = Service4ConfigExtended;
}

impl Service4WithExtendedConfig {
    fn new() -> Self {
        Self {}
    }
}

mod background_tests {
    use picodata_plugin::background;
    use picodata_plugin::plugin::interface::ServiceId;
    use picodata_plugin::system::tarantool::fiber;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    static _1_MS: Duration = Duration::from_millis(1);
    static _10_MS: Duration = Duration::from_millis(10);
    static _100_MS: Duration = Duration::from_millis(100);
    static _200_MS: Duration = Duration::from_millis(200);

    fn make_job(
        counter: &'static AtomicU64,
        iteration_duration: Duration,
    ) -> impl Fn(background::CancellationToken) {
        move |cancel_token: background::CancellationToken| {
            while cancel_token.wait_timeout(_1_MS).is_err() {
                counter.fetch_add(1, Ordering::SeqCst);
                fiber::sleep(iteration_duration);
            }
            counter.store(0, Ordering::SeqCst);
        }
    }

    pub fn test_cancel_tagged_basic(service: &ServiceId) {
        static COUNTER_1: AtomicU64 = AtomicU64::new(0);
        static COUNTER_2: AtomicU64 = AtomicU64::new(0);

        background::register_tagged_job(service, make_job(&COUNTER_1, _1_MS), "j1").unwrap();
        background::register_tagged_job(service, make_job(&COUNTER_1, _1_MS), "j1").unwrap();
        background::register_tagged_job(service, make_job(&COUNTER_2, _1_MS), "j2").unwrap();

        fiber::sleep(_10_MS);
        assert!(COUNTER_1.load(Ordering::SeqCst) > 0);
        assert!(COUNTER_2.load(Ordering::SeqCst) > 0);

        background::cancel_jobs_by_tag(service, "j1", _10_MS).unwrap();

        assert_eq!(COUNTER_1.load(Ordering::SeqCst), 0);
        assert_ne!(COUNTER_2.load(Ordering::SeqCst), 0);

        background::cancel_jobs_by_tag(service, "j2", _10_MS).unwrap();

        assert_eq!(COUNTER_1.load(Ordering::SeqCst), 0);
        assert_eq!(COUNTER_2.load(Ordering::SeqCst), 0);
    }

    pub fn test_cancel_tagged_timeout(service: &ServiceId) {
        static COUNTER: AtomicU64 = AtomicU64::new(0);

        let job_tag = "my tag";
        // this job cannot stop at 10ms interval
        background::register_tagged_job(service, make_job(&COUNTER, _100_MS), job_tag).unwrap();
        // but this job can
        background::register_tagged_job(service, make_job(&COUNTER, _1_MS), job_tag).unwrap();

        fiber::sleep(_10_MS);

        let result = background::cancel_jobs_by_tag(service, job_tag, _10_MS).unwrap();
        assert_eq!(result.n_total, 2);
        assert_eq!(result.n_timeouts, 1);
    }
}

////////////////////////////////////////////////////////////////////////////////
/// ServiceWithRpcTests
////////////////////////////////////////////////////////////////////////////////
struct ServiceWithRpcTests;

fn ping(input: rpc::Request, context: &mut Context) -> Result<rpc::Response, BoxError> {
    let raw_input = input.as_bytes();
    tarantool::say_info!(
        "got rpc request {} {}",
        context.path(),
        DisplayAsHexBytes(raw_input)
    );

    let info = internal::instance_info()?;
    let instance_name = info.name();

    let response = PingResponse {
        pong: "pong".into(),
        instance_name: instance_name.into(),
        raw_input: serde_bytes::ByteBuf::from(raw_input),
    };
    rpc::Response::encode_rmp_unnamed(&response)
}

#[derive(serde::Serialize, serde::Deserialize)]
struct PingResponse {
    pong: String,
    instance_name: String,
    raw_input: serde_bytes::ByteBuf,
}

impl Service for ServiceWithRpcTests {
    type Config = ();

    fn on_start(&mut self, context: &PicoContext, _: ()) -> CallbackResult<()> {
        rpc::RouteBuilder::from(context)
            .path("/ping")
            .register(ping)
            .unwrap();

        // Note: Registerring the same endpoint twice must work, because on_start callbacks must be idempotent
        rpc::RouteBuilder::from(context)
            .path("/ping")
            .register(ping)
            .unwrap();

        rpc::RouteBuilder::from(context)
            .path("/echo-context")
            .register(|_, context| {
                let mut fields = context.get_named_fields()?.clone();
                fields.insert("request_id".into(), context.request_id().to_string().into());
                fields.insert("path".into(), context.path().into());
                fields.insert("plugin_name".into(), context.plugin_name().into());
                fields.insert("service_name".into(), context.service_name().into());
                fields.insert("plugin_version".into(), context.plugin_version().into());

                rpc::Response::encode_rmp(&fields)
            })
            .unwrap();

        rpc::RouteBuilder::from(context)
            .path("/register")
            .register(|input, _| {
                #[derive(serde::Deserialize, Debug)]
                struct Request {
                    path: Option<String>,
                    service_info: (String, String, String),
                }

                let request: Request = input.decode_rmp()?;

                let (plugin, service, version) = &request.service_info;
                let mut builder =
                    unsafe { rpc::RouteBuilder::from_service_info(plugin, service, version) };
                if let Some(path) = &request.path {
                    builder = builder.path(path);
                }

                let was_dropped = Rc::new(Cell::new(false));
                let drop_check = DropCheck(was_dropped.clone());

                let res = builder.register(move |input, context| {
                    // drop_check is owned by this closure and will be dropped with it
                    _ = &drop_check;
                    ping(input, context)
                });

                if res.is_err() {
                    assert!(was_dropped.get());
                }

                res?;

                return Ok(rpc::Response::from_static(b""));

                struct DropCheck(Rc<Cell<bool>>);
                impl Drop for DropCheck {
                    fn drop(&mut self) {
                        self.0.set(true)
                    }
                }
            })
            .unwrap();

        rpc::RouteBuilder::from(context)
            .path("/proxy")
            .register(|input, context| {
                tarantool::say_info!(
                    "got rpc request {} {} {context:#?}",
                    context.path(),
                    DisplayAsHexBytes(input.as_bytes())
                );

                #[derive(serde::Deserialize, Debug)]
                struct Request {
                    path: String,
                    service_info: Option<(String, String, String)>,
                    instance_name: Option<String>,
                    replicaset_name: Option<String>,
                    bucket_id: Option<u64>,
                    tier_and_bucket_id: Option<(String, u64)>,
                    to_master: Option<bool>,
                    #[serde(with = "serde_bytes")]
                    input: Vec<u8>,
                }

                let request: Request = input.decode_rmp()?;

                let mut target = rpc::RequestTarget::Any;
                if let Some(instance_name) = &request.instance_name {
                    target = rpc::RequestTarget::InstanceName(instance_name);
                } else if let Some(replicaset_name) = &request.replicaset_name {
                    target = rpc::RequestTarget::ReplicasetName(
                        replicaset_name,
                        request.to_master.unwrap_or(false),
                    );
                } else if let Some(bucket_id) = &request.bucket_id {
                    target = rpc::RequestTarget::BucketId(
                        *bucket_id,
                        request.to_master.unwrap_or(false),
                    );
                } else if let Some((tier, bucket_id)) = &request.tier_and_bucket_id {
                    target = rpc::RequestTarget::TierAndBucketId(
                        tier,
                        *bucket_id,
                        request.to_master.unwrap_or(false),
                    );
                }

                let mut builder = rpc::RequestBuilder::new(target);
                if let Some((plugin, service, version)) = &request.service_info {
                    builder = builder
                        .plugin_service(plugin, service)
                        .plugin_version(version)
                } else {
                    builder = builder
                        .plugin_service(context.plugin_name(), context.service_name())
                        .plugin_version(context.plugin_version())
                }

                let mut timeout = Duration::from_secs(10);
                if let Some(t) = context.get("timeout")? {
                    timeout = Duration::from_secs_f64(t.float().unwrap());
                }

                let output = builder
                    .path(&request.path)
                    .input(rpc::Request::from_bytes(&request.input))
                    .timeout(timeout)
                    .send()?;

                tarantool::say_info!("{output:?}");

                Ok(output)
            })
            .unwrap();

        rpc::RouteBuilder::from(context)
            .path("/get_fiber_name")
            .register(|_, context| {
                let local = context.get("call_was_local").unwrap().unwrap();
                // NOTE: this is not necesarily so in general, but at this
                // moment this RPC endpoint is only invoked locally, so this
                // assertion holds
                assert_eq!(local.bool(), Some(true));

                let fiber_name = fiber::name();
                rpc::Response::from_bytes(fiber_name.as_bytes())
            })
            .unwrap();

        rpc::RouteBuilder::from(context)
            .path("/test_fiber_name_after_local_RPC")
            .register(move |_, context| {
                let plugin = context.plugin_name();
                let service = context.service_name();

                let info = internal::instance_info().unwrap();
                let my_name = info.name();

                let old_csw = fiber::csw();
                let old_name = "my_super_cool_fiber_name";
                fiber::set_name(old_name);

                let target = rpc::RequestTarget::InstanceName(my_name);
                let response = rpc::RequestBuilder::new(target)
                    .path("/get_fiber_name")
                    .plugin_service(plugin, service)
                    .plugin_version(context.plugin_version())
                    .input(rpc::Request::from_bytes(b""))
                    .timeout(Duration::from_secs(1))
                    .send()?;

                // handler invoked locally and hence no yields
                assert_eq!(fiber::csw(), old_csw);

                let response_bytes = response.as_bytes();
                let fiber_name_in_rpc = String::from_utf8(response_bytes.into()).unwrap();

                // handler changed the fiber name for the time handler ran
                assert_eq!(
                    fiber_name_in_rpc,
                    format!("{plugin}.{service}/get_fiber_name")
                );

                // and the current fiber's name is changed back
                assert_eq!(fiber::name(), old_name);

                // just a sanity check
                assert_ne!(fiber_name_in_rpc, old_name);

                Ok(rpc::Response::empty())
            })
            .unwrap();

        rpc::RouteBuilder::from(context)
            .path("/test_huge_response")
            .register(move |input, _context| {
                #[derive(serde::Deserialize, Debug)]
                struct Request {
                    n: u64,
                    m: u64,
                    k: usize,
                }

                let Request { n, m, k } = input.decode_rmp()?;

                tarantool::say_info!("generating data {n} vecs of {m} vecs of {k} bytes");

                let mut res = vec![];
                for _ in 0..n {
                    let mut row = vec![];
                    for _ in 0..m {
                        row.push(vec![0u8; k]);
                    }
                    res.push(row);
                }

                tarantool::say_info!("encoding the response");

                let response = rpc::Response::encode_rmp(&res)?;

                tarantool::say_info!("response size: {} bytes", response.as_bytes().len());

                Ok(response)
            })
            .unwrap();

        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct StringyConfig {
    stringy_string: String,
}

struct ServiceWithStringConfigValue;

impl Service for ServiceWithStringConfigValue {
    type Config = StringyConfig;
}

////////////////////////////////////////////////////////////////////////////////
// test_panic_in_plugin
////////////////////////////////////////////////////////////////////////////////

pub struct TestPanicInPlugin;
impl Service for TestPanicInPlugin {
    type Config = ();

    fn on_start(&mut self, context: &PicoContext, _: ()) -> CallbackResult<()> {
        _ = context;
        panic!("this is a unique phrase which makes it safe to use in a test");
    }
}

////////////////////////////////////////////////////////////////////////////////
// testing migration context validation
////////////////////////////////////////////////////////////////////////////////

#[migration_validator]
pub fn migration_validator(mv: &mut MigrationValidator) {
    mv.set_context_validator(|ctx| {
        if ctx.len() >= 3 {
            Err("this context is too long, man".into())
        } else {
            Ok(())
        }
    });
    mv.set_context_parameter_validator(|k, v| match k.as_str() {
        "always_ok_parameter" => Ok(()),
        "always_bad_parameter" => Err("don't use this parameter, please".into()),
        "short_parameter" => {
            if v.len() > 15 {
                Err("this parameter can't be that long!".into())
            } else {
                Ok(())
            }
        }
        _ => Ok(()),
    });
}

////////////////////////////////////////////////////////////////////////////////
// ...
////////////////////////////////////////////////////////////////////////////////

////////////////////////////////////////////////////////////////////////////////
/// ListenerService - for testing PicoListener API
////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Deserialize)]
struct ListenerServiceConfig {
    #[allow(dead_code)]
    enabled: bool,
}

struct ListenerService;

impl Service for ListenerService {
    type Config = ListenerServiceConfig;

    fn on_start(&mut self, ctx: &PicoContext, _cfg: Self::Config) -> CallbackResult<()> {
        use std::io::{Read, Write};

        eprintln!("ListenerService on_start called");

        let Some(listener) = PicoListener::bind(ctx)? else {
            eprintln!("Listener is disabled in configuration");
            return Ok(());
        };

        eprintln!("Listener bound successfully");
        eprintln!("Advertise address: {}", listener.advertise_address());
        eprintln!("TLS enabled: {}", listener.is_tls());
        if let Some(kind) = listener.tls_kind() {
            eprintln!("TLS kind: {}", kind);
        }

        ctx.register_job(move |cancel| {
            eprintln!("Listener job started");

            loop {
                if cancel
                    .wait_timeout(std::time::Duration::from_millis(100))
                    .is_ok()
                {
                    eprintln!("Listener job cancelled");
                    break;
                }

                match listener.accept() {
                    Ok((mut stream, addr)) => {
                        eprintln!("Accepted connection from {}", addr);
                        eprintln!("Connection is TLS: {}", stream.is_tls());
                        if let Err(e) = stream.set_nodelay(true) {
                            eprintln!("Failed to set TCP_NODELAY: {}", e);
                        }

                        let mut buf = [0u8; 1024];
                        match stream.read(&mut buf) {
                            Ok(n) if n > 0 => {
                                eprintln!("Read {} bytes", n);
                                if let Err(e) = stream.write_all(&buf[..n]) {
                                    eprintln!("Write error: {}", e);
                                }
                            }
                            Ok(_) => eprintln!("Connection closed by peer"),
                            Err(e) => eprintln!("Read error: {}", e),
                        }
                    }
                    Err(e) => {
                        if !e.to_string().contains("would block") {
                            eprintln!("Accept error: {}", e);
                        }
                    }
                }
            }
        })?;

        Ok(())
    }

    fn on_stop(&mut self, _ctx: &PicoContext) -> CallbackResult<()> {
        eprintln!("ListenerService stopped");
        Ok(())
    }
}

/// Used to test the API for custom plugin listeners: it will only retrieve the config, but won't implement the listener for you.
struct CustomListenerService;

impl Service for CustomListenerService {
    type Config = ListenerServiceConfig;

    fn on_start(&mut self, ctx: &PicoContext, _cfg: Self::Config) -> CallbackResult<()> {
        tarantool::say_info!("CustomListenerService on_start called");

        if let Some(listener) =
            picodata_plugin::transport::listener::get_plugin_listener_config(ctx)?
        {
            tarantool::say_info!("Listener configuration: {:?}", listener);
        } else {
            tarantool::say_info!("Listener is disabled in configuration");
        }

        Ok(())
    }

    fn on_stop(&mut self, _ctx: &PicoContext) -> CallbackResult<()> {
        tarantool::say_info!("CustomListenerService stopped");
        Ok(())
    }
}

/// Used to test that the transaction that accesses a vinyl space it doesn't have access to, picodata doesn't crash
struct VinylTxDenialService;

impl Service for VinylTxDenialService {
    type Config = ();

    fn on_start(&mut self, _ctx: &PicoContext, _cfg: Self::Config) -> CallbackResult<()> {
        picodata_plugin::authentication::authenticate("my_user", "T0pSecret!").unwrap();

        // check that the read fails without crashing
        _ = tarantool::transaction::transaction::<(), BoxError, _>(|| {
            let cool_space = tarantool::space::Space::find("my_cool_space").unwrap();

            // have read access on the table to make the transaction multi-statement
            assert!(cool_space.get(&(2,)).is_ok());

            let mut ops = UpdateOps::new();
            ops.add(2, 123).expect("the op is fine");
            // no write access on the table
            assert!(cool_space.update(&(1,), ops).is_err());

            Ok(())
        });

        Ok(())
    }
}

/// Test `on_cluster_leader_change` callback
struct OnRaftLeaderChangeService {
    on_cluster_leader_change_should_return_error: bool,
}

impl OnRaftLeaderChangeService {
    fn new() -> Self {
        OnRaftLeaderChangeService {
            on_cluster_leader_change_should_return_error: false,
        }
    }
}

#[allow(unused)]
#[derive(Deserialize)]
struct OnRaftLeaderChangeServiceConfig {
    on_cluster_leader_change_should_return_error: bool,
    dummy_value_to_change: i64,
}

impl Service for OnRaftLeaderChangeService {
    type Config = OnRaftLeaderChangeServiceConfig;

    fn on_start(&mut self, ctx: &PicoContext, config: Self::Config) -> CallbackResult<()> {
        let lua = tarantool::lua_state();
        let code = format!("_G['on_start_got_raft_leader'] = {}", ctx.is_raft_leader());
        lua.exec(&code).unwrap();

        self.on_cluster_leader_change_should_return_error =
            config.on_cluster_leader_change_should_return_error;
        Ok(())
    }

    fn on_cluster_leader_change(&mut self, ctx: &PicoContext) -> CallbackResult<()> {
        let lua = tarantool::lua_state();
        let code = format!(
            "_G['on_cluster_leader_change_got_raft_leader'] = {}",
            ctx.is_raft_leader()
        );
        lua.exec(&code).unwrap();

        if self.on_cluster_leader_change_should_return_error {
            return Err("the error that should happen in on_cluster_leader_change".into());
        }
        Ok(())
    }

    fn on_config_change(
        &mut self,
        ctx: &PicoContext,
        new_config: Self::Config,
        _old_config: Self::Config,
    ) -> CallbackResult<()> {
        let lua = tarantool::lua_state();
        let code = format!(
            "_G['on_config_change_got_raft_leader'] = {}",
            ctx.is_raft_leader()
        );
        lua.exec(&code).unwrap();

        self.on_cluster_leader_change_should_return_error =
            new_config.on_cluster_leader_change_should_return_error;
        Ok(())
    }

    fn on_replicaset_leader_change(&mut self, ctx: &PicoContext) -> CallbackResult<()> {
        let lua = tarantool::lua_state();
        let code = format!(
            "_G['on_replicaset_leader_change_got_raft_leader'] = {}",
            ctx.is_raft_leader()
        );
        lua.exec(&code).unwrap();

        Ok(())
    }

    fn on_health_check(&self, ctx: &PicoContext) -> CallbackResult<()> {
        let lua = tarantool::lua_state();
        let code = format!(
            "_G['on_health_check_got_raft_leader'] = {}",
            ctx.is_raft_leader()
        );
        lua.exec(&code).unwrap();

        Ok(())
    }

    fn on_stop(&mut self, ctx: &PicoContext) -> CallbackResult<()> {
        let lua = tarantool::lua_state();
        let code = format!("_G['on_stop_got_raft_leader'] = {}", ctx.is_raft_leader());
        lua.exec(&code).unwrap();

        Ok(())
    }
}

/// Test `on_leader_change` and `on_replicaset_leader_change` callbacks
#[derive(Default)]
struct TwoCallbacksOnReplicasetLeaderChangeService {
    on_leader_change_should_return_error: bool,
    on_replicaset_leader_change_should_return_error: bool,
}

#[allow(unused)]
#[derive(Deserialize)]
struct TwoCallbacksOnReplicasetLeaderChangeConfig {
    on_leader_change_should_return_error: bool,
    on_replicaset_leader_change_should_return_error: bool,
}

impl Service for TwoCallbacksOnReplicasetLeaderChangeService {
    type Config = TwoCallbacksOnReplicasetLeaderChangeConfig;

    fn on_replicaset_leader_change(&mut self, _ctx: &PicoContext) -> CallbackResult<()> {
        let lua = tarantool::lua_state();
        if self.on_replicaset_leader_change_should_return_error {
            lua.exec("_G['on_replicaset_leader_change_res'] = 'err'")
                .unwrap();
            Err("on_replicaset_leader_change returned an error!1!!".into())
        } else {
            lua.exec("_G['on_replicaset_leader_change_res'] = 'ok'")
                .unwrap();
            Ok(())
        }
    }

    fn on_leader_change(&mut self, _ctx: &PicoContext) -> CallbackResult<()> {
        let lua = tarantool::lua_state();
        if self.on_leader_change_should_return_error {
            lua.exec("_G['on_leader_change_res'] = 'err'").unwrap();
            Err("on_leader_change returned an error!!!".into())
        } else {
            lua.exec("_G['on_leader_change_res'] = 'ok'").unwrap();
            Ok(())
        }
    }

    fn on_config_change(
        &mut self,
        _ctx: &PicoContext,
        new_config: Self::Config,
        _old_config: Self::Config,
    ) -> CallbackResult<()> {
        self.on_leader_change_should_return_error = new_config.on_leader_change_should_return_error;
        self.on_replicaset_leader_change_should_return_error =
            new_config.on_replicaset_leader_change_should_return_error;
        Ok(())
    }
}

/// Test audit from plugins
struct AuditWriteService;

#[derive(Deserialize)]
struct AuditWriteConfig {
    test_type: String,
}

impl Service for AuditWriteService {
    type Config = AuditWriteConfig;

    fn on_start(&mut self, _context: &PicoContext, config: Self::Config) -> CallbackResult<()> {
        tarantool::say_info!("AuditWriteService on_start called");

        tarantool::say_info!(
            "audit is {}",
            if picodata_plugin::audit::is_enabled() {
                "enabled"
            } else {
                "disabled"
            }
        );

        picodata_plugin::define_audit!("testplug");

        match config.test_type.as_str() {
            "audit" => {
                assert!(
                    picodata_plugin::audit::is_enabled(),
                    "the audit log should be configured in this test"
                );

                let message = "hello";

                audit! {
                    message: "testplug says {message}",
                    title: "testplug_event",
                    severity: High,
                    initiator: "admin",
                    thing: "a value",
                    // These two would not be emitted to not clobber the picodata-written fields.
                    id: "clobber",
                    time: "clobber",
                };

                // No additional fields is a valid entry.
                audit! {
                    message: "testplug says nothing else",
                    title: "testplug_bare",
                    severity: Low,
                }
            }
            "audit_off_thread" => {
                // spawn a thread and attempt to write to audit log from there
                assert!(
                    picodata_plugin::audit::is_enabled(),
                    "the audit log should be configured in this test"
                );

                let (tx, rx) = sync::mpsc::channel();

                let thread = std::thread::spawn(move || {
                    let () = rx.recv().unwrap();
                    audit! {
                        message: "something happened in the background thread",
                        title: "event_bg",
                        severity: High,
                    }
                });

                tx.send(()).unwrap();
                audit! {
                    message: "something happened in the tx thread",
                    title: "event_tx",
                    severity: High,
                }
                thread.join().unwrap();
            }
            // The other half of the contract: `record` answers `false` when there is nowhere
            // to write. Asserted on an instance started without an audit log, because with one
            // configured this cannot be told from a `bool` that is always true -- which is
            // what it was before the FFI carried the host's answer back.
            "audit_disabled" => {
                assert!(
                    !picodata_plugin::audit::is_enabled(),
                    "record must report false when no audit log is configured"
                );
                audit! {
                    message: "there is nowhere to write this",
                    title: "testplug_should_not_appear",
                    severity: High,
                }
            }
            _ => {
                panic!("invalid test type")
            }
        }

        Ok(())
    }
}

/// Tests the trigger API of the `tarantool` crate. See
/// `test/int/test_plugin_triggers.py`.
///
/// Adds triggers on the table `trg_watch`, and on the table `trg_global` if
/// it exists. The service and its triggers write events to the Lua table
/// `_G.trigger_journal`, which the tests read. The service drops its
/// trigger guards in `on_stop`.
#[derive(Default)]
struct TriggerWatchService {
    guards: Vec<TriggerGuard>,
}

impl TriggerWatchService {
    /// Adds an event to `_G.trigger_journal`. Does not yield.
    fn journal(event: String) {
        let res = tarantool::lua_state().exec_with(
            "_G.trigger_journal = _G.trigger_journal or {}; table.insert(_G.trigger_journal, ...)",
            event,
        );
        if let Err(e) = res {
            rs_log::error!("journal: {e}");
        }
    }

    /// Journals `replace <table> <id>` in on_replace, then
    /// `commit <table> <id>` or `rollback <table> <id>` when the
    /// transaction ends.
    fn watch(space: &tarantool::space::Space, table: &'static str) -> CallbackResult<TriggerGuard> {
        let guard = space.on_replace(move |e: &ReplaceEvent| {
            let tuple = e.new_tuple().or(e.old_tuple()).expect("one of them is set");
            let id: u64 = tuple.get("id").expect("the table has the field id");
            Self::journal(format!("replace {table} {id}"));
            let res = transaction::on_commit(move |_: &TxnEvent| {
                Self::journal(format!("commit {table} {id}"));
            })
            .and_then(|()| {
                transaction::on_rollback(move |_: &TxnEvent| {
                    Self::journal(format!("rollback {table} {id}"));
                })
            });
            if let Err(e) = res {
                rs_log::error!("transaction trigger: {e}");
            }
        })?;
        Ok(guard)
    }
}

impl Service for TriggerWatchService {
    type Config = ();

    fn on_start(&mut self, _: &PicoContext, _: ()) -> CallbackResult<()> {
        let space =
            tarantool::space::Space::find("trg_watch").ok_or("table trg_watch does not exist")?;
        self.guards.push(Self::watch(&space, "trg_watch")?);
        if let Some(space) = tarantool::space::Space::find("trg_global") {
            self.guards.push(Self::watch(&space, "trg_global")?);
        }
        Self::journal("start".into());
        Ok(())
    }

    fn on_stop(&mut self, _: &PicoContext) -> CallbackResult<()> {
        // Remove the triggers before the plugin library is closed.
        self.guards.clear();
        Self::journal("stop".into());
        Ok(())
    }
}

// Ensures that macros usage at least compiles.
#[tarantool::proc]
fn example_stored_proc() {}

#[tarantool::test]
fn example_tarantool_test() {}

////////////////////////////////////////////////////////////////////////////////
// service_registrar
////////////////////////////////////////////////////////////////////////////////

#[service_registrar]
pub fn service_registrar(reg: &mut ServiceRegistry) {
    ErrInjection::init(&["testservice_1", "testservice_2"]);

    reg.add("testservice_1", "0.1.0", Service1::new);
    reg.add_config_validator::<Service1>("testservice_1", "0.1.0", |_| {
        if let Some(err_text) = ErrInjection::err_at_on_config_validate("testservice_1") {
            return Err(err_text.into());
        }
        inc_callback_calls("testservice_1", "on_config_validate");
        Ok(())
    });

    reg.add("testservice_2", "0.1.0", Service2::new);
    reg.add("testservice_3", "0.1.0", || Service3);

    reg.add("testservice_1", "0.2.0", Service1::new);
    reg.add("testservice_2", "0.2.0", Service2::new);
    reg.add("service_with_rpc_tests", "0.1.0", || ServiceWithRpcTests);

    // 0.2.0 changed version cause inconsistent migration
    reg.add("testservice_2", "0.2.0_changed", Service2::new);

    reg.add("testservice_w_string_conf", "0.1.0", || {
        ServiceWithStringConfigValue
    });
    reg.add("testservice_w_string_conf2", "0.1.0", || {
        ServiceWithStringConfigValue
    });

    reg.add("test_panic_in_plugin", "0.1.0", || TestPanicInPlugin);

    reg.add("testservice_4", "0.3.0", Service4::new);
    reg.add("testservice_4", "0.4.0", Service4WithExtendedConfig::new);

    reg.add("listenerservice", "0.1.0", || ListenerService);
    reg.add("customlistenerservice", "0.1.0", || CustomListenerService);

    reg.add("vinyl_tx_denial_service", "0.1.0", || VinylTxDenialService);

    reg.add(
        "on_cluster_leader_change_service",
        "0.1.0",
        OnRaftLeaderChangeService::new,
    );

    reg.add(
        "two_callbacks_on_replicaset_leader_change_service",
        "0.1.0",
        TwoCallbacksOnReplicasetLeaderChangeService::default,
    );

    reg.add("audit_write_service", "0.1.0", || AuditWriteService);

    reg.add(
        "trigger_watch_service",
        "0.1.0",
        TriggerWatchService::default,
    );
}
