#![allow(unknown_lints)]
#![allow(non_camel_case_types)]
#![allow(clippy::too_many_arguments)]
#![allow(clippy::let_and_return)]
#![allow(clippy::needless_return)]
#![allow(clippy::needless_late_init)]
#![allow(clippy::redundant_static_lifetimes)]
#![allow(clippy::redundant_pattern_matching)]
#![allow(clippy::bool_assert_comparison)]
#![allow(clippy::field_reassign_with_default)]
#![allow(clippy::collapsible_if)]
#![warn(clippy::perf)]
// Prevents ok_or(BoxError::new(...))
#![warn(clippy::or_fun_call)]

use crate::address::HttpAddress;
use crate::catalog_cache::CatalogCache;
use crate::instance::Instance;
use crate::instance::StateVariant::*;
use crate::rpc::join::compress_join_response;
use crate::rpc::join::decompress_join_response;
use crate::schema::system_table_definitions;
use crate::schema::TableDef;
use crate::schema::PICO_SERVICE_USER_NAME;
use crate::storage::schema::copy_dir_async;
use crate::storage::schema::copy_file_async;
use crate::storage::schema::ddl_meta_space_update_operable;
use crate::storage::PropertyName;
use crate::sync_replication::synchro_election_watcher;
use crate::tarantool::ListenConfig;
use crate::traft::error::Error;
use crate::traft::op;
use crate::traft::Result;
use crate::util::with_su_admin;
use ::raft::prelude as raft;
use ::raft::Storage;
use ::sql::frontend::sql::transform_to_regex_pattern;
use ::sql::frontend::sql::FUNCTION_NAME_MAPPINGS;
use ::tarantool::datetime::Datetime;
use ::tarantool::error::Error as TntError;
use ::tarantool::fiber::r#async::timeout::{self, IntoTimeout};
use ::tarantool::time::Instant;
use ::tarantool::tlua;
use ::tarantool::{fiber, session};
use backoff::SimpleBackoffManager;
use config::apply_alter_system_parameter;
use config::AlterSystemParametersRef;
use config::PicodataConfig;
use info::PICODATA_VERSION;
use instance_uuid_file::dump_instance_uuid_file;
use instance_uuid_file::read_instance_uuid_file;
use instance_uuid_file::remove_instance_uuid_file;
use regex::Regex;
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;
use smol_str::ToSmolStr;
use std::fs;
use std::io::Write;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::time::Duration;
use storage::Catalog;
use storage::ToEntryIter;
use traft::transaction_raft;
use traft::RaftSpaceAccess;

mod access_control;
pub mod address;
pub mod audit;
pub mod auth;
pub mod backoff;
mod bootstrap_entries;
pub mod cas;
pub mod catalog;
pub mod catalog_cache;
pub mod cbus;
pub mod cli;
mod compatibility;
pub mod config;
mod datetime;
mod demangle;
pub mod discovery;
pub mod error_code;
pub mod error_injection;
mod exit_if_expelled;
pub mod failure_domain;
pub mod governor;
pub mod http_server;
pub mod info;
pub mod instance;
pub mod instance_uuid_file;
pub mod introspection;
pub mod ipc;
mod iproto;
pub mod kvcell;
mod limiter;
pub mod r#loop;
mod luamod;
pub mod mailbox;
pub mod metrics;
pub mod on_shutdown;
pub mod pgproto;
mod pico_service;
pub mod plugin;
pub mod preemption;
pub mod reachability;
pub mod replicaset;
pub mod resharder;
pub mod rpc;
mod sasl;
pub mod schema;
mod scram;
pub mod sentinel;
pub mod sharding;
mod simulation;
pub mod sql;
pub mod storage;
pub mod sync;
mod sync_replication;
pub mod tarantool;
pub mod tier;
pub mod tlog;
pub mod tls;
pub mod to_rmpv_named;
pub mod traft;
pub mod util;
pub mod vdbe;
pub mod version;
pub mod vshard;

macro_rules! lua_preload {
    ($lua:ident, $module:literal, $path_prefix:literal, $path:literal) => {
        $lua.exec_with(
            "local module, path, code = ...
            package.preload[module] = load(code, '@'..path)",
            ($module, $path, include_str!(concat!($path_prefix, $path))),
        )
        .unwrap();
    };
}

/// Exists to optimize code burden with access to mutable statics.
/// It is pretty much a `addr_of*`/`&raw` wrapper without warnings,
/// so it is developer responsibility to use it correctly, but it
/// is not marked as unsafe in an expansion to prevent silly mistakes
/// and to have an opportunity for reviewers to blame someone easily.
///
/// Expects `mut` or `const` as a second parameter, to state whether
/// you want mutable (exclusive) or constant (shared) reference to
/// the provided mutable static variable as a first parameter.
///
/// NOTE: this macro is not that useful if you need a shared reference
/// to an immutable static, as it is considered safe by default.
#[macro_export]
macro_rules! static_ref {
    (const $var:ident) => {
        &*&raw const $var
    };
    (mut $var:ident) => {
        &mut *&raw mut $var
    };
}

pub(crate) fn preload_vshard() {
    let lua = ::tarantool::lua_state();

    macro_rules! preload {
        ($module:literal, $path:literal) => {
            lua_preload!(lua, $module, "../vshard/", $path)
        };
    }

    preload!("vshard", "vshard/init.lua");
    preload!("vshard.cfg", "vshard/cfg.lua");
    preload!("vshard.consts", "vshard/consts.lua");
    preload!("vshard.error", "vshard/error.lua");
    preload!("vshard.hash", "vshard/hash.lua");
    preload!("vshard.heap", "vshard/heap.lua");
    preload!("vshard.registry", "vshard/registry.lua");
    preload!("vshard.replicaset", "vshard/replicaset.lua");
    preload!("vshard.service_info", "vshard/service_info.lua");
    preload!("vshard.storage.export_log", "vshard/storage/export_log.lua");
    preload!("vshard.storage.exports", "vshard/storage/exports.lua");
    preload!("vshard.storage.schema", "vshard/storage/schema.lua");
    preload!("vshard.rlist", "vshard/rlist.lua");
    preload!("vshard.router", "vshard/router/init.lua");
    preload!("vshard.storage", "vshard/storage/init.lua");
    preload!("vshard.storage.ref", "vshard/storage/ref.lua");
    preload!(
        "vshard.storage.reload_evolution",
        "vshard/storage/reload_evolution.lua"
    );
    preload!("vshard.storage.sched", "vshard/storage/sched.lua");
    preload!("vshard.util", "vshard/util.lua");
    preload!("vshard.version", "vshard/version.lua");
}

/// Initialize SQL builtin functions with lua definitions.
fn init_sbroad_builtins_lua() {
    let lua = ::tarantool::lua_state();
    lua.exec(r#" require('sbroad.builtins').init() "#).unwrap();
}

/// Initialize SQL builtin functions with rust definitions.
fn init_sbroad_builtins_rust() {
    let lua = ::tarantool::lua_state();

    // add SUBSTRING func
    let _ = lua.exec_with(
        r#"
    if rawget(_G, 'pico') == nil then
           error('pico module must be initialized before regexp_extract')
       end
       if pico.builtins == nil then
           pico.builtins = {}
       end
    pico.builtins.SUBSTRING = ...
    "#,
        tlua::function3(
            |input: Option<String>,
             pattern: Option<String>,
             lua: tlua::LuaState|
             -> Option<String> {
                //input and pattern can be NULL
                let input = input?;
                let pattern = pattern?;
                match Regex::new(&pattern) {
                    Ok(re) => {
                        let caps = re.captures(&input)?;
                        // If there is a capturing group (i.e. len() > 1), return the first group
                        if caps.len() > 1 {
                            let matched = caps.get(1)?;
                            return Some(matched.as_str().to_string());
                        }
                        // Otherwise, return the full match
                        let matched = caps.get(0)?;
                        return Some(matched.as_str().to_string());
                    }
                    Err(err) => {
                        tlua::error!(lua, "Invalid pattern: {}", err);
                    }
                }
            },
        ),
    );

    // add TO_REGEXP func
    let _ = lua.exec_with(
        r#"
    if rawget(_G, 'pico') == nil then
           error('pico module must be initialized before regexp_extract')
       end
       if pico.builtins == nil then
           pico.builtins = {}
       end
    pico.builtins.TO_REGEXP = ...
    "#,
        tlua::function3(
            |pattern: String, escape: String, lua: tlua::LuaState| -> String {
                match transform_to_regex_pattern(&pattern, &escape) {
                    Ok(new_pattern) => return new_pattern,
                    Err(err) => {
                        tlua::error!(lua, "Transformation to REGEX pattern failed: {}", err)
                    }
                };
            },
        ),
    );
}

fn init_sbroad() {
    let lua = ::tarantool::lua_state();

    macro_rules! preload {
        ($module:literal, $path:literal) => {
            lua_preload!(lua, $module, "../", $path);
        };
    }

    preload!("sbroad", "src/sql/init.lua");
    preload!("sbroad.builtins", "crates/sql-planner/src/builtins.lua");
    preload!("sbroad.dispatch", "src/sql/dispatch.lua");

    lua.exec(
        r#"
        _G.pico.sql = require('sbroad').sql;
        box.schema.func.create('pico.sql', {if_not_exists = true});
        box.schema.role.grant('public', 'execute', 'function', 'pico.sql',
            {if_not_exists = true})
        "#,
    )
    .unwrap();

    lua.exec_with(
        "require('sbroad.dispatch').init(...)",
        tlua::Function::new(sql::dispatch::router_ref_session),
    )
    .unwrap();
    init_sbroad_builtins_lua();
    init_sbroad_builtins_rust();
}

extern "C-unwind" {
    fn luaopen_http_lib(lua_state: tlua::LuaState) -> libc::c_int;
}

fn preload_http() {
    let lua = ::tarantool::lua_state();

    // Load C part of the library
    lua.exec_with(
        "package.preload['http.lib'] = ...;",
        tlua::CFunction::new(luaopen_http_lib),
    )
    .unwrap();

    macro_rules! preload {
        ($module:literal, $path:literal) => {
            lua_preload!(lua, $module, "../http/", $path);
        };
    }

    preload!("http.server", "http/server.lua");
    preload!("http.sslsocket", "http/sslsocket.lua");
    preload!("http.version", "http/version.lua");
    preload!("http.codes", "http/codes.lua");
    preload!("http.mime_types", "http/mime_types.lua");
}

fn start_http_server(
    HttpAddress { host, port, .. }: &HttpAddress,
    tls: config::TlsListenerSettings,
    kubernetes_probes: bool,
    registry: &'static prometheus::Registry,
) -> Result<(), Error> {
    // load the TLS settings to log them to console
    // we won't use the openssl objects right here, the lua codebase will load its own copy
    let _ = tls::load_listener_tls_config_from_files(
        &tls::TlsListenerConfigurationSource::Http,
        &tls,
        tls::ListenerConfigLoadOptions {
            allow_missing_ca: false,
            should_log: true,
        },
    )
    .map_err(Error::invalid_configuration)?;

    let (cert_path, key_path, password_file_path, ca_file_path) = if tls.enabled() {
        // Helper lambda to extract path as Option<String>
        let extract_path = |option: &Option<PathBuf>| {
            option
                .as_ref()
                .map(|path| path.to_string_lossy().into_owned())
        };

        let cert_path = extract_path(&tls.cert_file);
        let key_path = extract_path(&tls.key_file);
        let password_file_path = extract_path(&tls.password_file);
        let ca_file_path = extract_path(&tls.ca_file);

        (cert_path, key_path, password_file_path, ca_file_path)
    } else {
        (None, None, None, None)
    };

    tlog!(Info, "starting http server at {host}:{port}");
    let lua = ::tarantool::lua_state();

    lua.exec_with(
        r#"
        local host, port, ssl_cert, ssl_key, ssl_password_file, ssl_ca_file_path = ...;
        local opts = {
            ssl_cert_file = ssl_cert,
            ssl_key_file = ssl_key,
            ssl_password_file = ssl_password_file,
            ssl_ca_file = ssl_ca_file_path,
        }
        if ssl_ca_file_path ~= nil then
            opts.ssl_verify_client = "on"
        end
        local httpd = require('http.server').new(host, port, opts);
        httpd:start();
        _G.pico.httpd = httpd
        "#,
        (
            host,
            port,
            cert_path,
            key_path,
            password_file_path,
            ca_file_path,
        ),
    )
    .map_err(|err| {
        Error::other(format!(
            "failed to start http server on {host}:{port}: {err}",
        ))
    })?;

    lua.exec_with(
        r#"
              local handler = ...
              pico.httpd:route({method = 'POST', path = 'api/v1/session' }, function(req)
              local json = require('json')
              local body_string = req.body or ''
              local ok, data = pcall(function() return req:json() end)
              local username = ''
              local password = ''
              if ok and data then
                    username = data.username or ''
                    password = data.password or ''
              end
              return handler(username, password)
        end)"#,
        tlua::Function::new(|login: String, password: String| -> _ {
            http_server::wrap_api_result(http_server::http_api_login(login, password))
        }),
    )
    .map_err(|err| {
        Error::other(format!(
            "failed to add route POST `/api/v1/session` to http server: {}",
            err
        ))
    })?;

    lua.exec_with(
        r#"
              local handler = ...
              pico.httpd:route({method = 'GET', path = 'api/v1/session' }, function(req)
              local auth_header = req.headers['authorization'] or ''
              return handler(auth_header)
        end)"#,
        tlua::Function::new(|auth_header: String| -> _ {
            http_server::wrap_api_result(http_server::http_api_refresh_session(auth_header))
        }),
    )
    .map_err(|err| {
        Error::other(format!(
            "failed to add route GET `/api/v1/session` to http server: {}",
            err
        ))
    })?;

    lua.exec_with(
        r#"
              local handler = ...
              pico.httpd:route({method = 'DELETE', path = 'api/v1/session' }, function(req)
              local auth_header = req.headers['authorization'] or ''
              return handler(auth_header)
        end)"#,
        tlua::Function::new(|auth_header: String| -> http_server::HttpResponseTable {
            http_server::http_api_logout(auth_header).into()
        }),
    )
    .map_err(|err| {
        Error::other(format!(
            "failed to add route DELETE `/api/v1/session` to http server: {err}"
        ))
    })?;

    lua.exec_with(
        r#"
              local handler = ...
              pico.httpd:route({method = 'GET', path = 'api/v1/tiers' }, function(req)
              local auth_header = req.headers['authorization'] or ''
              return handler(auth_header)
        end)"#,
        tlua::Function::new(|auth_header: String| -> _ {
            http_server::wrap_api_result(http_server::http_api_tiers_with_auth(auth_header))
        }),
    )
    .map_err(|err| {
        Error::other(format!(
            "failed to add route `/api/v1/tiers` to http server: {err}",
        ))
    })?;

    lua.exec_with(
        r#"
              local handler = ...
              pico.httpd:route({method = 'GET', path = 'api/v1/cluster' }, function(req)
              local auth_header = req.headers['authorization'] or ''
              return handler(auth_header)
        end)"#,
        tlua::Function::new(|auth_header: String| -> _ {
            http_server::wrap_api_result(http_server::http_api_cluster_with_auth(auth_header))
        }),
    )
    .map_err(|err| {
        Error::other(format!(
            "failed to add route `/api/v1/cluster` to http server: {err}",
        ))
    })?;

    lua.exec_with(
        r#"
              local handler = ...
              pico.httpd:route({method = 'GET', path = 'api/v1/memory' }, function(req)
              local auth_header = req.headers['authorization'] or ''
              return handler(auth_header)
        end)"#,
        tlua::Function::new(|auth_header: String| -> _ {
            http_server::wrap_api_result(http_server::http_api_memory_with_auth(auth_header))
        }),
    )
    .map_err(|err| {
        Error::other(format!(
            "failed to add route `/api/v1/memory` to http server: {err}",
        ))
    })?;

    #[cfg(feature = "webui")]
    {
        lua.exec_with(
            r#"
                  local handler = ...
                  pico.httpd:route({method = 'GET', path = 'api/v1/plugin-ui/pages' }, function(req)
                  local auth_header = req.headers['authorization'] or ''
                  return handler(auth_header)
            end)"#,
            tlua::Function::new(|auth_header: String| -> _ {
                http_server::wrap_api_result(http_server::http_api_plugin_ui_pages_with_auth(
                    auth_header,
                ))
            }),
        )
        .map_err(|err| {
            Error::other(format!(
                "failed to add route `/api/v1/plugin-ui/pages` to http server: {err}",
            ))
        })?;
    }

    lua.exec_with(
        r#"
              local handler = ...
              pico.httpd:route({method = 'GET', path = 'api/v1/config' }, function(req)
              return handler()
        end)"#,
        tlua::Function::new(|| -> _ {
            http_server::wrap_api_result(http_server::http_api_config())
        }),
    )
    .map_err(|err| {
        Error::other(format!(
            "failed to add route `/api/v1/config` to http server: {err}",
        ))
    })?;

    // Kubernetes health probe endpoints (can be disabled via config)
    if kubernetes_probes {
        lua.exec_with(
            r#"
                local handler = ...
                pico.httpd:route({method = 'GET', path = 'api/v1/health/live'}, function(req)
                    return handler()
                end)
            "#,
            tlua::Function::new(|| -> _ {
                http_server::wrap_api_result(http_server::http_api_health_live())
            }),
        )
        .map_err(|err| {
            Error::other(format!(
                "failed to add route `/api/v1/health/live` to http server: {err}",
            ))
        })?;

        lua.exec_with(
            r#"
                local handler = ...
                pico.httpd:route({method = 'GET', path = 'api/v1/health/ready'}, function(req)
                    return handler()
                end)
            "#,
            tlua::Function::new(|| -> _ {
                http_server::wrap_api_result(http_server::http_api_health_ready())
            }),
        )
        .map_err(|err| {
            Error::other(format!(
                "failed to add route `/api/v1/health/ready` to http server: {err}",
            ))
        })?;

        lua.exec_with(
            r#"
                local handler = ...
                pico.httpd:route({method = 'GET', path = 'api/v1/health/startup'}, function(req)
                    return handler()
                end)
            "#,
            tlua::Function::new(|| -> _ {
                http_server::wrap_api_result(http_server::http_api_health_startup())
            }),
        )
        .map_err(|err| {
            Error::other(format!(
                "failed to add route `/api/v1/health/startup` to http server: {err}",
            ))
        })?;
    }

    // Detailed health status endpoint (always available, requires auth)
    lua.exec_with(
        r#"
            local handler = ...
            pico.httpd:route({method = 'GET', path = 'api/v1/health/status'}, function(req)
                local auth_header = req.headers['authorization'] or ''
                return handler(auth_header)
            end)
        "#,
        tlua::Function::new(move |auth_header: String| -> _ {
            http_server::wrap_api_result(http_server::http_api_health_status_with_auth(auth_header))
        }),
    )
    .map_err(|err| {
        Error::other(format!(
            "failed to add route `/api/v1/health/status` to http server: {err}",
        ))
    })?;

    lua.exec_with(
        r#"
            local handler = ...
            pico.httpd:route({method = 'GET', path = 'api/v1/instance/:uuid'}, function(req)
                local auth_header = req.headers['authorization'] or ''
                local uuid = req:stash('uuid') or ''
                return handler(auth_header, uuid)
            end)
        "#,
        tlua::Function::new(|auth_header: String, uuid: String| -> _ {
            http_server::wrap_api_result(http_server::http_api_instance_detail_with_auth(
                auth_header,
                uuid,
            ))
        }),
    )
    .map_err(|err| {
        Error::other(format!(
            "failed to add route `/api/v1/instance/:uuid` to http server: {err}",
        ))
    })?;

    // Initialize all of the metrics here!
    let register_metrics = || {
        metrics::register_metrics(registry)?;
        pgproto::register_metrics(registry)?;
        prometheus::Result::Ok(())
    };
    register_metrics().expect("failed to register metrics");

    lua.exec_with(
        r#"
        local user_metrics, picodata_metrics = ...
        pico.httpd:route({method = 'GET', path = 'metrics' }, function()
        local resp = require('metrics.plugins.prometheus').collect_http()
        resp.body = resp.body .. user_metrics() .. picodata_metrics()
        return resp
        end)"#,
        (
            tlua::Function::new(crate::plugin::metrics::get_plugin_metrics),
            tlua::Function::new(move || crate::metrics::collect_from_registry(registry)),
        ),
    )
    .map_err(|err| Error::other(format!("failed to add route `/metrics`: {err}")))?;

    Ok(())
}

#[cfg(feature = "webui")]
fn start_webui() {
    use ::tarantool::tlua::PushInto;
    use std::collections::HashMap;

    /// This structure is used to check that `json` contains valid data
    /// at deserialization.
    #[derive(Deserialize, Debug, PushInto)]
    struct File {
        body: String,
        mime: String,
    }

    let lua = ::tarantool::lua_state();
    let bundle = include_str!(env!("WEBUI_BUNDLE"));
    let bundle: HashMap<String, File> =
        serde_json::from_str(bundle).expect("failed to parse Web UI bundle");
    if !bundle.contains_key("index.html") {
        panic!("'index.html' not present in Web UI bundle")
    }
    lua.exec_with(
        "local bundle = ...;
        for filename, file in pairs(bundle) do
            local handler = function ()
                return {
                    status = 200,
                    headers = { ['content-type'] = file['mime'] },
                    body = file['body'],
                }
            end
            if filename == 'index.html' then
                pico.httpd:route({path = '/', method = 'GET'}, handler);
                pico.httpd:route({path = '/nodes*path', method = 'GET'}, handler);
                pico.httpd:route({path = '/login*path', method = 'GET'}, handler);
                -- add slash before *path to avoid shadowing /plugin-ui/<static-assets URI>
                pico.httpd:route({path = '/plugin/*path', method = 'GET'}, handler);
            end
            pico.httpd:route({path = '/' .. filename, method = 'GET'}, handler);
        end",
        bundle,
    )
    .expect("failed to add Web UI routes")
}

fn stored_procedures_are_initialized(log_non_found: bool) -> Result<bool> {
    let sys_func = ::tarantool::space::SystemSpace::Func.as_space();
    let sys_func_by_name = sys_func
        .index("name")
        .expect("_func should always have index by name");

    let mut failed = false;
    for proc in ::tarantool::proc::all_procs().iter() {
        let proc_name = proc.name();
        let t = sys_func_by_name
            .get(&[format!(".{proc_name}")])
            .expect("reading stored procedure metadata shouldn't fail");
        if t.is_some() {
            continue;
        }

        if !log_non_found {
            return Ok(false);
        }

        tlog!(Warning, "stored procedure .{proc_name} is not defined");
        failed = true;
    }

    Ok(!failed)
}

/// Initializes Tarantool stored procedures.
///
/// Those are used for inter-instance communication
/// (discovery, rpc, public proc api) and SQL.
fn init_stored_procedures() {
    let lua = ::tarantool::lua_state();
    for proc in ::tarantool::proc::all_procs().iter() {
        let proc_name = proc.name();
        let proc_opt = FUNCTION_NAME_MAPPINGS
            .iter()
            .find(|mapping| mapping.rust_procedure == proc_name);
        let proc_params = proc_opt
            .map(|mapping| mapping.parameter_list)
            .unwrap_or_default();
        let takes_raw_args = proc_opt.is_some_and(|mapping| mapping.variadic);

        let mut proc_exports = vec!["LUA"];
        if proc_opt.is_some() {
            proc_exports.push("SQL");
        }

        lua.exec_with(
                "local name, is_public, param_list, exports, takes_raw_args = ...
                local proc_name = '.' .. name
                box.schema.func.create(proc_name, {language = 'C', if_not_exists = true, param_list = param_list, exports = exports, returns = 'any', takes_raw_args = takes_raw_args})
                if is_public then
                    box.schema.role.grant('public', 'execute', 'function', proc_name, {if_not_exists = true})
                end
                ",
                (
                    proc_name,
                    proc.is_public(),
                    proc_params,
                    proc_exports,
                    takes_raw_args,
                ),
            )
            .expect("this shouldn't fail");
    }

    lua.exec(
        r#"
        box.schema.func.create('.proc_sql_dispatch', {language = 'C', if_not_exists = true})
        box.schema.role.grant('public', 'execute', 'function', '.proc_sql_dispatch', {if_not_exists = true})
        "#,
    )
    .expect("grant execute on .proc_sql_dispatch to public should never fail");

    lua.exec(
        r#"
        box.schema.func.create('pico.cas', {if_not_exists = true});
        box.schema.role.grant('public', 'execute', 'function', 'pico.cas', {if_not_exists = true})
        "#,
    )
    .expect("pico.cas registration should never fail");

    lua.exec(
        r#"
        box.schema.func.create('.proc_sql_execute', {language = 'C', if_not_exists = true})
        box.schema.role.grant('public', 'execute', 'function', '.proc_sql_execute', {if_not_exists = true})
        "#,
    )
    .expect(".proc_sql_execute registration should never fail");

    lua.exec(
        r#"
        box.schema.func.create('.proc_query_metadata', {language = 'C', if_not_exists = true})
        box.schema.role.grant('public', 'execute', 'function', '.proc_query_metadata', {if_not_exists = true})
        "#,
    )
    .expect(".proc_query_metadata registration should never fail");

    lua.exec(r#" require('sbroad.builtins').create_functions() "#)
        .expect("sbroad.builtins registration should never fail");
}

/// Sets interactive prompt to display `picodata>`.
fn set_console_prompt() {
    tarantool::exec(
        r#"
        local console = require('console')

        console.on_start(function(self)
            self.prompt = "picodata"
        end)
        "#,
    )
    .expect("setting prompt should never fail")
}

fn redirect_interactive_sql() {
    // set_sql_executor still needs some kind of lua wrapper around our Proc API
    //  - `.proc_dispatch_sql`. So this might be the only case where we still need
    // `pico.sql`
    tarantool::exec(
        r#"
        local console = require('console')
        assert(pico.sql)
        console.set_sql_executor(pico.sql)
        "#,
    )
    .expect("overriding sql executor shouldn't fail")
}

/// Sets a check that will be performed when a user is logging in
/// Checks for user exceeding maximum number of login attempts and if user was blocked.
///
/// Also see [`config::AlterSystemParameters::auth_login_attempt_max`].
fn set_login_check() {
    const MAX_ATTEMPTS_EXCEEDED: &str = "Maximum number of login attempts exceeded";
    const NO_LOGIN_PRIVILEGE: &str = "User does not have login privilege";

    enum Verdict {
        AuthOk,
        AuthFail,
        UnknownUser,
        UserBlocked(&'static str),
        NotInitializedYet,
    }

    // Determines the outcome of an authentication attempt.
    let f = move |user_name: SmolStr, successful_authentication: bool| {
        use std::collections::hash_map::Entry;

        // If the user is pico service (used for internal communication) we don't perform any additional checks.
        // Map result to print audit message, tarantool handles auth automatically.
        //
        // The reason for not performaing checks is twofold:
        // 1. We might not have the user or required privileges in _pico_* spaces yet.
        // 2. We should never block pico service user or instances would loose ability to communicate
        // with each other.
        if user_name == PICO_SERVICE_USER_NAME {
            if successful_authentication {
                return Verdict::AuthOk;
            } else {
                return Verdict::AuthFail;
            }
        }

        let node = match traft::node::global() {
            Ok(v) => v,
            Err(err) => {
                tlog!(Error, "failed accessing node: {err}");
                // An iproto connection was opened before the global storage
                // was initialized. This is possible in rare cases in a short
                // window of time when an instance is booting up.
                // In this case we simply drop the connection,
                // because we can't yet determine verify anything.
                // From the client's perspective the iproto interface is not
                // yet ready to receive connections.
                return Verdict::NotInitializedYet;
            }
        };

        // Switch to admin to access system spaces.
        let user = with_su_admin(|| {
            node.storage
                .users
                .by_name(&user_name)
                .expect("accessing storage should not fail")
        });
        let Some(user) = user else {
            // Prevent DOS attacks by first checking whether the user exists.
            // If it doesn't, we shouldn't even bother tracking its attempts.
            // Too many hashmap records will cause a global OOM event.
            debug_assert!(!successful_authentication);
            return Verdict::UnknownUser;
        };
        let max_login_attempts = node.alter_system_parameters.borrow().auth_login_attempt_max;
        let has_login_privilege = with_su_admin(|| {
            node.storage
                .privileges
                .get(user.id, "universe", 0, "login")
                .expect("storage should not fail")
                .is_some()
        });
        if !has_login_privilege {
            // User does not have login privilege so should not be allowed to connect.
            return Verdict::UserBlocked(NO_LOGIN_PRIVILEGE);
        }

        // Borrowing will not panic as there are no yields while it's borrowed
        let mut attempts = node.storage.login_attempts.borrow_mut();
        match attempts.entry(user_name) {
            Entry::Occupied(e) if *e.get() >= max_login_attempts => {
                // The account is suspended until instance is restarted
                // or user is unlocked with `grant session` operation.
                //
                // See [`crate::storage::global_grant_privilege`]
                Verdict::UserBlocked(MAX_ATTEMPTS_EXCEEDED)
            }
            Entry::Occupied(mut e) => {
                if successful_authentication {
                    // Forget about previous failures
                    e.remove();
                    Verdict::AuthOk
                } else {
                    *e.get_mut() += 1;
                    Verdict::AuthFail
                }
            }
            Entry::Vacant(e) => {
                if successful_authentication {
                    Verdict::AuthOk
                } else {
                    // Remember the failure, but don't raise an error yet
                    e.insert(1);
                    Verdict::AuthFail
                }
            }
        }
    };
    let compute_auth_verdict = f;

    let lua = ::tarantool::lua_state();
    lua.exec_with(
        "
        local rust_on_auth = ...
        local function on_auth(user, status)
            if box.session.type() ~= 'console' then
                rust_on_auth(user, status)
            end
        end

        box.session.on_auth(on_auth)",
        tlua::function3(move |user: SmolStr, status: bool, lua: tlua::LuaState| {
            match compute_auth_verdict(user.clone(), status) {
                Verdict::AuthOk => {
                    // We don't want to spam admins with
                    // unneeded info about internal user
                    if user == PICO_SERVICE_USER_NAME {
                        return;
                    }

                    crate::audit!(
                        message: "successfully authenticated user `{user}`",
                        title: "auth_ok",
                        severity: High,
                        user: user,
                        initiator: user,
                        verdict: "user is not blocked",
                    );
                }
                Verdict::AuthFail => {
                    crate::audit!(
                        message: "failed to authenticate user `{user}`",
                        title: "auth_fail",
                        severity: High,
                        user: user,
                        initiator: user,
                        verdict: "user is not blocked",
                    );
                }
                Verdict::UnknownUser => {
                    crate::audit!(
                        message: "failed to authenticate unknown user `{user}`",
                        title: "auth_fail",
                        severity: High,
                        user: user,
                        initiator: user,
                        verdict: "user is not blocked",
                    );
                }
                Verdict::UserBlocked(err) => {
                    crate::audit!(
                        message: "failed to authenticate user `{user}`",
                        title: "auth_fail",
                        severity: High,
                        user: user,
                        initiator: user,
                        verdict: format!("{err}; user blocked"),
                    );

                    // Raises an error instead of returning it as a function result.
                    // This is the behavior required by `on_auth` trigger to drop the connection
                    // even if auth was successful. If auth failed the connection will be dropped automatically.
                    //
                    // All the drop implementations are called, no need to clean anything up.
                    tlua::error!(lua, "{}", err);
                }
                Verdict::NotInitializedYet => {
                    // An iproto connection was opened before the global storage
                    // was initialized. This is possible in rare cases in a short
                    // window of time when an instance is booting up.
                    // In this case we simply drop the connection,
                    // because we can't yet determine verify anything.
                    // From the client's perspective the iproto interface is not
                    // yet ready to receive connections.
                    tlua::error!(lua, "not initialized yet");
                }
            }
        }),
    )
    .expect("setting on auth trigger should not fail")
}

fn set_on_access_denied_audit_trigger() {
    let lua = ::tarantool::lua_state();

    lua.exec_with(
        "box.session.on_access_denied(...)",
        tlua::function4(
            move |privilege: String,
                  object_type: String, // dummy comment praising rustfmt
                  object: String,
                  _lua: tlua::LuaState| {
                let privilege = privilege.to_lowercase();

                // The check may run in a fiber of a session other than the
                // client's one (e.g. an internal RPC fiber), under a
                // fiber-local su to the checked user: attribute the denial
                // to that user, not to the ambient session user.
                let user = session::effective_user_name().expect("user exists");

                crate::audit!(
                    message: "{privilege} access denied \
                        on {object_type} `{object}` \
                        for user `{user}`",
                    title: "access_denied",
                    severity: Medium,
                    privilege: &privilege,
                    object: &object,
                    object_type: &object_type,
                    user: &user,
                    initiator: &user,
                );
            },
        ),
    )
    .expect("setting on auth trigger should not fail")
}

/// Apply all dynamic parameters from `_pico_db_config` via box.cfg
fn reapply_dynamic_parameters(
    parameters: &AlterSystemParametersRef,
    storage: &Catalog,
    current_tier: &str,
) -> Result<()> {
    for parameter in storage.db_config.iter()? {
        apply_alter_system_parameter(parameters, parameter?, current_tier)?;
    }

    Ok(())
}

fn get_shredding_marker_path(config: &PicodataConfig) -> PathBuf {
    config.instance.instance_dir().join("pico_shredding_marker")
}

#[allow(clippy::enum_variant_names)]
#[derive(Debug, Serialize, Deserialize)]
pub enum Entrypoint {
    StartDiscover,
    StartBoot,
    StartPreJoin {
        leader_address: SmolStr,
        instance_uuid: Option<String>,
    },
    StartJoin {
        /// A compressed and msgpack encoded instance of [`rpc::join::Response`].
        #[serde(with = "serde_bytes")]
        join_response: Vec<u8>,
    },
}

/// Runs one of picodata's entry points.
///
/// Returns
/// - `Ok(Some(Entrypoint::StartBoot))` if the cluster is not yet bootstrapped
///   and this instance is chosen as the bootstrap leader.
/// - `Ok(Some(Entrypoint::StartJoin { .. }))` if the cluster is not yet bootstrapped
///   and this instance is a bootstrap follower.
/// - `Ok(None)` if the cluster is already initialized.
///
/// May return an error. Will never return a `StartDiscover` as next entrypoint.
pub fn start(config: &PicodataConfig, entrypoint: Entrypoint) -> Result<Option<Entrypoint>> {
    use Entrypoint::*;

    let mut next_entrypoint = None;
    match entrypoint {
        StartDiscover => {
            next_entrypoint = start_discover(config)?;
        }
        StartBoot => {
            // Cleanup the instance directory with WALs from the previous StartDiscover run
            cleanup_stale_tarantool_files(config)?;
            start_boot(config)?;
        }
        StartPreJoin {
            leader_address,
            instance_uuid,
        } => {
            // Cleanup the instance directory with WALs from the previous StartDiscover run
            cleanup_stale_tarantool_files(config)?;
            next_entrypoint = start_pre_join(config, leader_address, instance_uuid)?;
        }
        StartJoin {
            join_response: compressed,
        } => {
            // Cleanup the instance directory with WALs from the previous StartJoin run
            cleanup_stale_tarantool_files(config)?;
            let join_response = decompress_join_response(&compressed)?;
            start_join(config, &join_response)?;
        }
    }

    Ok(next_entrypoint)
}

/// Removes the tarantool data files from every data directory, be they left
/// behind by a previous dropped `box.cfg` invocation or superseded by the
/// backup that is about to be restored.
///
/// `instance_dir`, `wal_dir`, `memtx_dir` and `vinyl_dir` can each be
/// configured to point to a different directory, so all of them must be cleaned
/// up individually, unlike before when they were all guaranteed to be the same
/// directory.
fn cleanup_stale_tarantool_files(config: &PicodataConfig) -> Result<()> {
    for dir in [
        config.instance.instance_dir(),
        config.instance.wal_dir(),
        config.instance.memtx_dir(),
        config.instance.vinyl_dir(),
    ] {
        tarantool::rm_tarantool_files(dir, config.instance.backup_dir())?;
    }
    Ok(())
}

fn ensure_marker_file_exists_durable(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    // use `create_new` to skip writing the contents/fsyncing when a marker already exist
    match std::fs::File::create_new(path) {
        Ok(mut file) => {
            // a new marker file was created; write the contents
            file.write_all(contents)?;

            // now try to make sure the written marker file is synchronized to disk
            // sync the file itself
            nix::unistd::fsync(file.as_raw_fd())?;
            drop(file);

            // and sync the parent directory too
            let parent_path = path.parent().expect("marker file path must have a parent");
            let dir = nix::dir::Dir::open(
                parent_path,
                nix::fcntl::OFlag::O_RDONLY,
                nix::sys::stat::Mode::empty(),
            )?;
            nix::unistd::fsync(dir.as_raw_fd())?;
            drop(dir);

            Ok(())
        }
        // do not write to file in case a marker file already exists
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(e),
    }
}

/// Performs tarantool initialization calling `box.cfg` for the first time.
///
/// This function is called from:
///
/// - `start_restore`
/// - `start_discover`
/// - `start_boot`
/// - `start_pre_join`
/// - `start_join`
///
/// The `shredding` parameter will be used to initialize the tarantool removal function ([`tarantool::xlog_set_remove_file_impl`]).
fn init_common(
    config: &PicodataConfig,
    cfg: &tarantool::Cfg,
    shredding: bool,
) -> Result<(), Error> {
    for (name, dir) in [
        ("instance", config.instance.instance_dir()),
        ("WAL", config.instance.wal_dir()),
        ("memtx", config.instance.memtx_dir()),
        ("vinyl", config.instance.vinyl_dir()),
    ] {
        std::fs::create_dir_all(dir).map_err(|err| {
            Error::other(format!(
                "failed creating {name} directory {}: {}",
                dir.display(),
                err
            ))
        })?;
    }

    if let Some(log_config) = &cfg.log {
        tlog!(Info, "switching to log configuration: {}", log_config);
    }
    // See doc comments in tlog.rs for explanation.
    tlog::set_core_logger_is_initialized(true);

    let effective_iproto_tls = &config.instance.iproto.tls;
    iproto::tls_init_once(effective_iproto_tls)?;

    // See doc comments of this function for explanation.
    exit_if_expelled::set_on_recovery_state_expelled_check()?;

    if let Err(e) = tarantool::set_cfg(cfg) {
        // Tarantool error is taken separately as in `set_cfg`
        // the needed tarantool error turns into lua error.
        if let Err(tnt_err) = ::tarantool::error::TarantoolError::maybe_last() {
            let err_ty = tnt_err.error_type();
            if err_ty == "XlogError" {
                if let Some(config) = &config.instance.audit {
                    // Init log with stab values for raft_id and gen.
                    // We need to log the 'integrity_violation' event and
                    // there is nowhere to take raft state from at the moment.
                    audit::init(config, 0, 0);
                    crate::audit!(
                        message: "integrity violation detected",
                        title: "integrity_violation",
                        severity: High,
                        error: format!("{err_ty}: {}", tnt_err.message()),
                    )
                }
            }
        }
        tlog::set_core_logger_is_initialized(false);
        return Err(Error::other(format!("core initialization failed: {e}")));
    }

    cbus::init_cbus_endpoint();

    tarantool::xlog_set_remove_file_impl(shredding);
    if shredding {
        // put down a shredding marker file so that we could determine whether to enable shredding on instance restart.
        // this is required because we can't read `_pico_db_config` before a file removal can take place.
        // note that this marker will not reflect changes made to `_pico_db_config` table.
        let shredding_marker_path = get_shredding_marker_path(config);
        ensure_marker_file_exists_durable(
            &shredding_marker_path,
            b"this file signals picodata to shred all deleted files",
        )
        .map_err(|err| {
            Error::other(format!(
                "failed writing shredding marker {}: {}",
                shredding_marker_path.display(),
                err
            ))
        })?;
    }

    set_tarantool_compat_options();

    // Load Lua libraries
    preload_vshard();
    crate::vshard::init_lua_helpers();
    preload_http();
    init_sbroad();

    set_console_prompt();
    redirect_interactive_sql();

    // Setup plugin RPC handlers
    plugin::rpc::server::init_handlers();
    rpc::init_static_proc_set();

    // Setup IPROTO redirection
    forbid_unsupported_iproto_requests();
    redirect_iproto_execute_requests();

    // Setup access checks
    set_login_check();
    set_on_access_denied_audit_trigger();

    Ok(())
}

/// Initialize a fresh picodata instance storage snapshot. Returns storage
/// access wrapper structs for the newly initialized storage.
///
/// This function is called in the following scenarios:
/// - when a new instance is entering a "discovery phase" it calls this function
///   to initialize the storage because it needs some minimum amount of
///   functionality for the discovery algorithm
/// - when a new instance is bootstrapping a new picodata cluster it calls this
///   function to initialize the storage
/// - when a new instance is joining a cluster as the first replica in a new
///   replicaset it calls this function to initialize the storage
///
/// The storage initialization includes the following:
/// - creating `_pico_*` system tables which are necessary for other parts of
///   the system to function
/// - creating `pico_service` system user account, which is used for all
///   internal RPC communication between cluster instances
/// - creating `.proc_*` stored procedure definitions which are use for all
///   internal RPC communication between cluster instances
fn bootstrap_storage_on_master() -> Result<(Catalog, RaftSpaceAccess)> {
    assert!(!storage::storage_is_initialized());

    tlog!(Debug, "initializing global storage");

    // Create picodata system table definitions in `_space`, `_index`, etc.
    let storage = Catalog::try_get(true).expect("storage initialization should never fail");

    // Create system tables & indexes.
    storage.initialize_storage_on_master()?;
    storage::setup_catalog_triggers()?;

    let raft_storage =
        RaftSpaceAccess::new().expect("raft storage initialization should never fail");

    // Create a `pico_service` user record in `_user` tarantool space.
    assert!(!schema::user_pico_service_is_initialized());
    schema::init_user_pico_service();

    // Create a stored procedure records in `_func` tarantool space.
    assert!(!stored_procedures_are_initialized(false)?);
    init_stored_procedures();

    // A replicaset which runs elections has synchronous system spaces. The
    // bootstrap leader is promoted in `box.cfg`, so it owns the synchro queue
    // already.
    if sync_replication::elections_enabled() {
        sync_replication::make_system_spaces_sync()?;
    }

    tlog!(Info, "initialized picodata storage");

    // The actual system_catalog_version field in _pico_property will only be
    // populated from the bootstrap_entries once the raft main loop gets going.
    let system_catalog_version = storage::LATEST_SYSTEM_CATALOG_VERSION;
    tlog!(Info, "system catalog version: {system_catalog_version}");

    Ok((storage.clone(), raft_storage))
}

/// Get the storage access wrapper structs for the already initialized picodata
/// storage.
///
/// This function is called in the following scenarios:
/// - an instance which has already joined the cluster is restarting after being
///   shut down temporarily calls this function because the storage is restored
///   from disk from a previous execution
/// - a new instance is joining a cluster as a read-only replica in an
///   existing replicaset calls this function because it receives the schema
///   definitions from the master replica via tarantool replication
/// - a new instance is in the "discovery" phase and has been shut down
///   prematurely calls this function to restore the state and proceed with the
///   discovery algorithm
///
/// Note that this function is also called when a newer version of picodata
/// is restarting on older snapshots (with older `system_catalog_version`). In
/// this case this function **does not** upgrade the system schema (no new
/// tables, stored procedures, etc. are created). Upgrading the schema is the
/// responsibility of the [governor].
///
/// **No storage modifications are performed by this function.**
fn get_initialized_storage() -> Result<Option<(Catalog, RaftSpaceAccess)>> {
    // Make sure picodata system table definitions are created in `_space`, `_index`, etc.
    if !storage::storage_is_initialized() {
        return Ok(None);
    }

    // Create the storage wrapper structs to be used throughout the code base.
    let storage = Catalog::try_get(true).expect("storage initialization should never fail");
    let raft_storage =
        RaftSpaceAccess::new().expect("raft storage initialization should never fail");

    storage::setup_catalog_triggers()?;

    // Make sure `pico_service` user record is in `_user` tarantool space.
    assert!(schema::user_pico_service_is_initialized());

    // Make sure stored procedure records are in `_func` tarantool space.
    // FIXME: we want to make this an assertion, but at the moment we can't
    // because it will fail at the moment of upgrade if new stored procedures
    // were added. We need a better system_catalog_version aware validation
    // routine. See also <https://git.picodata.io/core/picodata/-/issues/961>
    stored_procedures_are_initialized(true)?;

    tlog!(Info, "recovered picodata storage");

    let res = storage.properties.system_catalog_version()?;
    if let Some(system_catalog_version) = res {
        tlog!(Info, "system catalog version: {system_catalog_version}");
    } else {
        tlog!(Info, "system catalog version not yet known");
    }

    Ok(Some((storage.clone(), raft_storage)))
}

fn start_discover(config: &PicodataConfig) -> Result<Option<Entrypoint>, Error> {
    tlog!(Info, "entering discovery phase");

    luamod::setup();
    assert!(!tarantool::is_box_configured());

    let cfg = tarantool::Cfg::for_discovery(config)?;

    // when an instance restarts it initially runs in discovery mode.
    // we need to check for `pico_shredding_marker`, which is a proxy for `cluster.shredding` config option.
    // a more proper way would be to read `_pico_db_config` table, but we can't do this without initializing tarantool storage,
    //   which by itself may cause deletions, so it would be too late.
    let enable_shredding = get_shredding_marker_path(config).exists();

    init_common(config, &cfg, enable_shredding)?;

    let my_tier_name = config.effective_instance_tier();
    let can_vote = {
        let tiers = config.cluster.tiers();
        let Some(tier) = tiers.get(my_tier_name) else {
            return Err(Error::other(format!(
                "invalid configuration: current instance is assigned tier '{my_tier_name}' which is not defined in the configuration file",
            )));
        };
        tier.can_vote
    };

    // Initial set for the discovery algorithm. Note that the algorithm requires
    // that all instances in the discovery group must have at least one known
    // peer in common.
    let mut known_peers = vec![];
    for peer in config.instance.peers() {
        known_peers.push(peer.to_host_port());
    }
    if can_vote {
        // Every voter instance adds itself to the known peers set. We do this
        // so that cluster can bootstrap successfully even if the user didn't
        // specify a voter instance in the initial `--peer` set.
        known_peers.push(config.instance.iproto.advertise().to_host_port());
    }

    discovery::init_global(known_peers, can_vote);

    if let Some((storage, raft_storage)) = get_initialized_storage()? {
        if let Some(raft_id) = raft_storage.raft_id()? {
            let cluster_uuid = raft_storage.cluster_uuid()?;
            let cluster_uuid =
                ::uuid::Uuid::parse_str(&cluster_uuid).expect("invalid cluster_uuid in storage");
            tarantool::init_cluster_uuid(cluster_uuid);
            // This is a restart, go to postjoin immediately. No need to truncate the
            // unlogged tables, because the instance just started.
            tarantool::set_cfg_field("read_only", true)?;

            let alter_system_parameters = AlterSystemParametersRef::default();
            // Need to set default explicitly because some parameters may be read before
            // the corresponding raft log entries are applied in raft_main_loop.
            alter_system_parameters
                .borrow_mut()
                .set_defaults_explicitly();
            // Read all ALTER SYSTEM parameters from `_pico_db_config` system table,
            // apply the values using `box.cfg` if needed, cache the values in the
            // global struct for efficient and type-safe access.
            reapply_dynamic_parameters(&alter_system_parameters, &storage, my_tier_name)?;

            let instance_name = raft_storage
                .instance_name()?
                .expect("instance_name should be already set");

            // Validate that configuration file did not change in a way incompatible
            // with persisted system tables
            config.validate_storage(&storage, &raft_storage)?;

            // The cluster version only grows, so if the local one says every
            // tier runs elections, they do. If it's stale or not replicated
            // yet, the governor enables the elections once it configures the
            // replication. This comes after the validation: the synchro
            // quorum depends on the replication mode in the config.
            //
            // If the elections are already enabled by `box.cfg` (a sync tier),
            // the quorum still has to be corrected: `box.cfg` doesn't know how
            // many members the replicaset has, and the instance must not be
            // elected with a smaller quorum. The election watcher, which may
            // promote it, starts later in `postjoin`. If the members have
            // changed while the instance was down, the governor corrects the
            // quorum again once it configures the replication. Until every
            // instance is upgraded the governor doesn't send the quorum, and a
            // sync tier keeps the quorum of the replication factor.
            let cluster_version: Option<SmolStr> = storage
                .properties
                .get(PropertyName::ClusterVersion.as_str())?;
            let elections_on_every_tier = match cluster_version {
                Some(v) => sync_replication::elections_on_every_tier(&v)?,
                None => false,
            };
            if elections_on_every_tier {
                let (replication_mode, _) =
                    sync_replication::get_tier_replication_mode_and_factor(config)?;
                // Take the replication factor from `_pico_tier`, not from the
                // config: without a `cluster.tier` section the config isn't
                // validated against the storage, and its default replication
                // factor may differ from the one the tier was bootstrapped
                // with, e.g. if `--init-replication-factor` was only passed on
                // the first start.
                let replication_factor = storage
                    .tiers
                    .by_name(my_tier_name)?
                    .ok_or_else(|| Error::other(format!("tier {my_tier_name} not found")))?
                    .replication_factor;
                let replicaset_name = storage.instances.get(&instance_name)?.replicaset_name;
                let members: Vec<Instance> = storage
                    .instances
                    .replicaset_instances(&replicaset_name)?
                    .collect::<Result<_>>()?;
                let quorum = sync_replication::synchro_quorum(
                    replication_mode,
                    replication_factor,
                    sync_replication::count_replicaset_members(members),
                );
                sync_replication::enable_elections(quorum)?;
            }

            postjoin(
                config,
                storage,
                raft_storage,
                alter_system_parameters,
                "wakeup",
            )?;

            crate::audit!(
                message: "local database recovered on `{instance_name}`",
                title: "recover_local_db",
                severity: Low,
                instance_name: %instance_name,
                raft_id: %raft_id,
                initiator: "admin",
            );
            crate::audit!(
                message: "local database connected on `{instance_name}`",
                title: "connect_local_db",
                severity: Low,
                instance_name: %instance_name,
                raft_id: %raft_id,
                initiator: "admin",
            );
            return Ok(None);
        } else {
            tlog!(Warning, "picodata storage is initialized but the raft node is not, instance likely previously terminated prematurely");
        }

        let join_state = raft_storage.join_state()?;
        if join_state.is_some() {
            let uuid = raft_storage
                .instance_uuid()?
                .expect("instance uuid is always persisted with join_state on rebootstrap");

            let role = discovery::wait_global();
            match role {
                discovery::Role::Leader { .. } => {
                    unreachable!("we cannot be a leader when joining to the cluster after membership inconsistency");
                }
                discovery::Role::NonLeader { leader } => {
                    let next_entrypoint = Entrypoint::StartPreJoin {
                        leader_address: leader,
                        instance_uuid: Some(uuid),
                    };
                    return Ok(Some(next_entrypoint));
                }
            }
        }
    } else if let Some(instance_uuid) = read_instance_uuid_file(config)? {
        // This can happen in a rare case when picodata exits after reboostrap
        // where the snapshot files have already been removed, but before
        // box.cfg() successfully created the new snapshots. In this case after
        // restart we just go to the StartPreJoin entrypoint again with the same
        // instance_uuid which should be properly handled by leader.
        let role = discovery::wait_global();
        match role {
            discovery::Role::Leader { .. } => {
                unreachable!("we cannot be a leader when joining to the cluster after membership inconsistency");
            }
            discovery::Role::NonLeader { leader } => {
                let next_entrypoint = Entrypoint::StartPreJoin {
                    leader_address: leader,
                    instance_uuid: Some(instance_uuid),
                };
                return Ok(Some(next_entrypoint));
            }
        }
    } else {
        // When going into the discovery procedure we don't need the whole storage
        // initialized but it's simpler to just call this instead of picking just
        // the things we need which is `.proc_discover`, the auth trigger and the
        // `_pico_user` table it needs, etc.
        bootstrap_storage_on_master()?;
    }

    // Start listening only after we've checked if this is a restart.
    // Postjoin phase has its own idea of when to start listening.
    let tls_config = &config.instance.iproto.tls;

    // load the TLS settings to log them to console
    // we won't use the openssl objects right here, tarantool codebase will load its own copy from the files
    let _ = tls::load_listener_tls_config_from_files(
        &tls::TlsListenerConfigurationSource::Iproto,
        tls_config,
        tls::ListenerConfigLoadOptions {
            allow_missing_ca: false,
            should_log: true,
        },
    )
    .map_err(Error::invalid_configuration)?;

    let listen_config = ListenConfig::new(
        config.instance.iproto.listen().to_host_port().into(),
        tls_config,
    );
    tarantool::set_cfg_field("listen", listen_config).map_err(|err| {
        Error::other(format!(
            "failed to start listening on iproto {}: {}",
            config.instance.iproto.listen().to_host_port(),
            err
        ))
    })?;

    let role = discovery::wait_global();
    let next_entrypoint = match role {
        discovery::Role::Leader { .. } => Entrypoint::StartBoot,
        discovery::Role::NonLeader { leader } => Entrypoint::StartPreJoin {
            leader_address: leader,
            instance_uuid: None,
        },
    };

    Ok(Some(next_entrypoint))
}

fn start_boot(config: &PicodataConfig) -> Result<(), Error> {
    tlog!(Info, "entering cluster bootstrap phase");

    let tiers = config.cluster.tiers();
    let my_tier_name = config.effective_instance_tier();
    let Some(tier) = tiers.get(my_tier_name) else {
        return Err(Error::other(format!(
            "invalid configuration: current instance is assigned tier '{my_tier_name}' which is not defined in the configuration file",
        )));
    };

    let raft_id = 1;
    let instance_name = config.instance.name();

    let replicaset_number = 1;
    let instances_in_replicaset = 1;
    let instance_name = instance_name.unwrap_or_else(|| {
        instance::InstanceName::from(format!(
            "{my_tier_name}_{replicaset_number}_{instances_in_replicaset}"
        ))
    });
    let replicaset_name = config.instance.replicaset_name();
    let replicaset_name = replicaset_name.unwrap_or_else(|| {
        replicaset::ReplicasetName::from(format!("{my_tier_name}_{replicaset_number}"))
    });

    #[allow(unused_mut)]
    let mut version = SmolStr::new_static(PICODATA_VERSION);
    #[cfg(feature = "error_injection")]
    crate::error_injection!("BOOT_PICODATA_VERSION" => |v| {
        version = v.into();
    });

    let instance = Instance {
        raft_id,
        name: instance_name.clone(),
        uuid: uuid::Uuid::new_v4().to_hyphenated().to_smolstr(),
        replicaset_name,
        replicaset_uuid: uuid::Uuid::new_v4().to_hyphenated().to_smolstr(),
        current_state: instance::State::new(Offline, 0),
        target_state: instance::State::new(Offline, 0),
        failure_domain: config.instance.failure_domain().clone(),
        tier: my_tier_name.to_smolstr(),
        picodata_version: version,
        sync_incarnation: Some(0),
        target_state_reason: Some("".into()),
        target_state_change_time: Some(Datetime::now_utc()),
    };

    assert!(
        tier.can_vote,
        "instance with instance_name '{instance_name}' from tier '{my_tier_name}' with `can_vote = false` cannot be a bootstrap leader"
    );

    luamod::setup();
    assert!(!tarantool::is_box_configured());

    let cfg = tarantool::Cfg::for_cluster_bootstrap(config, &instance)?;
    init_common(config, &cfg, config.cluster.shredding())?;
    let (storage, raft_storage) = bootstrap_storage_on_master()?;

    let cs = raft::ConfState {
        voters: vec![raft_id],
        ..Default::default()
    };

    let cluster_uuid = uuid::Uuid::new_v4();
    tarantool::init_cluster_uuid(cluster_uuid);
    let cluster_uuid = cluster_uuid.to_hyphenated().to_string();

    let alter_system_parameters = AlterSystemParametersRef::default();
    // Need to set default explicitly because some parameters may be read before
    // the corresponding raft log entries are applied in raft_main_loop.
    alter_system_parameters
        .borrow_mut()
        .set_defaults_explicitly();

    // Check the PICODATA_ADMIN_PASSWORD environment variable, validate password
    // against our password policy and prepare the auth data using the md5 auth method.
    let admin_auth = config::get_admin_auth_def_from_env(&alter_system_parameters)?;

    let bootstrap_entries = bootstrap_entries::prepare(config, &instance, &tiers, admin_auth)?;

    let hs = raft::HardState {
        term: traft::INIT_RAFT_TERM,
        commit: bootstrap_entries.len() as _,
        ..Default::default()
    };

    transaction_raft(|| -> Result<(), TntError> {
        raft_storage.persist_raft_id(raft_id).unwrap();
        raft_storage.persist_instance_name(&instance_name).unwrap();
        raft_storage.persist_tier(my_tier_name).unwrap();
        raft_storage
            .persist_cluster_name(config.cluster_name())
            .unwrap();
        raft_storage.persist_cluster_uuid(&cluster_uuid).unwrap();
        raft_storage.persist_entries(&bootstrap_entries).unwrap();
        raft_storage.persist_conf_state(&cs).unwrap();
        raft_storage.persist_hard_state(&hs, true).unwrap();
        Ok(())
    })
    .expect("transactions should not fail as it introduces unrecoverable state");

    tlog!(Info, "cluster_uuid {}", cluster_uuid);
    tlog!(Info, "created cluster {}", config.cluster_name());
    tlog!(Info, "raft_id: {}", instance.raft_id);
    tlog!(Info, "instance name: {}", instance.name);
    tlog!(Info, "instance uuid: {}", instance.uuid);
    tlog!(Info, "replicaset name: {}", instance.replicaset_name);
    tlog!(Info, "replicaset uuid: {}", instance.replicaset_uuid);
    tlog!(Info, "tier name: {}", instance.tier);

    postjoin(
        config,
        storage,
        raft_storage,
        alter_system_parameters,
        "boot",
    )?;
    // In this case `create_local_db` is logged in postjoin
    crate::audit!(
        message: "local database connected on `{instance_name}`",
        title: "connect_local_db",
        severity: Low,
        instance_name: %instance_name,
        raft_id: %raft_id,
        initiator: "admin",
    );

    Ok(())
}

fn restore_from_backup(config: &PicodataConfig, backup_path: &PathBuf) -> Result<(), Error> {
    tlog!(Info, "entering instance restore phase");

    let instance_dir = config.instance.instance_dir();
    let share_dir = config.instance.share_dir();
    let share_dir_name = share_dir
        .file_name()
        .and_then(|n| n.to_str())
        .expect("Share dir should be a valid name");

    if backup_path == instance_dir {
        return Err(Error::other(String::from(
            "Chosen backup directory is currently used instance dir",
        )));
    }

    // A backup represents the database at its snapshot LSN, while the current
    // data directories may contain snapshots, WALs, and vinyl runs created at
    // later LSNs. Tarantool would recover these newer files together with the
    // backup and advance past the requested point, so remove them before
    // copying the backup.
    //
    // Vinyl runs matter as much as the snapshots and WALs here: runs the
    // restored vylog knows nothing about would never be collected (vinyl's GC
    // is driven by the vylog), and vinyl restarts handing out run ids from the
    // restored vylog's maximum, so it would eventually try to create a run
    // whose file is already there and fail the next dump.
    cleanup_stale_tarantool_files(config)?;

    // Move data from backup dir to instance data dir.
    for entry in fs::read_dir(backup_path)? {
        let Ok(entry) = entry else {
            return Err(Error::other(String::from(
                "Unable to operate with entry under backup dir",
            )));
        };
        let path_src = entry.path();
        let entry_name = path_src
            .file_name()
            .and_then(|n| n.to_str())
            .expect("Entry from backup dir should have a file name");

        if entry_name == share_dir_name {
            // Currently it's the only dir of backup which we shouldn't
            // copy to instance_dir.
            copy_dir_async(&path_src, share_dir, false)?;
            continue;
        }

        // Tarantool looks for each engine's files only in its configured
        // directory, but the BACKUP merges memtx and vinyl entries under
        // one root and does not record which configured directory each came
        // from. The extension provides that missing mapping: `.snap` goes to
        // `memtx.dir`, `.xlog` to `wal_dir`, and vinyl files to `vinyl.dir`.
        // Non-share directories contain nested vinyl `.run`/`.index` files
        // and go to `vinyl.dir` as well.
        let destination_dir = if path_src.is_dir() {
            config.instance.vinyl_dir()
        } else {
            match path_src.extension().and_then(|ext| ext.to_str()) {
                Some("snap") => config.instance.memtx_dir(),
                Some("xlog") => config.instance.wal_dir(),
                Some("vylog" | "run" | "index") => config.instance.vinyl_dir(),
                _ => instance_dir,
            }
        };
        let path_dest = destination_dir.join(entry_name);

        if path_src.is_file() {
            // TODO: Am I right that we want to copy files without using
            //       hardlinks when restoring from a backup?
            //       See https://git.picodata.io/core/picodata/-/issues/2184.
            copy_file_async(&path_src, &path_dest)?;
        } else {
            copy_dir_async(&path_src, &path_dest, false)?;
        }
        tlog!(
            Info,
            "Restore moved {} to {}",
            path_src.display(),
            path_dest.display()
        );
    }

    luamod::setup();
    assert!(!tarantool::is_box_configured());

    let cfg = tarantool::Cfg::for_restore(config)?;
    init_common(config, &cfg, config.cluster.shredding())?;
    let (storage, raft_storage) =
        get_initialized_storage()?.expect("Initialized storage should be available on restore");

    // Remove pending_schema_change flag that
    // was set during BACKUP execution (so that
    // BACKUP is not executed again when instance is restarted).
    let properties = &storage.properties;
    properties
        .delete(PropertyName::PendingSchemaChange)
        .expect("storage should not fail");
    properties
        .delete(PropertyName::PendingSchemaVersion)
        .expect("storage should not fail");

    // Decrease NextSchemaVersion that was set on DdlPrepare exectuion.
    let current_schema_version: u64 = properties
        .get(&PropertyName::NextSchemaVersion)
        .expect("storage should not fail")
        .expect("property should exist");
    properties.put(
        PropertyName::NextSchemaVersion,
        &(current_schema_version - 1),
    )?;

    let _ = transaction_raft(|| -> Result<()> {
        // Call log compaction to remove stale DdlPrepare opcode saved during BACKUP execution
        let last_index = raft_storage
            .last_index()
            .expect("last_index should be valid");
        raft_storage
            .compact_log(last_index + 1)
            .expect("log compaction should not fail");
        Ok(())
    });

    // Return tables to "opearable" state.
    //
    // TODO: It's possible that in future we'll use `operable` flag not only for
    //       long-running DDL operations. In such a case execution of `restore`
    //       will switch the flag where it shouldn't.
    //       See https://git.picodata.io/core/picodata/-/issues/2185.
    let system_table_defs: Vec<TableDef> = system_table_definitions()
        .into_iter()
        .map(|(td, _)| td)
        .collect();

    // Writes to the catalog need a catalog cache. Nobody reads this one, the
    // process exits after the restore.
    let raft_id = raft_storage
        .raft_id()?
        .expect("raft_id should be set on restore");
    let cluster_name = Box::leak(raft_storage.cluster_name()?.into_boxed_str());
    let cluster_uuid = Box::leak(raft_storage.cluster_uuid()?.into_boxed_str());
    let cache = CatalogCache::load(&storage, raft_id, cluster_name, cluster_uuid)?;

    for table_def in storage.pico_table.iter().expect("storage should not fail") {
        let table_def = table_def.expect("storage should not fail");
        if system_table_defs.contains(&table_def) {
            continue;
        }

        ddl_meta_space_update_operable(&storage, table_def.id, true, &cache)
            .expect("storage shouldn't fail");
    }

    // Save updated version of .snap.
    let lua = ::tarantool::lua_state();
    lua.exec("box.snapshot()")
        .expect("snapshot shouldn't fail on restore");

    Ok(())
}

fn start_pre_join(
    config: &PicodataConfig,
    instance_address: SmolStr,
    instance_uuid_opt: Option<String>,
) -> Result<Option<Entrypoint>, Error> {
    tlog!(
        Info,
        "joining cluster, peer address: {instance_address}, instance_uuid: {instance_uuid_opt:?}"
    );

    let instance_uuid: String;
    if let Some(uuid) = instance_uuid_opt {
        // Instance uuid is already known from a previous attempt to join the
        // cluster. This can happen if the instance unexpectedly exited before
        // receiving and handling the response to proc_raft_join RPC. In this
        // case we simply send another proc_raft_join RPC with the same
        // instance_uuid and everything works correctly.
        instance_uuid = uuid;
        let effective_iproto_tls = &config.instance.iproto.tls;
        iproto::tls_init_once(effective_iproto_tls)?;
    } else {
        // This is this initial attempt to join the cluster as a new picodata
        // instance. We need to generate a new instance_uuid and persist it to
        // storage before sending the proc_raft_join RPC. This means that we
        // need to initialize the storage. But there's a problem: when
        // initializing we must also initialize the replicaset, but we don't
        // know yet which replicaset this instance is going to be a part of,
        // this decision is made in `proc_raft_join` on leader and we will only
        // know the result when we get the response.
        //
        // The solution is: we bootstrap a throw-away temporary replicaset just
        // so we can initialize storage and persist the instance_uuid. After
        // that once we received the proc_raft_join response from leader and we
        // know which replicaset to join we rebootstrap the storage and go
        // directly to `start_post_join`.

        assert!(!tarantool::is_box_configured());

        // TODO: explain lua setup
        luamod::setup();

        let uuid = uuid::Uuid::new_v4().to_hyphenated().to_string();
        tlog!(Info, "generated instance uuid: {uuid}");

        // Note that we persist instance_uuid to the storage, but that is not
        // enough in some rare cases when picodata crashes in a short period of
        // time after the rebootstrap and before the subsequent box.cfg() call.
        // For that reason we also persist instance_uuid to a regular old file.
        dump_instance_uuid_file(&uuid, config)?;

        let tnt_cfg = tarantool::Cfg::for_instance_pre_join(config, uuid.clone())?;
        // shredding=false because the Tarantool configuration is temporary
        // and we will rebootstrap later, so no user data is persisted
        init_common(config, &tnt_cfg, false)?;

        let (_, raft_storage) = bootstrap_storage_on_master()?;
        transaction_raft(|| -> Result<(), TntError> {
            raft_storage.persist_instance_uuid(&uuid)?;
            raft_storage
                .persist_join_state("prepare".to_owned())
                .unwrap();
            Ok(())
        })
        .expect("transactions should not fail as it introduces unrecoverable state");

        instance_uuid = uuid;
    };

    #[allow(unused_mut)]
    let mut version = SmolStr::new_static(info::PICODATA_VERSION);
    #[cfg(feature = "error_injection")]
    crate::error_injection!("UPDATE_PICODATA_VERSION" => {
        if let Ok(v) = std::env::var("PICODATA_INTERNAL_VERSION_OVERRIDE") {
            version = v.into();
        }
    });

    let plugin_listener_addresses: Vec<_> = config
        .instance
        .iter_plugin_advertise_addresses()
        .map(|(plugin, service, addr)| {
            (plugin.to_smolstr(), service.to_smolstr(), addr.to_smolstr())
        })
        .collect();

    let req = rpc::join::Request {
        cluster_name: config.cluster_name().into(),
        instance_name: config.instance.name(),
        replicaset_name: config.instance.replicaset_name(),
        iproto_advertise: config.instance.iproto.advertise().to_host_port(),
        pgproto_advertise_address: config.instance.pgproto.advertise().to_host_port(),
        failure_domain: config.instance.failure_domain().clone(),
        tier: config.effective_instance_tier().to_smolstr(),
        picodata_version: version,
        uuid: instance_uuid,
        http_advertise_address: config.instance.http.advertise().to_host_port(),
        plugin_listener_addresses,
    };

    const INITIAL_TIMEOUT: Duration = Duration::from_secs(1);
    const MAX_TIMEOUT: Duration = Duration::from_secs(60);
    let mut backoff = SimpleBackoffManager::new("proc_raft_join RPC", INITIAL_TIMEOUT, MAX_TIMEOUT);

    let resp: rpc::join::Response = loop {
        let current_timeout = backoff.timeout();
        let f = rpc::network_call(
            &instance_address,
            proc_name!(rpc::join::proc_raft_join),
            &req,
        )
        .timeout(current_timeout);
        let res = fiber::block_on(f);
        match res {
            Ok(resp) => {
                crate::error_injection!(exit "EXIT_AFTER_RPC_PROC_RAFT_JOIN");
                break resp;
            }
            Err(timeout::Error::Expired) => {
                tlog!(
                    Warning,
                    "join request timed out after {:?}, retrying...",
                    current_timeout
                );
                backoff.handle_failure();
                continue;
            }
            Err(timeout::Error::Failed(e @ (TntError::ConnectionClosed(_) | TntError::IO(_)))) => {
                tlog!(
                    Warning,
                    "join request failed: {e}, retrying in {:?}...",
                    current_timeout
                );
                fiber::sleep(current_timeout);
                backoff.handle_failure();
                continue;
            }
            Err(e) => {
                return Err(Error::other(format!(
                    "join request failed: {e}, shutting down..."
                )));
            }
        }
    };

    let compressed = compress_join_response(&resp)?;

    return Ok(Some(Entrypoint::StartJoin {
        join_response: compressed,
    }));
}

fn setup_metrics_and_start_http_server(
    config: &PicodataConfig,
    storage: &Catalog,
    raft_storage: &RaftSpaceAccess,
) -> Result<(), Error> {
    // Build a Prometheus registry with const labels (instance_name)
    let registry: &'static prometheus::Registry = {
        let instance_name_for_metrics = raft_storage
            .instance_name()?
            .expect("instance_name should be already set")
            .to_string();
        let mut labels = std::collections::HashMap::new();
        labels.insert("instance_name".to_string(), instance_name_for_metrics);
        let reg = prometheus::Registry::new_custom(None, Some(labels))
            .expect("failed to create Prometheus registry");
        Box::leak(Box::new(reg))
    };

    let http_config = if config.instance.http.enabled() {
        let addr = config.instance.http.listen.clone().unwrap_or_default();
        Some((
            addr,
            config.instance.http.tls.clone(),
            config.instance.http.kubernetes_probes(),
        ))
    } else {
        None
    };

    if let Some((addr, tls, kubernetes_probes)) = http_config {
        start_http_server(&addr, tls, kubernetes_probes, registry)?;

        if cfg!(feature = "webui") {
            tlog!(Info, "Web UI is enabled");
        } else {
            tlog!(Info, "Web UI is disabled");
        }
        #[cfg(feature = "webui")]
        start_webui();
    }
    // Set global label for Tarantool metrics: instance_name
    let instance_name_for_metrics = raft_storage
        .instance_name()?
        .expect("instance_name should be already set");
    let lua = ::tarantool::lua_state();
    lua.exec_with(
        r#"
            local name = ...;
            require('metrics').set_global_labels({ instance_name = name })
            "#,
        instance_name_for_metrics.to_string(),
    )?;
    // update instance state metrics so it has fresh values from the start
    if let Ok(instances) = storage.instances.all_instances() {
        for instance in instances {
            metrics::record_instance_state(
                &instance.tier,
                &instance.name,
                &instance.current_state.variant,
            );
        }
    }

    Ok(())
}

fn postjoin(
    config: &PicodataConfig,
    storage: Catalog,
    raft_storage: RaftSpaceAccess,
    alter_system_parameters: AlterSystemParametersRef,
    reason: &str,
) -> Result<(), Error> {
    tlog!(Info, "entering post-join phase");

    if let Some(config) = &config.instance.audit {
        let raft_id = raft_storage
            .raft_id()
            .expect("failed to get raft_id for audit log")
            .expect("found zero raft_id during audit log init");
        let gen = raft_storage.gen().expect("failed to get gen for audit log");
        audit::init(config, raft_id, gen);
    }

    // Initialize SQL statement cache
    let capacity = alter_system_parameters.borrow().sql_storage_cache_count_max;
    let size = alter_system_parameters.borrow().sql_storage_cache_size_max;
    sql::storage::init_statement_cache(capacity as _, size as _);

    setup_metrics_and_start_http_server(config, &storage, &raft_storage)?;

    // Execute postjoin script if present
    if let Some(ref script) = config.instance.deprecated_script {
        let l = ::tarantool::lua_state();
        l.exec_with(
            "dofile(...)",
            script.to_str().ok_or_else(|| {
                Error::other(format!(
                    "postjoin script path {} is not encoded in UTF-8",
                    script.to_string_lossy()
                ))
            })?,
        )
        .unwrap_or_else(|err| panic!("failed to execute postjoin script: {err}"))
    }

    // Reset the quorum BEFORE initializing the raft node.
    // Otherwise it may stuck on `box.cfg({replication})` call.
    tarantool::set_cfg_field("replication_connect_quorum", 0)
        .expect("changing replication_connect_quorum shouldn't fail");

    let node = traft::node::Node::init(
        storage.clone(),
        raft_storage.clone(),
        alter_system_parameters,
        false,
    );
    let node = node.expect("failed initializing raft node");

    http_server::auth::start_revoked_jwt_cleanup();

    let pg_config = &config.instance.pgproto;
    let instance_dir = config.instance.instance_dir();
    pgproto::init_once(pg_config, instance_dir, &node.storage)?;

    let raft_id = node.raft_id();
    let cs = raft_storage.conf_state().unwrap();
    if cs.voters == [raft_id] {
        #[rustfmt::skip]
        tlog!(Info, "this is the only voter in cluster, triggering election immediately");

        // apply configuration, if any
        node.tick_and_yield(1);
        // trigger election immediately
        if let Err(e) = node.campaign_and_yield() {
            tlog!(Warning, "failed to trigger raft election: {e}");
        }

        // NOTE: this assert is incorrect, as there can potentially be an
        // unapplied ConfChange entry in which case raft-rs will squash our
        // attempt to promote
        // assert!(node.status().raft_state.is_leader());
    }

    let tls_config = &config.instance.iproto.tls;

    // load the TLS settings to log them to console
    // we won't use the openssl objects right here, tarantool codebase will load its own copy from the files
    let _ = tls::load_listener_tls_config_from_files(
        &tls::TlsListenerConfigurationSource::Iproto,
        tls_config,
        tls::ListenerConfigLoadOptions {
            allow_missing_ca: false,
            should_log: true,
        },
    )
    .map_err(Error::invalid_configuration)?;

    let listen_config = ListenConfig::new(
        config.instance.iproto.listen().to_host_port().into(),
        tls_config,
    );
    tarantool::set_cfg_field("listen", listen_config).map_err(|err| {
        Error::other(format!(
            "failed to change listen address to {}: {}",
            config.instance.iproto.listen().to_host_port(),
            err
        ))
    })?;

    // Start admin console, set permission mode on socket file to 0660
    let socket_uri = util::validate_and_complete_unix_socket_path(config.instance.admin_socket())?;
    let lua = ::tarantool::lua_state();
    lua.exec_with(
        r#"
    local uri, permissions  = ...;
    require('console').listen(uri, tonumber(permissions, 8))
    "#,
        (&socket_uri, "660"),
    )?;

    let res = on_shutdown::setup_on_shutdown_trigger();
    if let Err(e) = res {
        tlog!(Error, "failed setting on_shutdown trigger: {e}");
    }

    // We will shut down, if we don't receive a confirmation of target state
    // change from leader before this time.
    let boot_timeout =
        Instant::now_fiber().saturating_add(Duration::from_secs(config.instance.boot_timeout()));

    crate::error_injection!("STALL_BEFORE_UPDATE_OUR_STATE_TO_ONLINE" => { fiber::sleep(Duration::from_secs(5)); });
    // Send proc_update_instance_v2 RPC to raft leader
    crate::rpc::update_instance::update_our_target_state_to_online(
        node,
        reason,
        config.instance.failure_domain(),
        boot_timeout,
    )?;

    // Wait for target state to change to Online, so that sentinel doesn't send
    // a redundant update instance request.
    // Otherwise incarnations grow by 2 every time.
    let timeout = Duration::from_secs(10);
    #[allow(unused_mut)]
    let mut deadline = fiber::clock().saturating_add(timeout);
    crate::error_injection!("SELF_ACTIVATION_WAITING_TIMEOUT" => {
        deadline = fiber::clock().saturating_sub(Duration::from_secs(1));
    });

    loop {
        let instance = node.catalog_cache.get().try_this_instance().cloned();
        if let Some(instance) = instance {
            if has_states!(instance, * -> Online) {
                tlog!(Info, "self-activated successfully");
                break;
            }
        } else {
            // This can happen if for example a snapshot arrives
            // and we truncate _pico_instance (read uncommitted btw).
            // In this case we also just wait some more.
        }
        if fiber::clock() > deadline {
            tlog!(
                Warning,
                "didn't receive confirmation of self activation in time"
            );
            break;
        }
        let index = node.get_index();
        _ = node.wait_index(index + 1, deadline.duration_since(fiber::clock()));
    }

    node.sentinel_loop.on_self_activate();

    synchro_election_watcher::start_synchro_election_watcher()?;

    Ok(())
}

fn start_join(
    config: &PicodataConfig,
    resp: &rpc::join::Response,
) -> Result<Option<Entrypoint>, Error> {
    luamod::setup();

    let cfg = tarantool::Cfg::for_instance_join(config, resp)?;

    crate::error_injection!(exit "EXIT_AFTER_REBOOTSTRAP_BEFORE_STORAGE_INIT_IN_START_JOIN");
    crate::error_injection!("STALL_BEFORE_STORAGE_INIT_IN_START_JOIN" => { fiber::sleep(Duration::from_secs(10)); });

    // XXX: Initialize cluster uuid before opening any iproto connections.
    let cluster_uuid = &resp.cluster_uuid;
    let uuid = cluster_uuid
        .parse()
        .expect("invalid cluster_uuid received from join response");

    tarantool::init_cluster_uuid(uuid);

    init_common(config, &cfg, resp.shredding)?;

    let is_master = !cfg.read_only;
    let (storage, raft_storage) = if is_master {
        // Tarantool promotes the bootstrap leader in `box.cfg`. But if another
        // instance joining the same new replicaset bootstrapped it while this
        // one wasn't up yet, this one joined it and is an election follower.
        // It's still the master the raft leader has chosen, so it takes the
        // leadership over before it writes anything.
        if sync_replication::elections_enabled() && tarantool::box_is_ro() {
            tlog!(
                Info,
                "another instance has bootstrapped the replicaset, promoting self"
            );
            sync_replication::promote()?;
        }
        bootstrap_storage_on_master()?
    } else {
        // In case of read-only replica the storage is initialized by the master
        // and this instance receives all the data via tarantool replication.
        get_initialized_storage()?
            .expect("read-only replica should receive tarantool snapshot from master")
    };

    let raft_id = resp.instance.raft_id;
    let instance_name = &resp.instance.name;
    let my_tier_name = config.effective_instance_tier();
    debug_assert_eq!(resp.instance.tier, my_tier_name);

    transaction_raft(|| -> Result<(), TntError> {
        storage.instances.put(&resp.instance).unwrap();
        for (raft_id, address) in &resp.peer_addresses {
            storage
                .peer_addresses
                .put(
                    *raft_id,
                    address,
                    &traft::ConnectionType::System(traft::SystemConnectionType::Iproto),
                )
                .unwrap();
        }
        raft_storage.persist_raft_id(raft_id).unwrap();
        raft_storage.persist_instance_name(instance_name).unwrap();
        raft_storage
            .persist_instance_uuid(&resp.instance.uuid)
            .unwrap();
        raft_storage
            .persist_cluster_name(config.cluster_name())
            .unwrap();
        raft_storage.persist_cluster_uuid(cluster_uuid).unwrap();
        raft_storage.persist_tier(my_tier_name).unwrap();
        raft_storage
            .persist_join_state("confirm".to_owned())
            .unwrap();
        Ok(())
    })
    .expect("transactions should not fail as it introduces unrecoverable state");

    // At this point it's safe to remove the instance_uuid file, because it's
    // persisted in the final storage and we don't rebootstrap after this point.
    remove_instance_uuid_file(config)?;

    tlog!(Info, "cluster_uuid {cluster_uuid}");
    tlog!(Info, "joined cluster {}", config.cluster_name());
    tlog!(Info, "raft_id: {raft_id}");
    tlog!(Info, "instance name: {instance_name}");
    tlog!(Info, "instance uuid: {}", resp.instance.uuid);
    tlog!(Info, "replicaset name: {}", resp.instance.replicaset_name);
    tlog!(Info, "replicaset uuid: {}", resp.instance.replicaset_uuid);
    tlog!(Info, "tier name: {my_tier_name}");

    // XXX: We should only do this after we've called tarantool::init_cluster_uuid!
    tlog!(Info, "enabling replication via box.cfg.replication");
    tarantool::set_cfg(&cfg)?;

    let alter_system_parameters = AlterSystemParametersRef::default();
    // Need to set default explicitly because some parameters may be read before
    // the corresponding raft log entries are applied in raft_main_loop.
    alter_system_parameters
        .borrow_mut()
        .set_defaults_explicitly();
    // Read all ALTER SYSTEM parameters from `_pico_db_config` system table,
    // apply the values using `box.cfg` if needed, cache the values in the
    // global struct for efficient and type-safe access.
    reapply_dynamic_parameters(&alter_system_parameters, &storage, my_tier_name)?;

    postjoin(
        config,
        storage,
        raft_storage,
        alter_system_parameters,
        "join",
    )?;
    crate::audit!(
        message: "local database created on `{instance_name}`",
        title: "create_local_db",
        severity: Low,
        instance_name: %instance_name,
        raft_id: %raft_id,
        initiator: "admin",
    );
    crate::audit!(
        message: "local database connected on `{instance_name}`",
        title: "connect_local_db",
        severity: Low,
        instance_name: %instance_name,
        raft_id: %raft_id,
        initiator: "admin",
    );

    Ok(None)
}

/// Updates to tarantool-sys might bring incompatible changes.
///
/// Most of the time those changes are accompanied by the compatibility
/// tweaks that give user a chance to revert to old behavior
/// by setting a corresponding key to `'old'`.
///
/// Other times, we may want to enable upcoming breaking changes
/// ahead of time using `'new'` where necessary.
///
/// Set the options we need for correct operation.
fn set_tarantool_compat_options() {
    tarantool::exec(
        "require 'compat' {
            c_func_iproto_multireturn = 'new',
        }",
    )
    .unwrap();

    // This setting was introduced in the following commits to tarantool-sys:
    //
    // - base64: add function to caclculate buffer size for decoding
    // - yaml: use standard base64 encoder
    // - lua: add varbinary type
    //
    // Their hashes will most certainly change after a regular
    // rebase of tarantool-sys onto a newer release branch, so
    // we list their names instead.
    //
    // Those commits introduce the varbinary Lua type and change how
    // MP_BIN values are decoded, which used to break traft & network.rs
    // (raft messages are passed to Lua as MP_BIN). This is now handled
    // on the Rust side via `tlua::LuaVarbinary`.
    //
    tarantool::exec(
        "require 'compat' {
            binary_data_decoding = 'new',
        }",
    )
    .unwrap();
}

::tarantool::define_enum_with_introspection! {
    /// IPROTO request types that are forbidden on picodata side
    #[repr(C)]
    enum ForbiddenIprotoTypes {
        // TODO(kbezuglyi): uncomment when vshard's
        // bucket distribution and discovery stop
        // using IPROTO_SELECT requests
        // SELECT = 1,
        INSERT = 2,
        REPLACE = 3,
        UPDATE = 4,
        DELETE = 5,
        CALL_16 = 6,
        // AUTH = 7, - needed
        // EVAL = 8, - needed
        UPSERT = 9,
        // CALL = 10, - needed
        // EXECUTE = 11, - needed, see [`redirect_iproto_execute_requests`]
        NOP = 12,
        PREPARE = 13,
        BEGIN = 14,
        COMMIT = 15,
        ROLLBACK = 16,
    }
}

/// Automatically forbids all unsupported IPROTO request types.
#[inline]
fn forbid_unsupported_iproto_requests() {
    for iproto_request in ForbiddenIprotoTypes::VARIANTS {
        // SAFETY: function is exported properly and
        // arguments with argument types are correct
        let rc = unsafe {
            tarantool::box_iproto_override(
                *iproto_request as _,
                Some(tarantool::iproto_override_cb_unsupported_requests),
                None,
                // INFO: as long as we are using constant array to represent forbidden IPROTO request
                // types, we are allowed to take a pointer to every type and pass to the `box_iproto_override`
                // as a context so it will not dangle after being passed to a callback
                iproto_request as *const _ as *const () as _,
            )
        };
        assert_eq!(rc, 0);
    }
}

/// Redirects all IPROTO_EXECUTE requests
/// into `sql::sql_dispatch` via FFI
/// `box_iproto_override` function
fn redirect_iproto_execute_requests() {
    let rc = unsafe {
        tarantool::box_iproto_override(
            ::tarantool::network::protocol::codec::IProtoType::Execute as _,
            Some(tarantool::iproto_override_cb_redirect_execute),
            None,
            std::ptr::null_mut(),
        )
    };
    assert_eq!(rc, 0);
}
