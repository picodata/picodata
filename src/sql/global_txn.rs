//! Execution of transactional blocks that write to global tables.
//!
//! A block whose DML statements touch only global tables is executed entirely
//! on the router:
//!
//! 1. The raft applied index is captured *before* any reads.
//! 2. The compiled block VDBE runs against the local replicas of the global
//!    spaces inside a box transaction that is always rolled back (a dry run).
//!    Reads see local committed state, writes are visible to the following
//!    statements of the same block.
//! 3. Every write is captured with temporary `on_replace` triggers and
//!    converted to a `Dml` operation.
//! 4. The captured operations are committed as a single `Op::BatchDml` raft
//!    entry through CAS. The predicate covers the whole read/write set of the
//!    block (every global table it references), so any concurrent write to
//!    those tables between our snapshot and the commit is detected as a
//!    conflict.
//! 5. On a retriable CAS error (conflict, term mismatch, unknown leader) the
//!    whole block is re-executed against fresh state. Errors that leave the
//!    outcome unknown (e.g. timeouts) are *not* retried and are returned to
//!    the client.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use smol_str::format_smolstr;
use sql::errors::SbroadError;
use sql::executor::engine::BlockExecData;
use sql::executor::result::MetadataColumn;
use sql::executor::vdbe::{ExecutionInsight, SharedStmt, SqlError};
use sql::executor::{Port, PortType};
use sql::ir::value::Value;
use tarantool::space::SpaceId;
use tarantool::time::Instant;
use tarantool::transaction;
use tarantool::tuple::Tuple;

use crate::cas;
use crate::config::DYNAMIC_CONFIG;
use crate::metrics;
use crate::schema::ADMIN_ID;
use crate::sql::dispatch::port_write_block_metadata;
use crate::sql::port::PicoPortOwned;
use crate::sql::retry_global_cas;
use crate::sql::storage::StorageRuntime;
use crate::storage::{cached_key_def, SYSTEM_TABLES_ID_RANGE};
use crate::tlog;
use crate::traft::error::Error;
use crate::traft::node;
use crate::traft::op::{Dml, Op};
use crate::util::effective_user_id;
use ::tarantool::session::with_su;
use ::tarantool::tlua;

/// A single physical write captured during the dry run:
/// `(space, old tuple, new tuple)`.
type CapturedEffect = (SpaceId, Option<Tuple>, Option<Tuple>);

/// Execute a transactional block that writes to global tables.
///
/// Retries the whole block on retriable CAS errors until `deadline`.
pub(crate) fn execute_global_txn_block<'p>(
    port: &mut impl Port<'p>,
    metadata: &[MetadataColumn],
    write_metadata: bool,
    block: BlockExecData,
    tables: &[SpaceId],
    deadline: Instant,
) -> Result<(), SbroadError> {
    let space_ids = user_space_ids(tables);
    let ranges = predicate_ranges(tables);
    let rows = retry_global_cas("global txn block", Some(deadline), || {
        global_txn_attempt(&block, &space_ids, &ranges, deadline)
    })
    .map_err(into_sbroad_error)?;

    // The attempt has committed (or had nothing to commit): flush the
    // buffered response.
    port.set_type(PortType::DispatchDql);
    if write_metadata {
        port_write_block_metadata(port, metadata)?;
    }
    for mp in &rows {
        port.add_mp(mp);
    }
    Ok(())
}

fn into_sbroad_error(e: Error) -> SbroadError {
    match e {
        Error::Sbroad(e) => e,
        e => SbroadError::Other(format_smolstr!("{e}")),
    }
}

/// One optimistic attempt: dry-run the block, then commit the captured
/// effects through CAS. Returns the buffered `RETURN QUERY` rows (owned
/// msgpack) of this attempt.
fn global_txn_attempt(
    block: &BlockExecData,
    space_ids: &[SpaceId],
    ranges: &[cas::Range],
    deadline: Instant,
) -> Result<Vec<Vec<u8>>, Error> {
    let current_user = effective_user_id();
    let raft_node = node::global()?;
    // Capture the raft index *before* any reads: the CAS predicate anchors
    // the block's reads to this point in the raft log.
    let raft_index = raft_node.get_index();

    let (effects, rows) = dry_run(block, space_ids)?;
    // Pure-read attempt (e.g. all IF branches skipped the writes): the reads
    // were atomic within the dry-run transaction, nothing to commit.
    if effects.is_empty() {
        return Ok(rows);
    }
    // The same limit as for the rows of global DML outside a block, which
    // goes through a virtual table.
    let row_max = DYNAMIC_CONFIG.sql_motion_row_max.current_value();
    if row_max > 0 && effects.len() as u64 > row_max as u64 {
        return Err(SbroadError::motion_row_max_exceeded(row_max, effects.len()).into());
    }
    let ops = effects_to_ops(effects, current_user)?;

    crate::error_injection!(block "BLOCK_GLOBAL_TXN_BEFORE_CAS");

    // CAS must be done under admin as it accesses system spaces; the
    // operation itself is still checked against `current_user`.
    with_su(ADMIN_ID, || -> Result<(), Error> {
        let op = Op::BatchDml { ops };
        let predicate = cas::Predicate::new(raft_index, ranges.to_vec());
        let cas_req = cas::Request::new(op, predicate, current_user)?;
        let res = cas::compare_and_swap_and_wait(&cas_req, deadline)?;
        res.no_retries()?;
        Ok(())
    })??;
    metrics::record_sql_global_dml_query_total();

    Ok(rows)
}

/// The CAS predicate ranges of the block.
///
/// The predicate must cover the *read* set as well as the write set: writes
/// may depend on reads through LET/IF control flow. Cover every table the
/// block references, system tables included, with a whole-table range.
fn predicate_ranges(tables: &[SpaceId]) -> Vec<cas::Range> {
    tables.iter().copied().map(cas::Range::new).collect()
}

/// The tables that get a capture trigger: the global tables of the block
/// without the system tables, because a block cannot write a system table.
fn user_space_ids(tables: &[SpaceId]) -> Vec<SpaceId> {
    tables
        .iter()
        .copied()
        .filter(|id| !SYSTEM_TABLES_ID_RANGE.contains(id))
        .collect()
}

/// Execute the block against the local global spaces inside a transaction
/// that is always rolled back, capturing every write. Returns the captured
/// effects and the `RETURN QUERY` rows copied into owned msgpack buffers
/// (result tuples do not survive the rollback).
fn dry_run(
    block: &BlockExecData,
    space_ids: &[SpaceId],
) -> Result<(Vec<CapturedEffect>, Vec<Vec<u8>>), Error> {
    // The triggers must not stay installed while the fiber yields for the
    // CAS: every write to these spaces would call them.
    let capture = EffectCapture::install(space_ids)?;

    let runtime = StorageRuntime::new();
    let mut port = DryRunPort {
        rows: Vec::new(),
        armed: Rc::clone(&capture.armed),
    };
    runtime.execute_block(block, &mut port)?;

    Ok((capture.take_effects(), port.rows))
}

/// Convert the captured physical effects into raft `Dml` operations.
///
/// The dry run already executed the statements' logic (conflict checks,
/// constraints, control flow) against the snapshot, so the effects replay
/// unconditionally: an insert/update becomes a `Replace` of the new tuple, a
/// delete becomes a `Delete` by primary key. This is only sound because the
/// CAS predicate covers the whole tables: any concurrent change to them
/// aborts the commit and the block is re-executed.
fn effects_to_ops(effects: Vec<CapturedEffect>, initiator: u32) -> Result<Vec<Dml>, Error> {
    let mut ops = Vec::with_capacity(effects.len());
    for (space_id, old, new) in effects {
        let op = match (old, new) {
            (_, Some(new)) => Dml::replace(space_id, &new, initiator)?,
            (Some(old), None) => {
                let key_def = cached_key_def(space_id, 0)?;
                let key = key_def.extract_key(&old)?;
                Dml::delete(space_id, &key, initiator, None)?
            }
            (None, None) => {
                unreachable!("on_replace trigger fired without old and new tuples")
            }
        };
        ops.push(op);
    }
    Ok(ops)
}

////////////////////////////////////////////////////////////////////////////////
// effect capture
////////////////////////////////////////////////////////////////////////////////

thread_local! {
    /// Distinguishes concurrently installed captures in the Lua trigger
    /// registry.
    static CAPTURE_SEQ: Cell<u64> = const { Cell::new(0) };
}

/// Temporary `on_replace` triggers on the block's global spaces.
///
/// The triggers record effects only while `armed` is set, which happens
/// strictly inside the dry-run transaction. That window contains no yields
/// (memtx transactions abort on yield), so no other fiber's writes can be
/// captured, and concurrent captures on the same spaces never observe each
/// other's writes.
struct EffectCapture {
    effects: Rc<RefCell<Vec<CapturedEffect>>>,
    armed: Rc<Cell<bool>>,
    /// `(space_id, registry_key)` of every installed trigger.
    installed: Vec<(SpaceId, String)>,
}

impl EffectCapture {
    fn install(space_ids: &[SpaceId]) -> Result<Self, Error> {
        let mut capture = Self {
            effects: Rc::new(RefCell::new(Vec::new())),
            armed: Rc::new(Cell::new(false)),
            installed: Vec::with_capacity(space_ids.len()),
        };

        let seq = CAPTURE_SEQ.with(|c| {
            let seq = c.get();
            c.set(seq.wrapping_add(1));
            seq
        });

        let lua = ::tarantool::lua_state();
        for &space_id in space_ids {
            let effects = Rc::clone(&capture.effects);
            let armed = Rc::clone(&capture.armed);
            let on_replace = tlua::Function::new(
                move |old: Option<Tuple>, new: Option<Tuple>, _lua: tlua::LuaState| {
                    if armed.get() {
                        effects.borrow_mut().push((space_id, old, new));
                    }
                },
            );
            let key = format!("{space_id}:{seq}");
            lua.exec_with(
                "local space_id, key, callback = ...
                local registry = rawget(_G, '__picodata_global_txn_triggers')
                if registry == nil then
                    registry = {}
                    rawset(_G, '__picodata_global_txn_triggers', registry)
                end
                registry[key] = callback
                box.space[space_id]:on_replace(callback)",
                (space_id, key.as_str(), on_replace),
            )
            .map_err(|e| Error::other(format!("failed to install capture trigger: {e}")))?;
            capture.installed.push((space_id, key));
        }
        Ok(capture)
    }

    fn take_effects(&self) -> Vec<CapturedEffect> {
        std::mem::take(&mut *self.effects.borrow_mut())
    }
}

impl Drop for EffectCapture {
    fn drop(&mut self) {
        let lua = ::tarantool::lua_state();
        for (space_id, key) in std::mem::take(&mut self.installed) {
            let res = lua.exec_with(
                "local space_id, key = ...
                local registry = rawget(_G, '__picodata_global_txn_triggers')
                local callback = registry and registry[key]
                if callback ~= nil then
                    registry[key] = nil
                    local space = box.space[space_id]
                    if space ~= nil then
                        space:on_replace(nil, callback)
                    end
                end",
                (space_id, key.as_str()),
            );
            if let Err(e) = res {
                tlog!(
                    Error,
                    "failed to remove global txn capture trigger from space {space_id}: {e}"
                );
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// dry-run port
////////////////////////////////////////////////////////////////////////////////

/// A port that executes the block inside a transaction which is always
/// rolled back, arming the effect capture for exactly the duration of the
/// transaction.
///
/// The result rows are copied into owned msgpack buffers *before* the
/// rollback: the VDBE adds result tuples to the C port, and those tuples do
/// not outlive the transaction. For the same reason a C port must not be
/// carried across stack frames (`PortC` is self-referential), so this port
/// only keeps the owned copies.
struct DryRunPort {
    rows: Vec<Vec<u8>>,
    armed: Rc<Cell<bool>>,
}

impl std::io::Write for DryRunPort {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.rows.push(buf.to_vec());
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'p> Port<'p> for DryRunPort {
    fn add_mp(&mut self, data: &[u8]) {
        self.rows.push(data.to_vec());
    }

    fn process_stmt(
        &mut self,
        _stmt: &SharedStmt,
        _params: &[Value],
        _max_vdbe: u64,
    ) -> Result<ExecutionInsight, SqlError>
    where
        Self: Sized,
    {
        unreachable!("dry-run port only executes transactional blocks")
    }

    fn process_stmt_with_raw_params(
        &mut self,
        _stmt: &SharedStmt,
        _params: &[u8],
        _max_vdbe: u64,
    ) -> Result<ExecutionInsight, SqlError> {
        unreachable!("dry-run port only executes transactional blocks")
    }

    fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.rows.iter().map(|row| row.as_slice())
    }

    fn set_type(&mut self, _port_type: PortType) {}

    fn size(&self) -> u32 {
        self.rows.len() as u32
    }

    fn process_txn(
        &mut self,
        stmt: &SharedStmt,
        params: &[&Value],
        vdbe_max_steps: u64,
    ) -> Result<ExecutionInsight, SbroadError> {
        let mut scratch = PicoPortOwned::new();
        transaction::begin().map_err(|e| SbroadError::Other(format_smolstr!("{e}")))?;
        self.armed.set(true);
        let res = stmt
            .execute(params, vdbe_max_steps, scratch.port_c_mut())
            .map_err(SbroadError::from);
        self.armed.set(false);
        // Copy the result rows out while the transaction (and thus the
        // result tuples referenced by the scratch port) is still alive.
        if res.is_ok() {
            for mp in scratch.port_c().iter() {
                self.rows.push(mp.to_vec());
            }
        }
        transaction::rollback().expect("rollback of an active transaction can't fail");
        res
    }
}
