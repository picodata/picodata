//! Transaction management
//!
//! For general information and examples, see
//! [Transaction control](https://www.tarantool.io/en/doc/latest/book/box/atomic_index/#atomic-atomic-execution).
//!
//! Observe the following rules when working with transactions:
//!
//! 👉 **Rule #1**
//! The requests in a transaction must be sent to a server as a single block.
//! It is not enough to enclose them between begin and commit or rollback.
//! To ensure they are sent as a single block: put them in a function, or put them all on one line, or use a delimiter
//! so that multi-line requests are handled together.
//!
//! 👉 **Rule #2**
//! All database operations in a transaction should use the same storage engine.
//! It is not safe to access tuple sets that are defined with `{engine='vinyl'}` and also access tuple sets that are
//! defined with `{engine='memtx'}`, in the same transaction.
//!
//! 👉 **Rule #3**
//! Requests which cause changes to the data definition – create, alter, drop, truncate – are only allowed with
//! Tarantool version 2.1 or later. Data-definition requests which change an index or change a format, such as
//! `space_object:create_index()` and `space_object:format()`, are not allowed inside transactions except as the first
//! request.
//!
//! See also:
//! - [Transaction control](https://www.tarantool.io/en/doc/latest/book/box/atomic/)
//! - [Lua reference: Functions for transaction management](https://www.tarantool.io/en/doc/latest/reference/reference_lua/box_txn_management/)
//! - [C API reference: Module txn](https://www.tarantool.io/en/doc/latest/dev_guide/reference_capi/txn/)

use crate::error::TarantoolError;
use crate::ffi::tarantool as ffi;

/// Transaction-related error cases
#[derive(Debug, thiserror::Error)]
pub enum TransactionError<E> {
    #[error("transaction has already been started")]
    AlreadyStarted,

    #[error("failed to commit: {0}")]
    FailedToCommit(TarantoolError),

    #[error("failed to rollback: {0}")]
    FailedToRollback(TarantoolError),

    #[error("transaction rolled-back: {0}")]
    RolledBack(E),

    #[error("fiber is cancelled")]
    FiberCancelled,
}

/// Executes a transaction in the current fiber.
///
/// A transaction is attached to caller fiber, therefore one fiber can have
/// only one active transaction.
///
/// - `f` - function will be invoked within transaction
///
/// Returns result of function `f` execution. Depending on the function result:
/// - will **commit** - if function completes successfully
/// - will **rollback** - if function completes with any error
pub fn transaction<T, E, F>(f: F) -> Result<T, TransactionError<E>>
where
    F: FnOnce() -> Result<T, E>,
{
    if unsafe { ffi::box_txn_begin() } < 0 {
        return Err(TransactionError::AlreadyStarted);
    }

    let result = f();
    match &result {
        Ok(_) => {
            if unsafe { ffi::box_txn_commit() } < 0 {
                let error = TarantoolError::last();
                return Err(TransactionError::FailedToCommit(error));
            }
        }
        Err(_) => {
            if unsafe { ffi::box_txn_rollback() } < 0 {
                let error = TarantoolError::last();
                return Err(TransactionError::FailedToRollback(error));
            }
        }
    }
    result.map_err(TransactionError::RolledBack)
}

/// Executes a transaction in the current fiber.
/// Unlike [`transaction`] forces the transaction to be treated as
/// asynchronous.
///
/// Normally when there are pending synchronous transactions that
/// didn't receive all necessary acks yet (limbo is not empty)
/// all trasnsactions even ones without operations on synchronous
/// spaces will be queued to be applied after those synchronous
/// transactions. This is important to preserve serializability,
/// because logically asynchronous transactions have observed
/// state of the database that depends on changes made by these
/// synchronous transactions. Pending synchronous transactions
/// may be rolled back due to new leader being elected.
/// In that case unconfirmed tail of the log is disgarded.
///
/// Sometimes we need to intentionally violate this property.
/// We may have local spaces that still need to be modified even
/// when there is no quorum for synchronous transactions.
/// For Picodata these are spaces that contain raft state.
///
/// When reaching for this wrapper make sure that transaction
/// doesn't depend on state that may not be "stable" yet i.e.
/// vulnerable to rollback due to leader change and other
/// possibilities coming from out-of-order nature of such forcefully
/// async transactions.
///
/// A transaction is attached to caller fiber, therefore one fiber can have
/// only one active transaction.
///
/// - `f` - function will be invoked within transaction
///
/// Returns result of function `f` execution. Depending on the function result:
/// - will **commit** - if function completes successfully
/// - will **rollback** - if function completes with any error
pub fn transaction_force_async<T, E, F>(f: F) -> Result<T, TransactionError<E>>
where
    F: FnOnce() -> Result<T, E>,
    E: std::convert::From<TarantoolError>,
{
    let new_func = || -> Result<T, E> {
        set_force_async()?;
        f()
    };
    transaction(new_func)
}

/// Returns `true` if there's an active transaction.
#[inline(always)]
pub fn is_in_transaction() -> bool {
    unsafe { ffi::box_txn() }
}

/// Begin a transaction in the current fiber.
///
/// One fiber can have at most one active transaction.
///
/// Returns an error if there's already an active transcation.
/// May return an error in other cases.
///
/// **NOTE:** it is the caller's responsibility to call [`commit`] or
/// [`rollback`]. Consider using [`transaction`] instead.
#[inline(always)]
pub fn begin() -> Result<(), TarantoolError> {
    if unsafe { ffi::box_txn_begin() } < 0 {
        return Err(TarantoolError::last());
    }
    Ok(())
}

/// Commit the active transaction.
///
/// Returns `Ok(())` if there is no active transaction.
///
/// Returns an error in case of IO failure.
/// May return an error in other cases.
#[inline(always)]
pub fn commit() -> Result<(), TarantoolError> {
    if unsafe { ffi::box_txn_commit() } < 0 {
        return Err(TarantoolError::last());
    }
    Ok(())
}

/// Rollback the active transaction.
///
/// Returns `Ok(())` if there is no active transaction.
///
/// Returns an error if called from a nested statement, e.g. when called via a trigger.
/// May return an error in other cases.
#[inline(always)]
pub fn rollback() -> Result<(), TarantoolError> {
    if unsafe { ffi::box_txn_rollback() } < 0 {
        return Err(TarantoolError::last());
    }
    Ok(())
}

const TXN_FORCE_ASYNC: u32 = 0x40;

/// Sets TXN_FORCE_ASYNC flag into the current transaction's flags.
///
/// A transaction may be forced to be asynchronous, not
/// wait for any ACKs, and not depend on prepending sync
/// transactions.
///
/// Returns 0 on success, -1 if there is no current transaction.
#[inline(always)]
pub fn set_force_async() -> Result<(), TarantoolError> {
    if unsafe { ffi::box_txn_set_flags(TXN_FORCE_ASYNC) } < 0 {
        return Err(TarantoolError::last());
    }
    Ok(())
}

#[cfg(feature = "picodata")]
const TXN_SYNC_WAL: u32 = 0x2000;

/// Sets TXN_SYNC_WAL flag into the current transaction's flags.
///
/// The write ahead log will be flushed to stable storage (`fdatasync`) before
/// the transaction is reported as committed, so [`commit`] returning implies
/// that the data reached the device and can not be lost on a machine crash.
///
/// With the default `box.cfg.wal_mode = 'write'` a transaction is reported as
/// committed as soon as `write` on the log returns, which leaves the log tail
/// vulnerable to a host crash. This asks for durability per transaction,
/// without paying for `wal_mode = 'fsync'` on every write in the instance.
/// Redundant under `wal_mode = 'fsync'` because the log is already opened
/// with `O_SYNC` and ignored under `wal_mode = 'none'`.
///
/// Returns an error if there is no current transaction.
#[cfg(feature = "picodata")]
pub fn set_sync_wal() -> Result<(), TarantoolError> {
    if unsafe { ffi::box_txn_set_flags(TXN_SYNC_WAL) } < 0 {
        return Err(TarantoolError::last());
    }
    Ok(())
}

/// Returns `true` if the current transaction was marked with [`set_sync_wal`].
///
/// Returns `false` if there is no current transaction. Meant for assertions at
/// call sites that require durability.
#[cfg(feature = "picodata")]
pub fn is_sync_wal() -> bool {
    unsafe { ffi::box_txn_flags() & TXN_SYNC_WAL != 0 }
}

/// The id of a transaction.
///
/// It is the same for all statements of one transaction, also for the
/// statements that a trigger runs. No other transaction of this process gets
/// the same id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TxnId(std::num::NonZero<i64>);

/// The id of the current transaction, or `None` if there is no transaction.
///
/// In an `on_commit` or `on_rollback` trigger, this is the id of the
/// transaction that ended.
#[inline(always)]
pub fn id() -> Option<TxnId> {
    match unsafe { ffi::box_txn_id() } {
        -1 => None,
        id => Some(TxnId(
            std::num::NonZero::new(id).expect("Tarantool gives ids from 1"),
        )),
    }
}

/// The id of the current transaction. Returns an error if there is no
/// transaction, or if it is aborted, is committing or has ended. In an
/// `on_commit` or `on_rollback` trigger, this returns an error.
#[cfg(feature = "picodata")]
pub fn active_id() -> Result<TxnId, crate::error::BoxError> {
    if unsafe { ffi::box_check_txn() }.is_none() {
        return Err(crate::error::BoxError::last());
    }
    Ok(id().expect("the transaction is active"))
}

#[cfg(feature = "picodata")]
pub use crate::trigger::transaction::{TxnEvent, TxnStmt};

/// Runs `f` one time after the current transaction commits.
///
/// Returns an error if there is no transaction, or if it is aborted,
/// is committing or has ended.
///
/// If the transaction does not commit, `f` is dropped and does not run.
/// Transaction triggers run oldest first. On a synchronous space, `f` runs when the
/// quorum confirms the transaction.
///
/// A transaction trigger belongs to the transaction, not to the statement that added
/// it. If that statement is undone and the transaction commits, `f`
/// still runs.
///
/// `f`, and the drop of what it captures:
/// - must not yield;
/// - must not do DML: the transaction has already ended;
/// - can run in a fiber other than the one that committed. The session
///   and the user are the same, but fiber-local data is not available;
/// - can add and remove space triggers;
/// - cannot add transaction triggers: in `f`, [`on_commit`] and [`on_rollback`] return
///   an error.
///
/// If a yield aborts the transaction, `f` is dropped before the yield
/// returns.
///
/// A panic in `f` stops the process.
#[cfg(feature = "picodata")]
pub fn on_commit<F>(f: F) -> Result<(), crate::error::BoxError>
where
    F: FnOnce(&TxnEvent) + 'static,
{
    crate::trigger::transaction::add_txn_trigger(ffi::box_txn_on_commit, f)
}

/// Runs `f` one time after the current transaction rolls back.
///
/// If the transaction commits, `f` is dropped and does not run.
/// Transaction triggers run newest first.
///
/// If a yield aborts the transaction, `f` runs before the yield returns.
/// In `f`, the changes of the transaction are still in the space.
///
/// The other rules are the same as for [`on_commit`].
#[cfg(feature = "picodata")]
pub fn on_rollback<F>(f: F) -> Result<(), crate::error::BoxError>
where
    F: FnOnce(&TxnEvent) + 'static,
{
    crate::trigger::transaction::add_txn_trigger(ffi::box_txn_on_rollback, f)
}
