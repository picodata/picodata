use crate::error::BoxError;
use crate::ffi::tarantool as ffi;
use crate::space::SpaceId;
use crate::transaction::{self, TxnId};
use crate::tuple::Tuple;
use std::ffi::{c_int, c_void};
use std::marker::PhantomData;
use std::mem;
use std::ptr::NonNull;

/// The state of one transaction trigger. The C list owns it: Tarantool
/// calls `destroy` exactly one time when the transaction ends, on every
/// path.
struct TxnTriggerData<F> {
    /// Taken when it runs.
    callback: Option<F>,
}

unsafe extern "C-unwind" fn run_txn_trigger<F>(data: NonNull<c_void>, event: *mut c_void) -> c_int
where
    F: FnOnce(&TxnEvent) + 'static,
{
    // SAFETY: `data` is the `Box` that `add_txn_trigger` released. Only
    // `destroy_txn_trigger` frees it, and no guard or other reference
    // points to it, so this `&mut` is the only reference.
    let data = data.cast::<TxnTriggerData<F>>().as_mut();
    if let Some(f) = data.callback.take() {
        f(&TxnEvent::new(event));
    }
    // A non-zero result makes Tarantool panic.
    0
}

/// `run` for a callback with no state: see `add_txn_trigger`. `data` is
/// not used.
unsafe extern "C-unwind" fn run_stateless_txn_trigger<F>(
    _data: NonNull<c_void>,
    event: *mut c_void,
) -> c_int
where
    F: FnOnce(&TxnEvent) + 'static,
{
    // SAFETY:
    // - `F` has to be inhabited, because `add_txn_trigger` will only create instances of
    //   `run_stateless_txn_trigger::<F>` when it was passed a value of type `F`
    // - Conjuring `F` does not break any safety invariants. `FnOnce` closures can be called at most
    //   once. `add_txn_trigger` forgot the one value of `F` that it got, and Tarantool calls `run`
    //   callback (this function) at most once, so we end up conjuring that value back at most once.
    let f: F = mem::conjure_zst::<F>();
    f(&TxnEvent::new(event));
    // A non-zero result makes Tarantool panic.
    0
}

unsafe extern "C-unwind" fn destroy_txn_trigger<F>(data: NonNull<c_void>) {
    // SAFETY: `data` came from `Box::into_raw` in `add_txn_trigger`, and
    // Tarantool calls `destroy` exactly one time.
    // Drops the closure if it did not run. Tarantool frees the C trigger
    // after this returns.
    drop(Box::from_raw(data.cast::<TxnTriggerData<F>>().as_ptr()));
}

pub(crate) fn add_txn_trigger<F>(
    list: unsafe extern "C" fn(NonNull<ffi::Txn>) -> NonNull<ffi::Rlist>,
    f: F,
) -> Result<(), BoxError>
where
    F: FnOnce(&TxnEvent) + 'static,
{
    let Some(txn) = (unsafe { ffi::box_check_txn() }) else {
        return Err(BoxError::last());
    };
    // A callback with no state and nothing to drop needs no memory: the
    // trampoline makes it again from its type. Then there is no
    // allocation and no `destroy`.
    let stateless = mem::size_of::<F>() == 0 && !mem::needs_drop::<F>();
    let (run, destroy, data): (ffi::BoxTriggerRunFn, Option<ffi::BoxTriggerDestroyFn>, _) =
        if stateless {
            mem::forget(f);
            // `data` is not read. A dangling pointer is the address of a
            // ZST, as in `Box<F>` for a ZST.
            (run_stateless_txn_trigger::<F>, None, NonNull::dangling())
        } else {
            let data = Box::into_raw(Box::new(TxnTriggerData { callback: Some(f) }));
            // SAFETY: `Box::into_raw` never returns NULL.
            let data = unsafe { NonNull::new_unchecked(data.cast()) };
            (run_txn_trigger::<F>, Some(destroy_txn_trigger::<F>), data)
        };
    // SAFETY: `txn` is the active transaction, and the trigger is new. The
    // list owns the trigger: the end of the transaction calls `destroy` (if
    // any) and frees it.
    unsafe {
        let trigger = ffi::box_trigger_new(run, destroy, data);
        ffi::box_trigger_add(list(txn), trigger);
    }
    Ok(())
}

/// The end of a transaction, given to `on_commit` and `on_rollback`.
pub struct TxnEvent {
    first: Option<NonNull<ffi::TxnStmt>>,
    txn_id: TxnId,
}

impl TxnEvent {
    /// `event` is the first statement, or NULL if the transaction has no
    /// statements.
    fn new(event: *mut c_void) -> Self {
        Self {
            first: NonNull::new(event.cast()),
            // Tarantool runs the transaction triggers with the transaction
            // set in the fiber.
            txn_id: transaction::id().expect("in a transaction trigger"),
        }
    }

    /// The id of the transaction that ended.
    pub fn txn_id(&self) -> TxnId {
        self.txn_id
    }

    /// The statements that changed data and were not undone. Commit: in
    /// execution order. Rollback: in undo order (newest first).
    pub fn stmts(&self) -> impl Iterator<Item = TxnStmt> + '_ {
        Stmts {
            next: self.first,
            _event: PhantomData,
        }
    }
}

struct Stmts<'a> {
    next: Option<NonNull<ffi::TxnStmt>>,
    _event: PhantomData<&'a TxnEvent>,
}

impl Iterator for Stmts<'_> {
    type Item = TxnStmt;

    fn next(&mut self) -> Option<TxnStmt> {
        while let Some(stmt) = self.next {
            // SAFETY: `stmt` belongs to the transaction of the event. It is
            // alive while the trigger runs, and the iterator borrows the
            // `TxnEvent`, so it cannot be used after the trigger. `try_from_ptr`
            // takes its own reference to each tuple, so a `TxnStmt` can
            // live longer than the trigger.
            unsafe {
                self.next = ffi::box_txn_stmt_next(stmt);
                let old = ffi::box_txn_stmt_old_tuple(stmt);
                let new = ffi::box_txn_stmt_new_tuple(stmt);
                // Skip a write that changed nothing. Tarantool skips calling on_replace for such statements, so let's also drop it from this iterator.
                if old.is_null() && new.is_null() {
                    continue;
                }
                return Some(TxnStmt {
                    space_id: ffi::box_txn_stmt_space_id(stmt),
                    old: Tuple::try_from_ptr(old),
                    new: Tuple::try_from_ptr(new),
                });
            }
        }
        None
    }
}

/// One statement of a transaction.
///
/// Owns its data: the tuples are reference-counted copies. It can be
/// kept after the trigger.
#[derive(Debug, Clone)]
pub struct TxnStmt {
    space_id: SpaceId,
    old: Option<Tuple>,
    new: Option<Tuple>,
}

impl TxnStmt {
    /// The id of the space of the statement.
    pub fn space_id(&self) -> SpaceId {
        self.space_id
    }

    /// The tuple before the statement. At least one of `old_tuple` and
    /// `new_tuple` is `Some`.
    pub fn old_tuple(&self) -> Option<&Tuple> {
        self.old.as_ref()
    }

    /// The tuple after the statement.
    pub fn new_tuple(&self) -> Option<&Tuple> {
        self.new.as_ref()
    }
}
