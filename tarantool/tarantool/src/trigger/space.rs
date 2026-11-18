use crate::error::{BoxError, Error, TarantoolErrorCode};
use crate::ffi::tarantool as ffi;
use crate::space::SpaceId;
use crate::transaction::{self, TxnId};
use crate::tuple::Tuple;
use std::cell::Cell;
use std::ffi::{c_int, c_void};
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::rc::Rc;

/// The state of one space trigger.
///
/// It's always stored in an `Rc` with two references normally pointing to it: one in [`TriggerGuard`] and
/// one in tarantool's space trigger list (as a raw pointer in the `data` field).
/// The trampoline also temporarily holds a third one while trigger is being executed.
struct SpaceTriggerInner<F> {
    /// The C trigger while it is in the space list. Its `data` is the
    /// list's reference. `destroy` sets it to `None`: on the space drop,
    /// or on the guard drop through `box_trigger_delete`, whichever comes
    /// first. Tarantool frees the trigger right after `destroy`.
    trigger: Cell<Option<NonNull<ffi::BoxTrigger>>>,
    callback: F,
}

trait Unlink {
    fn unlink(&self);
}

impl<F> Unlink for SpaceTriggerInner<F> {
    fn unlink(&self) {
        if let Some(trigger) = self.trigger.get() {
            // SAFETY: `trigger` is set, so `destroy` did not run and the
            // trigger is not freed. `box_trigger_delete` calls
            // `destroy_on_replace`, which releases the reference of the
            // list. The guard holds another reference, so this does not
            // free `self`.
            unsafe { ffi::box_trigger_delete(trigger) }
        }
    }
}

/// Keeps a space trigger active. Drop it to remove the trigger.
///
/// A drop of the space also removes the trigger. After that, the drop
/// of the guard does nothing more.
///
/// A panic in the callback stops the process.
///
/// A guard cannot go to another thread.
#[must_use = "the trigger is removed when the guard is dropped"]
pub struct TriggerGuard {
    inner: Rc<dyn Unlink>,
    _not_send: PhantomData<*const ()>,
}

impl Drop for TriggerGuard {
    fn drop(&mut self) {
        self.inner.unlink();
    }
}

impl std::fmt::Debug for TriggerGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TriggerGuard").finish_non_exhaustive()
    }
}

/// The statement that fired an `on_replace` trigger.
///
/// The callback gets `&ReplaceEvent`, and the tuples are borrowed from
/// it. To keep a tuple after the callback, clone it.
pub struct ReplaceEvent {
    space_id: SpaceId,
    txn_id: TxnId,
    old: Option<Tuple>,
    new: Option<Tuple>,
}

impl ReplaceEvent {
    /// The id of the space of the statement.
    pub fn space_id(&self) -> SpaceId {
        self.space_id
    }

    /// The tuple before the statement. `None` for an insert.
    pub fn old_tuple(&self) -> Option<&Tuple> {
        self.old.as_ref()
    }

    /// The tuple after the statement. `None` for a delete.
    pub fn new_tuple(&self) -> Option<&Tuple> {
        self.new.as_ref()
    }

    /// The id of the transaction of the statement.
    pub fn txn_id(&self) -> TxnId {
        self.txn_id
    }
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for () {}
}

/// The return type of an `on_replace` trigger callback.
///
/// Sealed. Now it is implemented only for `()`: the callback cannot fail
/// the statement. A later version can add more types with no breaking
/// change.
pub trait OnReplaceTriggerReturn: sealed::Sealed {}
impl OnReplaceTriggerReturn for () {}

unsafe extern "C-unwind" fn run_on_replace<F, R>(
    data: NonNull<c_void>,
    _event: *mut c_void,
) -> c_int
where
    F: Fn(&ReplaceEvent) -> R + 'static,
    R: OnReplaceTriggerReturn,
{
    let ptr = data.as_ptr() as *const SpaceTriggerInner<F>;
    // SAFETY: `data` is the pointer that `Rc::into_raw` gave for the
    // list's reference, so the count is at least 1. Tarantool calls `run`
    // only while the trigger is in the list. The new count is the
    // reference of this call: the callback can drop the guard, and the
    // value stays alive. `drop(inner)` releases it.
    Rc::increment_strong_count(ptr);
    let inner = Rc::from_raw(ptr);

    // An earlier trigger in the list can abort the transaction (for
    // example, a conflict on vinyl). The statement fails anyway, and
    // the diag is set.
    let mut rc = -1;
    // The event is the current transaction, the same as this `txn`.
    if let Some(txn) = ffi::box_check_txn() {
        rc = 0;
        if let Some(stmt) = ffi::box_txn_current_stmt(txn) {
            // SAFETY: the statement is alive here. `try_from_ptr` takes a
            // reference to each tuple, so the tuples stay valid during the
            // callback even if the statement releases its references.
            let ev = ReplaceEvent {
                space_id: ffi::box_txn_stmt_space_id(stmt),
                txn_id: transaction::id().expect("in a transaction"),
                old: Tuple::try_from_ptr(ffi::box_txn_stmt_old_tuple(stmt)),
                new: Tuple::try_from_ptr(ffi::box_txn_stmt_new_tuple(stmt)),
            };
            let _: R = (inner.callback)(&ev);
        }
    }
    // If the guard was dropped in the callback, this is the last `Rc`,
    // and its drop releases the callback.
    drop(inner);
    rc
}

/// Called when the space is dropped or the guard is dropped.
unsafe extern "C-unwind" fn destroy_on_replace<F>(data: NonNull<c_void>) {
    let ptr = data.as_ptr() as *const SpaceTriggerInner<F>;
    // SAFETY: `data` is the pointer that `Rc::into_raw` gave for the
    // list's reference. Tarantool calls `destroy` exactly one time, so
    // this reference is still there. Clearing `trigger` stops a guard
    // drop from calling `box_trigger_delete` on the freed trigger.
    (*ptr).trigger.set(None);
    drop(Rc::from_raw(ptr));
}

pub(crate) fn add_on_replace<F, R>(space_id: SpaceId, f: F) -> Result<TriggerGuard, Error>
where
    F: Fn(&ReplaceEvent) -> R + 'static,
    R: OnReplaceTriggerReturn,
{
    let Some(space) = NonNull::new(unsafe { ffi::space_by_id(space_id) }) else {
        crate::set_error!(
            TarantoolErrorCode::NoSuchSpace,
            "Space '{}' does not exist",
            space_id
        );
        return Err(Error::Tarantool(BoxError::last()));
    };
    let inner = Rc::new(SpaceTriggerInner {
        trigger: Cell::new(None),
        callback: f,
    });
    // The reference of the list. Tarantool gives this pointer to
    // `run_on_replace` and `destroy_on_replace` as `data`.
    let data = Rc::into_raw(inner.clone());
    // SAFETY: `Rc::into_raw` never returns NULL. Nothing yields after
    // `space_by_id`, so `space` is still alive. The trigger is new and is
    // in no list.
    unsafe {
        let trigger = ffi::box_trigger_new(
            run_on_replace::<F, R>,
            Some(destroy_on_replace::<F>),
            NonNull::new_unchecked(data as *mut c_void),
        );
        inner.trigger.set(Some(trigger));
        ffi::box_trigger_add(ffi::box_space_on_replace(space), trigger);
    }
    Ok(TriggerGuard {
        inner,
        _not_send: PhantomData,
    })
}
