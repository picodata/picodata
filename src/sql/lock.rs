use crate::metrics;
use sql::errors::SbroadError;
use std::cell::Cell;
use std::rc::{Rc, Weak};
use tarantool::fiber::Cond;

pub struct TempTableLock {
    locked: Cell<bool>,
    cond: Cond,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LockError {
    Cancelled,
}

impl From<LockError> for SbroadError {
    fn from(error: LockError) -> Self {
        match error {
            LockError::Cancelled => {
                SbroadError::Other("temporary table lock wait cancelled".into())
            }
        }
    }
}

impl TempTableLock {
    pub(crate) fn new() -> Self {
        Self {
            locked: Cell::new(false),
            cond: Cond::new(),
        }
    }

    pub(crate) fn acquire(lock: &TempTableLockRef) -> Result<TempTableLease, LockError> {
        while lock.locked.get() {
            metrics::record_sql_temp_table_lock_waits_total();
            if !lock.cond.wait() {
                return Err(LockError::Cancelled);
            }
        }
        Ok(Self::acquire_now(lock))
    }

    pub(crate) fn try_acquire(lock: &TempTableLockRef) -> Option<TempTableLease> {
        if lock.locked.get() {
            return None;
        }
        Some(Self::acquire_now(lock))
    }

    fn acquire_now(lock: &TempTableLockRef) -> TempTableLease {
        lock.locked.set(true);
        metrics::record_sql_temp_table_leases_total();
        TempTableLease {
            lock: Rc::clone(lock),
        }
    }
}

pub type TempTableLockRef = Rc<TempTableLock>;
pub type TempTableLockWeak = Weak<TempTableLock>;

pub(crate) struct TempTableLease {
    lock: TempTableLockRef,
}

impl Drop for TempTableLease {
    fn drop(&mut self) {
        self.lock.locked.set(false);
        self.lock.cond.signal();
    }
}
