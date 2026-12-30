//! Only callers without an owner may park. With one installer this makes
//! every wait edge point to the running group, never another waiter.

use super::*;
use std::sync::Condvar;
use std::time::{Duration, Instant};

const MAX_WAITERS: usize = 2;

#[derive(Default)]
pub(super) struct Waits {
    pub(super) parked: Mutex<usize>,
    changed: Condvar,
}

impl Waits {
    pub(super) fn wake(&self) {
        // Serialize notification with the ownership check and transition
        // into wait_timeout. Group failure can also wake us during unwind.
        let _guard = self.parked.lock().unwrap_or_else(|e| e.into_inner());
        self.changed.notify_all();
    }
}

/// A cancellation scope for target rechecks. Holds no writer or page grant.
pub struct ResidentWait<'a> {
    db: &'a ResidentDatabase,
    cancelled: AtomicBool,
}

impl ResidentDatabase {
    // Exclusive access prevents another dispatch after the idle check.
    // Worker completion and fencing already notify this condition after
    // changing the predicate. This caller has its own single turn grant,
    // not one of the key waiters' slots.
    pub(super) fn wait_for_idle(
        &self,
        start: Instant,
        timeout: Duration,
    ) -> Result<(), ResidentError> {
        let waits = &self.core.waits;
        let mut parked = waits.parked.lock().map_err(|_| ResidentError::Fenced)?;
        loop {
            self.core
                .admission
                .ensure_read_admission()
                .map_err(|_| ResidentError::Fenced)?;
            match self.require_idle() {
                Err(ResidentError::Busy) => {}
                result => return result,
            }
            let remaining = timeout.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                return Err(ResidentError::WaitTimeout);
            }
            let expired;
            (parked, expired) = waits
                .changed
                .wait_timeout(parked, remaining)
                .map_err(|_| ResidentError::Fenced)?;
            if expired.timed_out() {
                return Err(ResidentError::WaitTimeout);
            }
        }
    }

    pub fn waiter(&self) -> ResidentWait<'_> {
        ResidentWait {
            db: self,
            cancelled: AtomicBool::new(false),
        }
    }
}

impl<'a> ResidentWait<'a> {
    /// Cancel pending and future waits in this scope, never an installer
    /// or a recheck that has already acquired its cut.
    pub fn cancel(&self) {
        let waits = &self.db.core.waits;
        let _guard = waits.parked.lock().unwrap_or_else(|e| e.into_inner());
        self.cancelled.store(true, Ordering::Relaxed);
        waits.changed.notify_all();
    }

    /// Wait for a logical key to become unowned and read just that target
    /// at a fresh cut. Use a stable identity, not a reusable secondary key.
    /// Zero timeout checks without parking. The timeout covers ownership
    /// contention, not the subsequent page read. No lock survives the wait.
    pub fn recheck(
        &self,
        object: StorageObjectId,
        key: &[u8],
        timeout: Duration,
    ) -> Result<ResidentRecheck<'a>, ResidentError> {
        slot(object)?;
        if key.len() > self.db.core.layout.page_bytes() {
            return Err(ResidentError::Limit);
        }
        let start = Instant::now();
        let core = &self.db.core;
        let waits = &core.waits;
        let mut parked = waits.parked.lock().map_err(|_| ResidentError::Fenced)?;
        let view = loop {
            core.admission
                .ensure_read_admission()
                .map_err(|_| ResidentError::Fenced)?;
            if self.cancelled.load(Ordering::Relaxed) {
                return Err(ResidentError::Cancelled);
            }
            if core
                .intents
                .owner(object, key)
                .map_err(|_| ResidentError::Fenced)?
                .is_none()
            {
                break self.db.snapshot();
            }
            let remaining = timeout.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                return Err(ResidentError::WaitTimeout);
            }
            if *parked == MAX_WAITERS {
                return Err(ResidentError::Busy);
            }
            *parked += 1;
            let result;
            (parked, result) = waits
                .changed
                .wait_timeout(parked, remaining)
                .map_err(|_| ResidentError::Fenced)?;
            *parked -= 1;
            if result.timed_out() {
                return Err(ResidentError::WaitTimeout);
            }
        };
        drop(parked);
        let value = view.lookup(object, key)?;
        Ok(ResidentRecheck { view, value })
    }
}

/// Fresh target only. Other scans keep their original snapshot. Re-evaluate
/// the predicate and assignment against this value before submitting writes.
pub struct ResidentRecheck<'a> {
    view: ResidentSnapshot<'a>,
    value: Option<Vec<u8>>,
}

impl ResidentRecheck<'_> {
    pub fn value(&self) -> Option<&[u8]> {
        self.value.as_deref()
    }

    /// Certifies this target's object, not unrelated reads from the caller's
    /// statement. A racing write can still cause Busy or SerializationFailure.
    pub fn commit(self, writes: &[ResidentWrite<'_>]) -> Result<CommitPosition, ResidentError> {
        self.view.commit(writes)
    }
}
