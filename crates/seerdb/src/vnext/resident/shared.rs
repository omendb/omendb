//! Coordinate epoch replacement without giving the caller a mutable handle.

use super::*;
use std::sync::{Condvar, RwLockReadGuard, RwLockWriteGuard, TryLockError};
use std::time::{Duration, Instant};

/// One writable database shared by reference or `Arc`. The gate protects
/// epoch selection, not the lifetime of readers or accepted decisions.
pub struct SharedResidentDatabase {
    db: RwLock<ResidentDatabase>,
    staging: StagingReaders,
    turn: Turn,
}

// One priority request can close new access while existing guards drain.
// The worker never takes this lock. No queue of batches or preparation
// credits accumulates behind a slow installer.
#[derive(Default)]
struct Turn {
    pending: Mutex<bool>,
    released: Condvar,
}

/// A scoped borrow of the selected handle. Drop it before requesting
/// maintenance; a waiting request cannot revoke an existing guard.
pub struct ResidentAccess<'a> {
    // Field order releases the read lock before notifying the waiter.
    db: RwLockReadGuard<'a, ResidentDatabase>,
    _release: Release<'a>,
}

impl std::ops::Deref for ResidentAccess<'_> {
    type Target = ResidentDatabase;
    fn deref(&self) -> &Self::Target {
        &self.db
    }
}

struct Release<'a>(&'a Turn);

impl Drop for Release<'_> {
    fn drop(&mut self) {
        if *self.0.pending.lock().unwrap_or_else(|e| e.into_inner()) {
            self.0.released.notify_one();
        }
    }
}

// A temporary route to the old read epoch, never the candidate.
// Only the exclusive maintenance caller opens or closes it.
#[derive(Default)]
pub(super) struct StagingReaders {
    source: Mutex<Weak<ReadEpoch>>,
}

impl StagingReaders {
    pub(super) fn open(&self, core: &Core) -> impl Drop + '_ {
        struct Close<'a>(&'a StagingReaders);
        impl Drop for Close<'_> {
            fn drop(&mut self) {
                *self.0.source.lock().unwrap_or_else(|e| e.into_inner()) = Weak::new();
            }
        }
        *self.source.lock().unwrap_or_else(|e| e.into_inner()) = Arc::downgrade(&core.read);
        Close(self)
    }

    fn pin(&self) -> Result<Arc<ReadEpoch>, ResidentError> {
        self.source
            .lock()
            .map_err(|_| ResidentError::Fenced)?
            .upgrade()
            .ok_or(ResidentError::Busy)
    }
}

impl ResidentDatabase {
    /// Transfer this handle and its existing worker into shared ownership.
    pub fn into_shared(self) -> SharedResidentDatabase {
        SharedResidentDatabase {
            db: RwLock::new(self),
            staging: StagingReaders::default(),
            turn: Turn::default(),
        }
    }
}

fn contention<T>(error: TryLockError<T>) -> ResidentError {
    match error {
        TryLockError::WouldBlock => ResidentError::Busy,
        TryLockError::Poisoned(_) => ResidentError::Fenced,
    }
}

impl SharedResidentDatabase {
    /// Borrow the selected handle for epoch-local operations such as a
    /// recheck or checkpoint. Release before requesting maintenance: an
    /// outstanding guard makes immediate maintenance return `Busy` and
    /// keeps a draining request waiting until release or timeout.
    pub fn current(&self) -> Result<ResidentAccess<'_>, ResidentError> {
        let pending = self
            .turn
            .pending
            .lock()
            .map_err(|_| ResidentError::Fenced)?;
        if *pending {
            return Err(ResidentError::Busy);
        }
        Ok(ResidentAccess {
            db: self.db.try_read().map_err(contention)?,
            _release: Release(&self.turn),
        })
    }

    fn exclusive(
        &self,
        wait: Option<(Instant, Duration)>,
    ) -> Result<RwLockWriteGuard<'_, ResidentDatabase>, ResidentError> {
        let mut pending = self
            .turn
            .pending
            .lock()
            .map_err(|_| ResidentError::Fenced)?;
        if *pending {
            return Err(ResidentError::Busy);
        }
        let Some((start, timeout)) = wait else {
            return self.db.try_write().map_err(contention);
        };
        // A maintenance operation already in progress owns its turn.
        // Otherwise readers can use the current epoch during guard drain.
        let route = {
            let db = self.db.try_read().map_err(contention)?;
            self.staging.open(&db.core)
        };
        *pending = true;
        let result = loop {
            match self.db.try_write() {
                Err(TryLockError::WouldBlock) => {}
                result => break result.map_err(contention),
            }
            let remaining = timeout.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                break Err(ResidentError::WaitTimeout);
            }
            let expired;
            (pending, expired) = self
                .turn
                .released
                .wait_timeout(pending, remaining)
                .map_err(|_| ResidentError::Fenced)?;
            if expired.timed_out() {
                break Err(ResidentError::WaitTimeout);
            }
        };
        *pending = false;
        drop(route);
        result
    }

    /// Pin a read cut during drain, checkpoint or rotation staging without
    /// preventing a handoff. Epoch selection itself returns `Busy`.
    pub fn reader(&self) -> Result<ResidentReader<'static>, ResidentError> {
        match self.current() {
            Ok(db) => Ok(db.reader()),
            // Upgrading under the staging mutex pins the current epoch before
            // selection. Registration can then run outside the mutex.
            Err(ResidentError::Busy) => Ok(ResidentReader::new(Cow::Owned(self.staging.pin()?))),
            Err(error) => Err(error),
        }
    }

    /// The view stays readable across rotation, but a conditional commit
    /// from a retired epoch returns `SerializationFailure` before dispatch.
    pub fn snapshot(&self) -> Result<ResidentSnapshot<'_>, ResidentError> {
        Ok(ResidentSnapshot {
            db: SnapshotTarget::Shared(self),
            view: self.reader()?,
        })
    }

    /// Ordinary admission, including follower enrollment. Never maintains.
    pub fn commit(&self, writes: &[ResidentWrite<'_>]) -> Result<CommitPosition, ResidentError> {
        let reply = {
            let db = self.current()?;
            let prepared = db.prepare(writes, &AtomicBool::new(false))?;
            db.dispatch(prepared, None)?
        };
        group::complete(reply)
    }

    /// Like [`Self::commit_with_maintenance`], but reserve the next turn
    /// behind existing access guards and the group still running when they
    /// release. Competing requests get `Busy`. Existing guards retain
    /// their full access until released. The timeout
    /// covers only draining, not maintenance, dispatch or completion.
    /// No preparation slot or installer identity is held while waiting.
    pub fn commit_after_drain(
        &self,
        writes: &[ResidentWrite<'_>],
        budget: u64,
        timeout: Duration,
    ) -> Result<CommitPosition, ResidentError> {
        let start = Instant::now();
        let reply = {
            let mut db = self.exclusive(Some((start, timeout)))?;
            {
                let _readers = self.staging.open(&db.core);
                db.wait_for_idle(start, timeout)?;
            }
            db.dispatch_with_maintenance(writes, budget, Some(&self.staging))?
        };
        group::complete(reply)
    }

    /// Reserve the selected handle through planning, at most one maintenance
    /// operation and dispatch. Never queue behind a competing request or
    /// retry an accepted decision. An unwind under exclusive access fences
    /// this shared handle even if publication had not yet started.
    pub fn commit_with_maintenance(
        &self,
        writes: &[ResidentWrite<'_>],
        budget: u64,
    ) -> Result<CommitPosition, ResidentError> {
        let reply =
            self.exclusive(None)?
                .dispatch_with_maintenance(writes, budget, Some(&self.staging))?;
        // The gate is released. The worker window, not the caller's reply,
        // now excludes retirement and permits a disjoint follower to join.
        group::complete(reply)
    }
}
