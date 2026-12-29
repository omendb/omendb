//! Coordinate epoch replacement without giving the caller a mutable handle.

use super::*;
use std::sync::{RwLockReadGuard, TryLockError};

/// One writable database shared by reference or `Arc`. The gate protects
/// epoch selection, not the lifetime of readers or accepted decisions.
pub struct SharedResidentDatabase(RwLock<ResidentDatabase>);

impl ResidentDatabase {
    /// Transfer this handle and its existing worker into shared ownership.
    pub fn into_shared(self) -> SharedResidentDatabase {
        SharedResidentDatabase(RwLock::new(self))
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
    /// recheck or checkpoint. Release before requesting maintenance: any
    /// outstanding guard makes that request return `Busy`.
    pub fn current(&self) -> Result<RwLockReadGuard<'_, ResidentDatabase>, ResidentError> {
        self.0.try_read().map_err(contention)
    }

    /// Pin a read cut without preventing a handoff.
    pub fn reader(&self) -> Result<ResidentReader<'static>, ResidentError> {
        Ok(self.current()?.reader())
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

    /// Reserve the selected handle through planning, at most one maintenance
    /// operation and dispatch. Never queue behind a competing request or
    /// retry an accepted decision. An unwind under exclusive access fences
    /// this shared handle even if publication had not yet started.
    pub fn commit_with_maintenance(
        &self,
        writes: &[ResidentWrite<'_>],
        budget: u64,
    ) -> Result<CommitPosition, ResidentError> {
        let reply = self
            .0
            .try_write()
            .map_err(contention)?
            .dispatch_with_maintenance(writes, budget)?;
        // The gate is released. The worker window, not the caller's reply,
        // now excludes retirement and permits a disjoint follower to join.
        group::complete(reply)
    }
}
