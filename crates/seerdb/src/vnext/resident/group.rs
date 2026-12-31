//! Opportunistic two-member WAL flush. One installer owns both requests.
//! The follower transfers its entire batch; it never holds a resource the
//! installer needs to publish, and its reply is not needed for completion.

use super::*;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};

type Reply = Result<CommitPosition, ResidentError>;

pub(super) fn complete(reply: Receiver<Reply>) -> Reply {
    reply.recv().unwrap_or(Err(ResidentError::Fenced))
}

pub(super) enum Window {
    Idle,
    Closed,
    Open,
    Joined(Preparation, SyncSender<Reply>),
}

struct Installation {
    frame: Vec<u8>,
    digest: u32,
    reads: Option<ReadSet>,
    writes: u32,
}

#[derive(Clone, Copy)]
enum Rejection {
    Cancelled,
    Stale,
}

enum Outcome {
    Pending,
    Commit(AppendTicket),
    Abort(Rejection),
}

impl Writer {
    fn certify(&self, reads: Option<ReadSet>) -> Result<(), Rejection> {
        if let Some(reads) = reads {
            for (index, &last) in self.last_write.iter().enumerate() {
                if reads.objects & (1 << index) != 0 && last > reads.cut {
                    return Err(Rejection::Stale);
                }
            }
        }
        Ok(())
    }
}

struct Member<'a> {
    tx: Transaction,
    intents: WriteIntentGuard<'a>,
    _credit: PreparationSlot,
    outcome: Outcome,
}

struct Group<'a> {
    db: &'a Core,
    members: Vec<Member<'a>>,
    reply: Option<SyncSender<Reply>>,
    resolved: bool,
}

impl Drop for Group<'_> {
    fn drop(&mut self) {
        if !self.resolved || std::thread::panicking() {
            // Fence before releasing member intents or waking a detached
            // follower. A complete prefix may still win during recovery.
            self.db.admission.require_recovery();
            self.db.frontier.require_recovery();
            self.db.waits.wake();
            *self.db.window.lock().unwrap_or_else(|e| e.into_inner()) = Window::Closed;
        }
    }
}

struct Request {
    prepared: Preparation,
    cancel: Option<Arc<AtomicBool>>,
    reply: SyncSender<Reply>,
}

// Only the public handle owns the sender. Closing it drains the single
// outstanding group and joins before the directory lease can be released.
pub(super) struct Worker {
    sender: Option<SyncSender<Request>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Worker {
    pub(super) fn start(core: Arc<Core>) -> io::Result<Self> {
        let (sender, requests) = sync_channel::<Request>(1);
        let thread = std::thread::Builder::new()
            .name("seer-resident".into())
            .spawn(move || {
                while let Ok(request) = requests.recv() {
                    let result = core.run(request.prepared, request.cancel.as_deref());
                    *core.window.lock().unwrap_or_else(|e| e.into_inner()) = Window::Idle;
                    // run has dropped every intent and reopened enrollment.
                    core.waits.wake();
                    let _ = request.reply.send(result);
                }
            })?;
        Ok(Self {
            sender: Some(sender),
            thread: Some(thread),
        })
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        drop(self.sender.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl ResidentDatabase {
    // Ownership passes at dispatch. Neither caller has to stay alive
    // to complete an accepted decision or release the writer grant.
    pub(super) fn dispatch(
        &self,
        prepared: Preparation,
        cancel: Option<&Arc<AtomicBool>>,
    ) -> Result<Receiver<Reply>, ResidentError> {
        let (reply, receive) = sync_channel(1);
        let mut window = self.core.window.lock().map_err(|_| ResidentError::Fenced)?;
        match *window {
            Window::Idle => {
                self.worker
                    .sender
                    .as_ref()
                    .expect("live worker")
                    .try_send(Request {
                        prepared,
                        cancel: cancel.cloned(),
                        reply,
                    })
                    .map_err(|_| ResidentError::Fenced)?;
                *window = Window::Closed;
            }
            Window::Open if cancel.is_none() => *window = Window::Joined(prepared, reply),
            _ => return Err(ResidentError::Busy),
        }
        Ok(receive)
    }

    pub(super) fn submit(&self, prepared: Preparation, cancel: Option<&Arc<AtomicBool>>) -> Reply {
        complete(self.dispatch(prepared, cancel)?)
    }
}

impl Core {
    fn run(&self, prepared: Preparation, cancel: Option<&AtomicBool>) -> Reply {
        let mut writer = self.writer.lock().map_err(|_| ResidentError::Fenced)?;
        let _admission = self
            .admission
            .admit_commit()
            .map_err(|_| ResidentError::Fenced)?;
        // A clean admission refusal is retryable. An unwind, even in
        // reservation, would kill the only worker and must fence the handle.
        let mut group = Group {
            db: self,
            members: Vec::with_capacity(PREPARATION_SLOTS),
            reply: None,
            resolved: true,
        };
        let cancelled = || cancel.is_some_and(|flag| flag.load(Ordering::Acquire));
        if cancelled() {
            return Err(ResidentError::Cancelled);
        }
        // Retiring the previous group consumes no new installation, WAL
        // or split grant. Even a full store must make cleanup progress.
        group.resolved = false;
        self.drain(&mut writer)?;
        group.resolved = true;
        self.finish_recovery()?;
        self.plan(&writer, &prepared, 0)?.require_ready()?;
        let remaining = writer.epoch_limit - writer.last_owner;
        writer.reservation.ensure(self, remaining)?;
        writer.reserve_checkpoint(self.layout, self.wal.segment())?;
        if cancelled() {
            return Err(ResidentError::Cancelled);
        }

        group.resolved = false;
        let prior = self.frontier.snapshot();
        *self.window.lock().map_err(|_| ResidentError::Fenced)? = Window::Open;
        let leader = group.install(&mut writer, prepared)?;
        self.appender
            .append_resident_frame(&leader.frame)
            .map_err(OrderedCommitError::from)?;
        // Freeze the choice before any split can inherit it. The exclusive
        // grant makes the projected CSN stable, but nothing is accepted yet.
        let projected = if cancelled() {
            Err(Rejection::Cancelled)
        } else {
            writer
                .certify(leader.reads)
                .map(|()| CommitSeq::new(prior.get() + 1))
        };
        let mut follower = None;
        // Never wait to fill a group, and never accept a join during sync.
        let window = std::mem::replace(
            &mut *self.window.lock().map_err(|_| ResidentError::Fenced)?,
            Window::Closed,
        );
        if let Window::Joined(batch, reply) = window {
            let first = &group.members[0];
            let conflict = batch
                .effects
                .iter()
                .any(|e| first.intents.owns(e.object, &e.key));
            let grant = if conflict {
                Err(ResidentError::Busy)
            } else {
                self.plan(&writer, &batch, group.members.len())
                    .and_then(Plan::require_ready)
            };
            if let Err(error) = grant {
                let _ = reply.send(Err(error));
            } else {
                group.reply = Some(reply);
                self.resolve_pages(&mut writer, projected.ok(), prior)?;
                writer.folded = Some(first.tx.id());
                follower = Some(group.install(&mut writer, batch)?);
            }
        }

        // Keep each installation adjacent to its outcome. All page
        // access, undo I/O and image encoding precede the first decision.
        let mut end = group.decide(&mut writer, 0, &leader, projected)?;
        if let Some(installation) = follower {
            self.appender
                .append_resident_frame(&installation.frame)
                .map_err(OrderedCommitError::from)?;
            let csn = CommitSeq::new(projected.unwrap_or(prior).get() + 1);
            // The first outcome is accepted but not yet visible. An early
            // screen against the prior cut alone would miss its writes.
            let decision = writer.certify(installation.reads).map(|()| csn);
            end = group.decide(&mut writer, 1, &installation, decision)?;
        }
        group.finish(prior, end)
    }
}

enum Plan {
    Ready,
    Checkpoint,
    Rotate(PageDemand),
}

impl Plan {
    fn require_ready(self) -> Result<(), ResidentError> {
        match self {
            Self::Ready => Ok(()),
            Self::Checkpoint => Err(ResidentError::WalPressure),
            Self::Rotate(_) => Err(ResidentError::RotationRequired),
        }
    }
}

impl ResidentDatabase {
    pub(super) fn require_idle(&self) -> Result<(), ResidentError> {
        // Dropping a reply does not revoke a transferred request. With an
        // exclusive handle, an idle window stays idle until we dispatch.
        match *self.core.window.lock().map_err(|_| ResidentError::Fenced)? {
            Window::Idle => Ok(()),
            _ => Err(ResidentError::Busy),
        }
    }

    /// Submit one blind batch, allowing at most one checkpoint or epoch
    /// rotation before dispatch. The budget covers encoded maintenance
    /// copies, not write reservations. Maintenance may persist even if the
    /// write fails. Never retries a dispatched request.
    pub fn commit_with_maintenance(
        &mut self,
        writes: &[ResidentWrite<'_>],
        budget: u64,
    ) -> Result<CommitPosition, ResidentError> {
        complete(self.dispatch_with_maintenance(writes, budget, None)?)
    }

    pub(super) fn dispatch_with_maintenance(
        &mut self,
        writes: &[ResidentWrite<'_>],
        budget: u64,
        staging: Option<&shared::StagingReaders>,
    ) -> Result<Receiver<Reply>, ResidentError> {
        let prepared = self.prepare(writes, &AtomicBool::new(false))?;
        self.require_idle()?;
        let plan = {
            self.core.finish_recovery()?;
            let writer = self.core.writer.lock().map_err(|_| ResidentError::Fenced)?;
            self.core.plan(&writer, &prepared, 0)?
        };
        match plan {
            Plan::Ready => {}
            Plan::Checkpoint => {
                // A checkpoint never replaces the live epoch, even while
                // the manifest rename is awaiting directory sync.
                let _readers = staging.map(|route| route.open(&self.core));
                self.checkpoint_with_budget(budget)?;
            }
            Plan::Rotate(demand) => {
                self.rotate_for(budget, Some(demand), staging)?;
            }
        }
        self.dispatch(prepared, None)
    }
}

impl Core {
    // The same calculation drives exclusive maintenance and the worker's
    // final admission. Check fixed ceilings before considering any copying.
    fn plan(
        &self,
        writer: &Writer,
        prepared: &Preparation,
        members: usize,
    ) -> Result<Plan, ResidentError> {
        writer
            .certify(prepared.reads)
            .map_err(|_| ResidentError::SerializationFailure)?;
        let effects = prepared.effects.len();
        let demand = PageDemand {
            writes: prepared.writes,
            allocations: self.buffer.resident_split_pages(effects) + prepared.chunks,
        };
        if !demand.fits(FRAMES, |_| false) {
            return Err(ResidentError::BatchTooLarge);
        }
        if members >= self.limits.owners {
            return Err(ResidentError::OwnerPressure);
        }
        // A joining follower reuses the folded leader's capture list.
        let pages =
            (effects * (2 * self.buffer.resident_level_limit() + 1) + prepared.chunks).min(FRAMES);
        if pages > self.limits.cleanup_pages {
            return Err(ResidentError::CleanupPressure);
        }
        // The leader's installation is already in end; its outcome is not.
        let pending = self.layout.install_bytes(pages) + (members as u64 + 1) * redo::OUTCOME;
        if pending > self.limits.pinned_wal_bytes {
            return Err(ResidentError::WalPressure);
        }
        // Rotation also resets replay debt. Never checkpoint first when
        // page or installation pressure would still block this request.
        if writer.last_owner >= writer.epoch_limit
            || !demand.fits(self.buffer.resident_free_pages()?, |i| {
                self.objects[i].get().is_some()
            })
        {
            if writer.epoch_limit == MAX_INSTALLS + writer.last_owner {
                return Err(ResidentError::PagePressure);
            }
            return Ok(Plan::Rotate(demand));
        }
        let floor = self.replay_floor.load(Ordering::Acquire);
        let end = self.wal.segment().resident_end()?;
        if end - floor + pending > self.limits.pinned_wal_bytes {
            return Ok(Plan::Checkpoint);
        }
        Ok(Plan::Ready)
    }
}

impl<'a> Group<'a> {
    fn install(
        &mut self,
        writer: &mut Writer,
        prepared: Preparation,
    ) -> Result<Installation, ResidentError> {
        let db = self.db;
        let before = db.buffer.begin_capture()?;
        writer.last_owner += 1;
        let next = writer.last_owner;
        let owner = TxnId::new(next);
        let effects: Vec<_> = prepared
            .effects
            .into_iter()
            .map(|e| e.bind(owner))
            .collect();
        let coordinator = OrderedCommitCoordinator::new(
            &db.admission,
            &db.appender,
            &db.statuses,
            &db.frontier,
            &db.intents,
            &db.undo,
        );
        let mut tx = coordinator.begin_write(owner)?;
        for effect in &effects {
            overflow::install(&db.buffer, effect)?;
            let object = descriptor(effect.object());
            let entry = &db.objects[slot(effect.object())?];
            if let Some(obj) = entry.get() {
                if obj.creator.load(Ordering::Acquire) == 0 {
                    obj.creator.store(PENDING | next, Ordering::Release);
                }
            } else {
                let tree = BTreeObject::create(object, &db.buffer)?;
                entry
                    .set(Object {
                        creator: AtomicU64::new(PENDING | next),
                        tree,
                    })
                    .map_err(|_| ResidentError::Fenced)?;
            }
        }
        let trees: Vec<_> = db
            .objects
            .iter()
            .filter_map(OnceLock::get)
            .map(|obj| &obj.tree)
            .collect();

        let intents = coordinator.install_resident(
            &mut tx,
            &db.buffer,
            &trees,
            &effects,
            &db.leased_cuts()?,
        )?;
        // Transfer intents and preparation capacity before the first WAL
        // operation. Group::drop fences before either can be released.
        self.members.push(Member {
            tx,
            intents,
            _credit: prepared._slot,
            outcome: Outcome::Pending,
        });
        #[cfg(test)]
        if let Some(hook) = db.before_capture.get() {
            hook(&db.buffer);
        }
        let images = redo::capture(db, writer, before, effects.len(), prepared.chunks)?;
        let digest = crc32c::crc32c(&images);
        let frame = LogRecord::ResidentInstall { owner, images }.to_bytes()?;
        Ok(Installation {
            frame,
            digest,
            reads: prepared.reads,
            writes: prepared.writes,
        })
    }

    fn decide(
        &mut self,
        writer: &mut Writer,
        index: usize,
        installation: &Installation,
        decision: Result<CommitSeq, Rejection>,
    ) -> Result<Lsn, ResidentError> {
        let member = &mut self.members[index];
        let appender = &self.db.appender;
        let digest = installation.digest;
        match decision {
            Ok(csn) => {
                let ticket = appender
                    .append_decision(&mut member.tx, Some(digest))
                    .map_err(OrderedCommitError::from)?;
                if ticket.csn() != csn {
                    return Err(ResidentError::Invalid("unexpected resident sequence"));
                }
                for (index, last) in writer.last_write.iter_mut().enumerate() {
                    if installation.writes & (1 << index) != 0 {
                        *last = csn;
                    }
                }
                member.outcome = Outcome::Commit(ticket);
                Ok(ticket.decision_lsn())
            }
            Err(reason) => {
                let frame = LogRecord::ResidentOutcome {
                    owner: member.tx.id(),
                    commit: None,
                    digest,
                }
                .to_bytes()?;
                let end = appender
                    .append_resident_frame(&frame)
                    .map_err(OrderedCommitError::from)?;
                member.outcome = Outcome::Abort(reason);
                Ok(end)
            }
        }
    }

    fn finish(mut self, prior: CommitSeq, end: Lsn) -> Reply {
        self.db
            .appender
            .sync_through(end)
            .map_err(OrderedCommitError::from)?;
        let mut visible = prior;
        {
            let _publication = self
                .db
                .admission
                .admit_visibility()
                .map_err(OrderedCommitError::from)?;
            for member in &mut self.members {
                let tx = &mut member.tx;
                match member.outcome {
                    Outcome::Pending => {
                        return Err(ResidentError::Invalid("undecided group member"));
                    }
                    Outcome::Commit(ticket) => {
                        let csn = ticket.csn();
                        if csn.get() != visible.get() + 1 {
                            return Err(ResidentError::Invalid("noncontiguous group"));
                        }
                        tx.mark_durable(ticket.decision_lsn())
                            .map_err(OrderedCommitError::from)?;
                        self.db.statuses.commit(tx.id(), csn)?;
                        visible = csn;
                    }
                    Outcome::Abort(_) => {
                        tx.abort().map_err(OrderedCommitError::from)?;
                        self.db.statuses.abort(tx.id())?;
                    }
                }
            }
            if visible != prior {
                self.db
                    .frontier
                    .advance_resident(prior, visible)
                    .map_err(OrderedCommitError::from)?;
            }
            for member in &mut self.members {
                if matches!(member.outcome, Outcome::Commit(_)) {
                    member.tx.mark_visible().map_err(OrderedCommitError::from)?;
                }
                member.tx.release().map_err(OrderedCommitError::from)?;
            }
        }
        self.resolved = true;
        let result = |m: &Member<'_>| match m.outcome {
            Outcome::Commit(_) => m.tx.commit_position().ok_or(ResidentError::Fenced),
            Outcome::Abort(Rejection::Cancelled) => Err(ResidentError::Cancelled),
            Outcome::Abort(Rejection::Stale) => Err(ResidentError::SerializationFailure),
            Outcome::Pending => unreachable!("publication requires decisions"),
        };
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(result(&self.members[1]));
        }
        result(&self.members[0])
    }
}
