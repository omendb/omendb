//! Opportunistic two-member WAL flush. One installer owns both requests.
//! The follower transfers its entire batch; it never holds a resource the
//! installer needs to publish, and its reply is not needed for completion.

use super::*;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};

type Reply = Result<CommitPosition, ResidentError>;

pub(super) enum Window {
    Closed,
    Open,
    Joined(Preparation, SyncSender<Reply>),
}

struct Member<'a> {
    tx: Transaction,
    intents: WriteIntentGuard<'a>,
    _credit: PreparationSlot,
    ticket: Option<AppendTicket>,
}

struct Group<'a> {
    db: &'a ResidentDatabase,
    members: Vec<Member<'a>>,
    reply: Option<SyncSender<Reply>>,
    resolved: bool,
}

impl Drop for Group<'_> {
    fn drop(&mut self) {
        if !self.resolved {
            // Fence before releasing member intents or waking a detached
            // follower. A complete prefix may still win during recovery.
            self.db.admission.require_recovery();
            self.db.frontier.require_recovery();
            *self.db.window.lock().unwrap_or_else(|e| e.into_inner()) = Window::Closed;
        }
    }
}

impl ResidentDatabase {
    // Ownership passes at insertion. Dropping the receiver cannot revoke
    // the request or block the installer from completing another member.
    pub(super) fn join(&self, prepared: Preparation) -> Result<Receiver<Reply>, ResidentError> {
        let (send, receive) = sync_channel(1);
        let mut window = self.window.lock().map_err(|_| ResidentError::Fenced)?;
        if !matches!(*window, Window::Open) {
            return Err(ResidentError::Busy);
        }
        *window = Window::Joined(prepared, send);
        Ok(receive)
    }

    pub(super) fn submit(&self, prepared: Preparation, cancel: Option<&AtomicBool>) -> Reply {
        let mut writer = match self.writer.try_lock() {
            Ok(writer) => writer,
            Err(TryLockError::Poisoned(_)) => return Err(ResidentError::Fenced),
            Err(TryLockError::WouldBlock) => {
                if cancel.is_some() {
                    return Err(ResidentError::Busy);
                }
                return self
                    .join(prepared)?
                    .recv()
                    .unwrap_or(Err(ResidentError::Fenced));
            }
        };
        let _admission = self
            .admission
            .admit_commit()
            .map_err(|_| ResidentError::Fenced)?;
        let cancelled = || cancel.is_some_and(|flag| flag.load(Ordering::Acquire));
        if cancelled() {
            return Err(ResidentError::Cancelled);
        }
        self.check_capacity(&writer, &prepared)?;
        writer.reservation.ensure(&self.undo)?;
        if cancelled() {
            return Err(ResidentError::Cancelled);
        }

        let mut group = Group {
            db: self,
            members: Vec::with_capacity(PREPARATION_SLOTS),
            reply: None,
            resolved: false,
        };
        self.drain(&mut writer)?;
        let prior = self.frontier.snapshot();
        *self.window.lock().map_err(|_| ResidentError::Fenced)? = Window::Open;
        let mut end = group.append(&mut writer, prepared, cancel)?;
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
                self.check_capacity(&writer, &batch)
            };
            if let Err(error) = grant {
                let _ = reply.send(Err(error));
            } else {
                group.reply = Some(reply);
                // RDB3 replay folds the preceding outcome before the next
                // image. Do likewise before a split can copy its owner. The
                // assigned CSN is above every readable cut until group sync.
                self.resolve_pages(&mut writer, first.ticket.map(AppendTicket::csn), prior)?;
                writer.folded = Some(first.tx.id());
                end = group.append(&mut writer, batch, None)?;
            }
        }
        group.finish(prior, end)
    }

    fn check_capacity(&self, writer: &Writer, prepared: &Preparation) -> Result<(), ResidentError> {
        if writer.last_owner >= MAX_INSTALLS {
            return Err(ResidentError::Limit);
        }
        let mut create = [false; OBJECTS];
        for effect in &prepared.effects {
            let index = slot(effect.object)?;
            create[index] = self.objects[index].get().is_none();
        }
        let roots = create.iter().filter(|&&new| new).count();
        self.buffer
            .check_resident_capacity(prepared.effects.len(), roots)?;
        Ok(())
    }
}

impl<'a> Group<'a> {
    fn append(
        &mut self,
        writer: &mut Writer,
        prepared: Preparation,
        cancel: Option<&AtomicBool>,
    ) -> Result<Lsn, ResidentError> {
        let db = self.db;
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

        let intents = coordinator.install_resident(&mut tx, &db.buffer, &trees, &effects)?;
        // Transfer intents and preparation capacity before the first WAL
        // operation. Group::drop fences before either can be released.
        self.members.push(Member {
            tx,
            intents,
            _credit: prepared._slot,
            ticket: None,
        });
        let member = self.members.last_mut().expect("just pushed");
        let images = redo::capture(db, writer)?;
        let digest = crc32c::crc32c(&images);
        db.appender
            .append_resident_frame(LogRecord::ResidentInstall { owner, images })
            .map_err(OrderedCommitError::from)?;
        if cancel.is_some_and(|flag| flag.load(Ordering::Acquire)) {
            Ok(db
                .appender
                .append_resident_frame(LogRecord::ResidentOutcome {
                    owner,
                    commit: None,
                    digest,
                })
                .map_err(OrderedCommitError::from)?)
        } else {
            let ticket = db
                .appender
                .append_decision(&mut member.tx, Some(digest))
                .map_err(OrderedCommitError::from)?;
            member.ticket = Some(ticket);
            Ok(ticket.decision_lsn())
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
                if let Some(ticket) = member.ticket {
                    let csn = ticket.csn();
                    if csn.get() != visible.get() + 1 {
                        return Err(ResidentError::Invalid("noncontiguous group"));
                    }
                    tx.mark_durable(ticket.decision_lsn())
                        .map_err(OrderedCommitError::from)?;
                    self.db.statuses.commit(tx.id(), csn)?;
                    visible = csn;
                } else {
                    tx.abort().map_err(OrderedCommitError::from)?;
                    self.db.statuses.abort(tx.id())?;
                }
            }
            if visible != prior {
                self.db
                    .frontier
                    .advance_resident(prior, visible)
                    .map_err(OrderedCommitError::from)?;
            }
            for member in &mut self.members {
                if member.ticket.is_some() {
                    member.tx.mark_visible().map_err(OrderedCommitError::from)?;
                }
                member.tx.release().map_err(OrderedCommitError::from)?;
            }
        }
        self.resolved = true;
        let result = |m: &Member<'_>| m.tx.commit_position().ok_or(ResidentError::Cancelled);
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(result(&self.members[1]));
        }
        result(&self.members[0])
    }
}
