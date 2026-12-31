//! Epoch handoff under exclusive writer ownership. Old readers keep
//! their own buffer, spill and open undo descriptor, never map slots.

use super::*;
use crate::vnext::{segment_log::segment_path, store::WAL_DIRECTORY_NAME};

pub(in crate::vnext::resident) fn recycle(
    store: &StoreDirectory,
    minimum: CommitSeq,
    budget: u64,
) -> Result<CommitSeq, ResidentError> {
    let (
        wal,
        Recovered {
            state, arena, undo, ..
        },
    ) = open_selected(store, minimum)?;
    let state = state.replay;
    reclaim(&wal)?;
    let cut = state.cut;
    if build(&wal, &undo, state, arena, budget, None)?.is_some() {
        select(&wal)?;
    }
    Ok(cut)
}

impl ResidentDatabase {
    /// Start a fresh writable epoch while owned readers keep their old cut.
    /// The exclusive borrow pauses writes, not existing read-only scans.
    /// At most one retired epoch may be pinned. A publication failure fences
    /// the writer; drop all views and reopen to discover the selected map.
    pub fn rotate(&mut self, budget: u64) -> Result<CommitSeq, ResidentError> {
        self.rotate_for(budget, None, None)
    }

    pub(in crate::vnext::resident) fn rotate_for(
        &mut self,
        budget: u64,
        demand: Option<PageDemand>,
        staging: Option<&shared::StagingReaders>,
    ) -> Result<CommitSeq, ResidentError> {
        let core = &self.core;
        core.admission
            .ensure_read_admission()
            .map_err(|_| ResidentError::Fenced)?;
        self.require_idle()?;
        let cut = core.frontier.snapshot();
        let wal = core.wal.segment();
        let last_owner = {
            let writer = core.writer.lock().map_err(|_| ResidentError::Fenced)?;
            if writer.epoch_limit == MAX_INSTALLS + writer.last_owner {
                return Ok(cut);
            }
            writer.last_owner
        };
        if self.retired.upgrade().is_some() {
            return Err(ResidentError::EpochPressure);
        }
        // The worker is idle and dispatch excluded. New readers may still
        // pin this stable cut while recovery and packing perform I/O.
        let readers = staging.map(|route| route.open(core));
        let mut prefix = wal.resident_prefix(core.layout.max_frame())?;
        let Recovered { state, arena, .. } = recover(core.layout, wal, &mut prefix, |n, visit| {
            core.undo.visit_prefix(n, visit)?;
            Ok(&core.undo)
        })?;
        wal.sync_through(lsn(wal, &prefix)?)?;
        drop(prefix);
        let state = state.replay;
        if state.seal != *core.seal.lock().map_err(|_| ResidentError::Fenced)?
            || state.cut != cut
            || state.last_owner != last_owner
        {
            return Err(Invalid("live epoch disagrees with recovery"));
        }
        let Some(next) = build(wal, &core.undo, state, arena, budget, demand)? else {
            return Ok(cut);
        };
        // Finish every fallible startup step before switching authority.
        // Only this stack owns the idle successor's dispatch channel.
        #[cfg(test)]
        let wal_device = tests::maintenance::successor_log(next.wal);
        #[cfg(not(test))]
        let wal_device = Arc::new(next.wal);
        let mut successor = Self::assemble(
            next.undo,
            wal_device,
            EpochStart::Fresh(next.state, next.floor),
            core.limits,
        )?;
        // A privately prepared blind write can cross the handoff. Its
        // preparation credit belongs to the handle, not the retired epoch.
        successor.preparing = self.preparing.clone();
        successor.retired = Arc::downgrade(&core.read);
        // Close admission before the first ambiguous publication step.
        // Earlier refusals and unwinds also close the route by scope exit.
        drop(readers);
        let mut fence = RecoveryFence(Some(&core.admission));
        select(wal)?;
        // Only a pinned reader can outlive this handoff. Both old files are
        // unlinked; move unused undo extents to the closing WAL, never to
        // the successor. Busy or unsupported leaves them for last close.
        #[cfg(target_os = "macos")]
        if Arc::strong_count(&core.read) > 1 {
            core.undo.try_with_retired_file(|undo| {
                wal.try_with_retired_file(|sink| {
                    let _ = crate::space::transfer_spare(undo, sink);
                });
            });
            #[cfg(test)]
            tests::checkpoint::stage("undo-released");
        }
        // The arena and spare manifest belong to the store, not the
        // retired view. No worker can dispatch during this transfer.
        successor
            .core
            .writer
            .lock()
            .map_err(|_| ResidentError::Fenced)?
            .checkpoint_reserve = core
            .writer
            .lock()
            .map_err(|_| ResidentError::Fenced)?
            .checkpoint_reserve
            .take();
        fence.0 = None;
        drop(fence);
        *self = successor;
        Ok(cut)
    }
}

struct Rotation {
    wal: SegmentedFileLogDevice,
    undo: UndoStore,
    state: ValidatedReplay,
    floor: usize,
}

fn build(
    wal: &SegmentedFileLogDevice,
    undo: &UndoStore,
    mut state: Replay,
    mut arena: Arena,
    budget: u64,
    demand: Option<PageDemand>,
) -> Result<Option<Rotation>, ResidentError> {
    let current = wal.resident_epoch() as u32;
    let dir = wal.resident_directory();
    // A previous rename may have been interrupted before directory sync.
    // Stabilize the selection before touching any unselected slot or file.
    durable_fs::fsync_dir(dir)?;
    if state.last_owner == state.start_owner {
        return Ok(None);
    }
    let next = current.checked_add(1).ok_or(ResidentError::Limit)?;
    // Recovery or the last completed switch already retired the previous
    // pair. Only a failed build in this open can have left a candidate.
    discard(dir, next)?;
    let retained = state.detach_history(undo)?;
    state.pack()?;
    // Reject an unhelpful rotation before reserving or writing a successor.
    if let Some(demand) = demand
        && !demand.fits(state.free_pages(), |i| {
            state
                .objects
                .contains_key(&StorageObjectId::new(i as u64 + 1))
        })
    {
        return Err(ResidentError::PagePressure);
    }
    let history = undo_store::prefix_frame_bytes(&retained)?;
    let successor =
        WAL_HEADER_BYTES as u64 + SEED_BYTES + undo_store::UNDO_HEADER_BYTES as u64 + history;
    check_budget(&state, successor, budget)?;
    let file = fresh(dir, BUILD, manifest_bytes(&state))?;
    #[cfg(test)]
    tests::checkpoint::stage("created");
    arena.reserve_all()?;
    let undo = undo.successor(next)?;
    let wal = wal.successor(next)?;
    undo.reserve_frames(retained.len(), history)?;
    wal.reserve(SEED_BYTES)?;
    #[cfg(test)]
    tests::checkpoint::stage("reserved");
    for record in retained {
        undo.append(&record)?;
    }
    if state.undo != 0 {
        undo.sync_through(VersionId::new(state.undo))?;
    }
    #[cfg(test)]
    tests::checkpoint::stage("history");
    // The successor seed consumes every predecessor owner, including
    // a terminal loser. Never append its outcome in the new epoch.
    state.seal = None;
    state.start_owner = state.last_owner;
    state.start_undo = state.undo;
    let (count, digest) = undo.resident_prefix()?;
    let mut verified = UndoDigest::default();
    undo.visit_prefix(count, &mut |_, prefix, _| {
        verified = prefix;
        Ok(())
    })?;
    if count != state.undo || verified != digest {
        return Err(Invalid("replacement undo mismatch"));
    }
    state.undo_digest = digest;
    let seed =
        seed_record(state.layout, undo.store(), state.start_owner, count, digest).to_bytes()?;
    wal.sync_through(wal.append(&seed)?)?;
    let prefix = seed_prefix(state.layout, &wal)?;
    #[cfg(test)]
    tests::checkpoint::stage("segment");
    let state = state.validate()?;
    let floor = prefix.end();
    stage_map(&wal, &state.replay, &prefix, floor, &mut arena, file)?;
    Ok(Some(Rotation {
        wal,
        undo,
        state,
        floor,
    }))
}

fn select(old: &SegmentedFileLogDevice) -> Result<(), ResidentError> {
    let dir = old.resident_directory();
    publish(dir)?;
    discard(dir, old.resident_epoch() as u32)?;
    #[cfg(test)]
    tests::checkpoint::stage("retired");
    Ok(())
}

fn unlink(path: &Path) -> io::Result<bool> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

// Called only after the selected history and complete page graph validate.
// A crash may have left either neighbour, or just one member of its pair.
// Stabilize the selector before removing anything a prior map could need.
pub(in crate::vnext::resident) fn reclaim(
    wal: &SegmentedFileLogDevice,
) -> Result<(), ResidentError> {
    let dir = wal.resident_directory();
    let wal_dir = dir.join(WAL_DIRECTORY_NAME);
    let current = wal.resident_epoch() as u32;
    durable_fs::fsync_dir(dir)?;
    let mut wal_changed = false;
    let mut root_changed = false;
    for epoch in [current.checked_sub(1), current.checked_add(1)]
        .into_iter()
        .flatten()
    {
        if unlink(&segment_path(&wal_dir, u64::from(epoch)))? {
            wal_changed = true;
            #[cfg(test)]
            tests::checkpoint::stage("reclaim-wal");
        }
        root_changed |= unlink(&undo_store::epoch_path(dir, epoch))?;
    }
    // Neither temporary manifest carries a grant across a process restart.
    for name in [BUILD, RESERVE] {
        root_changed |= unlink(&dir.join(name))?;
    }
    if wal_changed {
        durable_fs::fsync_dir(&wal_dir)?;
    }
    if root_changed {
        durable_fs::fsync_dir(dir)?;
    }
    Ok(())
}

fn discard(dir: &Path, epoch: u32) -> Result<(), ResidentError> {
    let wal_dir = dir.join(WAL_DIRECTORY_NAME);
    unlink(&segment_path(&wal_dir, u64::from(epoch)))?;
    unlink(&undo_store::epoch_path(dir, epoch))?;
    durable_fs::fsync_dir(&wal_dir)?;
    durable_fs::fsync_dir(dir)?;
    Ok(())
}

impl Replay {
    // Reassign dense IDs only in the successor. A hidden object can
    // disappear entirely; its next successful write will create it.
    fn pack(&mut self) -> Result<(), ResidentError> {
        for (&id, (creator, meta)) in &mut self.objects {
            let key = |n| PageKey::new(id, PageId::new(n));
            let count = meta.next_page().get() as usize;
            let pages = (0..count).map(|n| self.pages[&key(n as u64)].bytes.as_slice());
            let Some(packed) =
                BTreeObject::pack_resident(pages, self.layout.page_bytes(), *creator != 0)?
            else {
                continue;
            };
            if packed.is_empty() != (*creator == 0) {
                return Err(Invalid(
                    "resident creation disagrees with surviving records",
                ));
            }
            let next = packed.len() as u64;
            for n in next..meta.next_page().get() {
                self.pages.remove(&key(n));
            }
            if next != 0 {
                *meta = ObjectMetadata::new(PageId::new(next - 1), PageId::new(next));
                for (n, bytes) in packed.into_iter().enumerate() {
                    self.pages.insert(
                        key(n as u64),
                        Image {
                            bytes,
                            location: None,
                        },
                    );
                }
            }
        }
        self.objects.retain(|_, (creator, _)| *creator != 0);
        Ok(())
    }

    // A losing head may be smaller than its predecessor. Preserve that
    // bound and copy only its first surviving image to the new undo file.
    // Older readers continue to use their original epoch.
    fn detach_history(&mut self, undo: &UndoStore) -> Result<Vec<MvccRecord>, ResidentError> {
        let mut retained = Vec::new();
        // Only a committed head or a retained rollback image can own
        // immutable chunks in the successor. Packing drops neither.
        let mut keep = std::collections::HashSet::new();
        let mut retain_payload = |record: &MvccRecord| -> Result<(), ResidentError> {
            if matches!(record.value(), MvccValue::Overflow(_)) {
                let id = record
                    .install_identity()
                    .ok_or(Invalid("missing version identity"))?;
                if !keep.insert(id) {
                    return Err(Invalid("duplicate overflow owner"));
                }
            }
            Ok(())
        };
        for (key, image) in &mut self.pages {
            image.location = None;
            if overflow::is_chunk(*key) {
                continue;
            }
            let rewritten = BTreeObject::rewrite_resident(key.page(), &image.bytes, |record| {
                if matches!(record.owner(), RecordOwner::Frozen(_)) {
                    retain_payload(record)?;
                }
                // A loser is never visible. A same-width tombstone severs
                // its payload dependency even if packing keeps this layout.
                let loser = if matches!(record.owner(), RecordOwner::Aborted(_))
                    && matches!(record.value(), MvccValue::Overflow(_))
                {
                    Some(MvccRecord::with_install_identity(
                        record.owner(),
                        record.undo_head(),
                        record
                            .install_identity()
                            .ok_or(Invalid("missing version identity"))?,
                        MvccValue::Tombstone,
                    ))
                } else {
                    None
                };
                let Some(id) = record.undo_head() else {
                    return Ok(loser);
                };
                let mut head = None;
                if let RecordOwner::Aborted(owner) = record.owner() {
                    let prior = undo.get(id)?;
                    if !matches!(prior.owner(), RecordOwner::Frozen(csn) if csn <= self.cut)
                        || !prior
                            .install_identity()
                            .is_some_and(|identity| identity.txn_id() < owner)
                    {
                        return Err(Invalid("invalid retained rollback image"));
                    }
                    // A rolled-back reinsert over a deletion is absent.
                    // Never follow the deletion's link to an older value.
                    if !matches!(prior.value(), MvccValue::Tombstone) {
                        if retained.len() == self.layout.base_undo() {
                            return Err(Invalid("too many resident rollback images"));
                        }
                        retain_payload(&prior)?;
                        retained.push(prior.with_undo_head(None));
                        head = Some(VersionId::new(retained.len() as u64));
                    }
                }
                Ok(Some(loser.as_ref().unwrap_or(record).with_undo_head(head)))
            })?;
            if let Some(bytes) = rewritten {
                image.bytes = bytes;
            }
        }
        self.pages
            .retain(|key, _| !overflow::is_chunk(*key) || keep.contains(&overflow::identity(*key)));
        self.undo = retained.len() as u64;
        Ok(retained)
    }
}
