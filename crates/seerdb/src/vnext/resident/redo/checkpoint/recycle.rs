//! Offline epoch handoff. The directory lease excludes live snapshots and
//! keeps both sets of files under one owner even while component claims move.
//! The selected checkpoint, never the greatest filename, chooses the epoch.

use super::*;
use crate::vnext::{segment_log::segment_path, store::WAL_DIRECTORY_NAME};

pub(in crate::vnext::resident) fn recycle(
    store: &StoreDirectory,
    budget: u64,
) -> Result<CommitSeq, ResidentError> {
    let (wal, undo) = open_epoch(store)?;
    let current = wal.resident_epoch() as u32;
    let (mut state, _, mut arena) = recover(&wal, &undo)?;
    validate_map(&state)?;
    if let Some(abort) = state.seal.take() {
        wal.reserve(Some(OUTCOME))?;
        wal.sync_through(wal.append(&abort.to_bytes()?)?)?;
    }
    // A previous rename may have been interrupted before directory sync.
    // Stabilize the selection before touching any unselected slot or file.
    durable_fs::fsync_dir(store.directory())?;
    if let Some(previous) = current.checked_sub(1) {
        discard(store, previous)?;
    }
    if state.last_owner == state.start_owner {
        return Ok(state.cut);
    }
    let next = current.checked_add(1).ok_or(ResidentError::Limit)?;
    discard(store, next)?;
    let retained = state.detach_history(&undo)?;
    let history = undo_store::prefix_bytes(&retained)?;
    let successor = WAL_HEADER_BYTES as u64 + SEED_BYTES + history;
    let build = prepare(&wal, &state, &arena, successor, budget)?;
    drop(undo);
    drop(wal);

    let undo = UndoStore::create_epoch(store, CONFIG.sync_class, next)?;
    let wal = SegmentedFileLogDevice::create_at(store, CONFIG, next)?;
    undo.reserve_resident(retained.len(), history)?;
    wal.reserve(Some(SEED_BYTES))?;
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
    state.start_owner = state.last_owner;
    state.start_undo = state.undo;
    let seed = base(&undo, state.start_owner, state.start_undo)?.to_bytes()?;
    wal.sync_through(wal.append(&seed)?)?;
    let bytes = wal.resident_prefix()?;
    #[cfg(test)]
    tests::checkpoint::stage("segment");
    validate_map(&state)?;
    publish(&wal, &state, &bytes, bytes.len(), &mut arena, build)?;
    discard(store, current)?;
    #[cfg(test)]
    tests::checkpoint::stage("retired");
    Ok(state.cut)
}

fn discard(store: &StoreDirectory, epoch: u32) -> Result<(), ResidentError> {
    let dir = store.directory();
    let wal_dir = dir.join(WAL_DIRECTORY_NAME);
    for path in [
        segment_path(&wal_dir, u64::from(epoch)),
        undo_store::epoch_path(dir, epoch),
    ] {
        match fs::remove_file(path) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
    }
    durable_fs::fsync_dir(&wal_dir)?;
    durable_fs::fsync_dir(dir)?;
    Ok(())
}

impl Replay {
    // A losing head may be smaller than its predecessor. Keep the original
    // leaf shape and copy only its first surviving image into the new undo
    // namespace. A frozen head needs no predecessor once all leases are gone.
    fn detach_history(&mut self, undo: &UndoStore) -> Result<Vec<MvccRecord>, ResidentError> {
        let mut links = Vec::new();
        for (key, image) in &mut self.pages {
            let rewritten = BTreeObject::rewrite_resident(key.page(), &image.bytes, |record| {
                let Some(id) = record.undo_head() else {
                    return Ok(None);
                };
                let head = if let RecordOwner::Aborted(owner) = record.owner() {
                    links.push((id, owner));
                    Some(VersionId::new(links.len() as u64))
                } else {
                    None
                };
                Ok(Some(record.with_undo_head(head)))
            })?;
            if let Some(bytes) = rewritten {
                image.bytes = bytes;
            }
            // Even unchanged images carry dependencies from the old epoch.
            image.location = None;
        }
        if links.len() > BASE_UNDO {
            return Err(Invalid("too many resident rollback images"));
        }
        let mut retained = Vec::with_capacity(links.len());
        for (id, owner) in links {
            let record = undo.get(id)?;
            if !matches!(record.owner(), RecordOwner::Frozen(csn) if csn <= self.cut)
                || !record
                    .install_identity()
                    .is_some_and(|identity| identity.txn_id() < owner)
            {
                return Err(Invalid("invalid retained rollback image"));
            }
            retained.push(record.with_undo_head(None));
        }
        self.undo = retained.len() as u64;
        Ok(retained)
    }
}
