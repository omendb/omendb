//! Each installation binds a directory and changed physical pages, including
//! those of losers. A separate outcome binds the installation digest. Owners
//! are contiguous across installations; CSNs advance only for commits.

use super::*;
use ResidentError::Invalid;
use std::collections::BTreeMap;

// Fixed format: authoritative v4 inline trees, 512-byte pages, no reuse.
// Even the largest legal history fits segment zero; rotation is not recovery.
const FORMAT: &[u8] = b"RDB2";
const MAX_PAIR: u64 = 64 + 36 + OBJECTS as u64 * 32 + FRAMES as u64 * (16 + PAGE_BYTES as u64);
const _: () = assert!(
    (MAX_INSTALLS + 1) * MAX_PAIR + (crate::vnext::segment_log::WAL_HEADER_BYTES as u64)
        < CONFIG.segment_bytes
);

fn header(store: StoreIncarnation) -> Vec<u8> {
    [FORMAT, store.as_bytes()].concat()
}

pub(super) fn base(store: StoreIncarnation) -> LogRecord {
    LogRecord::ResidentInstall {
        owner: TxnId::new(0),
        images: header(store),
    }
}

pub(super) fn capture(
    db: &ResidentDatabase,
    versions: &mut Versions,
) -> Result<Vec<u8>, OrderedCommitError> {
    let mut out = header(db.undo.store());
    let objects = || db.objects.iter().filter_map(OnceLock::get);
    let undo = db.undo.durable_version().map_or(0, VersionId::get);
    out.extend_from_slice(&undo.to_le_bytes());
    out.extend_from_slice(&(objects().count() as u64).to_le_bytes());
    for obj in objects() {
        let meta = obj.tree.metadata();
        for field in [
            obj.tree.descriptor().id().get(),
            obj.creator.load(Ordering::Acquire),
            meta.root().get(),
            meta.next_page().get(),
        ] {
            out.extend_from_slice(&field.to_le_bytes());
        }
    }
    // Both terminal outcomes retain these images. An uncertain append
    // fences this open before the next caller can use the version cache.
    for obj in objects() {
        let id = obj.tree.descriptor().id();
        for page in 0..obj.tree.metadata().next_page().get() {
            let key = PageKey::new(id, PageId::new(page));
            let guard = db.buffer.pin(key)?;
            let version = guard.stable_version()?;
            if versions.insert(key, version) != Some(version) {
                out.extend_from_slice(&id.get().to_le_bytes());
                out.extend_from_slice(&page.to_le_bytes());
                out.extend_from_slice(guard.read()?.as_ref());
            }
        }
    }
    Ok(out)
}

#[derive(Default)]
pub(super) struct Replay {
    pub(super) cut: CommitSeq,
    undo: u64,
    objects: BTreeMap<StorageObjectId, (TxnId, ObjectMetadata)>,
    outcomes: Vec<Option<CommitSeq>>,
    pub(super) seal: Option<LogRecord>,
    pages: BTreeMap<PageKey, Vec<u8>>,
}

fn number(input: &mut &[u8]) -> Result<u64, ResidentError> {
    Ok(u64::from_le_bytes(
        input
            .split_off(..8)
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or(Invalid("short field"))?,
    ))
}

impl Replay {
    pub(super) fn read(
        wal: &SegmentedFileLogDevice,
        undo: &UndoStore,
    ) -> Result<Self, ResidentError> {
        let mut records = wal.recover_records()?.into_iter();
        let (mut end, first) = records.next().ok_or(Invalid("missing empty base"))?;
        if end.segment() != 0 || first != base(wal.store()) {
            return Err(Invalid("wrong base or format"));
        }
        let mut state = Self::default();
        let expected = header(wal.store());
        while let Some((lsn, record)) = records.next() {
            let LogRecord::ResidentInstall { owner, images } = record else {
                return Err(Invalid("expected resident installation"));
            };
            if lsn.segment() != 0
                || owner.get() != state.outcomes.len() as u64 + 1
                || owner.get() > MAX_INSTALLS
            {
                return Err(Invalid("noncontiguous installation history"));
            }
            let input = images
                .strip_prefix(expected.as_slice())
                .ok_or(Invalid("wrong store or format"))?;
            state.apply(owner, input)?;
            let digest = crc32c::crc32c(&images);
            let Some((outcome_lsn, outcome)) = records.next() else {
                // Only the terminal installation can lack its outcome. Seal
                // it as a loser after graph validation, before admitting writes.
                state.seal = Some(LogRecord::ResidentOutcome {
                    owner,
                    commit: None,
                    digest,
                });
                state.outcomes.push(None);
                end = lsn;
                break;
            };
            let LogRecord::ResidentOutcome {
                owner: actual,
                commit,
                digest: actual_digest,
            } = outcome
            else {
                return Err(Invalid("missing interior outcome"));
            };
            if outcome_lsn.segment() != 0 || actual != owner || actual_digest != digest {
                return Err(Invalid("outcome does not match installation"));
            }
            if let Some(csn) = commit {
                if csn.get() != state.cut.get() + 1 {
                    return Err(Invalid("noncontiguous decision history"));
                }
                state.cut = csn;
            }
            state.outcomes.push(commit);
            end = outcome_lsn;
        }
        if state.undo > undo.durable_version().map_or(0, VersionId::get) {
            return Err(Invalid("missing installation undo"));
        }
        wal.sync_through(end)?;
        Ok(state)
    }

    pub(super) fn restore_owners(
        &self,
        statuses: &TransactionStatusTable,
    ) -> Result<u64, ResidentError> {
        for (index, outcome) in self.outcomes.iter().enumerate() {
            let owner = TxnId::new(index as u64 + 1);
            match outcome {
                Some(csn) => statuses.recover_committed(owner, *csn)?,
                None => statuses.recover_aborted(owner)?,
            }
        }
        Ok(self.outcomes.len() as u64)
    }

    fn apply(&mut self, owner: TxnId, mut input: &[u8]) -> Result<(), ResidentError> {
        let undo = number(&mut input)?;
        let count = number(&mut input)?;
        if !(self.undo..=self.undo + MAX_WRITES as u64).contains(&undo)
            || !(1..=OBJECTS as u64).contains(&count)
        {
            return Err(Invalid("invalid recovery bounds"));
        }
        let mut total = 0;
        let mut previous = StorageObjectId::new(0);
        for _ in 0..count {
            let id = StorageObjectId::new(number(&mut input)?);
            let creator = TxnId::new(number(&mut input)?);
            let root = PageId::new(number(&mut input)?);
            let next = PageId::new(number(&mut input)?);
            if id <= previous || slot(id).is_err() || root >= next || next.get() > FRAMES as u64 {
                return Err(Invalid("invalid object directory"));
            }
            previous = id;
            total += next.get();
            match self
                .objects
                .insert(id, (creator, ObjectMetadata::new(root, next)))
            {
                None if creator == owner => {}
                Some((old, meta))
                    if next >= meta.next_page()
                        && (creator == old
                            || (creator == owner
                                && self.outcomes[old.get() as usize - 1].is_none())) => {}
                _ => return Err(Invalid("object identity or allocation regressed")),
            }
        }
        if self.objects.len() as u64 != count || total > FRAMES as u64 || input.is_empty() {
            return Err(Invalid("missing object or invalid page count"));
        }
        let mut last = None;
        while !input.is_empty() {
            let id = StorageObjectId::new(number(&mut input)?);
            let page = PageId::new(number(&mut input)?);
            let key = PageKey::new(id, page);
            let (_, meta) = self
                .objects
                .get(&id)
                .ok_or(Invalid("unknown page object"))?;
            if page >= meta.next_page() || last >= Some(key) {
                return Err(Invalid("duplicate or out-of-range page"));
            }
            let bytes = input
                .split_off(..PAGE_BYTES)
                .ok_or(Invalid("short image"))?;
            self.pages.insert(key, bytes.to_vec());
            last = Some(key);
        }
        if self.pages.len() as u64 != total {
            return Err(Invalid("incomplete page set"));
        }
        self.undo = undo;
        Ok(())
    }

    pub(super) fn install(
        self,
        buffer: &BufferPool,
        objects: &Directory,
        versions: &mut Versions,
    ) -> Result<u64, ResidentError> {
        for (key, bytes) in self.pages {
            let guard = buffer.create_page(key, &bytes)?;
            versions.insert(key, guard.stable_version()?);
        }
        for (id, (creator, meta)) in self.objects {
            let tree = BTreeObject::open(descriptor(id), meta.root(), meta.next_page())?;
            tree.validate_resident(buffer, &self.outcomes, creator, self.undo)?;
            objects[slot(id)?]
                .set(Object {
                    creator: AtomicU64::new(creator.get()),
                    tree,
                })
                .map_err(|_| Invalid("duplicate object"))?;
        }
        Ok(self.undo)
    }
}
