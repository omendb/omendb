//! Each installation binds a directory and changed physical pages, including
//! those of losers. A separate outcome binds the installation digest. Owners
//! are contiguous across installations; CSNs advance only for commits.

use super::*;
use ResidentError::Invalid;
use std::collections::BTreeMap;

// Fixed format: authoritative v4 inline trees, 512-byte pages, no reuse.
// Even the largest legal history fits segment zero; rotation is not recovery.
const FORMAT: &[u8] = b"RDB3";
// The empty base has an owner, format and store ID. A full installation
// also names an undo watermark, directory count and every page. Commit,
// cancellation and recovery sealing use the same fixed-width outcome.
const FRAME: u64 = crate::vnext::log::MIN_RECORD_BYTES as u64;
const BASE: u64 = FRAME + 8 + FORMAT.len() as u64 + 16;
pub(super) const OUTCOME: u64 = FRAME + 8 + 8 + 4;
pub(super) const INSTALL: u64 =
    BASE + 16 + OBJECTS as u64 * 32 + FRAMES as u64 * (16 + PAGE_BYTES as u64);
pub(super) const WAL_BYTES: u64 =
    crate::vnext::segment_log::WAL_HEADER_BYTES as u64 + BASE + MAX_INSTALLS * (INSTALL + OUTCOME);

fn header(store: StoreIncarnation) -> Vec<u8> {
    [FORMAT, store.as_bytes()].concat()
}

pub(super) fn base(store: StoreIncarnation) -> LogRecord {
    LogRecord::ResidentInstall {
        owner: TxnId::new(0),
        images: header(store),
    }
}

pub(super) fn capture(db: &Core, writer: &mut Writer) -> Result<Vec<u8>, OrderedCommitError> {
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
            if writer.versions.insert(key, version) != Some(version) {
                writer.changed.push(key);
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
    objects: BTreeMap<StorageObjectId, (u64, ObjectMetadata)>,
    pub(super) last_owner: u64,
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
        let mut records = wal.resident_records()?;
        let (mut end, first) = records
            .next()
            .transpose()?
            .ok_or(Invalid("missing empty base"))?;
        if end.segment() != 0 || first != base(wal.store()) {
            return Err(Invalid("wrong base or format"));
        }
        let mut state = Self::default();
        let expected = header(wal.store());
        while let Some((lsn, record)) = records.next().transpose()? {
            let LogRecord::ResidentInstall { owner, images } = record else {
                return Err(Invalid("expected resident installation"));
            };
            if lsn.segment() != 0
                || owner.get() != state.last_owner + 1
                || owner.get() > MAX_INSTALLS
            {
                return Err(Invalid("noncontiguous installation history"));
            }
            let input = images
                .strip_prefix(expected.as_slice())
                .ok_or(Invalid("wrong store or format"))?;
            state.last_owner = owner.get();
            let digest = crc32c::crc32c(&images);
            let Some((outcome_lsn, outcome)) = records.next().transpose()? else {
                // Only the terminal installation can lack its outcome. Seal
                // it as a loser after graph validation, before admitting writes.
                state.seal = Some(LogRecord::ResidentOutcome {
                    owner,
                    commit: None,
                    digest,
                });
                state.apply(owner, None, input, undo)?;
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
            if commit.is_some_and(|csn| csn.get() != state.cut.get() + 1) {
                return Err(Invalid("noncontiguous decision history"));
            }
            state.apply(owner, commit, input, undo)?;
            if let Some(csn) = commit {
                state.cut = csn;
            }
            end = outcome_lsn;
        }
        // Follower undo starts only after the leader installation was
        // appended. It may precede the leader outcome, even on a seal retry.
        // At most one batch can extend past the last complete installation.
        let spare = if state.last_owner < MAX_INSTALLS {
            MAX_WRITES as u64
        } else {
            0
        };
        if undo.durable_version().map_or(0, VersionId::get) > state.undo + spare {
            return Err(Invalid("unexpected resident undo tail"));
        }
        wal.sync_through(end)?;
        Ok(state)
    }

    fn apply(
        &mut self,
        owner: TxnId,
        commit: Option<CommitSeq>,
        mut input: &[u8],
        history: &UndoStore,
    ) -> Result<(), ResidentError> {
        let undo = number(&mut input)?;
        let count = number(&mut input)?;
        if !(self.undo..=self.undo + MAX_WRITES as u64).contains(&undo)
            || !(1..=OBJECTS as u64).contains(&count)
        {
            return Err(Invalid("invalid recovery bounds"));
        }
        if undo > history.durable_version().map_or(0, VersionId::get) {
            return Err(Invalid("missing installation undo"));
        }
        // Every predecessor must already be independent of the live table.
        for version in self.undo + 1..=undo {
            let record = history.get(VersionId::new(version))?;
            if !matches!(record.owner(), RecordOwner::Frozen(csn) if csn <= self.cut)
                || !record
                    .install_identity()
                    .is_some_and(|id| id.txn_id() < owner)
            {
                return Err(Invalid("invalid resident history owner"));
            }
        }
        let mut total = 0;
        let mut previous = StorageObjectId::new(0);
        for _ in 0..count {
            let id = StorageObjectId::new(number(&mut input)?);
            let creator = number(&mut input)?;
            let root = PageId::new(number(&mut input)?);
            let next = PageId::new(number(&mut input)?);
            if id <= previous || slot(id).is_err() || root >= next || next.get() > FRAMES as u64 {
                return Err(Invalid("invalid object directory"));
            }
            previous = id;
            total += next.get();
            let pending = creator == (PENDING | owner.get());
            match self.objects.get(&id) {
                None if pending => {}
                Some((old, meta))
                    if next >= meta.next_page() && (creator == *old || (*old == 0 && pending)) => {}
                _ => return Err(Invalid("object identity or allocation regressed")),
            }
            let created = if pending {
                commit.map_or(0, CommitSeq::get)
            } else {
                creator
            };
            self.objects
                .insert(id, (created, ObjectMetadata::new(root, next)));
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
            let resolved = BTreeObject::resolve_resident(page, bytes, owner, commit, self.cut)?;
            self.pages
                .insert(key, resolved.unwrap_or_else(|| bytes.to_vec()));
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
            let created = (creator != 0).then_some(CommitSeq::new(creator));
            tree.validate_resident(buffer, created, self.cut, self.undo)?;
            objects[slot(id)?]
                .set(Object {
                    creator: AtomicU64::new(creator),
                    tree,
                })
                .map_err(|_| Invalid("duplicate object"))?;
        }
        Ok(self.undo)
    }
}
