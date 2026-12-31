//! Each installation binds a directory and changed physical pages, including
//! those of losers. A separate outcome binds the installation digest. Owners
//! are contiguous across installations; CSNs advance only for commits.

mod checkpoint;
use super::*;
use crate::vnext::segment_log::SegmentReader;
use ResidentError::Invalid;
pub(super) use checkpoint::{checkpoint, initialize, open_epoch, reclaim, recycle};
use std::borrow::Borrow;
use std::collections::BTreeMap;
use undo_store::UndoDigest;

// One WAL segment per epoch. Only a published checkpoint switches epochs.
// The epoch seed carries a rollback count and digest. An installation
// names an undo watermark and digest, directory count and changed pages. Commit,
// cancellation and recovery sealing use the same fixed-width outcome.
const FRAME: u64 = crate::vnext::log::MIN_RECORD_BYTES as u64;
const HEADER_BYTES: usize = Layout::Standard.magic().len() + 16;
const INSTALL_HEADER: u64 = FRAME + 8 + HEADER_BYTES as u64;
pub(super) const OUTCOME: u64 = FRAME + 8 + 8 + 4;
const SEED_BYTES: u64 = INSTALL_HEADER + 8 + 32;
const _: () = assert!(Layout::Standard.wal_bytes() <= Lsn::MAX_OFFSET);

// One existing leaf per effect. Each split adds a sibling and may
// rewrite one parent. A new object root or promoted root also consumes
// a page. Nothing frees page IDs within an epoch, even on abort, so
// charge structural work against free pages only once across all slots.
// An immutable overflow chunk consumes one of these IDs and never
// rewrites a parent, so it fits the same bound.
const fn image_bound(effects: usize, allocated: usize) -> usize {
    effects + 2 * allocated
}

impl Layout {
    const fn wal_image_bytes(self) -> u64 {
        16 + self.page_bytes() as u64
    }

    pub(super) const fn install_bytes(self, pages: usize) -> u64 {
        INSTALL_HEADER + 16 + 32 + OBJECTS as u64 * 32 + pages as u64 * self.wal_image_bytes()
    }

    pub(super) const fn max_frame(self) -> u64 {
        self.install_bytes(FRAMES)
    }

    pub(super) const fn wal_bytes(self) -> u64 {
        crate::vnext::segment_log::WAL_HEADER_BYTES as u64
            + SEED_BYTES
            + self.growth(MAX_INSTALLS, FRAMES)
    }

    pub(super) const fn growth(self, slots: u64, free_pages: usize) -> u64 {
        let images = image_bound(slots as usize * MAX_WRITES, free_pages) as u64;
        let all = slots * FRAMES as u64;
        let pages = if images < all { images } else { all };
        slots * (self.install_bytes(0) + OUTCOME) + pages * self.wal_image_bytes()
    }

    fn header(self, store: StoreIncarnation) -> Vec<u8> {
        [self.magic().as_slice(), store.as_bytes()].concat()
    }
}

// Bind the seed to the exact remapped rollback images. An abandoned
// attempt can have the same epoch and valid frames but different bytes.
pub(super) fn seed_record(
    layout: Layout,
    store: StoreIncarnation,
    start_owner: u64,
    count: u64,
    digest: UndoDigest,
) -> LogRecord {
    let mut images = layout.header(store);
    images.extend_from_slice(&count.to_le_bytes());
    images.extend_from_slice(&digest.0);
    LogRecord::ResidentInstall {
        owner: TxnId::new(start_owner),
        images,
    }
}

pub(super) fn capture(
    db: &Core,
    writer: &mut Writer,
    before: usize,
    effects: usize,
    chunks: usize,
) -> Result<Vec<u8>, OrderedCommitError> {
    let mut out = db.layout.header(db.undo.store());
    let objects = || db.objects.iter().filter_map(OnceLock::get);
    let (undo, digest) = db.undo.resident_prefix()?;
    out.extend_from_slice(&undo.to_le_bytes());
    out.extend_from_slice(&digest.0);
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
    // Work follows logical keys, not the lifetime of a frame. A spill
    // and reload between installation and capture cannot erase a delta.
    let after = db.buffer.capture_keys(&mut writer.changed)?;
    // Do not let a new chunk hide an unrelated tree rewrite: replay
    // charges structural growth to tree allocations alone.
    let trees = writer
        .changed
        .partition_point(|key| !overflow::is_chunk(*key));
    let versions = &writer.changed[trees..];
    if versions.len() != chunks
        || versions
            .iter()
            .any(|&key| overflow::identity(key).txn_id().get() != writer.last_owner)
        || after < before + chunks
        || trees == 0
        || trees > image_bound(effects, after - before - chunks)
    {
        // An installer invariant failed after shared mutation. The group
        // must fence rather than attempt an append outside its grant.
        return Err(OrderedCommitError::Fenced);
    }
    for &key in &writer.changed {
        let guard = db.buffer.pin(key)?;
        out.extend_from_slice(&key.object().get().to_le_bytes());
        out.extend_from_slice(&key.page().get().to_le_bytes());
        out.extend_from_slice(guard.read()?.as_ref());
    }
    Ok(out)
}

// Replay replaces the entire entry on a WAL edit, dropping the old
// placement even when later outcome resolution changes the bytes again.
struct Image {
    bytes: Vec<u8>,
    location: Option<ImageLocation>,
}

// Only a complete graph traversal can authorize exclusive tail repair.
// Carry the checked directory through to assembly rather than walking twice.
pub(super) struct ValidatedReplay {
    replay: Replay,
    objects: Directory,
}

#[derive(Default)]
pub(super) struct Replay {
    pub(super) layout: Layout,
    pub(super) cut: CommitSeq,
    undo: u64,
    pub(super) undo_digest: UndoDigest,
    objects: BTreeMap<StorageObjectId, (u64, ObjectMetadata)>,
    start_undo: u64,
    pub(super) start_owner: u64,
    pub(super) last_owner: u64,
    pub(super) seal: Option<LogRecord>,
    pages: BTreeMap<PageKey, Image>,
}

fn undo_anchor(input: &mut &[u8]) -> Result<UndoDigest, ResidentError> {
    Ok(UndoDigest(
        input
            .split_off(..32)
            .and_then(|b| b.try_into().ok())
            .ok_or(Invalid("short undo anchor"))?,
    ))
}

fn number(input: &mut &[u8]) -> Result<u64, ResidentError> {
    Ok(u64::from_le_bytes(
        input
            .split_off(..8)
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or(Invalid("short field"))?,
    ))
}

// Startup scans undo before replay has the pages and owner boundaries
// needed to validate the suffix. Keep only those checks, not inline values.
#[derive(Clone, Copy)]
struct UndoCheck {
    digest: UndoDigest,
    owner: RecordOwner,
    identity: Option<InstallIdentity>,
    overflow: Option<u32>,
}

impl UndoCheck {
    fn new(record: &MvccRecord, digest: UndoDigest) -> Self {
        Self {
            digest,
            owner: record.owner(),
            identity: record.install_identity(),
            overflow: match record.value() {
                MvccValue::Overflow(checksum) => Some(*checksum),
                _ => None,
            },
        }
    }
}

struct History<U> {
    undo: U,
    covered: u64,
    suffix: Vec<UndoCheck>,
}

impl<U: Borrow<UndoStore>> History<U> {
    // Live maintenance scans only through the map, so it must read the
    // suffix from the file and check it against the live index.
    fn check(&self, version: VersionId) -> Result<UndoCheck, UndoStoreError> {
        if !self.suffix.is_empty() {
            let index = (version.get() - self.covered - 1) as usize;
            return self
                .suffix
                .get(index)
                .copied()
                .ok_or(UndoStoreError::MissingVersion(version));
        }
        let (record, digest) = self.undo.borrow().read_indexed(version)?;
        Ok(UndoCheck::new(&record, digest))
    }
}

impl Replay {
    // Pairs are adjacent. At a temporary boundary pin a crossing
    // installation from its first byte; only startup can declare a loser.
    fn advance(
        &mut self,
        wal: &mut SegmentReader,
        mut offset: usize,
        mut crossing: Option<LogRecord>,
        history: &History<impl Borrow<UndoStore>>,
        terminal: bool,
    ) -> Result<usize, ResidentError> {
        let expected = self.layout.header(history.undo.borrow().store());
        while offset < wal.end() {
            let start = offset;
            // Apply the exact crossing frame checked against the anchor.
            let install = match crossing.take() {
                Some(record) => record,
                None => {
                    let Some(record) = wal.suffix_record()? else {
                        break;
                    };
                    record
                }
            };
            offset = wal.position();
            let LogRecord::ResidentInstall { owner, images } = install else {
                return Err(Invalid("expected resident installation"));
            };
            if owner.get() != self.last_owner + 1 || owner.get() > self.start_owner + MAX_INSTALLS {
                return Err(Invalid("noncontiguous installation history"));
            }
            let input = images
                .strip_prefix(expected.as_slice())
                .ok_or(Invalid("wrong store or format"))?;
            let digest = crc32c::crc32c(&images);
            if offset == wal.end() && !terminal {
                return Ok(start);
            }
            self.last_owner = owner.get();
            let outcome = if offset == wal.end() {
                None
            } else {
                wal.suffix_record()?
            };
            let Some(outcome) = outcome else {
                self.seal = Some(LogRecord::ResidentOutcome {
                    owner,
                    commit: None,
                    digest,
                });
                self.apply(owner, None, input, history)?;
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
            offset = wal.position();
            if actual != owner || actual_digest != digest {
                return Err(Invalid("outcome does not match installation"));
            }
            if commit.is_some_and(|csn| csn.get() != self.cut.get() + 1) {
                return Err(Invalid("noncontiguous decision history"));
            }
            self.apply(owner, commit, input, history)?;
            if let Some(csn) = commit {
                self.cut = csn;
            }
        }
        Ok(offset)
    }

    fn check_tail(&self, undo: &UndoStore) -> Result<(), ResidentError> {
        // Follower undo starts only after the leader installation was
        // appended. It may precede the leader outcome, even on a seal retry.
        // At most one batch can extend past the last complete installation.
        let spare = if self.last_owner < self.start_owner + MAX_INSTALLS {
            MAX_WRITES as u64
        } else {
            0
        };
        if undo.durable_version().map_or(0, VersionId::get) > self.undo + spare {
            return Err(Invalid("unexpected resident undo tail"));
        }
        Ok(())
    }

    fn apply(
        &mut self,
        owner: TxnId,
        commit: Option<CommitSeq>,
        mut input: &[u8],
        history: &History<impl Borrow<UndoStore>>,
    ) -> Result<(), ResidentError> {
        let undo = number(&mut input)?;
        let expected = undo_anchor(&mut input)?;
        let count = number(&mut input)?;
        if !(self.undo..=self.undo + MAX_WRITES as u64).contains(&undo)
            || !(1..=OBJECTS as u64).contains(&count)
        {
            return Err(Invalid("invalid recovery bounds"));
        }
        let durable = history.undo.borrow().durable_version();
        if undo > durable.map_or(0, VersionId::get) {
            return Err(Invalid("missing installation undo"));
        }
        // Every predecessor must already be independent of the live table.
        for version in self.undo + 1..=undo {
            let check = history.check(VersionId::new(version))?;
            self.undo_digest = check.digest;
            if let Some(checksum) = check.overflow {
                self.check_overflow(check.identity, checksum, |_| true)?;
            }
            if !matches!(check.owner, RecordOwner::Frozen(csn) if csn <= self.cut)
                || !check.identity.is_some_and(|id| id.txn_id() < owner)
            {
                return Err(Invalid("invalid resident history owner"));
            }
        }
        if self.undo_digest != expected {
            return Err(Invalid("installation undo mismatch"));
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
        // Tree pages precede sparse version pages. Each newly logged
        // version page consumes an additional logical page, never a rewrite.
        let previous_chunks = self.chunks().count();
        let trees = total as usize;
        let allocated = trees
            .checked_sub(self.pages.len() - previous_chunks)
            .ok_or(Invalid("resident tree page count regressed"))?;
        let mut tree_images = 0;
        let mut added = 0;
        let mut last = None;
        let mut references = Vec::new();
        while !input.is_empty() {
            let id = StorageObjectId::new(number(&mut input)?);
            let page = PageId::new(number(&mut input)?);
            let key = PageKey::new(id, page);
            if last >= Some(key) {
                return Err(Invalid("unordered page images"));
            }
            let bytes = input
                .split_off(..self.layout.page_bytes())
                .ok_or(Invalid("short image"))?;
            let resolved = if overflow::is_chunk(key) {
                added += 1;
                if trees + previous_chunks + added > FRAMES {
                    return Err(Invalid("invalid version page count"));
                }
                if overflow::identity(key).txn_id() != owner {
                    return Err(Invalid("foreign version page"));
                }
                None
            } else {
                tree_images += 1;
                if tree_images > image_bound(MAX_WRITES, allocated) {
                    return Err(Invalid("installation exceeds structural WAL bound"));
                }
                let (_, meta) = self
                    .objects
                    .get(&id)
                    .ok_or(Invalid("unknown page object"))?;
                if page >= meta.next_page() {
                    return Err(Invalid("out-of-range page"));
                }
                BTreeObject::resolve_resident(page, bytes, owner, commit, self.cut, |record| {
                    if matches!(record.value(), MvccValue::Overflow(_)) {
                        references.push(record.clone());
                    }
                })?
            };
            self.pages.insert(
                key,
                Image {
                    bytes: resolved.unwrap_or_else(|| bytes.to_vec()),
                    location: None,
                },
            );
            last = Some(key);
        }
        let mut required = std::collections::HashSet::new();
        for record in &references {
            self.check_value(record, |key| required.insert(key))?;
        }
        if required.len() != added {
            return Err(Invalid("unclaimed version pages"));
        }
        if tree_images == 0 || self.pages.len() != trees + previous_chunks + added {
            return Err(Invalid("incomplete page set"));
        }
        self.undo = undo;
        Ok(())
    }

    fn chunks(&self) -> impl Iterator<Item = (&PageKey, &Image)> {
        self.pages
            .iter()
            .rev()
            .take_while(|(key, _)| overflow::is_chunk(**key))
    }

    fn check_value(
        &self,
        record: &MvccRecord,
        visit: impl FnMut(PageKey) -> bool,
    ) -> Result<(), ResidentError> {
        if let MvccValue::Overflow(checksum) = record.value() {
            self.check_overflow(record.install_identity(), *checksum, visit)?;
        }
        Ok(())
    }

    fn check_overflow(
        &self,
        identity: Option<InstallIdentity>,
        checksum: u32,
        mut visit: impl FnMut(PageKey) -> bool,
    ) -> Result<(), ResidentError> {
        overflow::decode(self.layout.page_bytes(), identity, checksum, |key, out| {
            let bad = OrderedMvccReadError::InvalidOverflow;
            if !visit(key) {
                return Err(bad);
            }
            let image = self.pages.get(&key).ok_or(bad)?;
            out.extend_from_slice(&image.bytes);
            Ok(())
        })?;
        Ok(())
    }

    pub(super) fn free_pages(&self) -> usize {
        FRAMES - self.pages.len()
    }

    // Validate against the replay map itself. Checkpoint selection and
    // repacking need no temporary frame pool or second copy of the images.
    fn validate_map(&self) -> Result<Directory, ResidentError> {
        if self.pages.len() > FRAMES
            || self
                .pages
                .values()
                .any(|image| image.bytes.len() != self.layout.page_bytes())
        {
            return Err(Invalid("invalid resident page map"));
        }
        let objects: Directory = std::array::from_fn(|_| OnceLock::new());
        for (&id, &(creator, meta)) in &self.objects {
            let tree = BTreeObject::open(descriptor(id), meta.root(), meta.next_page())?;
            let created = (creator != 0).then_some(CommitSeq::new(creator));
            tree.validate_resident(
                |page| {
                    self.pages
                        .get(&PageKey::new(id, page))
                        .map(|image| image.bytes.as_slice())
                },
                created,
                self.cut,
                self.last_owner,
                self.undo,
                |record| self.check_value(record, |_| true).is_ok(),
            )?;
            objects[slot(id)?]
                .set(Object {
                    creator: AtomicU64::new(creator),
                    tree,
                })
                .map_err(|_| Invalid("duplicate object"))?;
        }
        Ok(objects)
    }

    fn validate(self) -> Result<ValidatedReplay, ResidentError> {
        let objects = self.validate_map()?;
        Ok(ValidatedReplay {
            replay: self,
            objects,
        })
    }
}

impl ValidatedReplay {
    pub(super) fn replay(&self) -> &Replay {
        &self.replay
    }

    pub(super) fn install(
        self,
        buffer: &BufferPool,
    ) -> Result<(Directory, u64, Option<LogRecord>), ResidentError> {
        for (key, image) in self.replay.pages {
            buffer.create_image(key, std::borrow::Cow::Owned(image.bytes))?;
        }
        Ok((self.objects, self.replay.undo, self.replay.seal))
    }
}
