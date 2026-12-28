//! Each decision contains a complete object directory and the final images
//! of pages changed since the previous decision. The contiguous CSN is the
//! delta's predecessor check. Page IDs are dense and never recycled here.

use super::*;
use ResidentError::Invalid;
use std::collections::BTreeMap;

// Fixed format: authoritative v4 inline trees, 512-byte pages, no reuse.
// Even the largest legal history fits segment zero; rotation is not recovery.
const FORMAT: &[u8] = b"RDB1";
const MAX_FRAME: u64 = 64 + OBJECTS as u64 * 32 + FRAMES as u64 * (16 + PAGE_BYTES as u64);
const _: () = assert!(
    (MAX_COMMITS + 1) * MAX_FRAME + (crate::vnext::segment_log::WAL_HEADER_BYTES as u64)
        < CONFIG.segment_bytes
);

fn header(store: StoreIncarnation) -> Vec<u8> {
    [FORMAT, store.as_bytes()].concat()
}

pub(super) fn base(store: StoreIncarnation) -> LogRecord {
    LogRecord::Resident {
        csn: CommitSeq::new(0),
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
            obj.created.get(),
            meta.root().get(),
            meta.next_page().get(),
        ] {
            out.extend_from_slice(&field.to_le_bytes());
        }
    }
    // The writer grant spans capture through publication. Version tracking
    // can advance here because any failed decision fences this entire open.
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
    objects: BTreeMap<StorageObjectId, (CommitSeq, ObjectMetadata)>,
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
        for (lsn, record) in records {
            let LogRecord::Resident { csn, images } = record else {
                return Err(Invalid("mixed WAL formats"));
            };
            if lsn.segment() != 0 || csn.get() != state.cut.get() + 1 || csn.get() > MAX_COMMITS {
                return Err(Invalid("noncontiguous decision history"));
            }
            let input = images
                .strip_prefix(expected.as_slice())
                .ok_or(Invalid("wrong store or format"))?;
            state.apply(csn, input)?;
            end = lsn;
        }
        if state.undo > undo.durable_version().map_or(0, VersionId::get) {
            return Err(Invalid("missing committed undo"));
        }
        wal.sync_through(end)?;
        Ok(state)
    }

    fn apply(&mut self, csn: CommitSeq, mut input: &[u8]) -> Result<(), ResidentError> {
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
            let created = CommitSeq::new(number(&mut input)?);
            let root = PageId::new(number(&mut input)?);
            let next = PageId::new(number(&mut input)?);
            if id <= previous || slot(id).is_err() || root >= next || next.get() > FRAMES as u64 {
                return Err(Invalid("invalid object directory"));
            }
            previous = id;
            total += next.get();
            match self
                .objects
                .insert(id, (created, ObjectMetadata::new(root, next)))
            {
                None if created == csn => (),
                Some((old, meta)) if old == created && next >= meta.next_page() => (),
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
        self.cut = csn;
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
        for (id, (created, meta)) in self.objects {
            let tree = BTreeObject::open(descriptor(id), meta.root(), meta.next_page())?;
            tree.validate_resident(buffer, created, self.cut, self.undo)?;
            objects[slot(id)?]
                .set(Object { created, tree })
                .map_err(|_| Invalid("duplicate object"))?;
        }
        Ok(self.undo)
    }
}
