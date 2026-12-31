pub(super) mod checkpoint;
mod group_flush;
mod layout;
pub(super) mod maintenance;
mod recycle;
pub(super) mod spill;
mod values;

use super::*;
use std::fs;
use std::process::{Command, exit};

// Concurrent child teardown can briefly keep a released OS lock alive.
// Never use this for the live-owner exclusion assertion or retry I/O errors.
fn after_release<T>(
    mut open: impl FnMut() -> Result<T, ResidentError>,
) -> Result<T, ResidentError> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match open() {
            Err(ResidentError::Store(StoreError::Busy)) if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            result => return result,
        }
    }
}

fn reopen(path: &Path) -> Result<ResidentDatabase, ResidentError> {
    after_release(|| ResidentDatabase::open(path))
}

fn reacquire(path: &Path) -> StoreDirectory {
    after_release(|| StoreDirectory::open(path, None).map_err(ResidentError::from)).unwrap()
}

const PAGE_BYTES: usize = Layout::Standard.page_bytes();
const CONFIG: SegmentedLogConfig = Layout::Standard.config();
const MAX_INLINE: usize = 954; // 955 inline bytes less the one-byte key.

fn tiny(path: &Path) -> Result<ResidentDatabase, ResidentError> {
    ResidentDatabase::create_layout(path, ResidentLimits::default(), Layout::Tiny)
}

const ROWS: StorageObjectId = StorageObjectId::new(1);
const INDEX: StorageObjectId = StorageObjectId::new(2);

fn put<'a>(object: StorageObjectId, key: &'a [u8], value: &'a [u8]) -> ResidentWrite<'a> {
    ResidentWrite {
        object,
        key,
        value: Some(value),
    }
}

fn seed(db: &ResidentDatabase) {
    let empty = db.snapshot();
    db.commit(&[put(ROWS, b"r", b"old"), put(INDEX, b"old", b"r")])
        .unwrap();
    assert_eq!(empty.created_at(ROWS).unwrap(), None);
    assert_eq!(empty.lookup(INDEX, b"old").unwrap(), None);
}

fn update(db: &ResidentDatabase) {
    let old = db.snapshot();
    db.commit(&[
        put(ROWS, b"r", b"new"),
        ResidentWrite {
            object: INDEX,
            key: b"old",
            value: None,
        },
        put(INDEX, b"new", b"r"),
    ])
    .unwrap();
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    assert_eq!(
        old.range(INDEX, b"", b"z").unwrap(),
        vec![(b"old".to_vec(), b"r".to_vec())]
    );
}

#[test]
fn split_images_restore_exact_allocation_and_continue_after_two_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    assert!(matches!(
        ResidentDatabase::open(dir.path()),
        Err(ResidentError::Store(StoreError::Busy))
    ));
    let keys: Vec<_> = (0u32..256).map(u32::to_be_bytes).collect();
    for chunk in keys.chunks(32) {
        let writes: Vec<_> = chunk.iter().map(|k| put(ROWS, k, &[42; 900])).collect();
        db.commit(&writes).unwrap();
    }
    let before = db.snapshot().object(ROWS).unwrap().unwrap().tree.metadata();
    assert!(before.next_page().get() > 32);
    let expected = db.snapshot().range(ROWS, &[], &[255]).unwrap();
    assert_eq!(expected.len(), keys.len());
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().object(ROWS).unwrap().unwrap().tree.metadata(),
        before
    );
    assert_eq!(db.snapshot().range(ROWS, &[], &[255]).unwrap(), expected);
    let pos = db
        .commit(&[
            put(INDEX, b"late", b"data"),
            put(ROWS, &keys[23], b"changed"),
        ])
        .unwrap();
    assert_eq!(pos.csn.get(), 9);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    let view = db.snapshot();
    assert_eq!(view.created_at(INDEX).unwrap(), Some(pos.csn));
    assert_eq!(
        view.lookup(ROWS, &keys[23]).unwrap(),
        Some(b"changed".to_vec())
    );
    assert_eq!(view.lookup(INDEX, b"late").unwrap(), Some(b"data".to_vec()));
    assert_eq!(view.range(ROWS, &[], &[255]).unwrap().len(), 256);
}

#[test]
fn file_sync_alone_never_publishes_a_new_row_or_index() {
    use std::sync::mpsc;
    use std::time::Duration;

    struct Pause {
        wal: Arc<SegmentedFileLogDevice>,
        synced: mpsc::Sender<()>,
        resume: Mutex<mpsc::Receiver<()>>,
    }
    impl ResidentLog for Pause {
        fn segment(&self) -> &SegmentedFileLogDevice {
            &self.wal
        }
        fn reserve(&self, append: u64) -> io::Result<()> {
            self.wal.reserve(append)
        }
    }
    impl LogDevice for Pause {
        fn append(&self, bytes: &[u8]) -> io::Result<Lsn> {
            self.wal.append(bytes)
        }
        fn sync_through(&self, lsn: Lsn) -> io::Result<()> {
            self.wal.sync_through(lsn)?;
            self.synced.send(()).unwrap();
            self.resume
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
            Ok(())
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    drop(db);

    let store = reacquire(dir.path());
    let (wal, undo, replay) = redo::open_epoch(&store, CommitSeq::new(0)).unwrap();
    let wal = Arc::new(wal);
    let (synced, wait) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let device = Pause {
        wal,
        synced,
        resume: Mutex::new(paused),
    };
    let db = ResidentDatabase::assemble(undo, Arc::new(device), replay, ResidentLimits::default())
        .unwrap();
    let check = |view: &ResidentSnapshot<'_>, value: &[u8]| {
        assert_eq!(view.lookup(ROWS, b"r").unwrap(), Some(value.to_vec()));
        assert_eq!(view.lookup(INDEX, value).unwrap(), Some(b"r".to_vec()));
        assert_eq!(
            view.range(ROWS, b"", b"z").unwrap(),
            vec![(b"r".to_vec(), value.to_vec())]
        );
        assert_eq!(
            view.range(INDEX, b"", b"z").unwrap(),
            vec![(value.to_vec(), b"r".to_vec())]
        );
    };
    let before = db.snapshot();
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| update(&db));
        wait.recv_timeout(Duration::from_secs(10)).unwrap();
        check(&db.snapshot(), b"old");
        // A stalled flush owns installation, not all preparation capacity.
        let cancel = Arc::new(AtomicBool::new(false));
        let batch = db.prepare(&[put(ROWS, b"x", b"later")], &cancel).unwrap();
        assert!(matches!(
            db.submit(batch, Some(&cancel)),
            Err(ResidentError::Busy)
        ));
        assert_eq!(db.preparing.load(Ordering::Acquire), 1);
        resume.send(()).unwrap();
        writer.join().unwrap();
    });
    check(&before, b"old");
    check(&db.snapshot(), b"new");
    drop(db);
    drop(store);
    let db = reopen(dir.path()).unwrap();
    check(&db.snapshot(), b"new");
}

#[test]
fn paused_private_batch_observes_intervening_creation_and_history() {
    use std::sync::mpsc;
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    let (ready, wait) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let db_ref = &db;
    std::thread::scope(|scope| {
        let pending = scope.spawn(move || {
            let cancel = Arc::new(AtomicBool::new(false));
            let mut value = b"new".to_vec();
            let batch = db_ref
                .prepare(
                    &[
                        put(ROWS, b"r", b"superseded"),
                        put(INDEX, b"new", b"r"),
                        ResidentWrite {
                            object: INDEX,
                            key: b"old",
                            value: None,
                        },
                        put(ROWS, b"r", &value),
                    ],
                    &cancel,
                )
                .unwrap();
            assert_eq!(batch.effects.len(), 3);
            value.fill(0);
            ready.send(()).unwrap();
            paused.recv_timeout(Duration::from_secs(10)).unwrap();
            db_ref.submit(batch, Some(&cancel)).unwrap()
        });
        wait.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(db.core.writer.try_lock().unwrap().last_owner, 0);
        assert_eq!(db.core.statuses.status(TxnId::new(1)).unwrap(), None);
        assert!(db.core.objects.iter().all(|slot| slot.get().is_none()));
        seed(&db);
        let old = db.snapshot();
        assert_eq!(old.cut().get(), 1);
        resume.send(()).unwrap();
        assert_eq!(pending.join().unwrap().csn.get(), 2);
        assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
        assert_eq!(
            old.range(INDEX, b"", b"z").unwrap(),
            vec![(b"old".to_vec(), b"r".to_vec())]
        );
    });
    assert_eq!(db.preparing.load(Ordering::Acquire), 0);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"new".to_vec())
    );
    drop(db);
    let db = reopen(dir.path()).unwrap();
    check_recovered_pair(&db, 2, false, false);
    for (object, key, ordinal) in [
        (ROWS, b"r".as_slice(), 3),
        (INDEX, b"new", 1),
        (INDEX, b"old", 2),
    ] {
        recovered_head(
            &db,
            object,
            key,
            RecordOwner::Frozen(CommitSeq::new(2)),
            InstallIdentity::new(TxnId::new(2), ordinal),
        );
    }
}

#[test]
fn private_credits_return_on_refusal_cancellation_and_unwind() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    let writes = [put(ROWS, b"r", b"ok")];
    let cancel = Arc::new(AtomicBool::new(false));
    let held = db.prepare(&writes, &cancel).unwrap();
    let second = db.prepare(&writes, &cancel).unwrap();
    assert!(matches!(db.commit(&writes), Err(ResidentError::Busy)));
    drop(second);
    assert!(matches!(
        db.commit(&[put(ROWS, &[1; 956], b""), put(ROWS, &[1; 956], b"ok")]),
        Err(ResidentError::Tree(BTreeError::EntryTooLarge))
    ));
    assert_eq!(db.preparing.load(Ordering::Acquire), 1);
    let pending = db.prepare(&writes, &cancel).unwrap();
    let result = std::panic::catch_unwind(move || {
        let _batch = pending;
        panic!("caller exited before installation");
    });
    assert!(result.is_err());
    assert_eq!(db.preparing.load(Ordering::Acquire), 1);
    cancel.store(true, Ordering::Release);
    assert!(matches!(
        db.submit(held, Some(&cancel)),
        Err(ResidentError::Cancelled)
    ));
    assert_eq!(db.preparing.load(Ordering::Acquire), 0);
    assert!(db.core.objects.iter().all(|slot| slot.get().is_none()));
    assert_eq!(db.core.writer.try_lock().unwrap().last_owner, 0);
    assert_eq!(db.commit(&writes).unwrap().csn.get(), 1);
}

#[test]
fn copied_head_pins_status_but_snapshot_does_not() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    let old = db.snapshot();
    let copies = old.protect().unwrap();
    let tree = &old.object(ROWS).unwrap().unwrap().tree;
    let head = || {
        let BTreeLookup::Found(bytes) = tree.lookup(&db.core.buffer, b"r").unwrap() else {
            panic!("missing row")
        };
        MvccRecord::from_bytes(&bytes).unwrap()
    };
    let copied = head();
    let owner = TxnId::new(1);
    assert_eq!(copied.owner(), RecordOwner::Transaction(owner));
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| update(&db));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while head().owner() == copied.owner() {
            assert!(std::time::Instant::now() < deadline, "head never frozen");
            std::thread::yield_now();
        }
        assert_eq!(head().owner(), RecordOwner::Frozen(old.cut()));
        assert_eq!(head().install_identity(), copied.install_identity());
        assert_eq!(
            db.core
                .statuses
                .visibility(copied.owner(), None, old.cut())
                .unwrap(),
            RecordVisibility::Visible
        );
        assert!(matches!(
            db.commit(&[put(ROWS, b"x", b"y")]),
            Err(ResidentError::Busy)
        ));
        drop(copies);
        writer.join().unwrap();
    });
    assert_eq!(db.core.statuses.status(owner).unwrap(), None);
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    assert_eq!(
        old.range(INDEX, b"", b"z").unwrap(),
        vec![(b"old".to_vec(), b"r".to_vec())]
    );
}

#[test]
fn one_live_status_covers_the_entire_installation_budget() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    db.commit(&[put(ROWS, b"r", &[1])]).unwrap();
    let old = db.snapshot();
    for n in 2..MAX_INSTALLS {
        db.commit(&[put(ROWS, b"r", &[n as u8])]).unwrap();
        assert_eq!(db.core.statuses.status(TxnId::new(n - 1)).unwrap(), None);
        assert_eq!(
            db.core.statuses.status(TxnId::new(n)).unwrap(),
            Some(TransactionStatus::Committed(CommitSeq::new(n)))
        );
    }
    assert_eq!(old.created_at(ROWS).unwrap(), Some(old.cut()));
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(vec![1]));
    assert_eq!(
        old.range(ROWS, b"", b"z").unwrap(),
        vec![(b"r".to_vec(), vec![1])]
    );
    drop(db);
    let db = reopen(dir.path()).unwrap();
    for n in 1..MAX_INSTALLS {
        assert_eq!(db.core.statuses.status(TxnId::new(n)).unwrap(), None);
    }
    let before = db.snapshot();
    let last = db.commit(&[put(ROWS, b"r", b"last")]).unwrap();
    assert_eq!(last.csn.get(), MAX_INSTALLS);
    assert!(matches!(
        db.commit(&[put(ROWS, b"r", b"refused")]),
        Err(ResidentError::RotationRequired)
    ));
    assert_eq!(
        before.lookup(ROWS, b"r").unwrap(),
        Some(vec![(MAX_INSTALLS - 1) as u8])
    );
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"last".to_vec())
    );
    assert_eq!(
        db.core.statuses.status(TxnId::new(MAX_INSTALLS)).unwrap(),
        None
    );
}

struct RefuseOnce {
    wal: SegmentedFileLogDevice,
    calls: AtomicUsize,
    expected: u64,
}
impl ResidentLog for RefuseOnce {
    fn segment(&self) -> &SegmentedFileLogDevice {
        &self.wal
    }
    fn reserve(&self, append: u64) -> io::Result<()> {
        assert_eq!(append, self.expected);
        match self.calls.fetch_add(1, Ordering::Relaxed) {
            0 => Err(io::ErrorKind::StorageFull.into()),
            1 => self.wal.reserve(append),
            _ => panic!("repeated WAL grant"),
        }
    }
}
impl LogDevice for RefuseOnce {
    fn append(&self, bytes: &[u8]) -> io::Result<Lsn> {
        self.wal.append(bytes)
    }
    fn sync_through(&self, lsn: Lsn) -> io::Result<()> {
        self.wal.sync_through(lsn)
    }
}

#[test]
fn storage_refusal_precedes_creation_history_and_owner_assignment() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    db.commit(&[put(ROWS, b"r", b"old")]).unwrap();
    drop(db);
    let store = reacquire(dir.path());
    let (wal, undo, replay) = redo::open_epoch(&store, CommitSeq::new(0)).unwrap();
    let device = Arc::new(RefuseOnce {
        wal,
        expected: Layout::Standard.growth(MAX_INSTALLS - 1, FRAMES - 1),
        calls: Default::default(),
    });
    let db = ResidentDatabase::assemble(undo, device.clone(), replay, ResidentLimits::default())
        .unwrap();
    let writes = [put(ROWS, b"r", b"new"), put(INDEX, b"new", b"r")];
    let lengths = || {
        ["wal/wal-00000000.seg", crate::vnext::store::UNDO_FILE_NAME]
            .map(|name| fs::metadata(dir.path().join(name)).unwrap().len())
    };
    let before = lengths();
    let old = db.snapshot();
    // First WAL, then undo one byte short. Retry only the failed grant:
    // a second successful WAL reservation could double-charge physical space.
    let required =
        before[1] + (MAX_INSTALLS - 1) * MAX_WRITES as u64 * (28 + PAGE_BYTES as u64 / 4);
    db.core
        .undo
        .reservation_ceiling
        .store(required - 1, Ordering::Relaxed);
    for calls in 1..=2 {
        assert!(
            matches!(db.commit(&writes), Err(ResidentError::Io(err)) if err.kind() == io::ErrorKind::StorageFull)
        );
        assert_eq!(device.calls.load(Ordering::Relaxed), calls);
        assert_eq!(lengths(), before);
        assert!(db.core.objects[slot(INDEX).unwrap()].get().is_none());
        assert_eq!(db.core.statuses.status(TxnId::new(2)).unwrap(), None);
        assert_eq!(db.snapshot().cut(), old.cut());
    }
    db.core
        .undo
        .reservation_ceiling
        .store(required, Ordering::Relaxed);
    assert_eq!(db.commit(&writes).unwrap().csn.get(), 2);
    db.commit(&[put(ROWS, b"x", b"ok")]).unwrap();
    assert_eq!(device.calls.load(Ordering::Relaxed), 2);
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    drop(db);
    drop(device);
    drop(store);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().created_at(INDEX).unwrap(),
        Some(CommitSeq::new(2))
    );
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"new".to_vec())
    );
}

#[test]
fn unexpected_extra_page_fences_before_out_of_grant_append() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    let end = db.core.wal.segment().resident_end().unwrap();
    db.core
        .before_capture
        .set(|buffer| {
            // Simulate an installer regression: dirty a second existing leaf
            // without a corresponding effect or split.
            let page = buffer.pin(PageKey::new(INDEX, PageId::new(0))).unwrap();
            drop(page.write().unwrap());
        })
        .unwrap();
    // Two legitimate new chunks must not enlarge the tree grant.
    let write = [put(ROWS, b"r", &[2; 4093])];
    assert!(matches!(
        db.commit(&write),
        Err(ResidentError::Commit(OrderedCommitError::Fenced))
    ));
    assert_eq!(db.core.wal.segment().resident_end().unwrap(), end);
    assert!(matches!(db.commit(&write), Err(ResidentError::Fenced)));
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(db.core.undo.durable_version(), None);
    update(&db);
    drop(db);
    assert_eq!(reopen(dir.path()).unwrap().snapshot().cut().get(), 2);
}

#[test]
fn full_directories_and_all_effects_fit_the_remaining_epoch_grant() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    let batch = |db: &ResidentDatabase, n: u8| {
        let value = [n; MAX_INLINE];
        let writes: Vec<_> = (1..=MAX_WRITES as u64)
            .map(|id| put(StorageObjectId::new(id), b"k", &value))
            .collect();
        db.commit(&writes).unwrap();
    };
    batch(&db, 0);
    db.rotate(u64::MAX).unwrap();
    // Every installation now emits a full directory and 32 distinct leaf
    // images, and appends a maximum-width predecessor for every key.
    let wal = || {
        fs::metadata(path.join("wal/wal-00000001.seg"))
            .unwrap()
            .len()
    };
    let history = || fs::metadata(undo_store::epoch_path(path, 1)).unwrap().len();
    let seed = wal();
    let header = history();
    let pair = Layout::Standard.install_bytes(MAX_WRITES) + redo::OUTCOME;
    let frame = 28 + mvcc::RECORD_HEADER_SIZE as u64 + MAX_INLINE as u64;
    for n in 1..=MAX_INSTALLS {
        if n == MAX_INSTALLS {
            db.checkpoint().unwrap();
            drop(db);
            db = reopen(path).unwrap();
            // Existing undo is real space, not another hypothetical prefix.
            let ceiling = history() + MAX_WRITES as u64 * (28 + PAGE_BYTES as u64 / 4);
            db.core
                .undo
                .reservation_ceiling
                .store(ceiling, Ordering::Relaxed);
        }
        batch(&db, n as u8);
        assert_eq!(wal(), seed + n * pair);
        assert_eq!(history(), header + n * MAX_WRITES as u64 * frame);
        assert!(
            wal() + Layout::Standard.growth(MAX_INSTALLS - n, FRAMES - OBJECTS)
                <= Layout::Standard.wal_bytes()
        );
    }
    assert_eq!(
        db.core.undo.durable_version().unwrap().get(),
        MAX_INSTALLS * MAX_WRITES as u64
    );
    drop(db);
    crash(path, "replay");
    let mut db = reopen(path).unwrap();
    for id in 1..=MAX_WRITES as u64 {
        assert_eq!(
            db.snapshot()
                .lookup(StorageObjectId::new(id), b"k")
                .unwrap(),
            Some(vec![MAX_INSTALLS as u8; MAX_INLINE])
        );
    }
    db.rotate(u64::MAX).unwrap();
    batch(&db, 9);
    drop(db);
    assert_eq!(
        reopen(path).unwrap().snapshot().lookup(ROWS, b"k").unwrap(),
        Some(vec![9; MAX_INLINE])
    );
}

#[test]
fn split_pressure_refuses_a_batch_but_admits_a_smaller_write() {
    let dir = tempfile::tempdir().unwrap();
    let db = tiny(dir.path()).unwrap();
    let mut inserted = 0u32;
    loop {
        let keys: Vec<_> = (inserted..inserted + MAX_WRITES as u32)
            .map(u32::to_be_bytes)
            .collect();
        let writes: Vec<_> = keys.iter().map(|key| put(ROWS, key, &[7; 55])).collect();
        let before = db.snapshot();
        match db.commit(&writes) {
            Ok(_) => inserted += MAX_WRITES as u32,
            Err(ResidentError::RotationRequired) => {
                assert_eq!(before.cut(), db.snapshot().cut());
                assert!(db.trim_cache().unwrap() > 0);
                assert!(matches!(
                    db.commit(&writes),
                    Err(ResidentError::RotationRequired)
                ));
                assert_eq!(db.snapshot().lookup(ROWS, &keys[0]).unwrap(), None);
                break;
            }
            other => panic!("unexpected admission result {other:?}"),
        }
    }
    // The same input count now needs only one physical split grant.
    let key = inserted.to_be_bytes();
    let repeated: Vec<_> = (0..MAX_WRITES).map(|_| put(ROWS, &key, b"last")).collect();
    let last = db.commit(&repeated).unwrap();
    assert_eq!(last.csn.get(), inserted as u64 / MAX_WRITES as u64 + 1);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().range(ROWS, &[], &[255]).unwrap().len(),
        inserted as usize + 1
    );
}

#[test]
fn invalid_batch_never_creates_an_object_or_consumes_a_decision() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    assert!(
        db.commit(&[put(ROWS, b"r", b"ok"), put(INDEX, &[0; 956], b"k")])
            .is_err()
    );
    assert_eq!(db.snapshot().created_at(ROWS).unwrap(), None);
    assert_eq!(db.snapshot().cut().get(), 0);
    seed(&db);
    assert_eq!(db.snapshot().cut().get(), 1);
}

fn cancel_after_install(path: &Path) -> (ResidentDatabase, Arc<AtomicBool>) {
    struct CancelAfterInstall {
        wal: Arc<SegmentedFileLogDevice>,
        cancel: Arc<AtomicBool>,
    }
    impl ResidentLog for CancelAfterInstall {
        fn segment(&self) -> &SegmentedFileLogDevice {
            &self.wal
        }
        fn reserve(&self, append: u64) -> io::Result<()> {
            self.wal.reserve(append)
        }
    }
    impl LogDevice for CancelAfterInstall {
        fn append(&self, bytes: &[u8]) -> io::Result<Lsn> {
            let lsn = self.wal.append(bytes)?;
            self.cancel.store(true, Ordering::Release);
            Ok(lsn)
        }
        fn sync_through(&self, lsn: Lsn) -> io::Result<()> {
            self.wal.sync_through(lsn)
        }
    }

    let store = reacquire(path);
    let (wal, undo, replay) = redo::open_epoch(&store, CommitSeq::new(0)).unwrap();
    let wal = Arc::new(wal);
    let cancel = Arc::new(AtomicBool::new(false));
    let device = CancelAfterInstall {
        wal,
        cancel: cancel.clone(),
    };
    let db = ResidentDatabase::assemble(undo, Arc::new(device), replay, ResidentLimits::default())
        .unwrap();
    (db, cancel)
}

#[test]
fn cancelled_split_survives_a_sibling_commit_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    db.commit(&[put(ROWS, &[0], b"seed")]).unwrap();
    drop(db);

    let (db, cancel) = cancel_after_install(dir.path());
    let old = db.snapshot();
    let keys: Vec<_> = (0..24u8).map(|key| [key]).collect();
    let mut writes: Vec<_> = keys.iter().map(|key| put(ROWS, key, &[7; 900])).collect();
    writes.push(put(INDEX, b"loser", b"hidden"));
    assert!(matches!(
        db.commit_cancellable(&writes, &cancel),
        Err(ResidentError::Cancelled)
    ));
    let split = db.snapshot().object(ROWS).unwrap().unwrap().tree.metadata();
    assert_ne!(split.root(), PageId::new(0));
    assert_eq!(db.snapshot().cut().get(), 1);
    assert_eq!(db.snapshot().created_at(INDEX).unwrap(), None);
    assert_eq!(
        db.snapshot().lookup(ROWS, &[0]).unwrap(),
        Some(b"seed".to_vec())
    );

    // The checkpoint owns the loser's physical split, but not its rows
    // or provisional directory entry's logical existence.
    assert_eq!(db.checkpoint().unwrap().get(), 1);
    let position = db.commit(&[put(ROWS, &[25], b"winner")]).unwrap();
    assert_eq!(position.csn.get(), 2);
    assert_eq!(db.core.statuses.status(TxnId::new(2)).unwrap(), None);
    assert_eq!(db.snapshot().lookup(ROWS, &[1]).unwrap(), None);
    assert_eq!(db.snapshot().created_at(INDEX).unwrap(), None);
    assert_eq!(old.lookup(ROWS, &[25]).unwrap(), None);
    let final_meta = db.snapshot().object(ROWS).unwrap().unwrap().tree.metadata();
    assert!(final_meta.next_page() >= split.next_page());
    drop(db);

    let mut db = reopen(dir.path()).unwrap();
    let view = db.reader();
    assert_eq!(
        view.object(ROWS).unwrap().unwrap().tree.metadata(),
        final_meta
    );
    assert_eq!(view.created_at(INDEX).unwrap(), None);
    assert_eq!(
        view.range(ROWS, &[], &[255]).unwrap(),
        vec![(vec![0], b"seed".to_vec()), (vec![25], b"winner".to_vec())]
    );
    for owner in 1..=3 {
        assert_eq!(db.core.statuses.status(TxnId::new(owner)).unwrap(), None);
    }
    // A full epoch handoff, unlike checkpoint replay, has no remaining
    // structural dependency on the cancelled batch's split or hidden tree.
    assert_eq!(db.rotate(u64::MAX).unwrap().get(), 2);
    assert_eq!(
        db.snapshot()
            .object(ROWS)
            .unwrap()
            .unwrap()
            .tree
            .metadata()
            .next_page()
            .get(),
        1
    );
    assert!(db.core.objects[slot(INDEX).unwrap()].get().is_none());
    assert_eq!(db.snapshot().lookup(ROWS, &[1]).unwrap(), None);
    db.commit(&[put(INDEX, b"live", b"ok"), put(ROWS, &[0], b"updated")])
        .unwrap();
    assert_eq!(view.created_at(INDEX).unwrap(), None);
    assert_eq!(view.lookup(ROWS, &[0]).unwrap(), Some(b"seed".to_vec()));
    drop(view);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().created_at(INDEX).unwrap(),
        Some(CommitSeq::new(3))
    );
    assert_eq!(
        db.snapshot().range(INDEX, &[], &[255]).unwrap(),
        vec![(b"live".to_vec(), b"ok".to_vec())]
    );
    assert_eq!(
        db.snapshot().lookup(ROWS, &[0]).unwrap(),
        Some(b"updated".to_vec())
    );
}

// Exit without destructors in a child test process, never in the test runner.
struct CrashWal {
    inner: Arc<SegmentedFileLogDevice>,
    point: String,
}

impl ResidentLog for CrashWal {
    fn segment(&self) -> &SegmentedFileLogDevice {
        &self.inner
    }
    fn reserve(&self, append: u64) -> io::Result<()> {
        if self.point == "full" {
            assert_eq!(append, redo::OUTCOME);
            return Err(io::ErrorKind::StorageFull.into());
        }
        self.inner.reserve(append)
    }
}
impl LogDevice for CrashWal {
    fn append(&self, bytes: &[u8]) -> io::Result<Lsn> {
        match self.point.as_str() {
            "before" => exit(42),
            "partial" | "seal" => {
                if self.point == "seal" {
                    assert!(matches!(
                        parse_log_prefix(bytes).0.as_slice(),
                        [LogRecord::ResidentOutcome { commit: None, .. }]
                    ));
                }
                self.inner.append(&bytes[..bytes.len() / 2])?;
                exit(42);
            }
            "installed" => {
                self.inner.append(bytes)?;
                exit(42);
            }
            "partial-outcome" | "wide-loser" | "overflow-loser"
                if matches!(
                    parse_log_prefix(bytes).0.as_slice(),
                    [LogRecord::ResidentOutcome { .. }]
                ) =>
            {
                self.inner.append(&bytes[..bytes.len() / 2])?;
                exit(42);
            }
            _ => self.inner.append(bytes),
        }
    }

    fn sync_through(&self, lsn: Lsn) -> io::Result<()> {
        if self.point == "fail-seal-sync" {
            return Err(io::Error::other("ambiguous seal sync"));
        }
        if self.point == "appended" {
            // Process loss preserves the kernel's complete unsynced write.
            // This expectation does not extend to device or host failure.
            exit(42);
        }
        self.inner.sync_through(lsn)?;
        if self.point == "durable" {
            exit(42);
        }
        Ok(())
    }
}

#[test]
fn crash_child() {
    let Some(path) = std::env::var_os("SEER_RESIDENT_CRASH_PATH") else {
        return;
    };
    let point = std::env::var("SEER_RESIDENT_CRASH_POINT").unwrap();
    let path = Path::new(&path);
    if point.starts_with("successor-") {
        maintenance::refuse_successor(path, &point);
    }
    if point.starts_with("maintain-") {
        let mut db = reopen(path).unwrap();
        db.commit_with_maintenance(
            &[put(ROWS, b"r", b"after"), put(INDEX, b"after", b"r")],
            u64::MAX,
        )
        .unwrap();
        assert_eq!(point, "maintain-ack");
        exit(42);
    }
    if point.starts_with("rotate-") {
        let mut db = reopen(path).unwrap();
        let old = db.reader();
        update(&db);
        db.rotate(u64::MAX).unwrap();
        assert_eq!(point, "rotate-ack");
        db.commit(&[put(ROWS, b"after", b"ok"), put(INDEX, b"ok", b"after")])
            .unwrap();
        assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
        exit(42);
    }
    if point.starts_with("replay-") {
        reopen(path).unwrap();
        panic!("recovery did not exit at {point}");
    }
    if point.starts_with("recycle-") {
        after_release(|| ResidentDatabase::recycle(path)).unwrap();
        panic!("recycle did not exit at {point}");
    }
    if point.starts_with("protected-") {
        let db = reopen(path).unwrap();
        update(&db);
        db.checkpoint().unwrap();
        panic!("protected checkpoint did not exit at {point}");
    }
    if point.starts_with("checkpoint-") {
        reopen(path).unwrap().checkpoint().unwrap();
        panic!("checkpoint did not exit at {point}");
    }
    if point.starts_with("group-") {
        group_flush::run(path, &point);
        panic!("group did not exit at {point}");
    }
    if point == "follow-up" {
        let db = reopen(path).unwrap();
        db.commit(&[put(ROWS, b"after", b"ok"), put(INDEX, b"ok", b"after")])
            .unwrap();
        exit(42);
    }
    let db = if matches!(point.as_str(), "opened" | "published" | "ack") {
        let db = reopen(path).unwrap();
        if point == "opened" {
            exit(42);
        }
        if point == "published" {
            // After prefix publication, before completion or ACK.
            db.core
                .frontier
                .after_publish
                .set(|csn, visible| {
                    assert_eq!(visible, csn);
                    exit(42);
                })
                .unwrap();
        }
        db
    } else {
        let store = reacquire(path);
        let (wal, undo, replay) = redo::open_epoch(&store, CommitSeq::new(0)).unwrap();
        let wal = Arc::new(wal);
        if point == "replay" {
            exit(42);
        }
        let device = CrashWal {
            inner: wal,
            point: point.clone(),
        };
        let db =
            ResidentDatabase::assemble(undo, Arc::new(device), replay, ResidentLimits::default())
                .unwrap();
        if point == "seal" {
            let _ = db.commit(&[put(ROWS, b"retry", b"x")]);
            panic!("expected an abort seal before writing");
        }
        db
    };
    if point == "overflow-loser" {
        db.commit(&[put(ROWS, b"r", &[5; 12345]), put(INDEX, b"lost", &[6; 955])])
            .unwrap();
        panic!("expected process loss during outcome");
    }
    if point == "wide-loser" {
        db.commit(&[put(ROWS, b"r", b"x")]).unwrap();
        panic!("expected process loss during outcome");
    }
    if db.snapshot().cut().get() == 0 {
        seed(&db);
    } else {
        update(&db);
    }
    assert_eq!(point, "ack");
    exit(42);
}

fn crash(path: &Path, point: &str) {
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "vnext::resident::tests::crash_child"])
        .env("SEER_RESIDENT_CRASH_PATH", path)
        .env("SEER_RESIDENT_CRASH_POINT", point)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(42), "child failed at {point}");
}

fn recovered_head(
    db: &ResidentDatabase,
    object: StorageObjectId,
    key: &[u8],
    owner: RecordOwner,
    identity: InstallIdentity,
) {
    let tree = &db.core.objects[slot(object).unwrap()].get().unwrap().tree;
    let BTreeLookup::Found(bytes) = tree.lookup(&db.core.buffer, key).unwrap() else {
        panic!("missing physical record {object:?} {key:?}");
    };
    let record = MvccRecord::from_bytes(&bytes).unwrap();
    assert_eq!(record.owner(), owner);
    assert_eq!(record.install_identity(), Some(identity));
}

fn check_recovered_pair(db: &ResidentDatabase, cut: u64, sealed: bool, follow_up: bool) {
    let view = db.snapshot();
    let visible = cut + u64::from(follow_up);
    let last_owner = visible + u64::from(sealed);
    assert_eq!(view.cut().get(), visible);
    assert_eq!(db.core.writer.lock().unwrap().last_owner, last_owner);
    for id in 1..=OBJECTS as u64 {
        let object = StorageObjectId::new(id);
        let known = matches!(object, ROWS | INDEX);
        assert_eq!(
            db.core.objects[slot(object).unwrap()].get().is_some(),
            known && last_owner != 0
        );
        let expected = (known && visible != 0).then_some(CommitSeq::new(1));
        assert_eq!(view.created_at(object).unwrap(), expected);
    }
    let mut rows = Vec::new();
    let mut index = Vec::new();
    if follow_up {
        rows.push((b"after".to_vec(), b"ok".to_vec()));
        index.push((b"ok".to_vec(), b"after".to_vec()));
        for (object, key, ordinal) in [(ROWS, b"after".as_slice(), 0), (INDEX, b"ok", 1)] {
            recovered_head(
                db,
                object,
                key,
                RecordOwner::Frozen(view.cut()),
                InstallIdentity::new(TxnId::new(last_owner), ordinal),
            );
        }
    }
    if cut != 0 {
        let value = if cut == 1 { b"old" } else { b"new" };
        rows.push((b"r".to_vec(), value.to_vec()));
        index.push((value.to_vec(), b"r".to_vec()));
        index.sort();
    }
    assert_eq!(view.range(ROWS, &[], &[255]).unwrap(), rows);
    assert_eq!(view.range(INDEX, &[], &[255]).unwrap(), index);
    for (object, records) in [(ROWS, rows), (INDEX, index)] {
        for (key, value) in records {
            assert_eq!(view.lookup(object, &key).unwrap(), Some(value));
        }
    }
    if cut == 0 {
        assert_eq!(view.lookup(ROWS, b"r").unwrap(), None);
    }
    if cut != 1 {
        assert_eq!(view.lookup(INDEX, b"old").unwrap(), None);
        if cut == 2 && db.core.wal.segment().resident_epoch() == 0 {
            // Before any handoff, restart must still recover the exact
            // deletion boundary, even though logical reads see absence.
            let tree = &view.object(INDEX).unwrap().unwrap().tree;
            assert_eq!(
                view.reader()
                    .lookup(tree, &db.core.buffer, b"old", None, view.cut())
                    .unwrap(),
                MvccLookup::Deleted
            );
        }
    }
    if cut != 2 {
        assert_eq!(view.lookup(INDEX, b"new").unwrap(), None);
    }
    if sealed {
        // The physical loser survives even when neither object is visible.
        // A later commit must not reuse its identity or make it visible.
        let loser = TxnId::new(cut + 1);
        assert_eq!(db.core.statuses.status(loser).unwrap(), None);
        for (object, key, ordinal) in [(ROWS, b"r".as_slice(), 0), (INDEX, b"old", 1)] {
            recovered_head(
                db,
                object,
                key,
                RecordOwner::Aborted(loser),
                InstallIdentity::new(loser, ordinal),
            );
        }
    }
}

#[test]
fn process_loss_resolves_creation_and_updates_as_one_decision() {
    for seeded in [false, true] {
        for point in [
            "opened",
            "before",
            "partial",
            "installed",
            "partial-outcome",
            "appended",
            "durable",
            "published",
            "ack",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let db = ResidentDatabase::create(dir.path()).unwrap();
            if seeded {
                seed(&db);
            }
            drop(db);
            crash(dir.path(), point);
            crash(dir.path(), "replay");
            let cut = u64::from(seeded)
                + u64::from(matches!(
                    point,
                    "appended" | "durable" | "published" | "ack"
                ));
            let sealed = matches!(point, "installed" | "partial-outcome");
            check_recovered_pair(&reopen(dir.path()).unwrap(), cut, sealed, false);
            crash(dir.path(), "follow-up");
            check_recovered_pair(&reopen(dir.path()).unwrap(), cut, sealed, true);
        }
    }
}

#[test]
fn last_installation_can_abort_and_seal_after_process_loss() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    for n in 2..MAX_INSTALLS {
        db.commit(&[put(ROWS, b"filler", &[n as u8])]).unwrap();
    }
    drop(db);
    crash(dir.path(), "installed");
    crash(dir.path(), "seal");
    let path = dir.path().join("wal/wal-00000000.seg");
    let torn = fs::metadata(&path).unwrap().len();
    let db = reopen(dir.path()).unwrap();
    assert_eq!(fs::metadata(&path).unwrap().len(), torn - redo::OUTCOME / 2);
    assert_eq!(db.snapshot().cut().get(), MAX_INSTALLS - 1);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"old".to_vec())
    );
    assert!(matches!(
        db.commit(&[put(ROWS, b"r", b"x")]),
        Err(ResidentError::RotationRequired)
    ));
    let sealed = fs::metadata(&path).unwrap().len();
    assert_eq!(sealed - torn, redo::OUTCOME / 2);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(fs::metadata(path).unwrap().len(), sealed);
    assert_eq!(
        db.snapshot().range(INDEX, &[], b"z").unwrap(),
        vec![(b"old".to_vec(), b"r".to_vec())]
    );
}

#[test]
fn recovery_reads_without_growth_and_fences_only_ambiguous_seals() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    drop(db);
    crash(path, "installed");
    let file = path.join("wal/wal-00000000.seg");
    let installed = fs::read(&file).unwrap();
    let open = |point: &str| {
        let store = reacquire(path);
        let (wal, undo, replay) = redo::open_epoch(&store, CommitSeq::new(0)).unwrap();
        let device = CrashWal {
            inner: Arc::new(wal),
            point: point.into(),
        };
        ResidentDatabase::assemble(undo, Arc::new(device), replay, ResidentLimits::default())
            .unwrap()
    };
    let writes = [put(ROWS, b"r", b"unexpected")];
    for _ in 0..2 {
        let mut db = open("full");
        for err in [
            db.commit(&writes).unwrap_err(),
            db.commit_with_maintenance(&writes, u64::MAX).unwrap_err(),
            db.checkpoint().unwrap_err(),
        ] {
            assert!(matches!(err, ResidentError::Io(e) if e.kind() == io::ErrorKind::StorageFull));
        }
        check_recovered_pair(&db, 1, true, false);
        assert_eq!(fs::read(&file).unwrap(), installed);
    }
    let db = open("fail-seal-sync");
    assert!(matches!(db.commit(&writes), Err(ResidentError::Io(_))));
    assert!(matches!(db.checkpoint(), Err(ResidentError::Fenced)));
    assert!(matches!(db.commit(&writes), Err(ResidentError::Fenced)));
    assert_eq!(
        fs::metadata(&file).unwrap().len(),
        installed.len() as u64 + redo::OUTCOME
    );
    drop(db);
    let db = reopen(path).unwrap();
    check_recovered_pair(&db, 1, true, false);
    update(&db);
    drop(db);
    let db = reopen(path).unwrap();
    assert_eq!(db.snapshot().cut().get(), 2);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"new".to_vec())
    );
}

#[test]
fn interrupted_abort_seal_retries_without_growing_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    drop(db);
    crash(dir.path(), "installed");
    let path = dir.path().join("wal/wal-00000000.seg");
    crash(dir.path(), "seal");
    let interrupted = fs::read(&path).unwrap();
    crash(dir.path(), "seal");
    assert_eq!(fs::read(&path).unwrap(), interrupted);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(db.snapshot().cut().get(), 1);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"old".to_vec())
    );
    update(&db);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(db.snapshot().cut().get(), 2);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"new".to_vec())
    );
}

#[test]
fn repeated_predecision_loss_reuses_the_same_history_space() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    drop(db);
    let path = dir.path().join(crate::vnext::store::UNDO_FILE_NAME);
    let len = || fs::metadata(&path).unwrap().len();
    let original = len();
    for _ in 0..3 {
        crash(dir.path(), "partial");
        assert!(len() > original);
        let db = reopen(dir.path()).unwrap();
        assert_eq!(len(), original);
        assert_eq!(db.snapshot().cut().get(), 1);
    }
    let db = reopen(dir.path()).unwrap();
    update(&db);
    drop(db);
    let reopened = reopen(dir.path()).unwrap();
    assert_eq!(reopened.snapshot().cut().get(), 2);
    assert!(len() > original);
}

#[test]
fn checksummed_installation_from_another_store_is_not_adopted() {
    let source = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(source.path()).unwrap();
    seed(&db);
    drop(db);
    let root = reacquire(source.path());
    let wal = SegmentedFileLogDevice::open(&root, CONFIG).unwrap();
    let (_, installation) = wal.recover_records().unwrap().remove(1);
    let dest = tempfile::tempdir().unwrap();
    drop(ResidentDatabase::create(dest.path()).unwrap());
    {
        let root = reacquire(dest.path());
        let wal = SegmentedFileLogDevice::open(&root, CONFIG).unwrap();
        wal.sync_through(wal.append(&installation.to_bytes().unwrap()).unwrap())
            .unwrap();
    }
    assert!(matches!(
        reopen(dest.path()),
        Err(ResidentError::Invalid("wrong store or format"))
    ));
}

#[test]
fn missing_interior_outcome_or_wrong_digest_is_not_a_clean_abort() {
    for missing in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let db = ResidentDatabase::create(dir.path()).unwrap();
        seed(&db);
        update(&db);
        drop(db);
        let path = dir.path().join("wal/wal-00000000.seg");
        let bytes = fs::read(&path).unwrap();
        let (header, body) = bytes.split_at(crate::vnext::segment_log::WAL_HEADER_BYTES);
        let (mut records, status) = parse_log_prefix(body);
        assert_eq!(status, LogParseStatus::Complete);
        if missing {
            records.remove(2);
        } else if let LogRecord::ResidentOutcome { digest, .. } = &mut records[2] {
            *digest ^= 1;
        }
        let mut edited = header.to_vec();
        for record in records {
            edited.extend(record.to_bytes().unwrap());
        }
        fs::write(&path, &edited).unwrap();
        assert!(matches!(reopen(dir.path()), Err(ResidentError::Invalid(_))));
        assert_eq!(fs::read(path).unwrap(), edited);
    }
}

#[test]
fn replay_rejects_a_checksummed_page_that_revives_a_retired_owner() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    for value in [b"a", b"b"] {
        db.commit(&[put(ROWS, b"r", value)]).unwrap();
    }
    drop(db);
    let path = dir.path().join("wal/wal-00000000.seg");
    let bytes = fs::read(&path).unwrap();
    let (header, body) = bytes.split_at(crate::vnext::segment_log::WAL_HEADER_BYTES);
    let (mut records, status) = parse_log_prefix(body);
    assert_eq!(status, LogParseStatus::Complete);
    let [
        _,
        LogRecord::ResidentInstall { images: first, .. },
        _,
        LogRecord::ResidentInstall { images: second, .. },
        LogRecord::ResidentOutcome { digest, .. },
    ] = records.as_mut_slice()
    else {
        panic!("expected two installation pairs")
    };
    // Preserve the second directory and undo watermark, but copy the first
    // leaf before its owner was frozen. Both frame checksums remain valid.
    let start = second.len() - PAGE_BYTES;
    second[start..].copy_from_slice(&first[first.len() - PAGE_BYTES..]);
    *digest = crc32c::crc32c(second);
    let mut edited = header.to_vec();
    for record in records {
        edited.extend(record.to_bytes().unwrap());
    }
    fs::write(&path, &edited).unwrap();
    assert!(matches!(
        reopen(dir.path()),
        Err(ResidentError::Tree(BTreeError::Corruption {
            reason: "invalid resident owner transfer",
            ..
        }))
    ));
    assert_eq!(fs::read(path).unwrap(), edited);
}

#[test]
fn invalid_replayed_root_preserves_both_tails_before_open_or_recycle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    db.commit(&[put(ROWS, &[0], b"old")]).unwrap();
    db.checkpoint().unwrap();
    let keys: Vec<_> = (0..8).map(|n| [n]).collect();
    let writes: Vec<_> = keys.iter().map(|k| put(ROWS, k, &[7; 900])).collect();
    db.commit(&writes).unwrap();
    let root = db.reader().object(ROWS).unwrap().unwrap().tree.root();
    assert_ne!(root.get(), 0);
    drop(db);

    let wal = path.join("wal/wal-00000000.seg");
    let undo = undo_store::epoch_path(path, 0);
    let complete = fs::read(&wal).unwrap();
    let history = fs::read(&undo).unwrap();
    let (header, body) = complete.split_at(crate::vnext::segment_log::WAL_HEADER_BYTES);
    let (mut records, status) = parse_log_prefix(body);
    assert_eq!(status, LogParseStatus::Complete);
    let [
        ..,
        LogRecord::ResidentInstall { images, .. },
        LogRecord::ResidentOutcome { digest, .. },
    ] = records.as_mut_slice()
    else {
        panic!("expected a final installation pair")
    };
    // Redirect the root to the old left leaf. Every page and frame is
    // intact; only a traversal can reject the now disconnected siblings.
    let offset = Layout::Standard.magic().len() + 16 + 8 + 32 + 8 + 16;
    assert_eq!(images[offset..offset + 8], root.get().to_le_bytes());
    images[offset..offset + 8].fill(0);
    *digest = crc32c::crc32c(images);
    let mut damaged = header.to_vec();
    for record in records {
        damaged.extend(record.to_bytes().unwrap());
    }
    damaged.extend_from_slice(b"bad");
    let torn = [history.as_slice(), b"bad"].concat();
    for offline in [false, true] {
        fs::write(&wal, &damaged).unwrap();
        fs::write(&undo, &torn).unwrap();
        let result = if offline {
            after_release(|| ResidentDatabase::recycle(path)).map(|_| ())
        } else {
            reopen(path).map(|_| ())
        };
        assert!(
            matches!(
                result,
                Err(ResidentError::Tree(BTreeError::Corruption { .. }))
            ),
            "{result:?}"
        );
        assert!(fs::read(&wal).unwrap() == damaged);
        assert!(fs::read(&undo).unwrap() == torn);
    }
    // Restoring just the correct root and checksums permits both repairs.
    fs::write(&wal, [complete.as_slice(), b"bad"].concat()).unwrap();
    let db = reopen(path).unwrap();
    assert_eq!(fs::metadata(&wal).unwrap().len(), complete.len() as u64);
    assert_eq!(fs::read(&undo).unwrap(), history);
    let expected: Vec<_> = keys.iter().map(|k| (k.to_vec(), vec![7; 900])).collect();
    assert_eq!(db.reader().range(ROWS, &[], &[255]).unwrap(), expected);
    db.commit(&[put(ROWS, &[9], b"after")]).unwrap();
    drop(db);
    assert_eq!(
        reopen(path).unwrap().reader().lookup(ROWS, &[9]).unwrap(),
        Some(b"after".to_vec())
    );
}

#[test]
fn recovery_does_not_trim_more_than_one_installers_history() {
    let dir = tempfile::tempdir().unwrap();
    drop(ResidentDatabase::create(dir.path()).unwrap());
    let store = reacquire(dir.path());
    let undo = UndoStore::open(&store, CONFIG.sync_class).unwrap();
    let record = MvccRecord::installed(TxnId::new(1), 0, None, MvccValue::Tombstone);
    for _ in 0..=MAX_WRITES {
        undo.append(&record).unwrap();
    }
    drop(undo);
    drop(store);
    let path = dir.path().join(crate::vnext::store::UNDO_FILE_NAME);
    let len = fs::metadata(&path).unwrap().len();
    assert!(matches!(
        reopen(dir.path()),
        Err(ResidentError::Invalid("unexpected resident undo tail"))
    ));
    assert_eq!(fs::metadata(path).unwrap().len(), len);
}

#[test]
fn oversized_recovery_inputs_are_rejected_before_tail_repair() {
    for (file, limit) in [
        ("wal/wal-00000000.seg", Layout::Standard.wal_bytes()),
        (
            crate::vnext::store::UNDO_FILE_NAME,
            Layout::Standard.undo().bytes(),
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        drop(ResidentDatabase::create(dir.path()).unwrap());
        let path = dir.path().join(file);
        fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(limit + 1)
            .unwrap();
        assert!(matches!(
            reopen(dir.path()),
            Err(ResidentError::Io(_)) | Err(ResidentError::Undo(UndoStoreError::Corruption(_)))
        ));
        assert_eq!(fs::metadata(path).unwrap().len(), limit + 1);
    }
}

#[test]
fn damaged_decision_or_missing_history_fails_closed() {
    for damage_wal in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let db = ResidentDatabase::create(dir.path()).unwrap();
        seed(&db);
        let undo = dir.path().join(crate::vnext::store::UNDO_FILE_NAME);
        let len = fs::metadata(&undo).unwrap().len();
        update(&db);
        drop(db);
        if damage_wal {
            let path = dir.path().join("wal/wal-00000000.seg");
            let mut bytes = fs::read(&path).unwrap();
            *bytes.last_mut().unwrap() ^= 1;
            fs::write(path, bytes).unwrap();
        } else {
            fs::OpenOptions::new()
                .write(true)
                .open(undo)
                .unwrap()
                .set_len(len)
                .unwrap();
        }
        let error = reopen(dir.path())
            .err()
            .expect("damage must prevent admission");
        if damage_wal {
            assert!(
                matches!(error, ResidentError::Io(e) if e.kind() == io::ErrorKind::InvalidData)
            );
        } else {
            assert!(matches!(
                error,
                ResidentError::Invalid("missing installation undo")
            ));
        }
    }
}
