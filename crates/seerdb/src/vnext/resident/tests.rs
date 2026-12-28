use super::*;
use std::fs;
use std::process::{Command, exit};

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
    assert_eq!(empty.lookup(INDEX, b"old").unwrap(), MvccLookup::NotFound);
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
    assert_eq!(
        old.lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(b"old".to_vec())
    );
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
        let writes: Vec<_> = chunk.iter().map(|k| put(ROWS, k, &[42; 48])).collect();
        db.commit(&writes).unwrap();
    }
    let before = db.snapshot().object(ROWS).unwrap().unwrap().tree.metadata();
    assert!(before.next_page().get() > 32);
    let expected = db.snapshot().range(ROWS, &[], &[255]).unwrap();
    assert_eq!(expected.len(), keys.len());
    drop(db);
    let db = ResidentDatabase::open(dir.path()).unwrap();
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
    let db = ResidentDatabase::open(dir.path()).unwrap();
    let view = db.snapshot();
    assert_eq!(view.created_at(INDEX).unwrap(), Some(pos.csn));
    assert_eq!(
        view.lookup(ROWS, &keys[23]).unwrap(),
        MvccLookup::Found(b"changed".to_vec())
    );
    assert_eq!(
        view.lookup(INDEX, b"late").unwrap(),
        MvccLookup::Found(b"data".to_vec())
    );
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

    let store = StoreDirectory::open(dir.path(), None).unwrap();
    let wal = Arc::new(SegmentedFileLogDevice::open(&store, CONFIG).unwrap());
    let undo = UndoStore::open(&store, CONFIG.sync_class).unwrap();
    let replay = redo::Replay::read(&wal, &undo).unwrap();
    let (synced, wait) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let device = Pause {
        wal,
        synced,
        resume: Mutex::new(paused),
    };
    let db = ResidentDatabase::assemble(undo, Arc::new(device), replay).unwrap();
    let check = |view: &ResidentSnapshot<'_>, value: &[u8]| {
        assert_eq!(
            view.lookup(ROWS, b"r").unwrap(),
            MvccLookup::Found(value.to_vec())
        );
        assert_eq!(
            view.lookup(INDEX, value).unwrap(),
            MvccLookup::Found(b"r".to_vec())
        );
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
        resume.send(()).unwrap();
        writer.join().unwrap();
    });
    check(&before, b"old");
    check(&db.snapshot(), b"new");
    drop(db);
    drop(store);
    let db = ResidentDatabase::open(dir.path()).unwrap();
    check(&db.snapshot(), b"new");
}

#[test]
fn invalid_batch_never_creates_an_object_or_consumes_a_decision() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    assert!(
        db.commit(&[put(ROWS, b"r", b"ok"), put(INDEX, b"k", &[0; 128])])
            .is_err()
    );
    assert_eq!(db.snapshot().created_at(ROWS).unwrap(), None);
    assert_eq!(db.snapshot().cut().get(), 0);
    seed(&db);
    assert_eq!(db.snapshot().cut().get(), 1);
}

// Exit without destructors in a child test process, never in the test runner.
struct CrashWal {
    inner: Arc<SegmentedFileLogDevice>,
    point: String,
}

impl LogDevice for CrashWal {
    fn append(&self, bytes: &[u8]) -> io::Result<Lsn> {
        match self.point.as_str() {
            "before" => exit(42),
            "partial" => {
                self.inner.append(&bytes[..bytes.len() / 2])?;
                exit(42);
            }
            _ => self.inner.append(bytes),
        }
    }

    fn sync_through(&self, lsn: Lsn) -> io::Result<()> {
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
    let store = StoreDirectory::open(Path::new(&path), None).unwrap();
    let wal = Arc::new(SegmentedFileLogDevice::open(&store, CONFIG).unwrap());
    let undo = UndoStore::open(&store, CONFIG.sync_class).unwrap();
    let replay = redo::Replay::read(&wal, &undo).unwrap();
    if point == "replay" {
        exit(42);
    }
    let device = CrashWal {
        inner: wal,
        point: point.clone(),
    };
    let db = ResidentDatabase::assemble(undo, Arc::new(device), replay).unwrap();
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

#[test]
fn process_loss_resolves_creation_and_updates_as_one_decision() {
    for seeded in [false, true] {
        for point in ["before", "partial", "durable", "ack"] {
            let dir = tempfile::tempdir().unwrap();
            let db = ResidentDatabase::create(dir.path()).unwrap();
            if seeded {
                seed(&db);
            }
            drop(db);
            crash(dir.path(), point);
            crash(dir.path(), "replay");
            let db = ResidentDatabase::open(dir.path()).unwrap();
            let cut = u64::from(seeded) + u64::from(matches!(point, "durable" | "ack"));
            let view = db.snapshot();
            assert_eq!(view.cut().get(), cut);
            for id in [ROWS, INDEX] {
                assert_eq!(
                    view.created_at(id).unwrap(),
                    (cut != 0).then_some(CommitSeq::new(1))
                );
            }
            if cut == 0 {
                assert_eq!(view.lookup(ROWS, b"r").unwrap(), MvccLookup::NotFound);
                assert!(view.range(INDEX, b"", b"z").unwrap().is_empty());
            } else {
                let value = if cut == 1 { b"old" } else { b"new" };
                assert_eq!(
                    view.lookup(ROWS, b"r").unwrap(),
                    MvccLookup::Found(value.to_vec())
                );
                assert_eq!(
                    view.range(INDEX, b"", b"z").unwrap(),
                    vec![(value.to_vec(), b"r".to_vec())]
                );
            }
            db.commit(&[put(ROWS, b"after", b"ok")]).unwrap();
            drop(db);
            let db = ResidentDatabase::open(dir.path()).unwrap();
            assert_eq!(db.snapshot().cut().get(), cut + 1);
            assert_eq!(
                db.snapshot().lookup(ROWS, b"after").unwrap(),
                MvccLookup::Found(b"ok".to_vec())
            );
        }
    }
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
        let db = ResidentDatabase::open(dir.path()).unwrap();
        assert_eq!(len(), original);
        assert_eq!(db.snapshot().cut().get(), 1);
    }
    let db = ResidentDatabase::open(dir.path()).unwrap();
    update(&db);
    drop(db);
    let reopened = ResidentDatabase::open(dir.path()).unwrap();
    assert_eq!(reopened.snapshot().cut().get(), 2);
    assert!(len() > original);
}

#[test]
fn checksummed_decision_from_another_store_is_not_adopted() {
    let source = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(source.path()).unwrap();
    seed(&db);
    drop(db);
    let root = StoreDirectory::open(source.path(), None).unwrap();
    let wal = SegmentedFileLogDevice::open(&root, CONFIG).unwrap();
    let (_, decision) = wal.recover_records().unwrap().pop().unwrap();
    let dest = tempfile::tempdir().unwrap();
    drop(ResidentDatabase::create(dest.path()).unwrap());
    {
        let root = StoreDirectory::open(dest.path(), None).unwrap();
        let wal = SegmentedFileLogDevice::open(&root, CONFIG).unwrap();
        wal.sync_through(wal.append(&decision.to_bytes().unwrap()).unwrap())
            .unwrap();
    }
    assert!(matches!(
        ResidentDatabase::open(dest.path()),
        Err(ResidentError::Invalid("wrong store or format"))
    ));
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
        assert!(ResidentDatabase::open(dir.path()).is_err());
    }
}
