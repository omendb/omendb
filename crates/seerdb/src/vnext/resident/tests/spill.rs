use super::*;
use std::sync::mpsc;
use std::time::Duration;

thread_local! {
    static PAUSE: std::cell::Cell<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>> = const { std::cell::Cell::new(None) };
}

pub(in crate::vnext::resident) fn after_io() {
    if let Some((notify, resume)) = PAUSE.take() {
        notify.send(()).unwrap();
        resume.recv_timeout(Duration::from_secs(10)).unwrap();
    }
}

pub(super) fn paused_trim(
    db: &ResidentDatabase,
    notify: mpsc::Sender<()>,
    resume: mpsc::Receiver<()>,
) -> usize {
    PAUSE.set(Some((notify, resume)));
    db.trim_cache().unwrap()
}

#[test]
fn paused_version_reload_keeps_the_original_epoch_after_reclamation() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = ResidentDatabase::create(dir.path()).unwrap();
    db.commit(&[put(ROWS, b"r", &[8; 12288])]).unwrap();
    let old = db.reader();
    db.commit(&[put(ROWS, b"r", b"live")]).unwrap();
    assert_eq!(db.trim_cache().unwrap(), 5);
    // Warm the leaf only: the old cut must fault on an undo-owned chunk.
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"live".to_vec())
    );
    let (notify, ready) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let load = std::thread::spawn(move || {
        PAUSE.set(Some((notify, paused)));
        old.lookup(ROWS, b"r").unwrap()
    });
    ready.recv_timeout(Duration::from_secs(10)).unwrap();
    db.rotate(u64::MAX).unwrap();
    assert_eq!(db.trim_cache().unwrap(), 1);
    db.commit(&[put(ROWS, b"r", &[7; 12288])]).unwrap();
    db.checkpoint().unwrap();
    resume.send(()).unwrap();
    assert_eq!(load.join().unwrap(), Some(vec![8; 12288]));
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(vec![7; 12288])
    );
}

#[test]
fn rotation_does_not_wait_for_an_old_reload_or_rebind_its_undo() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    let old = db.reader();
    update(&db);
    assert!(db.trim_cache().unwrap() > 0);
    let (notify, ready) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let load = std::thread::spawn(move || {
        PAUSE.set(Some((notify, paused)));
        old.lookup(ROWS, b"r").unwrap()
    });
    ready.recv_timeout(Duration::from_secs(10)).unwrap();
    let wal = Arc::downgrade(&db.core.wal);
    let Err(ResidentError::CopyPressure { required }) = db.rotate(0) else {
        panic!("expected copy pressure")
    };
    assert!(wal.upgrade().is_some());
    assert_eq!(db.rotate(required).unwrap().get(), 2);
    // The paused reader still needs the old spill and undo, but the WAL
    // must be closed before the first successor write requests its grant.
    assert!(wal.upgrade().is_none());
    assert!(!undo_store::epoch_path(path, 0).exists());
    assert_eq!(db.rotate(0).unwrap().get(), 2);
    // Reuse VersionId 1 with different bytes while the old request
    // still owns a raw page and has not followed its undo link.
    db.commit(&[put(ROWS, b"r", b"next")]).unwrap();
    assert_eq!(db.core.undo.durable_version().unwrap().get(), 1);
    assert!(db.trim_cache().unwrap() > 0);
    assert_eq!(db.checkpoint().unwrap().get(), 3);
    assert!(matches!(
        db.rotate(u64::MAX),
        Err(ResidentError::EpochPressure)
    ));
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"next".to_vec())
    );
    resume.send(()).unwrap();
    assert_eq!(load.join().unwrap(), Some(b"old".to_vec()));
    assert_eq!(db.rotate(u64::MAX).unwrap().get(), 3);
    let last = db.reader();
    let wal = Arc::downgrade(&db.core.wal);
    drop(db);
    assert!(wal.upgrade().is_none());
    assert!(matches!(
        ResidentDatabase::open(path),
        Err(ResidentError::Store(StoreError::Busy))
    ));
    assert_eq!(last.lookup(ROWS, b"r").unwrap(), Some(b"next".to_vec()));
    drop(last);
    crash(path, "replay");
    let db = reopen(path).unwrap();
    assert_eq!(db.commit(&[put(ROWS, b"r", b"end")]).unwrap().csn.get(), 4);
    drop(db);
    assert_eq!(
        reopen(path).unwrap().snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"end".to_vec())
    );
}

#[test]
fn eviction_before_capture_keeps_split_destinations_and_predecessors() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    let old = db.snapshot();
    db.core
        .before_capture
        .set(|buffer| {
            assert!(buffer.trim().unwrap() > 0);
            assert_eq!(buffer.stats().unwrap().resident_frames, 0);
        })
        .unwrap();
    update(&db);
    db.checkpoint().unwrap();
    let keys: Vec<_> = (0..28).map(|n| [b'x', n]).collect();
    let writes: Vec<_> = keys.iter().map(|key| put(ROWS, key, &[7; 900])).collect();
    db.commit(&writes).unwrap();
    assert!(db.trim_cache().unwrap() > 2);
    let rows = db.snapshot().range(ROWS, &[], &[255]).unwrap();
    assert_eq!(rows.len(), 29);
    assert_eq!(
        old.range(ROWS, &[], &[255]).unwrap(),
        vec![(b"r".to_vec(), b"old".to_vec())]
    );
    assert_eq!(old.lookup(INDEX, b"old").unwrap(), Some(b"r".to_vec()));
    assert_eq!(
        db.snapshot().lookup(INDEX, b"new").unwrap(),
        Some(b"r".to_vec())
    );
    drop(db);
    // Simulate debris from a process killed before unlink. Recovery must
    // ignore it, even when the WAL includes uncheckpointed split images.
    let scratch = dir.path().join("resident.spill");
    fs::write(&scratch, b"not a page").unwrap();
    let db = reopen(dir.path()).unwrap();
    assert_eq!(db.snapshot().range(ROWS, &[], &[255]).unwrap(), rows);
    assert!(db.trim_cache().unwrap() > 2);
    assert!(!scratch.exists());
    db.commit(&[put(ROWS, b"r", b"again")]).unwrap();
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"again".to_vec())
    );
}

#[test]
fn failed_spill_preserves_dirty_owner_and_pinned_pages_are_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    let scratch = dir.path().join("resident.spill");
    fs::create_dir(&scratch).unwrap();
    assert!(matches!(
        db.trim_cache(),
        Err(ResidentError::Buffer(BufferError::Io { .. }))
    ));
    fs::remove_dir(scratch).unwrap();
    let key = PageKey::new(ROWS, PageId::new(0));
    let held = db.core.buffer.pin(key).unwrap();
    let original = held.frame_ref();
    assert_eq!(db.trim_cache().unwrap(), 1);
    assert_eq!(db.trim_cache().unwrap(), 0);
    drop(held);
    assert_eq!(db.trim_cache().unwrap(), 1);
    assert_eq!(db.core.buffer.stats().unwrap().resident_frames, 0);
    let old = db.snapshot();
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    assert_ne!(original, db.core.buffer.pin(key).unwrap().frame_ref());
    update(&db);
    assert_eq!(db.trim_cache().unwrap(), 2);
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"new".to_vec())
    );
}

#[test]
fn concurrent_trim_and_reload_never_drop_a_new_dirty_generation() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    db.commit(&[put(ROWS, b"r", &[0])]).unwrap();
    let old = db.snapshot();
    std::thread::scope(|scope| {
        let barrier = Arc::new(std::sync::Barrier::new(3));
        for _ in 0..2 {
            let gate = barrier.clone();
            let db = &db;
            let old = &old;
            scope.spawn(move || {
                gate.wait();
                for _ in 0..48 {
                    db.trim_cache().unwrap();
                    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(vec![0]));
                }
            });
        }
        barrier.wait();
        for n in 1..=24u8 {
            db.commit(&[put(ROWS, b"r", &[n])]).unwrap();
            assert_eq!(db.snapshot().lookup(ROWS, b"r").unwrap(), Some(vec![n]));
        }
    });
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(db.snapshot().lookup(ROWS, b"r").unwrap(), Some(vec![24]));
}
