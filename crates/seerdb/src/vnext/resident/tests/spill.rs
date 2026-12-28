use super::*;
use std::sync::mpsc;
use std::time::Duration;

thread_local! {
    static PAUSE: std::cell::Cell<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>> = const { std::cell::Cell::new(None) };
}

pub(in crate::vnext::resident) fn after_write() {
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
    let writes: Vec<_> = keys.iter().map(|key| put(ROWS, key, &[7; 48])).collect();
    db.commit(&writes).unwrap();
    assert!(db.trim_cache().unwrap() > 2);
    let rows = db.snapshot().range(ROWS, &[], &[255]).unwrap();
    assert_eq!(rows.len(), 29);
    assert_eq!(
        old.range(ROWS, &[], &[255]).unwrap(),
        vec![(b"r".to_vec(), b"old".to_vec())]
    );
    assert_eq!(
        old.lookup(INDEX, b"old").unwrap(),
        MvccLookup::Found(b"r".to_vec())
    );
    assert_eq!(
        db.snapshot().lookup(INDEX, b"new").unwrap(),
        MvccLookup::Found(b"r".to_vec())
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
        MvccLookup::Found(b"again".to_vec())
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
    assert_eq!(
        old.lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(b"old".to_vec())
    );
    assert_ne!(original, db.core.buffer.pin(key).unwrap().frame_ref());
    update(&db);
    assert_eq!(db.trim_cache().unwrap(), 2);
    assert_eq!(
        old.lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(b"old".to_vec())
    );
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(b"new".to_vec())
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
                    assert_eq!(old.lookup(ROWS, b"r").unwrap(), MvccLookup::Found(vec![0]));
                }
            });
        }
        barrier.wait();
        for n in 1..=24u8 {
            db.commit(&[put(ROWS, b"r", &[n])]).unwrap();
            assert_eq!(
                db.snapshot().lookup(ROWS, b"r").unwrap(),
                MvccLookup::Found(vec![n])
            );
        }
    });
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(vec![24])
    );
}
