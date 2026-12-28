use super::*;
use std::sync::mpsc;
use std::time::Duration;

thread_local! {
    static PAUSE: std::cell::Cell<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>> = const { std::cell::Cell::new(None) };
}

pub(in crate::vnext::resident) fn stage(name: &str) {
    if name == "captured"
        && let Some((notify, resume)) = PAUSE.take()
    {
        notify.send(()).unwrap();
        resume.recv_timeout(Duration::from_secs(10)).unwrap();
    }
    if std::env::var("SEER_RESIDENT_CRASH_POINT")
        .is_ok_and(|point| point.strip_prefix("checkpoint-") == Some(name))
    {
        exit(42);
    }
}

#[test]
fn later_edits_do_not_enter_a_frozen_cut_or_wait_for_publication() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    let old = db.snapshot();
    let (notify, ready) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    std::thread::scope(|scope| {
        let handle = &db;
        let checkpoint = scope.spawn(move || {
            PAUSE.set(Some((notify, paused)));
            handle.checkpoint().unwrap()
        });
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(matches!(db.checkpoint(), Err(ResidentError::Busy)));
        update(&db);
        let keys: Vec<_> = (0..24).map(|i| [b'x', i]).collect();
        let writes: Vec<_> = keys.iter().map(|key| put(ROWS, key, &[7; 48])).collect();
        db.commit(&writes).unwrap();
        resume.send(()).unwrap();
        assert_eq!(checkpoint.join().unwrap().get(), 1);
    });
    assert_eq!(
        old.lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(b"old".to_vec())
    );
    let expected = db.snapshot().range(ROWS, &[], &[255]).unwrap();
    assert_eq!(expected.len(), 25);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(db.snapshot().range(ROWS, &[], &[255]).unwrap(), expected);
    assert_eq!(db.checkpoint().unwrap().get(), 3);
    db.commit(&[put(ROWS, b"r", b"last")]).unwrap();
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(b"last".to_vec())
    );
}

#[test]
fn interrupted_replacement_selects_old_or_complete_new_and_replays_suffix() {
    for point in ["captured", "created", "synced", "renamed", "published"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let selected = path.join("resident.base");
        let db = ResidentDatabase::create(path).unwrap();
        seed(&db);
        db.checkpoint().unwrap();
        let prior = fs::read(&selected).unwrap();
        update(&db);
        drop(db);
        for _ in 0..2 {
            crash(path, &format!("checkpoint-{point}"));
            assert_eq!(
                fs::read(&selected).unwrap() == prior,
                !matches!(point, "renamed" | "published")
            );
            crash(path, "replay");
        }
        let db = reopen(path).unwrap();
        check_recovered_pair(&db, 2, false, false);
        assert_eq!(db.checkpoint().unwrap().get(), 2);
        assert!(!path.join("resident.build").exists());
        drop(db);
        crash(path, "follow-up");
        check_recovered_pair(&reopen(path).unwrap(), 2, false, true);
    }
}

#[test]
fn missing_checkpoint_history_is_not_replaced_by_a_newer_tree() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    let path = dir.path().join(crate::vnext::store::UNDO_FILE_NAME);
    let before = fs::metadata(&path).unwrap().len();
    update(&db);
    db.checkpoint().unwrap();
    db.commit(&[put(ROWS, b"r", b"later")]).unwrap();
    drop(db);
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_len(before)
        .unwrap();
    assert!(matches!(
        reopen(dir.path()),
        Err(ResidentError::Invalid("invalid checkpoint bounds"))
    ));
}

#[test]
fn selected_base_is_mandatory_and_pins_its_wal_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    db.checkpoint().unwrap();
    let selected = path.join("resident.base");
    let prior = fs::read(&selected).unwrap();
    update(&db);
    db.checkpoint().unwrap();
    drop(db);
    let valid = fs::read(&selected).unwrap();
    fs::write(path.join("resident.build"), prior).unwrap();
    fs::remove_file(&selected).unwrap();
    assert!(matches!(reopen(path), Err(ResidentError::Io(_))));
    let mut bad = valid.clone();
    bad[0] ^= 1;
    fs::write(&selected, bad).unwrap();
    assert!(matches!(
        reopen(path),
        Err(ResidentError::Invalid("checkpoint checksum mismatch"))
    ));
    let foreign = tempfile::tempdir().unwrap();
    drop(ResidentDatabase::create(foreign.path()).unwrap());
    fs::copy(foreign.path().join("resident.base"), &selected).unwrap();
    assert!(matches!(
        reopen(path),
        Err(ResidentError::Invalid("wrong checkpoint store or format"))
    ));
    fs::write(&selected, valid).unwrap();
    let wal = path.join("wal/wal-00000000.seg");
    let file = fs::OpenOptions::new().write(true).open(wal).unwrap();
    file.set_len(file.metadata().unwrap().len() - redo::OUTCOME)
        .unwrap();
    assert!(matches!(
        reopen(path),
        Err(ResidentError::Invalid("missing checkpoint WAL prefix"))
    ));
}
