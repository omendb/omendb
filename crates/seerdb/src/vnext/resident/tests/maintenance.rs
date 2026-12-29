use super::*;

fn selected(path: &Path) -> Vec<u8> {
    fs::read(path.join("resident.base")).unwrap()
}

#[test]
fn hot_overflow_reuses_pages_under_one_lease_and_stops_at_the_second_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    let write = |db: &mut ResidentDatabase, n, budget| {
        db.commit_with_maintenance(&[put(ROWS, b"r", &vec![n; overflow::MAX_VALUE])], budget)
    };
    // One leaf plus 29 * 17 pages leaves 18, less than the next 28-page grant.
    for n in 1..=29 {
        assert_eq!(write(&mut db, n, 0).unwrap().lsn.segment(), 0);
    }
    let old = db.reader();
    let base = selected(path);
    let Err(ResidentError::CopyPressure { required }) = write(&mut db, 30, 0) else {
        panic!("expected rotation budget")
    };
    assert!(matches!(
        write(&mut db, 30, required - 1),
        Err(ResidentError::CopyPressure { required: n }) if n == required
    ));
    checkpoint::DENY_EXTENTS.set(true);
    let result = write(&mut db, 30, required);
    checkpoint::DENY_EXTENTS.set(false);
    assert!(matches!(result, Err(ResidentError::Io(e)) if e.kind() == io::ErrorKind::StorageFull));
    assert_eq!(selected(path), base);
    assert_eq!(db.core.writer.lock().unwrap().last_owner, 29);
    assert_eq!(db.preparing.load(Ordering::Acquire), 0);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(vec![29; overflow::MAX_VALUE])
    );
    // The next epoch retains one value. Writes 31 through 57 need no copy
    // budget even though the old cut still owns its original pages.
    for n in 30..=57 {
        let pos = write(&mut db, n, if n == 30 { required } else { 0 }).unwrap();
        assert_eq!(pos.csn.get(), u64::from(n));
        assert_eq!(pos.lsn.segment(), 1);
    }
    let selected_one = selected(path);
    assert!(matches!(
        write(&mut db, 58, u64::MAX),
        Err(ResidentError::EpochPressure)
    ));
    assert_eq!(db.snapshot().cut().get(), 57);
    assert_eq!(selected(path), selected_one);
    assert_eq!(
        old.lookup(ROWS, b"r").unwrap(),
        Some(vec![29; overflow::MAX_VALUE])
    );
    drop(old);
    let pos = write(&mut db, 58, required).unwrap();
    assert_eq!((pos.csn.get(), pos.lsn.segment()), (58, 2));
    drop(db);
    let mut db = reopen(path).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(vec![58; overflow::MAX_VALUE])
    );
    assert_eq!(write(&mut db, 59, 0).unwrap().csn.get(), 59);
    drop(db);
    assert_eq!(reopen(path).unwrap().snapshot().cut().get(), 59);
}

#[test]
fn impossible_and_live_set_pressure_do_not_publish_a_useless_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    let value = vec![5; overflow::MAX_VALUE];
    let keys: Vec<_> = (0..MAX_WRITES as u8).map(|n| [n]).collect();
    let batch: Vec<_> = keys.iter().map(|key| put(ROWS, key, &value)).collect();
    for write in &batch[..29] {
        db.commit(std::slice::from_ref(write)).unwrap();
    }
    let before = selected(path);
    assert!(matches!(
        db.commit_with_maintenance(&batch, u64::MAX),
        Err(ResidentError::BatchTooLarge)
    ));
    assert!(matches!(
        db.commit_with_maintenance(&batch[29..30], 0),
        Err(ResidentError::PagePressure)
    ));
    assert_eq!(selected(path), before);
    assert!(!undo_store::epoch_path(path, 1).exists());
    assert_eq!(db.core.writer.lock().unwrap().last_owner, 29);
    db.rotate(u64::MAX).unwrap();
    assert!(matches!(
        db.commit_with_maintenance(&batch[29..30], u64::MAX),
        Err(ResidentError::PagePressure)
    ));
    // A small tombstone fits, and makes the next rotation useful.
    db.commit_with_maintenance(
        &[ResidentWrite {
            object: ROWS,
            key: &keys[0],
            value: None,
        }],
        0,
    )
    .unwrap();
    let pos = db
        .commit_with_maintenance(&batch[29..30], u64::MAX)
        .unwrap();
    assert_eq!((pos.csn.get(), pos.lsn.segment()), (31, 2));
    drop(db);
    let db = reopen(path).unwrap();
    assert_eq!(db.snapshot().lookup(ROWS, &keys[0]).unwrap(), None);
    assert_eq!(db.snapshot().lookup(ROWS, &keys[29]).unwrap(), Some(value));
}

#[test]
fn checkpoint_only_for_releasable_debt_and_rotation_wins_combined_pressure() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let single = Layout::Standard.install_bytes(2 * FRAMES.ilog2() as usize + 3) + redo::OUTCOME;
    let limits = ResidentLimits {
        pinned_wal_bytes: single,
        ..ResidentLimits::default()
    };
    let mut db = ResidentDatabase::create_with_limits(path, limits).unwrap();
    let writes = [put(ROWS, b"r", b"v")];
    db.commit_with_maintenance(&writes, 0).unwrap();
    let old = db.reader();
    let before = selected(path);
    assert!(matches!(
        db.commit_with_maintenance(&[put(ROWS, b"r", &[3; 955])], u64::MAX),
        Err(ResidentError::WalPressure)
    ));
    assert_eq!(selected(path), before);
    let Err(ResidentError::CopyPressure { required }) = db.commit_with_maintenance(&writes, 0)
    else {
        panic!("expected checkpoint budget")
    };
    let pos = db.commit_with_maintenance(&writes, required).unwrap();
    assert_eq!((pos.csn.get(), pos.lsn.segment()), (2, 0));
    assert_ne!(selected(path), before);
    assert_eq!(old.cut().get(), 1);
    drop(old);
    drop(db);
    let db = reopen(path).unwrap();
    for _ in 2..MAX_INSTALLS {
        db.commit(&writes).unwrap();
    }
    drop(db);
    let mut db = after_release(|| ResidentDatabase::open_with_limits(path, limits)).unwrap();
    let before = selected(path);
    let Err(ResidentError::CopyPressure { required }) = db.commit_with_maintenance(&writes, 0)
    else {
        panic!("expected rotation budget")
    };
    assert_eq!(selected(path), before);
    let pos = db.commit_with_maintenance(&writes, required).unwrap();
    assert_eq!((pos.csn.get(), pos.lsn.segment()), (MAX_INSTALLS + 1, 1));
    drop(db);
    assert_eq!(
        reopen(path).unwrap().snapshot().cut().get(),
        MAX_INSTALLS + 1
    );
}

#[test]
fn successor_rearm_failure_keeps_the_new_epoch_without_the_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    for _ in 0..MAX_INSTALLS {
        db.commit(&[put(ROWS, b"r", b"before")]).unwrap();
    }
    db.checkpoint().unwrap();
    // Consume the standing grant and block its replacement. Rotation
    // publishes, then the successor's first worker admission must refuse.
    let spare = path.join("resident.reserve");
    fs::create_dir(&spare).unwrap();
    let write = [put(ROWS, b"r", b"after")];
    assert!(matches!(
        db.commit_with_maintenance(&write, u64::MAX),
        Err(ResidentError::Io(_))
    ));
    assert_eq!(db.core.wal.segment().resident_epoch(), 1);
    assert_eq!(db.core.writer.lock().unwrap().last_owner, MAX_INSTALLS);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"before".to_vec())
    );
    fs::remove_dir(spare).unwrap();
    drop(db);
    let mut db = reopen(path).unwrap();
    assert_eq!(db.snapshot().cut().get(), MAX_INSTALLS);
    let pos = db.commit_with_maintenance(&write, 0).unwrap();
    assert_eq!((pos.csn.get(), pos.lsn.segment()), (MAX_INSTALLS + 1, 1));
    drop(db);
    assert_eq!(
        reopen(path).unwrap().snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"after".to_vec())
    );
}

#[test]
fn process_loss_during_pressure_handoff_never_implies_the_pending_write() {
    for point in ["maintain-synced", "maintain-renamed", "maintain-ack"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = ResidentDatabase::create(path).unwrap();
        for _ in 0..MAX_INSTALLS {
            db.commit(&[put(ROWS, b"r", b"before")]).unwrap();
        }
        drop(db);
        crash(path, point);
        crash(path, "replay");
        let mut db = reopen(path).unwrap();
        let ack = point == "maintain-ack";
        let row = if ack { b"after".as_slice() } else { b"before" };
        assert_eq!(db.snapshot().cut().get(), MAX_INSTALLS + u64::from(ack));
        assert_eq!(
            db.snapshot().lookup(ROWS, b"r").unwrap(),
            Some(row.to_vec())
        );
        assert_eq!(
            db.snapshot().lookup(INDEX, b"after").unwrap(),
            ack.then(|| b"r".to_vec())
        );
        let next = db
            .commit_with_maintenance(&[put(ROWS, b"next", b"ok")], u64::MAX)
            .unwrap();
        assert_eq!(next.lsn.segment(), 1);
        drop(db);
        assert_eq!(reopen(path).unwrap().snapshot().cut(), next.csn);
    }
}
