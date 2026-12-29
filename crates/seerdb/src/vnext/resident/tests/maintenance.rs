use super::*;

fn selected(path: &Path) -> Vec<u8> {
    fs::read(path.join("resident.base")).unwrap()
}

#[test]
fn pressure_tracks_shared_reader_cuts_without_keeping_an_epoch_alive() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    db.commit(&[put(ROWS, b"r", b"first")]).unwrap();
    drop(db);
    let mut db = reopen(path).unwrap();
    // The lease array is relative to this open, not to CSN zero.
    let first = db.reader();
    let same = db.reader();
    db.commit(&[put(ROWS, b"r", &[8; 8192])]).unwrap();
    let second = db.reader();
    let snapshot = db.snapshot();
    let before = db.pressure();
    assert_eq!(
        before.current.readers.unwrap(),
        ResidentReaders {
            handles: 4,
            distinct_cuts: 2,
            oldest: Some(first.cut())
        }
    );
    drop(snapshot);
    drop(same);
    assert_eq!(before.current.allocated_pages, Some(4));
    assert_eq!(before.current.durable_undo_records, 1);
    let undo = undo_store::epoch_path(path, 0);
    assert_eq!(
        before.current.undo_bytes,
        Some(fs::metadata(&undo).unwrap().len())
    );
    assert_eq!(
        before.current.wal_bytes,
        Some(
            fs::metadata(path.join("wal/wal-00000000.seg"))
                .unwrap()
                .len()
        )
    );
    let writer = before.writer.unwrap();
    assert_eq!(writer.remaining_installations, MAX_INSTALLS - 2);
    assert_eq!(writer.cleanup_pages, 4);
    assert!(writer.checkpoint_reserved);
    assert!(before.pinned_wal_bytes.unwrap() > 0);
    assert!(before.retired.is_none());
    assert_eq!(db.trim_cache().unwrap(), 4);
    db.checkpoint().unwrap();
    let clean = db.pressure();
    assert_eq!(
        clean.current.allocated_pages,
        before.current.allocated_pages
    );
    assert_eq!(clean.current.wal_bytes, before.current.wal_bytes);
    assert_eq!(clean.pinned_wal_bytes, Some(0));
    assert!(!clean.writer.unwrap().checkpoint_reserved);

    db.rotate(u64::MAX).unwrap();
    assert!(!undo.exists());
    db.commit(&[put(ROWS, b"r", b"last")]).unwrap();
    assert!(matches!(
        db.rotate(u64::MAX),
        Err(ResidentError::EpochPressure)
    ));
    let blocked = db.pressure();
    let retired = blocked.retired.unwrap();
    assert_eq!((retired.epoch, blocked.current.epoch), (0, 1));
    assert_eq!(retired.wal_bytes, before.current.wal_bytes);
    assert_eq!(retired.undo_bytes, before.current.undo_bytes);
    assert_eq!(
        retired.readers.unwrap(),
        ResidentReaders {
            handles: 2,
            distinct_cuts: 2,
            oldest: Some(first.cut())
        }
    );
    assert_eq!(blocked.current.readers.unwrap().oldest, None);
    drop(first);
    assert_eq!(
        db.pressure().retired.unwrap().readers.unwrap().oldest,
        Some(second.cut())
    );
    drop(second);
    assert!(db.pressure().retired.is_none());
    db.rotate(u64::MAX).unwrap();
    assert_eq!(db.pressure().current.epoch, 2);
    assert_eq!(blocked.retired.unwrap().readers.unwrap().handles, 2);
    drop(db);
    let db = reopen(path).unwrap();
    assert_eq!(
        db.pressure().writer.unwrap().remaining_installations,
        MAX_INSTALLS
    );
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"last".to_vec())
    );
}

#[test]
fn inspection_skips_contended_components_without_consuming_a_grant() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    let before = db.pressure();
    std::thread::scope(|scope| {
        let (send, receive) = std::sync::mpsc::channel();
        let _window = db.core.window.lock().unwrap();
        let _leases = db.core.leases.lock().unwrap();
        let _parked = db.core.waits.parked.lock().unwrap();
        let handle = &db;
        scope.spawn(move || send.send(handle.pressure()).unwrap());
        let pressure = receive
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
        assert!(pressure.writer.is_none());
        assert!(pressure.current.readers.is_none());
        assert!(pressure.parked_waiters.is_none());
        assert_eq!(pressure.pinned_wal_bytes, before.pinned_wal_bytes);
        assert_eq!(pressure.preparations, 0);
        assert!(!pressure.fenced);
    });
    assert!(db.pressure().writer.unwrap().checkpoint_reserved);
    checkpoint::DENY_EXTENTS.set(true);
    db.checkpoint().unwrap();
    checkpoint::DENY_EXTENTS.set(false);
    assert_eq!(db.pressure().pinned_wal_bytes, Some(0));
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
    let pressure = db.pressure();
    assert_eq!(
        pressure.retired.unwrap().readers.unwrap().oldest,
        Some(old.cut())
    );
    assert_eq!(
        pressure.current.allocated_pages,
        Some(pressure.page_limit - 18)
    );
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
    let db = ResidentDatabase::create(path).unwrap();
    for _ in 0..MAX_INSTALLS {
        db.commit(&[put(ROWS, b"r", b"before")]).unwrap();
    }
    db.checkpoint().unwrap();
    let db = db.into_shared();
    let old = db.snapshot().unwrap();
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"before".to_vec()));
    // Consume the standing grant and block its replacement. Rotation
    // publishes, then the successor's first worker admission must refuse.
    let spare = path.join("resident.reserve");
    fs::create_dir(&spare).unwrap();
    let write = [put(ROWS, b"r", b"after")];
    assert!(matches!(
        db.commit_with_maintenance(&write, u64::MAX),
        Err(ResidentError::Io(_))
    ));
    assert_eq!(db.current().unwrap().pressure().current.epoch, 1);
    assert_eq!(db.reader().unwrap().cut(), old.cut());
    assert!(matches!(
        old.commit(&write),
        Err(ResidentError::SerializationFailure)
    ));
    assert_eq!(
        db.current().unwrap().core.writer.lock().unwrap().last_owner,
        MAX_INSTALLS
    );
    assert_eq!(
        db.reader().unwrap().lookup(ROWS, b"r").unwrap(),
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
