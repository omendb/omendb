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
    assert_eq!(retired.wal_bytes, None);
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

fn single_write_limits() -> ResidentLimits {
    ResidentLimits {
        pinned_wal_bytes: Layout::Standard.install_bytes(2 * FRAMES.ilog2() as usize + 3)
            + redo::OUTCOME,
        ..ResidentLimits::default()
    }
}

#[test]
fn checkpoint_only_for_releasable_debt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create_with_limits(path, single_write_limits()).unwrap();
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
    assert_eq!(reopen(path).unwrap().snapshot().cut(), pos.csn);
}

#[test]
fn combined_pressure_retries_rotation_then_checkpoints_with_a_retired_reader() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    for _ in 0..MAX_INSTALLS {
        db.commit(&[put(ROWS, b"r", b"v")]).unwrap();
    }
    drop(db);
    let mut db =
        after_release(|| ResidentDatabase::open_with_limits(path, single_write_limits())).unwrap();
    let reader = db.reader();
    let before = selected(path);
    let debt = db.pressure().pinned_wal_bytes.unwrap();
    assert!(debt > 0);
    let next = [put(ROWS, b"other", b"first")];
    let Err(ResidentError::CopyPressure { required }) = db.commit_with_maintenance(&next, 0) else {
        panic!("expected rotation budget")
    };
    checkpoint::DENY_EXTENTS.set(true);
    let refused = db.commit_with_maintenance(&next, required);
    checkpoint::DENY_EXTENTS.set(false);
    assert!(matches!(refused, Err(ResidentError::Io(e)) if e.kind() == io::ErrorKind::StorageFull));
    assert_eq!(selected(path), before);
    assert_eq!(db.pressure().pinned_wal_bytes, Some(debt));
    assert_eq!(db.snapshot().cut().get(), MAX_INSTALLS);
    assert_eq!(db.snapshot().lookup(ROWS, b"other").unwrap(), None);
    let pos = db.commit_with_maintenance(&next, required).unwrap();
    assert_eq!((pos.csn.get(), pos.lsn.segment()), (MAX_INSTALLS + 1, 1));

    // The retired reader blocks another rotation, not a WAL-only checkpoint.
    let successor = selected(path);
    let update = [put(ROWS, b"other", b"second")];
    let Err(ResidentError::CopyPressure { required }) = db.commit_with_maintenance(&update, 0)
    else {
        panic!("expected successor checkpoint budget")
    };
    assert_eq!(selected(path), successor);
    let pos = db.commit_with_maintenance(&update, required).unwrap();
    assert_eq!((pos.csn.get(), pos.lsn.segment()), (MAX_INSTALLS + 2, 1));
    assert_ne!(selected(path), successor);
    assert_eq!(reader.lookup(ROWS, b"r").unwrap(), Some(b"v".to_vec()));
    assert_eq!(reader.lookup(ROWS, b"other").unwrap(), None);
    drop(reader);
    drop(db);
    let mut db = reopen(path).unwrap();
    assert_eq!(db.snapshot().cut().get(), MAX_INSTALLS + 2);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"other").unwrap(),
        Some(b"second".to_vec())
    );
    let pos = db
        .commit_with_maintenance(&[put(ROWS, b"other", b"third")], 0)
        .unwrap();
    assert_eq!(pos.csn.get(), MAX_INSTALLS + 3);
    drop(db);
    let db = reopen(path).unwrap();
    assert_eq!(db.snapshot().cut(), pos.csn);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"other").unwrap(),
        Some(b"third".to_vec())
    );
}

// Armed only inside an isolated crash child; the grant runs on its worker.
pub(in crate::vnext::resident) static DENY_REARM: AtomicBool = AtomicBool::new(false);

// Wrap only the assembled successor, after its real seed reservation.
// The shared maintenance caller dispatches directly to the new worker.
pub(in crate::vnext::resident) fn successor_log(
    wal: SegmentedFileLogDevice,
) -> Arc<dyn ResidentLog> {
    if std::env::var("SEER_RESIDENT_CRASH_POINT").is_ok_and(|p| p.starts_with("successor-")) {
        Arc::new(RefuseOnce {
            wal,
            calls: Default::default(),
            expected: Layout::Standard.growth(MAX_INSTALLS, FRAMES - 1),
        })
    } else {
        Arc::new(wal)
    }
}

fn pending() -> [ResidentWrite<'static>; 2] {
    [put(ROWS, b"r", b"after"), put(INDEX, b"after", b"r")]
}

pub(super) fn refuse_successor(path: &Path, point: &str) -> ! {
    let db = reopen(path).unwrap().into_shared();
    let old = db.snapshot().unwrap();
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"before".to_vec()));
    let before = selected(path);
    let base = OnceLock::new();
    for (stage, budget) in [
        ("successor-wal", u64::MAX),
        ("successor-undo", 0),
        ("successor-checkpoint", 0),
    ] {
        let Err(ResidentError::Io(error)) = db.commit_with_maintenance(&pending(), budget) else {
            panic!("expected admission refusal at {stage}");
        };
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
        let live = db.current().unwrap();
        let usage = live.pressure();
        assert!(!usage.fenced);
        assert_eq!(usage.preparations, 0);
        assert_eq!(usage.current.epoch, 1);
        assert_eq!(usage.current.visible, old.cut());
        assert_eq!(usage.pinned_wal_bytes, Some(0));
        assert_eq!(usage.current.durable_undo_records, 0);
        assert_eq!(
            fs::metadata(undo_store::epoch_path(path, 1)).unwrap().len(),
            undo_store::UNDO_HEADER_BYTES as u64
        );
        let wal = crate::vnext::segment_log::segment_path(&path.join("wal"), 1);
        assert_eq!(
            Some(fs::metadata(wal).unwrap().len()),
            usage.current.wal_bytes
        );
        assert_eq!(usage.writer.unwrap().remaining_installations, MAX_INSTALLS);
        assert_eq!(
            live.snapshot().lookup(ROWS, b"r").unwrap(),
            Some(b"before".to_vec())
        );
        assert_eq!(live.snapshot().created_at(INDEX).unwrap(), None);
        assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"before".to_vec()));
        let successor = base.get_or_init(|| selected(path));
        assert_ne!(successor, &before);
        assert_eq!(&selected(path), successor);
        let writer = live.core.writer.lock().unwrap();
        assert_eq!(writer.last_owner, MAX_INSTALLS);
        assert!(matches!(
            (stage, &writer.reservation),
            ("successor-wal", Reservation::Wal { .. })
                | ("successor-undo", Reservation::Undo)
                | ("successor-checkpoint", Reservation::Ready)
        ));
        if point == stage {
            exit(42);
        }
        // Leave earlier grants in place. Retrying must not charge them twice.
        let ceiling = &live.core.undo.reservation_ceiling;
        if stage == "successor-undo" {
            ceiling.store(u64::MAX, Ordering::Relaxed);
            DENY_REARM.store(true, Ordering::Relaxed);
        } else {
            // Refuse the first undo request and any duplicate after rearm fails.
            ceiling.store(0, Ordering::Relaxed);
        }
    }
    assert!(matches!(
        old.commit(&pending()),
        Err(ResidentError::SerializationFailure)
    ));
    DENY_REARM.store(false, Ordering::Relaxed);
    let pos = db.commit_with_maintenance(&pending(), 0).unwrap();
    assert_eq!((pos.csn.get(), pos.lsn.segment()), (MAX_INSTALLS + 1, 1));
    assert_eq!(point, "successor-retry");
    exit(42);
}

#[test]
fn successor_grant_refusals_preserve_the_selected_epoch_and_allow_retry() {
    for point in [
        "successor-wal",
        "successor-undo",
        "successor-checkpoint",
        "successor-retry",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = ResidentDatabase::create(path).unwrap();
        for _ in 0..MAX_INSTALLS {
            db.commit(&[put(ROWS, b"r", b"before")]).unwrap();
        }
        // Reopen in the child leaves no standing checkpoint grant to transfer.
        drop(db);
        crash(path, point);
        if point == "successor-checkpoint" {
            assert_eq!(
                fs::metadata(path.join("resident.reserve")).unwrap().len(),
                0
            );
        }
        if point != "successor-retry" {
            let mut db = reopen(path).unwrap();
            assert_eq!(db.pressure().current.epoch, 1);
            assert_eq!(db.snapshot().cut().get(), MAX_INSTALLS);
            assert_eq!(
                db.snapshot().lookup(ROWS, b"r").unwrap(),
                Some(b"before".to_vec())
            );
            assert_eq!(db.snapshot().created_at(INDEX).unwrap(), None);
            let pos = db.commit_with_maintenance(&pending(), 0).unwrap();
            assert_eq!((pos.csn.get(), pos.lsn.segment()), (MAX_INSTALLS + 1, 1));
        }
        let db = reopen(path).unwrap();
        assert_eq!(db.snapshot().cut().get(), MAX_INSTALLS + 1);
        assert_eq!(
            db.snapshot().lookup(ROWS, b"r").unwrap(),
            Some(b"after".to_vec())
        );
        assert_eq!(
            db.snapshot().lookup(INDEX, b"after").unwrap(),
            Some(b"r".to_vec())
        );
    }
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
