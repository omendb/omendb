use super::*;

const TWO_WRITES: u64 = Layout::Standard.install_bytes(2 * ONE_PATH) + redo::OUTCOME;
const ONE_PATH: usize = 2 * FRAMES.ilog2() as usize + 3;

fn end(db: &ResidentDatabase) -> u64 {
    db.core.wal.segment().resident_end().unwrap()
}

#[test]
fn version_chunks_are_charged_before_install_and_copy() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let chunks = 2;
    let pages = ONE_PATH + chunks;
    let wal = Layout::Standard.install_bytes(pages) + redo::OUTCOME;
    let limits = ResidentLimits {
        cleanup_pages: pages - 1,
        pinned_wal_bytes: wal - 1,
        ..ResidentLimits::default()
    };
    let db = ResidentDatabase::create_with_limits(path, limits).unwrap();
    db.commit(&[put(ROWS, b"r", b"old")]).unwrap();
    db.checkpoint().unwrap();
    let start = end(&db);
    let writes = [put(ROWS, b"r", &[7; 4093])];
    assert!(matches!(
        db.commit(&writes),
        Err(ResidentError::CleanupPressure)
    ));
    assert_eq!(end(&db), start);
    drop(db);
    let limits = ResidentLimits {
        cleanup_pages: pages,
        ..limits
    };
    let db = after_release(|| ResidentDatabase::open_with_limits(path, limits)).unwrap();
    assert!(matches!(
        db.commit(&writes),
        Err(ResidentError::WalPressure)
    ));
    assert_eq!(end(&db), start);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"old".to_vec())
    );
    drop(db);
    let limits = ResidentLimits {
        pinned_wal_bytes: wal,
        ..limits
    };
    let db = after_release(|| ResidentDatabase::open_with_limits(path, limits)).unwrap();
    assert_eq!(db.commit(&writes).unwrap().csn.get(), 2);
    let manifest = 160 + 32 + 16 + 2 * 32;
    let required = manifest + 3 * Layout::Standard.image_bytes();
    assert!(matches!(db.checkpoint_with_budget(required - 1),
        Err(ResidentError::CopyPressure{required: bytes}) if bytes == required));
    db.checkpoint_with_budget(required).unwrap();
    // The unchanged chunks retain their old placements.
    db.checkpoint_with_budget(manifest).unwrap();
    drop(db);
    assert_eq!(
        reopen(path).unwrap().snapshot().lookup(ROWS, b"r").unwrap(),
        Some(vec![7; 4093])
    );
}

#[derive(Clone, Copy, Debug)]
enum Budget {
    Owner,
    Cleanup,
    Wal,
}

#[test]
fn independent_follower_refusals_preserve_leader_completion() {
    for budget in [Budget::Owner, Budget::Cleanup, Budget::Wal] {
        let dir = tempfile::tempdir().unwrap();
        let db = ResidentDatabase::create(dir.path()).unwrap();
        let start = end(&db);
        db.commit(&[put(ROWS, b"r", b"old")]).unwrap();
        let pair = end(&db) - start;
        db.checkpoint().unwrap();
        drop(db);

        let mut limits = ResidentLimits::default();
        match budget {
            Budget::Owner => limits.owners = 1,
            Budget::Cleanup => limits.cleanup_pages = ONE_PATH,
            // One byte short only if both pending outcomes are charged.
            Budget::Wal => limits.pinned_wal_bytes = pair + TWO_WRITES - 1,
        }
        let (db, device, wait, resume) = paused_with_limits(dir.path(), "pressure", limits);
        let old = db.snapshot();
        let before = end(&db);
        let submit = |writes: &[ResidentWrite<'_>]| {
            let batch = db.prepare(writes, &AtomicBool::new(false)).unwrap();
            db.dispatch(batch, None).unwrap()
        };
        let leader = submit(&[put(ROWS, b"r", b"new")]);
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
        assert_eq!(end(&db) - before, pair - redo::OUTCOME);
        // The checkpoint ends inside this installation. Its first byte
        // must stay pinned even though all its page images were scanned.
        assert_eq!(db.checkpoint().unwrap(), old.cut());
        let writes = [put(INDEX, b"x", b"one"), put(INDEX, b"y", b"two")];
        let follower = submit(&writes);
        let pressure = db.pressure();
        assert!(pressure.writer.is_none());
        assert_eq!(pressure.preparations, pressure.preparation_limit);
        assert_eq!(pressure.current.visible, old.cut());
        assert_eq!(pressure.current.durable_undo_records, 1);
        assert_eq!(pressure.current.wal_bytes, Some(end(&db)));
        assert_eq!(pressure.pinned_wal_bytes, Some(pair - redo::OUTCOME));
        assert_eq!(pressure.limits.pinned_wal_bytes, limits.pinned_wal_bytes);
        resume.send(()).unwrap();
        let error = follower.recv_timeout(TIMEOUT).unwrap().unwrap_err();
        assert!(
            matches!(
                (budget, &error),
                (Budget::Owner, ResidentError::OwnerPressure)
                    | (Budget::Cleanup, ResidentError::CleanupPressure)
                    | (Budget::Wal, ResidentError::WalPressure)
            ),
            "{budget:?}: {error}"
        );
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 2);
        assert_eq!(db.snapshot().cut(), old.cut());
        assert_eq!(db.core.statuses.status(TxnId::new(3)).unwrap(), None);
        assert!(db.core.objects[1].get().is_none());
        assert_eq!(end(&db), before + pair);
        let synced = db.pressure();
        assert_eq!(synced.pinned_wal_bytes, Some(pair));
        assert_eq!(synced.current.visible, old.cut());
        assert_eq!(db.trim_cache().unwrap(), 1);
        resume.send(()).unwrap();
        assert_eq!(leader.recv_timeout(TIMEOUT).unwrap().unwrap().csn.get(), 2);
        let retry = match budget {
            Budget::Owner => &writes[..],
            Budget::Cleanup => {
                assert!(matches!(
                    db.commit(&writes),
                    Err(ResidentError::CleanupPressure)
                ));
                &writes[..1]
            }
            Budget::Wal => {
                assert!(matches!(
                    db.commit(&writes),
                    Err(ResidentError::WalPressure)
                ));
                assert_eq!(db.checkpoint().unwrap().get(), 2);
                &writes[..]
            }
        };
        assert_eq!(db.commit(retry).unwrap().csn.get(), 3);
        assert_eq!(device.frames.load(Ordering::Relaxed), 4);
        assert_eq!(db.core.statuses.status(TxnId::new(2)).unwrap(), None);
        assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
        assert_eq!(old.created_at(INDEX).unwrap(), None);
        drop(device);
        drop(db);
        let db = reopen(dir.path()).unwrap();
        assert_eq!(db.core.writer.lock().unwrap().last_owner, 3);
        assert_eq!(
            db.snapshot().range(INDEX, b"", b"z").unwrap().len(),
            retry.len()
        );
        assert_eq!(
            db.commit(&[put(ROWS, b"r", b"after")]).unwrap().csn.get(),
            4
        );
        drop(db);
        let db = reopen(dir.path()).unwrap();
        assert_eq!(
            db.snapshot().lookup(ROWS, b"r").unwrap(),
            Some(b"after".to_vec())
        );
    }
}

#[test]
fn repeated_certification_losses_charge_chunks_and_block_retry_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    let start = end(&db);
    db.commit(&[put(ROWS, b"r", b"old")]).unwrap();
    let pair = end(&db) - start;
    db.checkpoint().unwrap();
    drop(db);

    // Exactly one single-leaf leader pair plus the follower's worst-case
    // installation and outcome. The folded leader releases its worklist.
    let chunks = 2 * 17;
    let pages = 2 * ONE_PATH + chunks;
    let limits = ResidentLimits {
        cleanup_pages: pages,
        pinned_wal_bytes: pair + Layout::Standard.install_bytes(pages) + redo::OUTCOME,
        ..ResidentLimits::default()
    };
    let (db, device, wait, resume) = paused_with_limits(path, "certify", limits);
    let large = vec![7; overflow::MAX_VALUE];
    let writes = [put(ROWS, b"x", &large), put(ROWS, b"y", &large)];
    for round in 0..3 {
        if round != 0 {
            db.checkpoint().unwrap();
        }
        let start = end(&db);
        let view = db.snapshot();
        // Disjoint intents pass the join screen. Only final certification
        // sees that the leader replaced the row this follower read.
        assert!(view.lookup(ROWS, b"r").unwrap().is_some());
        let leader = db
            .prepare(&[put(ROWS, b"r", &[round as u8])], &AtomicBool::new(false))
            .unwrap();
        let result = db.dispatch(leader, None).unwrap();
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 4 * round + 1);
        std::thread::scope(|scope| {
            let follower = scope.spawn(|| view.commit(&writes));
            wait_for_join(&db);
            resume.send(()).unwrap();
            assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 4 * round + 4);
            resume.send(()).unwrap();
            assert!(matches!(
                follower.join().unwrap(),
                Err(ResidentError::SerializationFailure)
            ));
        });
        assert_eq!(
            result.recv_timeout(TIMEOUT).unwrap().unwrap().csn.get(),
            round as u64 + 2
        );
        let pressure = db.pressure();
        let writer = pressure.writer.unwrap();
        assert_eq!(writer.cleanup_pages, chunks + 1);
        assert_eq!(
            writer.remaining_installations,
            MAX_INSTALLS - 1 - 2 * (round as u64 + 1)
        );
        assert_eq!(
            pressure.current.allocated_pages,
            Some(1 + (round + 1) * chunks)
        );
        // Both pairs carry one leaf and the same directory. The loser
        // also logged every chunk, despite contributing no visible rows.
        let chunk_bytes =
            Layout::Standard.install_bytes(chunks) - Layout::Standard.install_bytes(0);
        assert_eq!(end(&db) - start, 2 * pair + chunk_bytes);
        assert_eq!(pressure.pinned_wal_bytes, Some(end(&db) - start));
        assert_eq!(
            db.reader().range(ROWS, &[], b"z").unwrap(),
            vec![(b"r".to_vec(), vec![round as u8])]
        );
    }
    assert_eq!(device.syncs.load(Ordering::Relaxed), 3);
    let debt = db.pressure().pinned_wal_bytes;
    drop(device);
    drop(db);

    let db = after_release(|| ResidentDatabase::open_with_limits(path, limits)).unwrap();
    assert_eq!(db.pressure().pinned_wal_bytes, debt);
    let before = end(&db);
    let x = vec![8; overflow::MAX_VALUE];
    let y = vec![9; overflow::MAX_VALUE];
    let retry = [put(ROWS, b"x", &x), put(ROWS, b"y", &y)];
    assert!(matches!(db.commit(&retry), Err(ResidentError::WalPressure)));
    assert_eq!(end(&db), before);
    assert_eq!(db.pressure().current.allocated_pages, Some(1 + 3 * chunks));
    assert_eq!(
        db.reader().range(ROWS, &[], b"z").unwrap(),
        vec![(b"r".to_vec(), vec![2])]
    );
    assert_eq!(db.checkpoint().unwrap().get(), 4);
    assert_eq!(db.commit(&retry).unwrap().csn.get(), 5);
    drop(db);
    let db = reopen(path).unwrap();
    for write in retry {
        assert_eq!(
            db.reader().lookup(ROWS, write.key).unwrap().as_deref(),
            write.value
        );
    }
}

#[test]
fn folding_reuses_cleanup_space_but_abort_keeps_wal_debt() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    let before = end(&db);
    db.commit(&[put(ROWS, b"r", b"old")]).unwrap();
    let pair = end(&db) - before;
    db.checkpoint().unwrap();
    drop(db);

    // Exactly enough for one worklist and both outcomes. Either
    // installation alone leaves enough WAL for another short write.
    let limits = ResidentLimits {
        cleanup_pages: ONE_PATH,
        pinned_wal_bytes: pair + Layout::Standard.install_bytes(ONE_PATH) + redo::OUTCOME,
        ..ResidentLimits::default()
    };
    let (db, device, wait, resume) = paused_with_limits(dir.path(), "fold", limits);
    let old = db.snapshot();
    let cancel = Arc::new(AtomicBool::new(false));
    let prepare = |key: &[u8]| db.prepare(&[put(ROWS, key, b"new")], &cancel).unwrap();
    let leader = db.dispatch(prepare(b"r"), Some(&cancel)).unwrap();
    assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
    let follower = db.dispatch(prepare(b"s"), None).unwrap();
    cancel.store(true, Ordering::Release);
    resume.send(()).unwrap();
    assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 4);
    resume.send(()).unwrap();
    assert!(matches!(
        leader.recv_timeout(TIMEOUT).unwrap(),
        Err(ResidentError::Cancelled)
    ));
    assert_eq!(
        follower.recv_timeout(TIMEOUT).unwrap().unwrap().csn.get(),
        2
    );
    assert_eq!(db.trim_cache().unwrap(), 1);
    let retry = [put(ROWS, b"t", b"ok")];
    assert!(matches!(db.commit(&retry), Err(ResidentError::WalPressure)));
    for id in 2..=3 {
        assert_eq!(db.core.statuses.status(TxnId::new(id)).unwrap(), None);
    }
    assert_eq!(old.lookup(ROWS, b"s").unwrap(), None);
    // Even with pinned WAL exhausted and no new checkpoint extents
    // available, the admitted group owns a complete replacement.
    super::super::checkpoint::DENY_EXTENTS.set(true);
    assert_eq!(db.checkpoint().unwrap().get(), 2);
    super::super::checkpoint::DENY_EXTENTS.set(false);
    assert_eq!(db.commit(&retry).unwrap().csn.get(), 3);
    drop(device);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"old".to_vec())
    );
    assert_eq!(
        db.snapshot().lookup(ROWS, b"s").unwrap(),
        Some(b"new".to_vec())
    );
}

#[test]
fn replay_debt_survives_reopen_and_failed_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let limits = ResidentLimits {
        pinned_wal_bytes: TWO_WRITES,
        ..ResidentLimits::default()
    };
    let db = ResidentDatabase::create_with_limits(dir.path(), limits).unwrap();
    seed(&db);
    let pinned = end(&db);
    let debt = db.pressure().pinned_wal_bytes.unwrap();
    assert!(debt > 0);
    drop(db);
    let db = after_release(|| ResidentDatabase::open_with_limits(dir.path(), limits)).unwrap();
    let writes = [put(ROWS, b"r", b"new"), put(INDEX, b"new", b"r")];
    assert!(matches!(
        db.checkpoint_with_budget(0),
        Err(ResidentError::CopyPressure { .. })
    ));
    assert!(matches!(
        db.commit(&writes),
        Err(ResidentError::WalPressure)
    ));
    let scratch = dir.path().join("resident.build");
    fs::create_dir(&scratch).unwrap();
    assert!(matches!(db.checkpoint(), Err(ResidentError::Io(_))));
    fs::remove_dir(scratch).unwrap();
    assert!(matches!(
        db.commit(&writes),
        Err(ResidentError::WalPressure)
    ));
    assert_eq!(end(&db), pinned);
    assert_eq!(db.pressure().pinned_wal_bytes, Some(debt));
    assert_eq!(db.core.undo.durable_version(), None);
    // The smaller grant still fits without advancing the checkpoint.
    assert_eq!(
        db.commit(&[put(ROWS, b"s", b"small")]).unwrap().csn.get(),
        2
    );
    assert_eq!(db.checkpoint().unwrap().get(), 2);
    assert_eq!(db.commit(&writes).unwrap().csn.get(), 3);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"new".to_vec())
    );
}
