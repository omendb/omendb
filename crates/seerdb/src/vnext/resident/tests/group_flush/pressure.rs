use super::*;

const TWO_WRITES: u64 = redo::install_bytes(2 * ONE_PATH) + redo::OUTCOME;
const ONE_PATH: usize = 2 * FRAMES.ilog2() as usize + 3;

fn end(db: &ResidentDatabase) -> u64 {
    db.core.wal.segment().resident_end().unwrap()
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
        assert_eq!(
            old.lookup(ROWS, b"r").unwrap(),
            MvccLookup::Found(b"old".to_vec())
        );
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
            MvccLookup::Found(b"after".to_vec())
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
        pinned_wal_bytes: pair + redo::install_bytes(ONE_PATH) + redo::OUTCOME,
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
    assert_eq!(old.lookup(ROWS, b"s").unwrap(), MvccLookup::NotFound);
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
        MvccLookup::Found(b"old".to_vec())
    );
    assert_eq!(
        db.snapshot().lookup(ROWS, b"s").unwrap(),
        MvccLookup::Found(b"new".to_vec())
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
        MvccLookup::Found(b"new".to_vec())
    );
}
