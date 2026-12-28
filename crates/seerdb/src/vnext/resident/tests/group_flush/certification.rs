use super::*;

#[test]
fn stale_objects_fail_before_installation_and_unrelated_writes_do_not() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    let absent = db.snapshot();
    assert_eq!(absent.created_at(ROWS).unwrap(), None);
    seed(&db);
    let point = db.snapshot();
    let gap = db.snapshot();
    let range = db.snapshot();
    let unrelated = db.snapshot();
    assert_eq!(
        point.lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(b"old".to_vec())
    );
    assert_eq!(gap.lookup(ROWS, b"s").unwrap(), MvccLookup::NotFound);
    assert!(range.range(ROWS, b"s", b"z").unwrap().is_empty());
    assert_eq!(
        unrelated.created_at(INDEX).unwrap(),
        Some(CommitSeq::new(1))
    );
    db.commit(&[put(ROWS, b"s", b"new")]).unwrap();
    let writes = [put(CREATED, b"other", b"ok")];
    for stale in [absent, point, gap, range] {
        assert!(matches!(
            stale.commit(&writes),
            Err(ResidentError::SerializationFailure)
        ));
        assert_eq!(db.core.writer.lock().unwrap().last_owner, 2);
        assert!(db.core.objects[2].get().is_none());
    }
    assert_eq!(unrelated.commit(&writes).unwrap().csn.get(), 3);
}

#[test]
fn final_slot_conflict_drains_without_a_new_installation_grant() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    for n in 1..=MAX_INSTALLS - 2 {
        db.commit(&[put(ROWS, b"r", &[n as u8])]).unwrap();
    }
    drop(db);
    let (db, device, wait, resume) = paused_store(dir.path(), "last-slot");
    let old = db.snapshot();
    let follower = db.snapshot();
    assert_eq!(
        follower.lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(vec![126])
    );
    let leader = db
        .prepare(&[put(ROWS, b"r", b"last")], &AtomicBool::new(false))
        .unwrap();
    let result = db.dispatch(leader, None).unwrap();
    assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
    std::thread::scope(|scope| {
        let loser = scope.spawn(move || follower.commit(&[put(INDEX, b"x", b"loser")]));
        let deadline = Instant::now() + TIMEOUT;
        while !matches!(*db.core.window.lock().unwrap(), group::Window::Joined(..)) {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        resume.send(()).unwrap();
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 4);
        resume.send(()).unwrap();
        assert!(matches!(
            loser.join().unwrap(),
            Err(ResidentError::SerializationFailure)
        ));
    });
    assert_eq!(
        result.recv_timeout(TIMEOUT).unwrap().unwrap().csn.get(),
        MAX_INSTALLS - 1
    );
    assert_eq!(
        db.core.statuses.status(TxnId::new(MAX_INSTALLS)).unwrap(),
        Some(TransactionStatus::Aborted)
    );
    assert_eq!(db.trim_cache().unwrap(), 2);
    assert!(matches!(
        db.commit(&[put(INDEX, b"x", b"retry")]),
        Err(ResidentError::Limit)
    ));
    for n in MAX_INSTALLS - 1..=MAX_INSTALLS {
        assert_eq!(db.core.statuses.status(TxnId::new(n)).unwrap(), None);
    }
    assert!(db.core.writer.lock().unwrap().changed.is_empty());
    assert_eq!(device.frames.load(Ordering::Relaxed), 4);
    assert_eq!(
        old.lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(vec![126])
    );
    drop(device);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(db.snapshot().created_at(INDEX).unwrap(), None);
    assert_eq!(db.checkpoint().unwrap().get(), MAX_INSTALLS - 1);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(db.core.writer.lock().unwrap().last_owner, MAX_INSTALLS);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(b"last".to_vec())
    );
}

#[test]
fn repeated_final_conflicts_retain_loser_splits_and_drain_cold_owners() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    drop(db);
    let (db, device, wait, resume) = paused_store(dir.path(), "certify");
    let old = db.snapshot();
    let mut high_water = 0;
    for round in 0..4u8 {
        let view = db.snapshot();
        let prior = view.cut();
        let _ = view.lookup(ROWS, b"r").unwrap();
        let owner = 3 + 2 * u64::from(round);
        let leader = db
            .prepare(&[put(ROWS, b"r", &[round])], &AtomicBool::new(false))
            .unwrap();
        let result = db.dispatch(leader, None).unwrap();
        assert_eq!(
            wait.recv_timeout(TIMEOUT).unwrap(),
            4 * usize::from(round) + 1
        );
        if round != 0 {
            for id in [owner - 3, owner - 2] {
                assert_eq!(db.core.statuses.status(TxnId::new(id)).unwrap(), None);
            }
        }
        std::thread::scope(|scope| {
            let follower = scope.spawn(move || {
                let keys: Vec<_> = (0..31).map(|n| [round, n]).collect();
                let mut writes: Vec<_> =
                    keys.iter().map(|key| put(CREATED, key, &[7; 48])).collect();
                writes.push(put(INDEX, b"old", b"loser"));
                view.commit(&writes)
            });
            let deadline = Instant::now() + TIMEOUT;
            while !matches!(*db.core.window.lock().unwrap(), group::Window::Joined(..)) {
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
            resume.send(()).unwrap();
            assert_eq!(
                wait.recv_timeout(TIMEOUT).unwrap(),
                4 * (usize::from(round) + 1)
            );
            assert_eq!(db.snapshot().cut(), prior);
            assert_eq!(
                db.core.intents.owner(INDEX, b"old").unwrap(),
                Some(TxnId::new(owner))
            );
            assert_eq!(
                db.core.statuses.status(TxnId::new(owner)).unwrap(),
                Some(TransactionStatus::Active)
            );
            assert!(!follower.is_finished());
            assert_eq!(db.checkpoint().unwrap().get(), prior.get() + 1);
            resume.send(()).unwrap();
            assert!(matches!(
                follower.join().unwrap(),
                Err(ResidentError::SerializationFailure)
            ));
        });
        assert_eq!(
            result.recv_timeout(TIMEOUT).unwrap().unwrap().csn.get(),
            prior.get() + 1
        );
        let writer = db.core.writer.lock().unwrap();
        assert_eq!(writer.last_owner, owner);
        assert!(writer.changed.len() > 2);
        assert_eq!(writer.last_write[1].get(), 1);
        assert_eq!(writer.last_write[2].get(), 1);
        drop(writer);
        assert_eq!(
            db.core.statuses.status(TxnId::new(owner)).unwrap(),
            Some(TransactionStatus::Aborted)
        );
        let pages = db.core.objects[2]
            .get()
            .unwrap()
            .tree
            .metadata()
            .next_page()
            .get();
        assert!(pages > high_water);
        high_water = pages;
        assert_eq!(db.snapshot().created_at(CREATED).unwrap(), None);
        assert_eq!(
            db.snapshot().lookup(INDEX, b"old").unwrap(),
            MvccLookup::Found(b"r".to_vec())
        );
        assert_eq!(
            old.lookup(ROWS, b"r").unwrap(),
            MvccLookup::Found(b"old".to_vec())
        );
        assert!(db.trim_cache().unwrap() > 2);
    }
    assert_eq!(device.syncs.load(Ordering::Relaxed), 4);
    drop(device);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(db.snapshot().cut().get(), 5);
    assert_eq!(db.snapshot().created_at(CREATED).unwrap(), None);
    assert_eq!(
        db.core.objects[2]
            .get()
            .unwrap()
            .tree
            .metadata()
            .next_page()
            .get(),
        high_water
    );
    assert_eq!(
        db.commit(&[put(CREATED, b"winner", b"ok")])
            .unwrap()
            .csn
            .get(),
        6
    );
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().range(CREATED, &[], &[255]).unwrap(),
        vec![(b"winner".to_vec(), b"ok".to_vec())]
    );
}
