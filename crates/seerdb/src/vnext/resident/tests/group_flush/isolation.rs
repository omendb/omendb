use super::*;

fn parked(db: &ResidentDatabase, count: usize) {
    let deadline = Instant::now() + TIMEOUT;
    while *db.core.waits.parked.lock().unwrap() != count {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
}

fn seeded(path: &Path) {
    let db = ResidentDatabase::create(path).unwrap();
    db.commit(&[put(ROWS, b"r", &[3]), put(ROWS, b"other", &[7])])
        .unwrap();
}

#[test]
fn recheck_only_the_original_target_after_commit_delete_or_abort() {
    for point in ["update", "deplete", "delete", "abort"] {
        let dir = tempfile::tempdir().unwrap();
        seeded(dir.path());
        let (db, _device, wait, resume) = paused_store(dir.path(), point);
        let scan = db.snapshot();
        assert_eq!(scan.lookup(ROWS, b"r").unwrap(), MvccLookup::Found(vec![3]));
        let cancel = Arc::new(AtomicBool::new(false));
        let mut target = put(ROWS, b"r", &[2]);
        match point {
            "deplete" => target.value = Some(&[0]),
            "delete" => target.value = None,
            _ => {}
        }
        let batch = db
            .prepare(&[target, put(ROWS, b"other", &[8])], &cancel)
            .unwrap();
        let leader = db.dispatch(batch, Some(&cancel)).unwrap();
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
        cancel.store(point == "abort", Ordering::Release);
        resume.send(()).unwrap();
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 2);
        let fresh = std::thread::scope(|scope| {
            let waiter = scope.spawn(|| db.waiter().recheck(ROWS, b"r", TIMEOUT));
            parked(&db, 1);
            assert_eq!(db.core.preparing.load(Ordering::Acquire), 1);
            assert!(db.trim_cache().unwrap() > 0);
            assert!(!waiter.is_finished());
            resume.send(()).unwrap();
            waiter.join().unwrap().unwrap()
        });
        let result = leader.recv_timeout(TIMEOUT).unwrap();
        if point == "abort" {
            assert!(matches!(result, Err(ResidentError::Cancelled)));
        } else {
            assert_eq!(result.unwrap().csn.get(), 2);
        }
        assert_eq!(
            scan.lookup(ROWS, b"other").unwrap(),
            MvccLookup::Found(vec![7])
        );
        assert_eq!(scan.lookup(ROWS, b"r").unwrap(), MvccLookup::Found(vec![3]));
        match fresh.value() {
            MvccLookup::Deleted => assert_eq!(point, "delete"),
            MvccLookup::Found(v) if v == &[0] => assert_eq!(point, "deplete"),
            MvccLookup::Found(v) => {
                let remaining = v[0] - 1;
                assert_eq!(remaining, if point == "abort" { 2 } else { 1 });
                fresh.commit(&[put(ROWS, b"r", &[remaining])]).unwrap();
                assert_eq!(
                    db.snapshot().lookup(ROWS, b"r").unwrap(),
                    MvccLookup::Found(vec![remaining])
                );
            }
            _ => panic!("lost target"),
        }
    }
}

#[test]
fn bounded_waits_cancel_or_time_out_without_affecting_the_writer() {
    let dir = tempfile::tempdir().unwrap();
    seeded(dir.path());
    let (db, _device, wait, resume) = paused_store(dir.path(), "wait");
    let batch = db
        .prepare(&[put(ROWS, b"r", &[2])], &AtomicBool::new(false))
        .unwrap();
    let leader = db.dispatch(batch, None).unwrap();
    assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
    let cancel = db.waiter();
    let stale = std::thread::scope(|scope| {
        let a = scope.spawn(|| cancel.recheck(ROWS, b"r", TIMEOUT));
        let b = scope.spawn(|| db.waiter().recheck(ROWS, b"r", TIMEOUT));
        parked(&db, 2);
        assert!(matches!(
            db.waiter().recheck(ROWS, b"r", TIMEOUT),
            Err(ResidentError::Busy)
        ));
        assert_eq!(
            db.waiter()
                .recheck(ROWS, b"other", Duration::ZERO)
                .unwrap()
                .value(),
            &MvccLookup::Found(vec![7])
        );
        cancel.cancel();
        assert!(matches!(a.join().unwrap(), Err(ResidentError::Cancelled)));
        assert!(matches!(
            db.waiter().recheck(ROWS, b"r", Duration::from_millis(1)),
            Err(ResidentError::WaitTimeout)
        ));
        resume.send(()).unwrap();
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 2);
        parked(&db, 1);
        resume.send(()).unwrap();
        b.join().unwrap().unwrap()
    });
    assert_eq!(leader.recv_timeout(TIMEOUT).unwrap().unwrap().csn.get(), 2);
    assert_eq!(stale.value(), &MvccLookup::Found(vec![2]));
    db.commit(&[put(ROWS, b"r", &[1])]).unwrap();
    assert!(matches!(
        stale.commit(&[put(ROWS, b"r", &[1])]),
        Err(ResidentError::SerializationFailure)
    ));
    assert_eq!(db.core.writer.lock().unwrap().last_owner, 3);
}

#[test]
fn unpublished_winner_invalidates_each_kind_of_observation() {
    for observation in ["point", "absence", "empty", "range", "creation"] {
        let dir = tempfile::tempdir().unwrap();
        seeded(dir.path());
        let (db, device, wait, resume) = paused_store(dir.path(), observation);
        let barrier = device.clone();
        assert!(
            db.core
                .frontier
                .before_publish
                .set(Box::new(move |end| {
                    if end.get() == 2 {
                        barrier.pause(5);
                    }
                }))
                .is_ok()
        );
        let observe = |view: &ResidentSnapshot<'_>| match observation {
            "point" => assert_eq!(view.lookup(ROWS, b"r").unwrap(), MvccLookup::Found(vec![3])),
            "absence" => assert_eq!(view.lookup(ROWS, b"s").unwrap(), MvccLookup::NotFound),
            "empty" => assert!(view.range(ROWS, b"s", b"z").unwrap().is_empty()),
            "range" => assert_eq!(
                view.range(ROWS, b"r", b"z").unwrap(),
                vec![(b"r".to_vec(), vec![3])]
            ),
            "creation" => assert_eq!(view.created_at(INDEX).unwrap(), None),
            _ => unreachable!(),
        };
        let batch = db
            .prepare(
                &[
                    put(ROWS, b"r", &[2]),
                    put(ROWS, b"s", &[1]),
                    put(INDEX, b"s", b"r"),
                ],
                &AtomicBool::new(false),
            )
            .unwrap();
        let leader = db.dispatch(batch, None).unwrap();
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
        let candidate = db.snapshot();
        observe(&candidate);
        let writes = [put(CREATED, b"derived", b"stale")];
        let pending = std::thread::scope(|scope| {
            let follower = scope.spawn(|| candidate.commit(&writes));
            wait_for_join(&db);
            resume.send(()).unwrap();
            // Both decisions are on disk. Neither status is published.
            assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 4);
            let pending = db.snapshot();
            observe(&pending);
            assert_eq!(pending.cut().get(), 1);
            let waiter = scope.spawn(|| db.waiter().recheck(ROWS, b"s", TIMEOUT));
            parked(&db, 1);
            resume.send(()).unwrap();
            // Even terminal statuses do not entitle a waiter to a new cut.
            assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 5);
            assert_eq!(
                db.core.statuses.status(TxnId::new(3)).unwrap(),
                Some(TransactionStatus::Aborted)
            );
            observe(&db.snapshot());
            assert!(!waiter.is_finished() && !follower.is_finished());
            resume.send(()).unwrap();
            assert_eq!(
                waiter.join().unwrap().unwrap().value(),
                &MvccLookup::Found(vec![1])
            );
            assert!(matches!(
                follower.join().unwrap(),
                Err(ResidentError::SerializationFailure)
            ));
            pending
        });
        assert_eq!(leader.recv_timeout(TIMEOUT).unwrap().unwrap().csn.get(), 2);
        assert!(matches!(
            pending.commit(&writes),
            Err(ResidentError::SerializationFailure)
        ));
        assert_eq!(db.core.writer.lock().unwrap().last_owner, 3);
        assert_eq!(db.snapshot().created_at(CREATED).unwrap(), None);
        assert_eq!(db.snapshot().created_at(INDEX).unwrap().unwrap().get(), 2);
        assert_eq!(
            db.snapshot().range(ROWS, b"r", b"z").unwrap(),
            vec![(b"r".to_vec(), vec![2]), (b"s".to_vec(), vec![1])]
        );
    }
}

#[test]
fn failed_or_unwound_group_wakes_waiters_fenced() {
    for point in ["error", "unwind"] {
        let dir = tempfile::tempdir().unwrap();
        seeded(dir.path());
        let (db, _device, wait, resume) = paused_store(dir.path(), point);
        let batch = db
            .prepare(&[put(ROWS, b"r", &[2])], &AtomicBool::new(false))
            .unwrap();
        let leader = db.dispatch(batch, None).unwrap();
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
        resume.send(()).unwrap();
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 2);
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| db.waiter().recheck(ROWS, b"r", TIMEOUT));
            parked(&db, 1);
            resume.send(()).unwrap();
            assert!(matches!(waiter.join().unwrap(), Err(ResidentError::Fenced)));
        });
        assert!(!matches!(
            leader.recv_timeout(TIMEOUT),
            Ok(Ok(_)) | Err(mpsc::RecvTimeoutError::Timeout)
        ));
    }
}
