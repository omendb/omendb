use super::*;

fn wait_for_turn(db: &SharedResidentDatabase) {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        match db.current() {
            Err(ResidentError::Busy) => return,
            Ok(_) => assert!(Instant::now() < deadline),
            Err(error) => panic!("unexpected admission failure: {error:?}"),
        }
        std::thread::yield_now();
    }
}

#[test]
fn reserved_turn_drains_a_guard_and_detached_group_then_rotates_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    for _ in 1..MAX_INSTALLS {
        db.commit(&[put(ROWS, b"r", b"before")]).unwrap();
    }
    drop(db);
    let (db, device, wait, resume) = paused_store(path, "drain");
    let db = db.into_shared();
    let guard = db.current().unwrap();
    let batch = guard
        .prepare(&[put(ROWS, b"r", b"leader")], &AtomicBool::new(false))
        .unwrap();
    drop(guard.dispatch(batch, None).unwrap());
    assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
    let writes = [put(ROWS, b"r", b"next")];
    std::thread::scope(|scope| {
        let next = scope.spawn(|| db.commit_after_drain(&writes, u64::MAX, TIMEOUT));
        wait_for_turn(&db);
        assert_eq!(guard.pressure().preparations, 1);
        assert!(matches!(db.commit(&writes), Err(ResidentError::Busy)));
        assert!(matches!(
            db.commit_after_drain(&writes, 0, TIMEOUT),
            Err(ResidentError::Busy)
        ));
        let old = db.reader().unwrap();
        assert_eq!(old.cut().get(), MAX_INSTALLS - 1);
        drop(guard);
        resume.send(()).unwrap();
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 2);
        assert!(matches!(
            db.commit_with_maintenance(&writes, 0),
            Err(ResidentError::Busy)
        ));
        assert!(matches!(db.commit(&writes), Err(ResidentError::Busy)));
        assert!(!next.is_finished());
        resume.send(()).unwrap();
        let position = next.join().unwrap().unwrap();
        assert_eq!(
            (position.csn.get(), position.lsn.segment()),
            (MAX_INSTALLS + 1, 1)
        );
        assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"before".to_vec()));
    });
    assert_eq!(device.frames.load(Ordering::Relaxed), 2);
    assert_eq!(device.syncs.load(Ordering::Relaxed), 1);
    assert!(db.current().unwrap().pressure().retired.is_none());
    drop(device);
    drop(db);
    let db = reopen(path).unwrap();
    assert_eq!(db.snapshot().cut().get(), MAX_INSTALLS + 1);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"next".to_vec())
    );
}

#[test]
fn timeout_at_either_boundary_reopens_admission_without_a_late_write() {
    let dir = tempfile::tempdir().unwrap();
    drop(ResidentDatabase::create(dir.path()).unwrap());
    let (db, device, wait, resume) = paused_store(dir.path(), "timeout");
    let db = db.into_shared();
    let guard = db.current().unwrap();
    let expire = || {
        assert!(matches!(
            db.commit_after_drain(
                &[put(ROWS, b"no", b"never")],
                u64::MAX,
                Duration::from_millis(10)
            ),
            Err(ResidentError::WaitTimeout)
        ))
    };
    expire();
    assert_eq!(guard.pressure().preparations, 0);
    drop(guard);
    std::thread::scope(|scope| {
        let leader = scope.spawn(|| db.commit(&[put(ROWS, b"r", b"v")]));
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
        expire();
        assert_eq!(db.current().unwrap().pressure().preparations, 1);
        let follower = scope.spawn(|| db.commit(&[put(INDEX, b"i", b"r")]));
        wait_for_join(&db.current().unwrap());
        resume.send(()).unwrap();
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 4);
        resume.send(()).unwrap();
        assert_eq!(leader.join().unwrap().unwrap().csn.get(), 1);
        assert_eq!(follower.join().unwrap().unwrap().csn.get(), 2);
    });
    assert_eq!(
        db.commit_after_drain(&[put(ROWS, b"r", b"again")], 0, Duration::ZERO)
            .unwrap()
            .csn
            .get(),
        3
    );
    assert_eq!(device.frames.load(Ordering::Relaxed), 6);
    drop(device);
    drop(db);
    assert_eq!(
        reopen(dir.path())
            .unwrap()
            .snapshot()
            .lookup(ROWS, b"no")
            .unwrap(),
        None
    );
}

#[test]
fn draining_an_unwinding_worker_fences_instead_of_dispatching() {
    let dir = tempfile::tempdir().unwrap();
    drop(ResidentDatabase::create(dir.path()).unwrap());
    let (db, device, wait, resume) = paused_store(dir.path(), "unwind");
    let db = db.into_shared();
    std::thread::scope(|scope| {
        let leader = scope.spawn(|| db.commit(&[put(ROWS, b"r", b"v")]));
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
        resume.send(()).unwrap();
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 2);
        let next =
            scope.spawn(|| db.commit_after_drain(&[put(ROWS, b"no", b"never")], u64::MAX, TIMEOUT));
        wait_for_turn(&db);
        resume.send(()).unwrap();
        assert!(matches!(leader.join().unwrap(), Err(ResidentError::Fenced)));
        assert!(matches!(next.join().unwrap(), Err(ResidentError::Fenced)));
    });
    assert_eq!(device.frames.load(Ordering::Relaxed), 2);
    drop(device);
    drop(db);
    assert_eq!(reopen(dir.path()).unwrap().snapshot().cut().get(), 1);
}
