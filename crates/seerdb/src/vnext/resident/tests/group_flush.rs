//! Deterministically join a second caller during the first installation.
//! The device counts actual WAL barriers, not coordinator calls.

use super::*;
use std::sync::mpsc;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(10);
const CREATED: StorageObjectId = StorageObjectId::new(3);

struct PausedWal {
    wal: SegmentedFileLogDevice,
    point: String,
    frames: AtomicUsize,
    syncs: AtomicUsize,
    reached: mpsc::Sender<usize>,
    resume: Mutex<mpsc::Receiver<()>>,
}

impl PausedWal {
    fn pause(&self, frame: usize) {
        self.reached.send(frame).unwrap();
        self.resume.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
    }
}

impl ResidentLog for PausedWal {
    fn segment(&self) -> &SegmentedFileLogDevice {
        &self.wal
    }
    fn reserve(&self, append: u64) -> io::Result<()> {
        assert_ne!(self.point, "reserve-unwind", "lost reservation worker");
        self.wal.reserve(append)
    }
}

impl LogDevice for PausedWal {
    fn append(&self, bytes: &[u8]) -> io::Result<Lsn> {
        let frame = self.frames.fetch_add(1, Ordering::Relaxed) + 1;
        if frame == 2 && self.point == "group-staged" {
            exit(42);
        }
        if frame == 3 && self.point == "group-prefix" {
            self.wal.append(&bytes[..bytes.len() / 2])?;
            exit(42);
        }
        if frame == 2 && self.point == "success" {
            self.pause(frame);
        }
        if frame == 4 && self.point.starts_with("group-abort-") {
            assert!(matches!(
                parse_log_prefix(bytes).0.as_slice(),
                [LogRecord::ResidentOutcome { commit: None, .. }]
            ));
        }
        if frame == 4 && matches!(self.point.as_str(), "group-torn" | "group-abort-torn") {
            self.wal.append(&bytes[..bytes.len() / 2])?;
            exit(42);
        }
        let end = self.wal.append(bytes)?;
        if frame == 1 || (self.point == "certify" && frame % 4 == 1) {
            self.pause(frame);
        }
        Ok(end)
    }

    fn sync_through(&self, lsn: Lsn) -> io::Result<()> {
        let first = self.syncs.fetch_add(1, Ordering::Relaxed) == 0;
        self.wal.sync_through(lsn)?;
        if first || self.point == "certify" {
            let count = self.frames.load(Ordering::Relaxed);
            if matches!(self.point.as_str(), "group-durable" | "group-abort-durable") {
                assert_eq!(count, 4);
                exit(42);
            }
            self.pause(count);
            if self.point == "error" {
                return Err(io::Error::other("lost flush result"));
            }
            if self.point == "unwind" {
                panic!("lost installer after WAL sync");
            }
        }
        Ok(())
    }
}

fn check(view: &ResidentSnapshot<'_>, leader: bool, follower: bool) {
    let value = if leader { b"new" } else { b"old" };
    assert_eq!(
        view.created_at(CREATED).unwrap(),
        (leader || follower).then_some(CommitSeq::new(2))
    );
    for (key, present) in [(b"a", leader), (b"b", follower)] {
        let expected = if present { Some(key.to_vec()) } else { None };
        assert_eq!(view.lookup(CREATED, key).unwrap(), expected);
    }
    assert_eq!(
        view.cut().get(),
        1 + u64::from(leader) + u64::from(follower)
    );
    assert_eq!(view.lookup(ROWS, b"r").unwrap(), Some(value.to_vec()));
    let mut rows = vec![(b"r".to_vec(), value.to_vec())];
    let mut index = vec![(value.to_vec(), b"r".to_vec())];
    if follower {
        rows.extend((0..24).map(|i| (vec![b'x', i], vec![7; 900])));
        index.push((b"x".to_vec(), b"batch".to_vec()));
    }
    assert_eq!(view.range(ROWS, &[], &[255]).unwrap(), rows);
    assert_eq!(view.range(INDEX, &[], &[255]).unwrap(), index);
}

fn paused_store(
    path: &Path,
    point: &str,
) -> (
    ResidentDatabase,
    Arc<PausedWal>,
    mpsc::Receiver<usize>,
    mpsc::Sender<()>,
) {
    paused_with_limits(path, point, ResidentLimits::default())
}

fn paused_with_limits(
    path: &Path,
    point: &str,
    limits: ResidentLimits,
) -> (
    ResidentDatabase,
    Arc<PausedWal>,
    mpsc::Receiver<usize>,
    mpsc::Sender<()>,
) {
    let store = reacquire(path);
    let (wal, undo, replay) = redo::open_epoch(&store, CommitSeq::new(0)).unwrap();
    let (reached, wait) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let device = Arc::new(PausedWal {
        wal,
        point: point.to_owned(),
        frames: AtomicUsize::new(0),
        syncs: AtomicUsize::new(0),
        reached,
        resume: Mutex::new(paused),
    });
    let db = ResidentDatabase::assemble(undo, device.clone(), replay, limits).unwrap();
    (db, device, wait, resume)
}

#[test]
fn cancelled_overflow_leader_and_durable_follower_share_a_cold_leaf() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    db.commit(&[put(ROWS, b"r", &[1; 9000])]).unwrap();
    drop(db);
    let (mut db, device, wait, resume) = paused_store(path, "overflow");
    let cancel = Arc::new(AtomicBool::new(false));
    std::thread::scope(|scope| {
        let leader = scope.spawn(|| db.commit_cancellable(&[put(ROWS, b"r", &[2; 9999])], &cancel));
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
        assert_eq!(db.checkpoint().unwrap().get(), 1);
        db.trim_cache().unwrap();
        let follower = scope.spawn(|| db.commit(&[put(ROWS, b"s", &[3; 12000])]));
        wait_for_join(&db);
        cancel.store(true, Ordering::Release);
        resume.send(()).unwrap();
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 4);
        db.trim_cache().unwrap();
        assert_eq!(
            db.snapshot().lookup(ROWS, b"r").unwrap(),
            Some(vec![1; 9000])
        );
        assert_eq!(db.snapshot().lookup(ROWS, b"s").unwrap(), None);
        assert_eq!(db.checkpoint().unwrap().get(), 2);
        resume.send(()).unwrap();
        assert!(matches!(
            leader.join().unwrap(),
            Err(ResidentError::Cancelled)
        ));
        assert_eq!(follower.join().unwrap().unwrap().csn.get(), 2);
    });
    assert_eq!(device.syncs.load(Ordering::Acquire), 1);
    drop(device);
    db.rotate(u64::MAX).unwrap();
    drop(db);
    let db = reopen(path).unwrap();
    assert_eq!(
        db.snapshot().range(ROWS, b"a", b"z").unwrap(),
        vec![
            (b"r".to_vec(), vec![1; 9000]),
            (b"s".to_vec(), vec![3; 12000])
        ]
    );
}

fn wait_for_join(db: &ResidentDatabase) {
    let deadline = Instant::now() + TIMEOUT;
    while !matches!(*db.core.window.lock().unwrap(), group::Window::Joined(..)) {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
}

pub(super) fn run(path: &Path, point: &str) {
    let (db, device, wait, resume) = paused_store(path, point);
    let old = db.snapshot();
    let cancel = Arc::new(AtomicBool::new(false));
    let conflict = point == "conflict";
    if point == "success" {
        let barrier = device.clone();
        assert!(
            db.core
                .frontier
                .before_publish
                .set(Box::new(move |end| {
                    if end.get() == 3 {
                        barrier.pause(5);
                    }
                }))
                .is_ok()
        );
    }
    std::thread::scope(|scope| {
        let leader = scope.spawn(|| {
            db.commit_cancellable(
                &[
                    put(ROWS, b"r", b"new"),
                    ResidentWrite {
                        object: INDEX,
                        key: b"old",
                        value: None,
                    },
                    put(INDEX, b"new", b"r"),
                    put(CREATED, b"a", b"a"),
                ],
                &cancel,
            )
        });
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
        // The first installation is on disk but has no decision. Refusal
        // releases no debt; a successful retry must still pin the installer.
        let floor = db.core.replay_floor.load(Ordering::Acquire);
        let Err(ResidentError::CopyPressure { required }) = db.checkpoint_with_budget(0) else {
            panic!("expected copy pressure");
        };
        super::checkpoint::DENY_EXTENTS.set(true);
        assert!(matches!(db.checkpoint_with_budget(required),
            Err(ResidentError::Io(e)) if e.kind() == io::ErrorKind::StorageFull));
        super::checkpoint::DENY_EXTENTS.set(false);
        assert_eq!(db.core.replay_floor.load(Ordering::Acquire), floor);
        assert_eq!(db.checkpoint_with_budget(required).unwrap().get(), 1);
        assert!(path.join("resident.reserve").is_file());
        // Force the pending leader off its original frames before folding.
        assert!(db.trim_cache().unwrap() > 0);
        let follower = scope.spawn(|| {
            if conflict {
                return Some(db.commit(&[put(ROWS, b"r", b"conflict")]));
            }
            let keys: Vec<_> = (0..24).map(|i| [b'x', i]).collect();
            let mut batch: Vec<_> = keys.iter().map(|key| put(ROWS, key, &[7; 900])).collect();
            batch.push(put(INDEX, b"x", b"batch"));
            batch.push(put(CREATED, b"b", b"b"));
            if matches!(point, "group-staged" | "group-prefix") {
                batch.push(put(INDEX, b"extra", b"changed"));
            }
            if point == "detached" {
                let prepared = db.prepare(&batch, &cancel).unwrap();
                drop(db.dispatch(prepared, None).unwrap());
                return None;
            }
            if point == "cancel" || point.starts_with("group-abort-") {
                // A cancelled leader has no write evidence. A winning
                // leader must invalidate this read before the shared sync.
                let view = db.snapshot();
                assert_eq!(view.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
                return Some(view.commit(&batch));
            }
            Some(db.commit(&batch))
        });
        wait_for_join(&db);
        if point == "detached" {
            let deadline = Instant::now() + TIMEOUT;
            while !follower.is_finished() {
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
        }
        if point == "cancel" {
            cancel.store(true, Ordering::Release);
        }
        resume.send(()).unwrap();
        if point == "success" {
            // At entry to the first decision append, even the follower's
            // splits and ownership must already be in place.
            assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 2);
            assert_eq!(
                db.core.intents.owner(INDEX, b"x").unwrap(),
                Some(TxnId::new(3))
            );
            assert!(
                db.core.objects[0]
                    .get()
                    .unwrap()
                    .tree
                    .metadata()
                    .next_page()
                    .get()
                    > 1
            );
            check(&db.snapshot(), false, false);
            resume.send(()).unwrap();
        }
        assert_eq!(
            wait.recv_timeout(TIMEOUT).unwrap(),
            if conflict { 2 } else { 4 }
        );
        if point == "success" {
            assert!(db.trim_cache().unwrap() > 0);
            // Checkpoint closure follows complete WAL, not live visibility.
            assert_eq!(db.checkpoint().unwrap().get(), 3);
            assert_eq!(db.snapshot().cut().get(), 1);
        }
        // Cancellation after submission cannot revoke a decision.
        cancel.store(true, Ordering::Release);
        check(&db.snapshot(), false, false);
        assert!(!leader.is_finished());
        assert_eq!(
            db.core.intents.owner(ROWS, b"r").unwrap(),
            Some(TxnId::new(2))
        );
        if !conflict {
            assert_eq!(follower.is_finished(), point == "detached");
            assert_eq!(
                db.core.intents.owner(INDEX, b"x").unwrap(),
                Some(TxnId::new(3))
            );
            assert!(matches!(
                db.commit(&[put(ROWS, b"third", b"x")]),
                Err(ResidentError::Busy)
            ));
        }
        resume.send(()).unwrap();
        if point == "success" {
            // Both statuses are terminal, but a freshly acquired cut must
            // still see neither member until the one prefix store.
            assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 5);
            for id in [2, 3] {
                assert_eq!(
                    db.core.statuses.status(TxnId::new(id)).unwrap(),
                    Some(TransactionStatus::Committed(CommitSeq::new(id)))
                );
            }
            check(&db.snapshot(), false, false);
            assert!(!leader.is_finished() && !follower.is_finished());
            resume.send(()).unwrap();
        }
        let first = leader.join();
        let second = follower.join().unwrap();
        if point == "detached" {
            assert!(second.is_none());
            assert_eq!(first.unwrap().unwrap().csn.get(), 2);
            return;
        }
        let second = second.unwrap();
        if matches!(point, "error" | "unwind") {
            if point == "error" {
                assert!(first.unwrap().is_err());
            } else {
                assert!(matches!(first.unwrap(), Err(ResidentError::Fenced)));
            }
            assert!(matches!(second, Err(ResidentError::Fenced)));
            assert!(matches!(
                db.snapshot().lookup(ROWS, b"r"),
                Err(ResidentError::Fenced)
            ));
            return;
        }
        if point == "cancel" {
            assert!(matches!(first.unwrap(), Err(ResidentError::Cancelled)));
        } else {
            assert_eq!(first.unwrap().unwrap().csn.get(), 2);
        }
        if conflict {
            assert!(matches!(second, Err(ResidentError::Busy)));
        } else {
            assert_eq!(
                second.unwrap().csn.get(),
                if point == "cancel" { 2 } else { 3 }
            );
        }
    });
    assert_eq!(device.syncs.load(Ordering::Relaxed), 1);
    assert_eq!(db.preparing.load(Ordering::Acquire), 0);
    if !matches!(point, "error" | "unwind") {
        check(&old, false, false);
        check(&db.snapshot(), point != "cancel", !conflict);
        db.commit(&[put(
            ROWS,
            b"r",
            if point == "cancel" { b"old" } else { b"new" },
        )])
        .unwrap();
        for owner in 1..=if conflict { 2 } else { 3 } {
            assert_eq!(db.core.statuses.status(TxnId::new(owner)).unwrap(), None);
        }
        check(&old, false, false);
    }
}

#[test]
fn losing_the_worker_before_installation_does_not_leave_a_busy_handle() {
    let dir = tempfile::tempdir().unwrap();
    drop(ResidentDatabase::create(dir.path()).unwrap());
    let (db, device, _, _) = paused_store(dir.path(), "reserve-unwind");
    let writes = [put(ROWS, b"r", b"new")];
    for _ in 0..2 {
        assert!(matches!(db.commit(&writes), Err(ResidentError::Fenced)));
    }
    assert_eq!(device.frames.load(Ordering::Relaxed), 0);
    drop(device);
    drop(db);
    assert_eq!(reopen(dir.path()).unwrap().snapshot().cut().get(), 0);
}

mod certification;
mod drain;
mod isolation;
mod pressure;
mod pruning;

#[test]
fn in_flight_spill_does_not_block_checkpoint_publication_or_ack() {
    let dir = tempfile::tempdir().unwrap();
    drop(ResidentDatabase::create(dir.path()).unwrap());
    let (db, device, wait, resume) = paused_store(dir.path(), "writeback");
    drop(device);
    let old = db.snapshot();
    let batch = db
        .prepare(&[put(ROWS, b"r", b"value")], &AtomicBool::new(false))
        .unwrap();
    let reply = db.dispatch(batch, None).unwrap();
    assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
    resume.send(()).unwrap();
    assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 2);
    let (notify, ready) = mpsc::channel();
    let (release, paused) = mpsc::channel();
    std::thread::scope(|scope| {
        let handle = &db;
        let trim = scope.spawn(move || super::spill::paused_trim(handle, notify, paused));
        ready.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(db.checkpoint().unwrap().get(), 1);
        assert_eq!(db.snapshot().cut().get(), 0);
        resume.send(()).unwrap();
        assert_eq!(reply.recv_timeout(TIMEOUT).unwrap().unwrap().csn.get(), 1);
        assert_eq!(db.snapshot().cut().get(), 1);
        assert!(!trim.is_finished());
        release.send(()).unwrap();
        assert_eq!(trim.join().unwrap(), 1);
    });
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), None);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"value".to_vec())
    );
    db.commit(&[put(ROWS, b"r", b"next")]).unwrap();
    drop(db);
    assert_eq!(
        reopen(dir.path())
            .unwrap()
            .snapshot()
            .lookup(ROWS, b"r")
            .unwrap(),
        Some(b"next".to_vec())
    );
}

#[test]
fn shared_maintenance_releases_the_gate_before_group_completion() {
    let dir = tempfile::tempdir().unwrap();
    drop(ResidentDatabase::create(dir.path()).unwrap());
    let (db, device, wait, resume) = paused_store(dir.path(), "shared");
    let db = db.into_shared();
    let view = db.snapshot().unwrap();
    assert_eq!(view.lookup(INDEX, b"i").unwrap(), None);
    std::thread::scope(|scope| {
        let leader = scope.spawn(|| db.commit_with_maintenance(&[put(ROWS, b"r", b"v")], 0));
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
        assert_eq!(db.reader().unwrap().cut().get(), 0);
        assert!(matches!(
            db.commit_with_maintenance(&[put(ROWS, b"s", b"no")], u64::MAX),
            Err(ResidentError::Busy)
        ));
        let follower = scope.spawn(move || view.commit(&[put(INDEX, b"i", b"r")]));
        wait_for_join(&db.current().unwrap());
        resume.send(()).unwrap();
        assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 4);
        assert_eq!(db.reader().unwrap().cut().get(), 0);
        resume.send(()).unwrap();
        assert_eq!(leader.join().unwrap().unwrap().csn.get(), 1);
        assert_eq!(follower.join().unwrap().unwrap().csn.get(), 2);
    });
    assert_eq!(device.syncs.load(Ordering::Relaxed), 1);
    drop(device);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().lookup(INDEX, b"i").unwrap(),
        Some(b"r".to_vec())
    );
    assert_eq!(db.snapshot().lookup(ROWS, b"s").unwrap(), None);
}

#[test]
fn maintenance_never_resubmits_after_an_ambiguous_flush() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    drop(ResidentDatabase::create(path).unwrap());
    let (db, device, wait, resume) = paused_store(path, "error");
    let db = db.into_shared();
    let result = std::thread::scope(|scope| {
        let writer =
            scope.spawn(|| db.commit_with_maintenance(&[put(ROWS, b"once", b"v")], u64::MAX));
        for n in [1, 2] {
            assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), n);
            resume.send(()).unwrap();
        }
        writer.join().unwrap()
    });
    assert!(result.is_err());
    assert_eq!(device.frames.load(Ordering::Relaxed), 2);
    let pressure = db.current().unwrap().pressure();
    assert!(pressure.fenced);
    assert!(pressure.pinned_wal_bytes.unwrap() > 0);
    assert!(matches!(
        db.commit_with_maintenance(&[put(ROWS, b"again", b"v")], u64::MAX),
        Err(ResidentError::Fenced)
    ));
    drop(device);
    drop(db);
    let db = reopen(path).unwrap();
    assert_eq!(db.snapshot().cut().get(), 1);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"once").unwrap(),
        Some(vec![b'v'])
    );
}

#[test]
fn shutdown_drains_accepted_group_after_leader_unwind() {
    let dir = tempfile::tempdir().unwrap();
    drop(ResidentDatabase::create(dir.path()).unwrap());
    let (mut db, device, wait, resume) = paused_store(dir.path(), "shutdown");
    drop(device);
    let cancel = Arc::new(AtomicBool::new(false));
    let batch = db.prepare(&[put(ROWS, b"first", b"a")], &cancel).unwrap();
    let leader = db.dispatch(batch, Some(&cancel)).unwrap();
    assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
    let batch = db.prepare(&[put(ROWS, b"second", b"b")], &cancel).unwrap();
    let follower = db.dispatch(batch, None).unwrap();
    resume.send(()).unwrap();
    assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 4);
    // The worker holds both decisions. Lose the leading caller and its
    // cancellation handle while the WAL barrier has not yet returned.
    let lost = std::panic::catch_unwind(move || {
        let _pending = (leader, cancel);
        panic!("caller disconnected");
    });
    assert!(lost.is_err());
    assert!(matches!(db.rotate(u64::MAX), Err(ResidentError::Busy)));
    assert!(matches!(
        db.commit_with_maintenance(&[put(ROWS, b"third", b"c")], u64::MAX),
        Err(ResidentError::Busy)
    ));
    assert_eq!(db.snapshot().cut().get(), 0);
    let core = Arc::downgrade(&db.core);
    let close = std::thread::spawn(move || drop(db));
    assert!(matches!(
        ResidentDatabase::open(dir.path()),
        Err(ResidentError::Store(StoreError::Busy))
    ));
    resume.send(()).unwrap();
    close.join().unwrap();
    assert!(core.upgrade().is_none());
    assert_eq!(follower.try_recv().unwrap().unwrap().csn.get(), 2);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().range(ROWS, &[], &[255]).unwrap(),
        vec![
            (b"first".to_vec(), b"a".to_vec()),
            (b"second".to_vec(), b"b".to_vec())
        ]
    );
    db.commit(&[put(ROWS, b"third", b"c")]).unwrap();
    drop(db);
    assert_eq!(reopen(dir.path()).unwrap().snapshot().cut().get(), 3);
}

#[test]
fn shared_flush_publishes_or_fences_both_callers() {
    for point in ["success", "cancel", "conflict", "error", "unwind"] {
        let dir = tempfile::tempdir().unwrap();
        let db = ResidentDatabase::create(dir.path()).unwrap();
        seed(&db);
        drop(db);
        run(dir.path(), point);
        let db = reopen(dir.path()).unwrap();
        let cut = db.snapshot().cut().get();
        let expected = if point == "cancel" { b"old" } else { b"new" };
        assert_eq!(cut, if point == "success" { 4 } else { 3 });
        assert_eq!(
            db.snapshot().lookup(ROWS, b"r").unwrap(),
            Some(expected.to_vec())
        );
        assert_eq!(
            db.snapshot().range(ROWS, &[], &[255]).unwrap().len(),
            if point == "conflict" { 1 } else { 25 }
        );
    }
}

#[test]
fn dropping_the_reply_does_not_abandon_a_joined_batch() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    let store_path = dir.path();
    seed(&db);
    drop(db);
    run(store_path, "detached");
    let db = reopen(store_path).unwrap();
    assert_eq!(
        db.snapshot().lookup(CREATED, b"b").unwrap(),
        Some(b"b".to_vec())
    );
}

#[test]
fn staged_history_survives_interrupted_leader_seal_and_is_trimmed() {
    for point in ["group-staged", "group-prefix"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = ResidentDatabase::create(path).unwrap();
        db.commit(&[
            put(ROWS, b"r", b"old"),
            put(INDEX, b"old", b"r"),
            put(INDEX, b"extra", b"original"),
        ])
        .unwrap();
        drop(db);
        crash(path, point);
        let history = path.join(crate::vnext::store::UNDO_FILE_NAME);
        let staged = fs::metadata(&history).unwrap().len();
        let committed = point == "group-prefix";
        if !committed {
            crash(path, "seal");
            crash(path, "seal");
            assert!(fs::metadata(&history).unwrap().len() < staged);
        }
        let db = reopen(path).unwrap();
        assert!(fs::metadata(&history).unwrap().len() < staged);
        assert_eq!(db.core.writer.lock().unwrap().last_owner, 2);
        let view = db.snapshot();
        assert_eq!(view.cut().get(), 1 + u64::from(committed));
        let value = if committed { b"new" } else { b"old" };
        assert_eq!(view.lookup(ROWS, b"r").unwrap(), Some(value.to_vec()));
        assert_eq!(
            view.lookup(INDEX, b"extra").unwrap(),
            Some(b"original".to_vec())
        );
        assert_eq!(view.lookup(CREATED, b"b").unwrap(), None);
        db.commit(&[put(INDEX, b"extra", b"retry")]).unwrap();
        drop(db);
        let db = reopen(path).unwrap();
        assert_eq!(
            db.snapshot().lookup(INDEX, b"extra").unwrap(),
            Some(b"retry".to_vec())
        );
    }
}

#[test]
fn grouped_restart_preserves_only_the_complete_decision_prefix() {
    for point in [
        "group-torn",
        "group-durable",
        "group-abort-torn",
        "group-abort-durable",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let db = ResidentDatabase::create(dir.path()).unwrap();
        seed(&db);
        drop(db);
        crash(dir.path(), point);
        let db = reopen(dir.path()).unwrap();
        check(&db.snapshot(), true, point == "group-durable");
        assert_eq!(db.core.writer.lock().unwrap().last_owner, 3);
        db.commit(&[put(ROWS, b"after", b"ok")]).unwrap();
        drop(db);
        let db = reopen(dir.path()).unwrap();
        assert_eq!(db.core.writer.lock().unwrap().last_owner, 4);
        assert_eq!(
            db.snapshot().lookup(ROWS, b"after").unwrap(),
            Some(b"ok".to_vec())
        );
    }
}
