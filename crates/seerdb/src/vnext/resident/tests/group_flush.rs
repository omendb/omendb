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
    fn reserve(&self, append: Option<u64>) -> io::Result<()> {
        self.wal.reserve(append)
    }
}

impl LogDevice for PausedWal {
    fn append(&self, bytes: &[u8]) -> io::Result<Lsn> {
        let frame = self.frames.fetch_add(1, Ordering::Relaxed) + 1;
        if frame == 4 && self.point == "group-torn" {
            self.wal.append(&bytes[..bytes.len() / 2])?;
            exit(42);
        }
        let end = self.wal.append(bytes)?;
        if frame == 1 {
            self.pause(frame);
        }
        Ok(end)
    }

    fn sync_through(&self, lsn: Lsn) -> io::Result<()> {
        let first = self.syncs.fetch_add(1, Ordering::Relaxed) == 0;
        self.wal.sync_through(lsn)?;
        if first {
            let count = self.frames.load(Ordering::Relaxed);
            if self.point == "group-durable" {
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
        let expected = if present {
            MvccLookup::Found(key.to_vec())
        } else {
            MvccLookup::NotFound
        };
        assert_eq!(view.lookup(CREATED, key).unwrap(), expected);
    }
    assert_eq!(
        view.cut().get(),
        1 + u64::from(leader) + u64::from(follower)
    );
    assert_eq!(
        view.lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(value.to_vec())
    );
    let mut rows = vec![(b"r".to_vec(), value.to_vec())];
    let mut index = vec![(value.to_vec(), b"r".to_vec())];
    if follower {
        rows.extend((0..24).map(|i| (vec![b'x', i], vec![7; 48])));
        index.push((b"x".to_vec(), b"batch".to_vec()));
    }
    assert_eq!(view.range(ROWS, &[], &[255]).unwrap(), rows);
    assert_eq!(view.range(INDEX, &[], &[255]).unwrap(), index);
}

pub(super) fn run(path: &Path, point: &str) {
    let store = reacquire(path);
    let wal = SegmentedFileLogDevice::open_resident(&store, CONFIG).unwrap();
    let undo = UndoStore::open_bounded(&store, CONFIG.sync_class, Some(UNDO)).unwrap();
    let replay = redo::Replay::read(&wal, &undo).unwrap();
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
    let db = ResidentDatabase::assemble(undo, device.clone(), replay).unwrap();
    let old = db.snapshot();
    let cancel = AtomicBool::new(false);
    let conflict = point == "conflict";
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
        let follower = scope.spawn(|| {
            if conflict {
                return Some(db.commit(&[put(ROWS, b"r", b"conflict")]));
            }
            let keys: Vec<_> = (0..24).map(|i| [b'x', i]).collect();
            let mut batch: Vec<_> = keys.iter().map(|key| put(ROWS, key, &[7; 48])).collect();
            batch.push(put(INDEX, b"x", b"batch"));
            batch.push(put(CREATED, b"b", b"b"));
            if point == "detached" {
                let prepared = db.prepare(&batch, &cancel).unwrap();
                drop(db.join(prepared).unwrap());
                return None;
            }
            Some(db.commit(&batch))
        });
        let deadline = Instant::now() + TIMEOUT;
        while !matches!(*db.window.lock().unwrap(), group::Window::Joined(..)) {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        if point == "detached" {
            while !follower.is_finished() {
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
        }
        if point == "cancel" {
            cancel.store(true, Ordering::Release);
        }
        resume.send(()).unwrap();
        assert_eq!(
            wait.recv_timeout(TIMEOUT).unwrap(),
            if conflict { 2 } else { 4 }
        );
        // Cancellation after submission cannot revoke a decision.
        cancel.store(true, Ordering::Release);
        check(&db.snapshot(), false, false);
        assert!(!leader.is_finished());
        assert_eq!(db.intents.owner(ROWS, b"r").unwrap(), Some(TxnId::new(2)));
        if !conflict {
            assert_eq!(follower.is_finished(), point == "detached");
            assert_eq!(db.intents.owner(INDEX, b"x").unwrap(), Some(TxnId::new(3)));
            assert!(matches!(
                db.commit(&[put(ROWS, b"third", b"x")]),
                Err(ResidentError::Busy)
            ));
        }
        resume.send(()).unwrap();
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
                assert!(first.is_err());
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
            assert_eq!(db.statuses.status(TxnId::new(owner)).unwrap(), None);
        }
        check(&old, false, false);
    }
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
            MvccLookup::Found(expected.to_vec())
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
        MvccLookup::Found(b"b".to_vec())
    );
}

#[test]
fn grouped_restart_preserves_only_the_complete_decision_prefix() {
    for point in ["group-torn", "group-durable"] {
        let dir = tempfile::tempdir().unwrap();
        let db = ResidentDatabase::create(dir.path()).unwrap();
        seed(&db);
        drop(db);
        crash(dir.path(), point);
        let db = reopen(dir.path()).unwrap();
        check(&db.snapshot(), true, point == "group-durable");
        assert_eq!(db.writer.lock().unwrap().last_owner, 3);
        db.commit(&[put(ROWS, b"after", b"ok")]).unwrap();
        drop(db);
        let db = reopen(dir.path()).unwrap();
        assert_eq!(db.writer.lock().unwrap().last_owner, 4);
        assert_eq!(
            db.snapshot().lookup(ROWS, b"after").unwrap(),
            MvccLookup::Found(b"ok".to_vec())
        );
    }
}
