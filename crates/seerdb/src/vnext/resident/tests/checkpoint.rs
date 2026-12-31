use super::*;
use std::sync::mpsc;
use std::time::Duration;

thread_local! {
    pub(in crate::vnext::resident) static DENY_EXTENTS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static INTERRUPT: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
    static PAUSE: std::cell::Cell<Option<Pause>> = const { std::cell::Cell::new(None) };
}

struct Pause {
    at: &'static str,
    notify: mpsc::Sender<()>,
    resume: mpsc::Receiver<()>,
}

pub(in crate::vnext::resident) fn stage(name: &str) {
    if INTERRUPT.get() == Some(name) {
        INTERRUPT.set(None);
        panic!("interrupted checkpoint at {name}");
    }
    if let Some(pause) = PAUSE.take() {
        if pause.at == name {
            pause.notify.send(()).unwrap();
            pause.resume.recv_timeout(Duration::from_secs(10)).unwrap();
        } else {
            PAUSE.set(Some(pause));
        }
    }
    if std::env::var("SEER_RESIDENT_CRASH_POINT").is_ok_and(|point| {
        point
            .strip_prefix("checkpoint-")
            .or_else(|| point.strip_prefix("protected-"))
            .or_else(|| point.strip_prefix("replay-"))
            .or_else(|| point.strip_prefix("recycle-"))
            .or_else(|| point.strip_prefix("rotate-"))
            .or_else(|| point.strip_prefix("maintain-"))
            == Some(name)
    }) {
        exit(42);
    }
}

#[test]
fn standing_grant_covers_the_next_checkpoint_but_not_a_second_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    let spare = path.join("resident.reserve");
    let selected = path.join("resident.base");
    let before = fs::read(&selected).unwrap();
    let writes = [put(ROWS, b"r", b"old")];
    let end = db.core.wal.segment().resident_end().unwrap();
    fs::create_dir(&spare).unwrap();
    assert!(matches!(db.commit(&writes), Err(ResidentError::Io(_))));
    assert_eq!(db.core.writer.lock().unwrap().last_owner, 0);
    assert_eq!(db.core.wal.segment().resident_end().unwrap(), end);
    assert_eq!(db.snapshot().created_at(ROWS).unwrap(), None);
    assert_eq!(fs::read(&selected).unwrap(), before);
    fs::remove_dir(&spare).unwrap();
    seed(&db);
    let old = db.reader();
    update(&db);
    // A budget refusal must not consume the standing grant. The subsequent
    // full checkpoint must not need another reservation, even for images.
    DENY_EXTENTS.set(true);
    assert!(matches!(
        db.checkpoint_with_budget(0),
        Err(ResidentError::CopyPressure { .. })
    ));
    assert!(spare.is_file());
    assert_eq!(db.checkpoint().unwrap().get(), 2);
    assert!(!spare.exists());
    assert!(
        matches!(db.checkpoint(), Err(ResidentError::Io(e)) if e.kind() == io::ErrorKind::StorageFull)
    );
    DENY_EXTENTS.set(false);

    // The next group cannot edit shared state until it has replaced the
    // grant, even though WAL and undo have already been reserved.
    let history = db.core.undo.durable_version();
    fs::create_dir(&spare).unwrap();
    assert!(matches!(db.commit(&writes), Err(ResidentError::Io(_))));
    assert_eq!(db.core.writer.lock().unwrap().last_owner, 2);
    assert_eq!(db.core.undo.durable_version(), history);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"new".to_vec())
    );
    fs::remove_dir(&spare).unwrap();
    assert_eq!(db.commit(&writes).unwrap().csn.get(), 3);
    db.rotate(u64::MAX).unwrap();
    DENY_EXTENTS.set(true);
    assert_eq!(db.checkpoint().unwrap().get(), 3);
    DENY_EXTENTS.set(false);
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    drop(old);
    drop(db);
    assert_eq!(reopen(path).unwrap().snapshot().cut().get(), 3);
}

#[test]
fn a_new_writer_rearms_while_the_previous_grant_is_being_published() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    let spare = path.join("resident.reserve");
    let (notify, ready) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    std::thread::scope(|scope| {
        let handle = &db;
        let build = scope.spawn(move || {
            PAUSE.set(Some(Pause {
                at: "created",
                notify,
                resume: paused,
            }));
            handle.checkpoint().unwrap()
        });
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(path.join("resident.build").is_file());
        fs::create_dir(&spare).unwrap();
        assert!(matches!(
            db.commit(&[put(ROWS, b"r", b"bad")]),
            Err(ResidentError::Io(_))
        ));
        assert_eq!(db.core.writer.lock().unwrap().last_owner, 1);
        fs::remove_dir(&spare).unwrap();
        update(&db);
        assert!(spare.is_file());
        resume.send(()).unwrap();
        assert_eq!(build.join().unwrap().get(), 1);
    });
    assert!(spare.is_file());
    DENY_EXTENTS.set(true);
    assert_eq!(db.checkpoint().unwrap().get(), 2);
    DENY_EXTENTS.set(false);
    drop(db);
    check_recovered_pair(&reopen(path).unwrap(), 2, false, false);
}

#[test]
fn interrupted_reserve_transfer_never_selects_scratch_or_loses_the_suffix() {
    for point in ["created", "images-synced", "synced", "renamed"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = ResidentDatabase::create(path).unwrap();
        seed(&db);
        db.checkpoint().unwrap();
        let prior = fs::read(path.join("resident.base")).unwrap();
        drop(db);
        crash(path, &format!("protected-{point}"));
        assert_eq!(
            fs::read(path.join("resident.base")).unwrap() == prior,
            point != "renamed"
        );
        assert!(!path.join("resident.reserve").exists());
        crash(path, "replay");
        let db = reopen(path).unwrap();
        check_recovered_pair(&db, 2, false, false);
        db.commit(&[put(ROWS, b"after", b"ok"), put(INDEX, b"ok", b"after")])
            .unwrap();
        assert!(path.join("resident.reserve").is_file());
        assert_eq!(db.checkpoint().unwrap().get(), 3);
        drop(db);
        check_recovered_pair(&reopen(path).unwrap(), 2, false, true);
    }
}

#[test]
fn shared_checkpoint_admits_readers_even_during_manifest_selection() {
    let dir = tempfile::tempdir().unwrap();
    let limits = ResidentLimits {
        pinned_wal_bytes: Layout::Standard.install_bytes(2 * FRAMES.ilog2() as usize + 3)
            + redo::OUTCOME,
        ..ResidentLimits::default()
    };
    let db = ResidentDatabase::create_with_limits(dir.path(), limits)
        .unwrap()
        .into_shared();
    db.commit(&[put(ROWS, b"r", b"old")]).unwrap();
    let (notify, ready) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let view = std::thread::scope(|scope| {
        let handle = &db;
        let writer = scope.spawn(move || {
            PAUSE.set(Some(Pause {
                at: "renamed",
                notify,
                resume: paused,
            }));
            handle.commit_with_maintenance(&[put(ROWS, b"r", b"new")], u64::MAX)
        });
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        let view = db.snapshot().unwrap();
        assert_eq!(view.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
        assert!(matches!(db.current(), Err(ResidentError::Busy)));
        resume.send(()).unwrap();
        let position = writer.join().unwrap().unwrap();
        assert_eq!((position.csn.get(), position.lsn.segment()), (2, 0));
        view
    });
    assert_eq!(view.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    assert_eq!(
        db.reader().unwrap().lookup(ROWS, b"r").unwrap(),
        Some(b"new".to_vec())
    );
    assert!(matches!(
        view.commit(&[put(ROWS, b"r", b"stale")]),
        Err(ResidentError::SerializationFailure)
    ));
    drop(db);
    assert_eq!(reopen(dir.path()).unwrap().snapshot().cut().get(), 2);
}

#[test]
fn shared_handoff_admits_readers_during_staging_but_not_selection() {
    for point in ["segment", "synced", "renamed", "retired"] {
        shared_handoff_at(point);
    }
}

fn shared_handoff_at(point: &'static str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap().into_shared();
    let writes = [put(ROWS, b"r", b"old")];
    for _ in 0..MAX_INSTALLS {
        db.commit(&writes).unwrap();
    }
    let old = db.snapshot().unwrap();
    let old_wal = Arc::downgrade(&db.current().unwrap().core.wal);
    let (notify, ready) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    std::thread::scope(|scope| {
        let handle = &db;
        let writer = scope.spawn(move || {
            PAUSE.set(Some(Pause {
                at: point,
                notify,
                resume: paused,
            }));
            handle.commit_with_maintenance(&[put(ROWS, b"r", b"new")], u64::MAX)
        });
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(matches!(db.commit(&writes), Err(ResidentError::Busy)));
        assert!(matches!(
            db.commit_with_maintenance(&writes, u64::MAX),
            Err(ResidentError::Busy)
        ));
        let staged = if matches!(point, "segment" | "synced") {
            let reader = db.reader().unwrap();
            let snapshot = db.snapshot().unwrap();
            assert_eq!(snapshot.cut(), old.cut());
            assert_eq!(reader.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
            assert_eq!(snapshot.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
            assert!(matches!(
                db.snapshot().unwrap().commit(&writes),
                Err(ResidentError::Busy)
            ));
            Some((reader, snapshot))
        } else {
            assert!(matches!(db.reader(), Err(ResidentError::Busy)));
            assert!(matches!(db.snapshot(), Err(ResidentError::Busy)));
            None
        };
        assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
        resume.send(()).unwrap();
        assert_eq!(writer.join().unwrap().unwrap().csn.get(), MAX_INSTALLS + 1);
        assert!(old_wal.upgrade().is_none(), "retired reader pinned WAL");
        if let Some((reader, snapshot)) = staged {
            assert_eq!(reader.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
            assert_eq!(snapshot.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
            assert_eq!(
                db.current()
                    .unwrap()
                    .pressure()
                    .retired
                    .unwrap()
                    .readers
                    .unwrap()
                    .handles,
                3
            );
            assert!(matches!(
                snapshot.commit(&writes),
                Err(ResidentError::SerializationFailure)
            ));
        }
    });
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    assert!(matches!(
        old.commit(&writes),
        Err(ResidentError::SerializationFailure)
    ));
    assert!(db.current().unwrap().pressure().retired.is_none());
    let fresh = db.snapshot().unwrap();
    assert_eq!(fresh.lookup(ROWS, b"r").unwrap(), Some(b"new".to_vec()));
    assert_eq!(
        fresh.commit(&[put(INDEX, b"i", b"r")]).unwrap().csn.get(),
        MAX_INSTALLS + 2
    );
    drop(db);
    let db = reopen(path).unwrap();
    assert_eq!(db.snapshot().cut().get(), MAX_INSTALLS + 2);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"new".to_vec())
    );
}

#[cfg(target_os = "macos")]
#[test]
fn undo_in_use_does_not_delay_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    let old = db.reader();
    update(&db);
    let (notify, ready) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let (done, finished) = mpsc::channel();
    std::thread::scope(|scope| {
        let handle = &mut db;
        scope.spawn(move || {
            PAUSE.set(Some(Pause {
                at: "retired",
                notify,
                resume: paused,
            }));
            handle.rotate(u64::MAX).unwrap();
            done.send(()).unwrap();
        });
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        // Hold the same lock an indexed read would take until the handoff
        // completes. Reclaiming spare blocks must not wait for this reader.
        old.core.undo.try_with_retired_file(|_| {
            resume.send(()).unwrap();
            finished.recv_timeout(Duration::from_secs(10)).unwrap();
        });
    });
    assert_eq!(db.commit(&[put(ROWS, b"r", b"next")]).unwrap().csn.get(), 3);
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    drop(old);
    drop(db);
    assert_eq!(reopen(path).unwrap().snapshot().cut().get(), 3);
}

#[test]
fn staging_reader_remains_current_when_successor_creation_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap().into_shared();
    let value = vec![5; overflow::MAX_VALUE];
    let writes = [put(ROWS, b"r", &value)];
    for _ in 0..29 {
        db.commit(&writes).unwrap();
    }
    let (notify, ready) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let view = std::thread::scope(|scope| {
        let handle = &db;
        let batch = &writes;
        let writer = scope.spawn(move || {
            PAUSE.set(Some(Pause {
                at: "created",
                notify,
                resume: paused,
            }));
            handle.commit_with_maintenance(batch, u64::MAX)
        });
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        let view = db.snapshot().unwrap();
        assert_eq!(view.lookup(ROWS, b"r").unwrap().as_ref(), Some(&value));
        let obstacle = undo_store::epoch_path(path, 1);
        fs::create_dir(&obstacle).unwrap();
        resume.send(()).unwrap();
        assert!(writer.join().unwrap().is_err());
        fs::remove_dir(obstacle).unwrap();
        view
    });
    // The original epoch is still authoritative. A small conditional
    // update fits without rotating and must certify against the same core.
    assert_eq!(
        view.commit(&[put(ROWS, b"r", b"small")]).unwrap().csn.get(),
        30
    );
    assert_eq!(
        db.commit_with_maintenance(&writes, u64::MAX)
            .unwrap()
            .lsn
            .segment(),
        1
    );
    assert!(db.current().unwrap().pressure().retired.is_none());
    drop(db);
    assert_eq!(reopen(path).unwrap().snapshot().cut().get(), 31);
}

#[test]
fn shared_gate_fences_unwinding_maintenance_before_and_after_selection() {
    for point in ["segment", "renamed"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = ResidentDatabase::create(path).unwrap().into_shared();
        let writes = [put(ROWS, b"r", b"old")];
        for _ in 0..MAX_INSTALLS {
            db.commit(&writes).unwrap();
        }
        let guard = db.current().unwrap();
        assert!(matches!(
            db.commit_with_maintenance(&writes, u64::MAX),
            Err(ResidentError::Busy)
        ));
        drop(guard);
        INTERRUPT.set(Some(point));
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                db.commit_with_maintenance(&[put(ROWS, b"r", b"never")], u64::MAX)
            }))
            .is_err()
        );
        assert!(matches!(db.reader(), Err(ResidentError::Fenced)));
        assert!(matches!(db.snapshot(), Err(ResidentError::Fenced)));
        assert!(matches!(db.commit(&writes), Err(ResidentError::Fenced)));
        assert!(matches!(
            db.commit_with_maintenance(&writes, u64::MAX),
            Err(ResidentError::Fenced)
        ));
        drop(db);
        let db = reopen(path).unwrap().into_shared();
        assert_eq!(
            db.reader().unwrap().lookup(ROWS, b"r").unwrap(),
            Some(b"old".to_vec())
        );
        assert_eq!(
            db.commit_with_maintenance(&writes, u64::MAX)
                .unwrap()
                .csn
                .get(),
            MAX_INSTALLS + 1
        );
        drop(db);
        assert_eq!(
            reopen(path).unwrap().snapshot().cut().get(),
            MAX_INSTALLS + 1
        );
    }
}

#[test]
fn interrupted_rotation_never_reopens_a_superseded_writer() {
    for point in ["segment", "images-synced", "renamed", "retired"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let mut db = ResidentDatabase::create(path).unwrap();
        seed(&db);
        let old = db.reader();
        update(&db);
        INTERRUPT.set(Some(point));
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| db.rotate(u64::MAX))).is_err()
        );
        let retry = [put(ROWS, b"s", b"value")];
        let retryable = matches!(point, "segment" | "images-synced");
        if retryable {
            // The publication attempt has not started. No selector could
            // name the abandoned candidate, so the old writer is usable.
            assert_eq!(db.commit(&retry).unwrap().csn.get(), 3);
            assert_eq!(db.rotate(u64::MAX).unwrap().get(), 3);
            assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
        } else {
            assert!(matches!(db.commit(&retry), Err(ResidentError::Fenced)));
            assert!(matches!(db.checkpoint(), Err(ResidentError::Fenced)));
            assert!(matches!(db.rotate(u64::MAX), Err(ResidentError::Fenced)));
        }
        drop(old);
        drop(db);
        crash(path, "replay");
        let db = reopen(path).unwrap();
        assert_eq!(db.core.wal.segment().resident_epoch(), 1);
        let cut = if retryable { 3 } else { 2 };
        assert_eq!(db.snapshot().cut().get(), cut);
        assert_eq!(db.commit(&retry).unwrap().csn.get(), cut + 1);
        drop(db);
        assert_eq!(reopen(path).unwrap().snapshot().cut().get(), cut + 1);
    }
}

#[test]
fn later_edits_do_not_enter_a_frozen_cut_or_wait_for_publication() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    let old = db.snapshot();
    let (notify, ready) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    std::thread::scope(|scope| {
        let handle = &db;
        let checkpoint = scope.spawn(move || {
            PAUSE.set(Some(Pause {
                at: "captured",
                notify,
                resume: paused,
            }));
            handle.checkpoint().unwrap()
        });
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(matches!(db.checkpoint(), Err(ResidentError::Busy)));
        assert_eq!(db.trim_cache().unwrap(), 2);
        update(&db);
        let keys: Vec<_> = (0..24).map(|i| [b'x', i]).collect();
        let writes: Vec<_> = keys.iter().map(|key| put(ROWS, key, &[7; 900])).collect();
        db.commit(&writes).unwrap();
        assert!(db.trim_cache().unwrap() > 2);
        resume.send(()).unwrap();
        assert_eq!(checkpoint.join().unwrap().get(), 1);
        // The later commits are outside this frozen cut. Their checkpoint
        // reserve cannot have been consumed by the older build.
        assert!(dir.path().join("resident.reserve").is_file());
    });
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    let expected = db.snapshot().range(ROWS, &[], &[255]).unwrap();
    assert_eq!(expected.len(), 25);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(db.snapshot().range(ROWS, &[], &[255]).unwrap(), expected);
    assert_eq!(db.checkpoint().unwrap().get(), 3);
    db.commit(&[put(ROWS, b"r", b"last")]).unwrap();
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"last".to_vec())
    );
}

#[test]
fn interrupted_replacement_selects_old_or_complete_new_and_replays_suffix() {
    for point in [
        "captured",
        "image",
        "images-synced",
        "created",
        "synced",
        "renamed",
        "published",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let selected = path.join("resident.base");
        let db = ResidentDatabase::create(path).unwrap();
        seed(&db);
        db.checkpoint().unwrap();
        let prior = fs::read(&selected).unwrap();
        update(&db);
        drop(db);
        let mut high_water = None;
        for _ in 0..2 {
            crash(path, &format!("checkpoint-{point}"));
            let len = fs::metadata(path.join("resident.images")).unwrap().len();
            assert_eq!(*high_water.get_or_insert(len), len);
            assert_eq!(
                fs::read(&selected).unwrap() == prior,
                !matches!(point, "renamed" | "published")
            );
            crash(path, "replay");
        }
        let db = reopen(path).unwrap();
        check_recovered_pair(&db, 2, false, false);
        assert_eq!(db.checkpoint().unwrap().get(), 2);
        assert!(!path.join("resident.build").exists());
        drop(db);
        crash(path, "follow-up");
        check_recovered_pair(&reopen(path).unwrap(), 2, false, true);
    }
}

#[test]
fn equal_wal_bytes_validate_each_uncovered_undo_frame_once() {
    // Each installation/outcome pair costs 128 bytes plus 32 per object
    // and one image per changed leaf. Both schedules log 128 images.
    let mut lengths = Vec::new();
    for (installs, objects) in [(128, 1), (64, 6)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = ResidentDatabase::create(path).unwrap();
        for n in 0..installs {
            let leaves = if n == 0 {
                objects
            } else if objects == 6 && n <= 59 {
                2
            } else {
                1
            };
            let value = [n as u8];
            let writes: Vec<_> = (1..=leaves)
                .map(|id| put(StorageObjectId::new(id), b"k", &value))
                .collect();
            db.commit(&writes).unwrap();
        }
        drop(db);
        lengths.push(
            fs::metadata(path.join("wal/wal-00000000.seg"))
                .unwrap()
                .len(),
        );
        let wal_checks = &crate::vnext::segment_log::FRAME_CHECKS;
        wal_checks.set(0);
        undo_store::FRAME_CHECKS.set(0);
        let db = reopen(path).unwrap();
        assert_eq!(db.snapshot().cut().get(), installs);
        assert_eq!(wal_checks.get(), 1 + 2 * installs as usize);
        let frames = 128 - objects as usize;
        assert_eq!(
            db.core.undo.durable_version().unwrap().get() as usize,
            frames
        );
        assert_eq!(undo_store::FRAME_CHECKS.get(), frames);
        assert_eq!(
            db.snapshot().lookup(ROWS, b"k").unwrap(),
            Some(vec![installs as u8 - 1])
        );
    }
    assert_eq!(lengths[0], lengths[1]);
}

#[test]
fn replay_suffix_cannot_borrow_the_rollback_seed_budget() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    let keys: Vec<_> = (0..MAX_WRITES as u8).map(|i| [i]).collect();
    let writes: Vec<_> = keys.iter().map(|key| put(ROWS, key, b"x")).collect();
    db.commit(&writes).unwrap();
    db.rotate(u64::MAX).unwrap();
    for _ in 0..MAX_INSTALLS {
        db.commit(&writes).unwrap();
    }
    drop(db);

    let count = MAX_INSTALLS as usize * MAX_WRITES;
    undo_store::FRAME_CHECKS.set(0);
    let db = reopen(path).unwrap();
    assert_eq!(undo_store::FRAME_CHECKS.get(), count);
    assert_eq!(db.snapshot().cut().get(), MAX_INSTALLS + 1);
    let undo = undo_store::epoch_path(path, 1);
    let len = fs::metadata(&undo).unwrap().len();
    let record = db.core.undo.get(VersionId::new(count as u64)).unwrap();
    db.core.undo.append(&record).unwrap();
    drop(db);
    let extra = fs::metadata(&undo).unwrap().len();
    assert!(extra > len);
    assert!(matches!(
        reopen(path),
        Err(ResidentError::Undo(UndoStoreError::Corruption(
            "excess resident undo suffix"
        )))
    ));
    assert_eq!(fs::metadata(&undo).unwrap().len(), extra);
    fs::OpenOptions::new()
        .write(true)
        .open(&undo)
        .unwrap()
        .set_len(len)
        .unwrap();
    let mut db = reopen(path).unwrap();
    db.rotate(u64::MAX).unwrap();
    db.commit(&[put(ROWS, &[0], b"next")]).unwrap();
    drop(db);
    assert_eq!(
        reopen(path).unwrap().snapshot().lookup(ROWS, &[0]).unwrap(),
        Some(b"next".to_vec())
    );
}

#[test]
fn rollback_seed_and_covered_overflow_share_one_frame_pass() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    db.commit(&[put(ROWS, b"r", &[9; 5000])]).unwrap();
    drop(db);
    crash(path, "wide-loser");
    let mut db = reopen(path).unwrap();
    db.rotate(u64::MAX).unwrap();
    assert_eq!(db.core.undo.durable_version(), Some(VersionId::new(1)));

    // The selected undo prefix spans multiple batches. Only its first
    // record belongs to the seed. The final overflow is no longer current.
    for n in 0..75 {
        db.commit(&[put(ROWS, b"s", &[n; MAX_INLINE])]).unwrap();
    }
    db.commit(&[put(ROWS, b"s", &[3; 8192])]).unwrap();
    db.commit(&[put(ROWS, b"s", b"small")]).unwrap();
    db.checkpoint().unwrap();
    let count = db.core.undo.durable_version().unwrap().get() as usize;
    assert_eq!(count, 77);
    undo_store::FRAME_CHECKS.set(0);
    db.checkpoint().unwrap();
    assert_eq!(undo_store::FRAME_CHECKS.get(), count);
    drop(db);
    undo_store::FRAME_CHECKS.set(0);
    let db = reopen(path).unwrap();
    assert_eq!(undo_store::FRAME_CHECKS.get(), count);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(vec![9; 5000])
    );

    // Replace the final dependency with a well-framed but stale payload
    // checksum. Neither a live checkpoint nor open can trust the index.
    let undo = undo_store::epoch_path(path, 1);
    let original = fs::read(&undo).unwrap();
    let last = db.core.undo.get(VersionId::new(count as u64)).unwrap();
    assert!(matches!(last.value(), MvccValue::Overflow(_)));
    let payload = last.to_bytes().unwrap();
    let mut altered = original.clone();
    let crc = altered.len() - 4;
    let start = crc - payload.len();
    assert_eq!(&altered[start..crc], payload);
    altered[crc - 1] ^= 1;
    let checksum = crc32c::crc32c(&altered[start - 24..crc]);
    altered[crc..].copy_from_slice(&checksum.to_le_bytes());
    fs::write(&undo, &altered).unwrap();
    let before = fs::read(path.join("resident.base")).unwrap();
    let invalid = |error| {
        matches!(
            error,
            ResidentError::Undo(UndoStoreError::Corruption(
                "invalid checkpoint overflow dependency"
            ))
        )
    };
    assert!(invalid(db.checkpoint().unwrap_err()));
    assert_eq!(fs::read(path.join("resident.base")).unwrap(), before);
    drop(db);
    assert!(invalid(reopen(path).err().unwrap()));
    assert_eq!(fs::read(&undo).unwrap(), altered);
    fs::write(&undo, original).unwrap();
    let db = reopen(path).unwrap();
    // A later undo frame depends on pages that exist only in the WAL.
    // Opening must not check it against the older checkpoint map.
    db.commit(&[put(ROWS, b"s", &[7; 9000])]).unwrap();
    db.commit(&[put(ROWS, b"s", b"last")]).unwrap();
    drop(db);
    crash(path, "replay");
    undo_store::FRAME_CHECKS.set(0);
    let db = reopen(path).unwrap();
    assert_eq!(undo_store::FRAME_CHECKS.get(), count + 2);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"s").unwrap(),
        Some(b"last".to_vec())
    );
    db.checkpoint().unwrap();
    drop(db);
    assert_eq!(
        reopen(path).unwrap().snapshot().lookup(ROWS, b"r").unwrap(),
        Some(vec![9; 5000])
    );
}

fn substitute_last_frame(original: &[u8], frame: usize) -> Vec<u8> {
    let mut stale = original.to_vec();
    let end = stale.len() - 4;
    assert_eq!(&stale[end - 3..end], b"old");
    stale[end - 3..end].copy_from_slice(b"bad");
    let crc = crc32c::crc32c(&stale[stale.len() - frame..end]);
    stale[end..].copy_from_slice(&crc.to_le_bytes());
    stale
}

fn reject_stale_reads(view: &ResidentReader<'_>) {
    let stale = |err| {
        assert!(
            matches!(
                err,
                ResidentError::Read(OrderedMvccReadError::Undo(UndoStoreError::Corruption(
                    "undo payload disagrees with index"
                )))
            ),
            "{err:?}"
        )
    };
    stale(view.lookup(ROWS, b"r").unwrap_err());
    let mut scan = view.range_batches(ROWS, b"", b"z").unwrap();
    stale(scan.next().unwrap().unwrap_err());
    assert!(scan.next().is_none());
}

#[test]
fn leased_reads_check_the_original_frame_even_after_epoch_retirement() {
    use std::io::{Seek, Write};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    db.commit(&[put(ROWS, b"r", b"old")]).unwrap();
    let reader = db.reader();
    db.commit(&[put(ROWS, b"r", b"mid")]).unwrap();
    let undo = undo_store::epoch_path(path, 0);
    let original = fs::read(&undo).unwrap();
    let stale = substitute_last_frame(&original, original.len() - undo_store::UNDO_HEADER_BYTES);
    // The reader skips the second frame in memory but must still verify
    // the first frame from the original file, including after ID reuse.
    db.commit(&[put(ROWS, b"r", b"new")]).unwrap();
    let mut file = fs::OpenOptions::new().write(true).open(&undo).unwrap();
    for retired in [false, true] {
        if retired {
            db.rotate(u64::MAX).unwrap();
            db.commit(&[put(ROWS, b"r", b"end")]).unwrap();
            assert!(!undo.exists());
            assert_eq!(db.core.undo.durable_version(), Some(VersionId::new(1)));
        }
        file.rewind().unwrap();
        file.write_all(&stale).unwrap();
        reject_stale_reads(&reader);
        let current = if retired { b"end" } else { b"new" };
        assert_eq!(
            db.snapshot().lookup(ROWS, b"r").unwrap(),
            Some(current.to_vec())
        );
        file.rewind().unwrap();
        file.write_all(&original).unwrap();
        assert_eq!(reader.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    }
    drop(reader);
    drop(db);
    crash(path, "replay");
    let db = reopen(path).unwrap();
    db.commit(&[put(ROWS, b"r", b"after")]).unwrap();
    drop(db);
    assert_eq!(
        reopen(path).unwrap().snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"after".to_vec())
    );
}

#[test]
fn pruning_rejects_a_substituted_interior_frame_before_wal_append() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    let undo = undo_store::epoch_path(path, 0);
    let wal = path.join("wal/wal-00000000.seg");
    let write = |value: &[u8]| db.commit(&[put(ROWS, b"r", value)]).unwrap();
    write(b"one");
    let first = db.reader();
    write(b"old");
    let second = db.reader();
    let start = fs::metadata(&undo).unwrap().len() as usize;
    write(b"mid");
    let third = db.reader();
    let prefix = fs::read(&undo).unwrap();
    let stale = substitute_last_frame(&prefix, prefix.len() - start);
    write(b"new");
    drop((second, third));
    let before = fs::read(&wal).unwrap();
    let original = fs::read(&undo).unwrap();
    let mut altered = original.clone();
    altered[..stale.len()].copy_from_slice(&stale);
    fs::write(&undo, altered).unwrap();

    // Only the first cut survives. The writer would bypass frames 3 and
    // 2, but must still detect a valid-checksum replacement of frame 2.
    let writes = [put(ROWS, b"r", b"next")];
    assert!(matches!(
        db.commit(&writes),
        Err(ResidentError::Commit(OrderedCommitError::Install(
            OrderedMvccInstallError::Undo(UndoStoreError::Corruption(
                "undo payload disagrees with index"
            ))
        )))
    ));
    assert!(matches!(db.commit(&writes), Err(ResidentError::Fenced)));
    assert_eq!(fs::read(&wal).unwrap(), before);
    drop((first, db));
    fs::write(&undo, original).unwrap();
    let db = reopen(path).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"new".to_vec())
    );
    db.commit(&writes).unwrap();
}

#[test]
fn stale_inline_undo_cannot_change_a_losers_surviving_value() {
    for (epoch, sealed, covered) in [(0, false, false), (1, true, false), (1, true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = ResidentDatabase::create(path).unwrap();
        db.commit(&[put(ROWS, b"r", b"old")]).unwrap();
        drop(db);
        crash(path, "wide-loser");
        let frame = fs::read(undo_store::epoch_path(path, 0)).unwrap().len()
            - undo_store::UNDO_HEADER_BYTES;
        if epoch == 1 {
            // Keep a real rollback seed, then create a new loser whose
            // same-width predecessor lies beyond that protected seed.
            let mut db = reopen(path).unwrap();
            db.rotate(u64::MAX).unwrap();
            assert_eq!(db.core.undo.durable_version(), Some(VersionId::new(1)));
            db.commit(&[put(ROWS, b"r", b"old")]).unwrap();
            drop(db);
            crash(path, "wide-loser");
        }
        let live = sealed.then(|| {
            let db = reopen(path).unwrap();
            if covered {
                db.checkpoint().unwrap();
            } else {
                // Seal without moving the checkpoint floor.
                assert!(matches!(
                    db.checkpoint_with_budget(0),
                    Err(ResidentError::CopyPressure { .. })
                ));
            }
            db
        });
        let wal = crate::vnext::segment_log::segment_path(&path.join("wal"), epoch.into());
        let before = fs::read(&wal).unwrap();
        let undo = undo_store::epoch_path(path, epoch);
        let original = fs::read(&undo).unwrap();
        let stale = substitute_last_frame(&original, frame);
        let selected = fs::read(path.join("resident.base")).unwrap();
        fs::write(&undo, &stale).unwrap();
        let expected = if covered {
            "checkpoint undo mismatch"
        } else {
            "installation undo mismatch"
        };
        let rejected = |err| {
            assert!(
                matches!(err, ResidentError::Invalid(reason) if reason == expected),
                "{err:?}"
            )
        };
        if let Some(mut db) = live {
            reject_stale_reads(&db.reader());
            // A covered scan recomputes the entire map anchor. Suffix
            // replay can reject a changed indexed frame even earlier.
            for error in [
                db.checkpoint().unwrap_err(),
                db.rotate(u64::MAX).unwrap_err(),
            ] {
                if covered {
                    rejected(error);
                } else {
                    assert!(matches!(
                        error,
                        ResidentError::Undo(UndoStoreError::Corruption(
                            "undo payload disagrees with index"
                        ))
                    ));
                }
            }
            // A writer must inspect the predecessor under the aborted
            // head before replacing it. A failed install fences the group.
            let writes = [put(ROWS, b"r", b"unexpected")];
            assert!(matches!(
                db.commit(&writes),
                Err(ResidentError::Commit(OrderedCommitError::Install(
                    OrderedMvccInstallError::Undo(UndoStoreError::Corruption(
                        "undo payload disagrees with index"
                    ))
                )))
            ));
            assert!(matches!(db.commit(&writes), Err(ResidentError::Fenced)));
        }
        rejected(reopen(path).err().unwrap());
        rejected(after_release(|| ResidentDatabase::recycle(path)).unwrap_err());
        // A failed history check cannot authorize even torn-tail repair.
        assert_eq!(fs::read(&wal).unwrap(), before);
        assert_eq!(fs::read(path.join("resident.base")).unwrap(), selected);
        assert_eq!(fs::read(&undo).unwrap(), stale);
        fs::write(&undo, original).unwrap();
        crash(path, "replay");
        let db = reopen(path).unwrap();
        assert_eq!(
            db.snapshot().lookup(ROWS, b"r").unwrap(),
            Some(b"old".to_vec())
        );
        db.commit(&[put(ROWS, b"r", b"next")]).unwrap();
        drop(db);
        assert_eq!(
            reopen(path).unwrap().snapshot().lookup(ROWS, b"r").unwrap(),
            Some(b"next".to_vec())
        );
    }
}

#[test]
fn missing_checkpoint_history_is_not_replaced_by_a_newer_tree() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    let path = dir.path().join(crate::vnext::store::UNDO_FILE_NAME);
    let before = fs::metadata(&path).unwrap().len();
    update(&db);
    db.checkpoint().unwrap();
    db.commit(&[put(ROWS, b"r", b"later")]).unwrap();
    drop(db);
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_len(before)
        .unwrap();
    assert!(matches!(
        reopen(dir.path()),
        Err(ResidentError::Invalid("invalid checkpoint bounds"))
    ));
}

#[test]
fn copy_budget_counts_the_map_and_only_changed_images_even_on_slot_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    db.checkpoint().unwrap();
    let old = db.snapshot();
    let map = path.join("resident.base");
    let arena = path.join("resident.images");
    let clean = fs::metadata(&map).unwrap().len();
    let dirty = clean + crate::vnext::page_image::page_image_bytes(PAGE_BYTES as u32).unwrap();
    for n in 2..=4u8 {
        db.commit(&[put(ROWS, b"r", &[n])]).unwrap();
        let selected = fs::read(&map).unwrap();
        let images = fs::read(&arena).unwrap();
        let floor = db.core.replay_floor.load(Ordering::Acquire);
        assert!(matches!(db.checkpoint_with_budget(dirty - 1),
            Err(ResidentError::CopyPressure { required }) if required == dirty));
        assert_eq!(db.core.replay_floor.load(Ordering::Acquire), floor);
        assert_eq!(fs::read(&map).unwrap(), selected);
        assert_eq!(fs::read(&arena).unwrap(), images);
        assert!(!path.join("resident.build").exists());
        assert_eq!(
            db.checkpoint_with_budget(dirty).unwrap().get(),
            u64::from(n)
        );
        assert_eq!(
            db.checkpoint_with_budget(clean).unwrap().get(),
            u64::from(n)
        );
    }
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    drop(db);
    crash(path, "replay");
    let db = reopen(path).unwrap();
    assert_eq!(db.snapshot().lookup(ROWS, b"r").unwrap(), Some(vec![4]));
    assert_eq!(db.commit(&[put(ROWS, b"r", b"next")]).unwrap().csn.get(), 5);
    drop(db);
    assert_eq!(
        reopen(path).unwrap().snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"next".to_vec())
    );
}

#[test]
fn incremental_images_keep_clean_pages_and_reuse_only_unselected_slots() {
    use crate::vnext::page_image::{IMAGE_FILE_HEADER_SIZE, page_image_bytes};
    let size = page_image_bytes(PAGE_BYTES as u32).unwrap() as usize;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("resident.images");
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    db.checkpoint().unwrap();
    let initial = fs::read(&path).unwrap();
    assert_eq!(initial.len(), IMAGE_FILE_HEADER_SIZE + 2 * FRAMES * size);
    let index = IMAGE_FILE_HEADER_SIZE + size;
    let after_index = index + size;
    assert!(initial[after_index..].iter().all(|&b| b == 0));
    let old = db.snapshot();
    for n in 2..=10u8 {
        db.commit(&[put(ROWS, b"r", &[n])]).unwrap();
        assert_eq!(db.checkpoint().unwrap().get(), u64::from(n));
        let images = fs::read(&path).unwrap();
        // The index remains at its initial location. Two alternating row
        // slots suffice even with a reader at the first cut.
        assert_eq!(images.len(), initial.len());
        assert_eq!(&images[index..after_index], &initial[index..after_index]);
        assert_eq!(
            &images[after_index + size..],
            &initial[after_index + size..]
        );
        if n == 2 {
            assert_eq!(&images[..after_index], &initial[..after_index]);
            assert_ne!(&images[after_index..], &initial[after_index..]);
        }
        db.checkpoint().unwrap();
        assert_eq!(fs::read(&path).unwrap(), images);
    }
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(db.snapshot().lookup(ROWS, b"r").unwrap(), Some(vec![10]));
    assert_eq!(
        db.snapshot().lookup(INDEX, b"old").unwrap(),
        Some(b"r".to_vec())
    );
}

#[test]
fn valid_old_image_in_a_reused_slot_cannot_satisfy_a_new_map() {
    let dir = tempfile::tempdir().unwrap();
    let images = dir.path().join("resident.images");
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    db.checkpoint().unwrap();
    let first = fs::read(&images).unwrap();
    for value in [b"two", b"end"] {
        db.commit(&[put(ROWS, b"r", value)]).unwrap();
        db.checkpoint().unwrap();
    }
    drop(db);
    // Same incarnation, key, offset and internally valid envelope, but
    // the selected map binds the exact bytes of the third generation.
    let mut current = fs::read(&images).unwrap();
    assert!(!current.starts_with(&first));
    current[..first.len()].copy_from_slice(&first);
    fs::write(images, current).unwrap();
    assert!(matches!(
        reopen(dir.path()),
        Err(ResidentError::Invalid(
            "checkpoint image does not match map"
        ))
    ));
}

#[test]
fn unselected_torn_image_is_reusable_but_a_selected_image_is_mandatory() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let images = path.join("resident.images");
    let db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    db.checkpoint().unwrap();
    let size = crate::vnext::page_image::page_image_bytes(PAGE_BYTES as u32).unwrap() as usize;
    let selected_end = crate::vnext::page_image::IMAGE_FILE_HEADER_SIZE + 2 * size;
    let before = fs::read(&images).unwrap()[..selected_end].to_vec();
    update(&db);
    drop(db);
    crash(path, "checkpoint-image");
    let torn = (selected_end + size - 1) as u64;
    fs::OpenOptions::new()
        .write(true)
        .open(&images)
        .unwrap()
        .set_len(torn)
        .unwrap();
    assert!(fs::read(&images).unwrap().starts_with(&before));
    let db = reopen(path).unwrap();
    check_recovered_pair(&db, 2, false, false);
    db.checkpoint().unwrap();
    drop(db);
    let mut valid = fs::read(&images).unwrap();
    assert!(valid.starts_with(&before));
    valid[selected_end + size - 1] ^= 1;
    fs::write(&images, &valid).unwrap();
    assert!(matches!(
        reopen(path),
        Err(ResidentError::Image(PageStoreError::Corruption(_)))
    ));
    fs::write(&images, before).unwrap();
    assert!(
        matches!(reopen(path), Err(ResidentError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof)
    );
}

#[test]
fn startup_repairs_only_a_torn_uncovered_suffix_after_frame_validation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    let wal = path.join("wal/wal-00000000.seg");
    seed(&db);
    let first_end = fs::metadata(&wal).unwrap().len() as usize;
    update(&db);
    db.checkpoint().unwrap();
    let covered = fs::metadata(&wal).unwrap().len() as usize;
    db.commit(&[put(ROWS, b"later", b"ok")]).unwrap();
    drop(db);
    let valid = fs::read(&wal).unwrap();

    // Damage an interior covered checksum or the complete final outcome.
    // Neither is repairable, even with an incomplete header after it.
    for end in [first_end, valid.len()] {
        let mut damaged = valid.clone();
        damaged[end - 1] ^= 1;
        damaged.extend_from_slice(&[1, 2, 3]);
        fs::write(&wal, &damaged).unwrap();
        assert!(
            matches!(reopen(path), Err(ResidentError::Io(e)) if e.kind()==io::ErrorKind::InvalidData)
        );
        assert_eq!(fs::read(&wal).unwrap(), damaged);
    }
    // An incomplete covered outcome is loss of a required dependency,
    // not an unconfirmed installation to abort.
    fs::write(&wal, &valid[..covered - 1]).unwrap();
    assert!(matches!(
        reopen(path),
        Err(ResidentError::Invalid("missing checkpoint WAL prefix"))
    ));
    assert_eq!(fs::read(&wal).unwrap(), &valid[..covered - 1]);

    let mut torn = valid.clone();
    torn.extend_from_slice(&[1, 2, 3]);
    fs::write(&wal, torn).unwrap();
    crash(path, "replay");
    assert_eq!(fs::read(&wal).unwrap(), valid);
    let db = reopen(path).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"later").unwrap(),
        Some(b"ok".to_vec())
    );
    assert_eq!(
        db.commit(&[put(ROWS, b"next", b"ok")]).unwrap().csn.get(),
        4
    );
    drop(db);
    assert_eq!(reopen(path).unwrap().snapshot().cut().get(), 4);
}

#[test]
fn impossible_frame_size_is_not_a_repairable_torn_tail() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    drop(db);
    let wal = dir.path().join("wal/wal-00000000.seg");
    let mut bytes = fs::read(&wal).unwrap();
    let end = bytes.len();
    let make_frame = |size: usize| {
        let mut frame = LogRecord::ResidentInstall {
            owner: TxnId::new(2),
            images: vec![0; size - crate::vnext::log::MIN_RECORD_BYTES - 8],
        }
        .to_bytes()
        .unwrap();
        assert_eq!(frame.len(), size);
        frame.truncate(crate::vnext::log::RECORD_HEADER_SIZE);
        frame
    };
    // Both headers are valid and both lengths fit in the segment. Only
    // the second could have been emitted by an admitted installation.
    let max = Layout::Standard.max_frame() as usize;
    bytes.extend(make_frame(max + 1));
    fs::write(&wal, &bytes).unwrap();
    assert!(
        matches!(reopen(dir.path()), Err(ResidentError::Io(e)) if e.kind() == io::ErrorKind::InvalidData)
    );
    assert_eq!(fs::read(&wal).unwrap(), bytes);
    bytes.truncate(end);
    bytes.extend(make_frame(max));
    fs::write(&wal, &bytes).unwrap();
    let db = reopen(dir.path()).unwrap();
    assert_eq!(fs::metadata(&wal).unwrap().len(), end as u64);
    update(&db);
    drop(db);
    assert_eq!(reopen(dir.path()).unwrap().snapshot().cut().get(), 2);
}

#[test]
fn checkpoint_binds_covered_wal_content_not_just_valid_frame_lengths() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    db.commit(&[put(ROWS, b"r", b"before")]).unwrap();
    for i in 0..100u8 {
        db.commit(&[put(ROWS, b"r", &[i])]).unwrap();
    }
    db.checkpoint().unwrap();
    let wal = path.join("wal/wal-00000000.seg");
    assert!(fs::metadata(&wal).unwrap().len() > 64 * 1024);
    // Extend the digest beyond a multi-chunk anchor and replay a suffix.
    db.commit(&[put(ROWS, b"s", b"after")]).unwrap();
    db.checkpoint().unwrap();
    db.commit(&[put(ROWS, b"t", b"suffix")]).unwrap();
    drop(db);
    let valid = fs::read(&wal).unwrap();
    let (header, body) = valid.split_at(crate::vnext::segment_log::WAL_HEADER_BYTES);
    let (mut records, status) = parse_log_prefix(body);
    assert_eq!(status, LogParseStatus::Complete);
    let checks = &crate::vnext::segment_log::FRAME_CHECKS;
    checks.set(0);
    let db = reopen(path).unwrap();
    assert_eq!(checks.get(), records.len());
    assert_eq!(db.snapshot().cut().get(), 103);
    drop(db);
    let [
        _,
        LogRecord::ResidentInstall { images, .. },
        LogRecord::ResidentOutcome { digest, .. },
        ..,
    ] = records.as_mut_slice()
    else {
        panic!("missing first pair");
    };
    // A different equal-width first value, with a matching outcome and
    // fresh frame checksums. The last boundary still matches the map.
    let pos = images.windows(6).position(|v| v == b"before").unwrap();
    images[pos..pos + 6].copy_from_slice(b"staler");
    *digest = crc32c::crc32c(images);
    let mut stale = header.to_vec();
    for record in records {
        stale.extend(record.to_bytes().unwrap());
    }
    assert_eq!(stale.len(), valid.len());
    assert_ne!(stale, valid);
    fs::write(&wal, &stale).unwrap();
    assert!(matches!(
        reopen(path),
        Err(ResidentError::Invalid("invalid checkpoint anchor"))
    ));
    assert_eq!(fs::read(&wal).unwrap(), stale);
    fs::write(&wal, valid).unwrap();
    crash(path, "replay");
    let db = reopen(path).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"t").unwrap(),
        Some(b"suffix".to_vec())
    );
    db.commit(&[put(ROWS, b"r", b"ok")]).unwrap();
    drop(db);
    assert_eq!(
        reopen(path).unwrap().snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"ok".to_vec())
    );
}

#[test]
fn independent_floor_rejects_lost_decisions_before_either_tail_is_repaired() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    let earlier = db.reader().recovery_floor();
    db.checkpoint().unwrap();
    let wal = path.join("wal/wal-00000000.seg");
    let undo = undo_store::epoch_path(path, 0);
    let prior = fs::read(&wal).unwrap();
    update(&db);
    let acknowledged = db.reader().recovery_floor();
    assert_eq!(acknowledged.cut.get(), 2);
    drop(db);
    let complete = fs::read(&wal).unwrap();
    let history = fs::read(&undo).unwrap();
    let scratch = path.join("resident.build");
    fs::write(&scratch, b"unselected").unwrap();

    let open = |floor| {
        after_release(|| ResidentDatabase::open_at_least(path, floor, ResidentLimits::default()))
    };
    let recycle =
        || after_release(|| ResidentDatabase::recycle_at_least(path, acknowledged, u64::MAX));
    // A clean earlier end, a torn installation, or a missing outcome.
    // Neither the installation nor its durable undo proves a commit.
    for end in [prior.len(), prior.len() + 3, complete.len() - 1] {
        let lost = &complete[..end];
        let torn = [history.as_slice(), b"bad"].concat();
        fs::write(&wal, lost).unwrap();
        fs::write(&undo, &torn).unwrap();
        let refused = |error| {
            assert!(
                matches!(error,
                    ResidentError::RecoveryBehind { required, recovered }
                    if required == acknowledged.cut && recovered == earlier.cut
                ),
                "{error:?}"
            )
        };
        refused(open(acknowledged).err().unwrap());
        refused(recycle().unwrap_err());
        assert_eq!(fs::read(&wal).unwrap(), lost);
        assert_eq!(fs::read(&undo).unwrap(), torn);
        assert_eq!(fs::read(&scratch).unwrap(), b"unselected");
    }

    // Restore the committed suffix. A matching floor permits normal repair.
    fs::write(&wal, &complete).unwrap();
    let db = open(acknowledged).unwrap();
    assert_eq!(fs::read(&undo).unwrap(), history);
    assert!(!scratch.exists());
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"new".to_vec())
    );
    drop(db);
    // A crash between repairs must leave the same complete decision.
    let torn_wal = [complete.as_slice(), b"bad"].concat();
    fs::write(&wal, &torn_wal).unwrap();
    fs::write(&undo, [history.as_slice(), b"bad"].concat()).unwrap();
    crash(path, "replay-undo-repaired");
    assert_eq!(fs::read(&undo).unwrap(), history);
    assert_eq!(fs::read(&wal).unwrap(), torn_wal);
    assert_eq!(recycle().unwrap(), acknowledged.cut);
    let db = open(earlier).unwrap();
    assert_eq!(db.reader().recovery_floor(), acknowledged);
    db.commit(&[put(ROWS, b"r", b"after")]).unwrap();
    drop(db);
    assert_eq!(open(acknowledged).unwrap().snapshot().cut().get(), 3);
}

#[test]
fn a_clean_uncovered_loss_needs_an_independent_same_store_floor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    let wal = path.join("wal/wal-00000000.seg");
    let prior = fs::read(&wal).unwrap();
    seed(&db);
    let floor = db.reader().recovery_floor();
    drop(db);
    let foreign = tempfile::tempdir().unwrap();
    let other = ResidentDatabase::create(foreign.path()).unwrap();
    seed(&other);
    drop(other);
    assert!(matches!(
        after_release(|| ResidentDatabase::open_at_least(
            foreign.path(),
            floor,
            ResidentLimits::default()
        )),
        Err(ResidentError::Store(StoreError::ForeignIncarnation { .. }))
    ));
    fs::write(&wal, prior).unwrap();
    assert!(matches!(
        after_release(|| ResidentDatabase::open_at_least(path, floor, ResidentLimits::default())),
        Err(ResidentError::RecoveryBehind { .. })
    ));
    // With no independent evidence, the empty store is indistinguishable
    // from a legitimate process exit immediately after creation.
    assert_eq!(reopen(path).unwrap().snapshot().cut().get(), 0);
}

#[test]
fn selected_base_is_mandatory_and_pins_its_wal_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    db.checkpoint().unwrap();
    let selected = path.join("resident.base");
    let prior = fs::read(&selected).unwrap();
    update(&db);
    db.checkpoint().unwrap();
    drop(db);
    let valid = fs::read(&selected).unwrap();
    fs::write(path.join("resident.build"), prior).unwrap();
    fs::remove_file(&selected).unwrap();
    assert!(matches!(reopen(path), Err(ResidentError::Io(_))));
    let mut bad = valid.clone();
    bad[0] ^= 1;
    fs::write(&selected, bad).unwrap();
    assert!(matches!(
        reopen(path),
        Err(ResidentError::Invalid("checkpoint checksum mismatch"))
    ));
    let foreign = tempfile::tempdir().unwrap();
    drop(ResidentDatabase::create(foreign.path()).unwrap());
    fs::copy(foreign.path().join("resident.base"), &selected).unwrap();
    assert!(matches!(
        reopen(path),
        Err(ResidentError::Invalid("wrong checkpoint store or format"))
    ));
    fs::write(&selected, valid).unwrap();
    let wal = path.join("wal/wal-00000000.seg");
    let file = fs::OpenOptions::new().write(true).open(wal).unwrap();
    file.set_len(file.metadata().unwrap().len() - redo::OUTCOME)
        .unwrap();
    assert!(matches!(
        reopen(path),
        Err(ResidentError::Invalid("missing checkpoint WAL prefix"))
    ));
}
