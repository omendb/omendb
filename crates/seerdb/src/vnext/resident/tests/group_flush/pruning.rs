use super::*;

// Follow real persisted links, not reader-side traversal counters.
fn history(db: &ResidentDatabase, object: StorageObjectId, key: &[u8]) -> Vec<u64> {
    let tree = &db.core.objects[slot(object).unwrap()].get().unwrap().tree;
    let BTreeLookup::Found(bytes) = tree.lookup(&db.core.buffer, key).unwrap() else {
        panic!("missing physical head")
    };
    let mut record = MvccRecord::from_bytes(&bytes).unwrap();
    let mut commits = Vec::new();
    while let Some(id) = record.undo_head() {
        record = db.core.undo.get(id).unwrap();
        let RecordOwner::Frozen(csn) = record.owner() else {
            panic!("nonterminal undo")
        };
        commits.push(csn.get());
    }
    commits
}

#[test]
fn hot_key_shortcuts_track_distinct_live_cuts_and_tombstones() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    let write = |n: u8| {
        assert_eq!(
            db.commit(&[put(ROWS, b"r", &[n])]).unwrap().csn.get(),
            u64::from(n)
        );
    };
    write(1);
    let first = db.snapshot();
    write(2);
    db.commit(&[ResidentWrite {
        object: ROWS,
        key: b"r",
        value: None,
    }])
    .unwrap();
    let deleted = db.snapshot();
    let duplicate = db.snapshot();
    drop(deleted);
    for n in 4..=6 {
        write(n);
    }
    let sixth = db.snapshot();
    for n in 7..=45 {
        write(n);
    }
    assert_eq!(history(&db, ROWS, b"r"), [44, 6, 3, 1]);
    assert_eq!(sixth.lookup(ROWS, b"r").unwrap(), Some(vec![6]));
    drop(sixth);
    write(46);
    assert_eq!(history(&db, ROWS, b"r"), [45, 3, 1]);
    assert_eq!(duplicate.lookup(ROWS, b"r").unwrap(), None);
    assert!(duplicate.range(ROWS, b"", b"z").unwrap().is_empty());
    drop(duplicate);
    write(47);
    assert_eq!(history(&db, ROWS, b"r"), [46, 1]);
    assert_eq!(first.lookup(ROWS, b"r").unwrap(), Some(vec![1]));
    drop(first);
    write(48);
    assert_eq!(history(&db, ROWS, b"r"), [47]);
    assert_eq!(db.core.undo.durable_version().unwrap().get(), 47);
    assert_eq!(db.checkpoint().unwrap().get(), 48);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(history(&db, ROWS, b"r"), [47]);
    db.commit(&[put(ROWS, b"r", &[49])]).unwrap();
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(history(&db, ROWS, b"r"), [48]);
}

#[test]
fn releasing_high_cuts_batches_writer_history_without_skipping_checks() {
    for (width, reads) in [(1, 1), (MAX_INLINE, 2)] {
        check_writer_runs(width, reads);
    }
}

fn check_writer_runs(width: usize, expected_reads: usize) {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    let write = |n: u8| db.commit(&[put(ROWS, b"r", &vec![n; width])]).unwrap();
    write(1);
    let old = db.snapshot();
    let mut leases = Vec::new();
    for n in 2..=126 {
        write(n);
        leases.push(db.reader());
    }
    // Sample just the final installation on the worker thread.
    let (send, recv) = mpsc::channel();
    assert!(
        db.core
            .frontier
            .before_publish
            .set(Box::new(move |cut| {
                let reads = undo_store::INDEXED_READS.replace(0);
                let checks = undo_store::FRAME_CHECKS.replace(0);
                if cut.get() == 128 {
                    send.send((reads, checks)).unwrap();
                }
            }))
            .is_ok()
    );
    // Drop every intermediate cut after building a dense immutable suffix.
    write(127);
    drop(leases);
    write(128);
    assert_eq!(recv.try_recv().unwrap(), (expected_reads, 126));
    assert_eq!(history(&db, ROWS, b"r"), [127, 1]);
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(vec![1; width]));
    drop(old);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(vec![128; width])
    );
}

#[test]
fn a_lease_before_first_insert_needs_no_version_of_the_new_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    seed(&db);
    let absent = db.snapshot();
    for n in 2..=12 {
        db.commit(&[put(ROWS, b"later", &[n])]).unwrap();
    }
    assert_eq!(history(&db, ROWS, b"later"), [11]);
    assert_eq!(absent.lookup(ROWS, b"later").unwrap(), None);
    assert_eq!(
        absent.range(ROWS, b"", b"z").unwrap(),
        vec![(b"r".to_vec(), b"old".to_vec())]
    );
    assert!(matches!(
        absent.commit(&[put(INDEX, b"derived", b"x")]),
        Err(ResidentError::SerializationFailure)
    ));
}

#[test]
fn suspended_scan_leased_after_installation_retains_old_membership() {
    let dir = tempfile::tempdir().unwrap();
    let db = ResidentDatabase::create(dir.path()).unwrap();
    let keys: Vec<_> = (0..96u8).map(|n| [n]).collect();
    for chunk in keys.chunks(32) {
        let writes: Vec<_> = chunk.iter().map(|k| put(INDEX, k, k)).collect();
        db.commit(&writes).unwrap();
    }
    drop(db);
    let (db, device, wait, resume) = paused_store(dir.path(), "scan");
    let delete = ResidentWrite {
        object: INDEX,
        key: &[80],
        value: None,
    };
    let batch = db.prepare(&[delete], &AtomicBool::new(false)).unwrap();
    let result = db.dispatch(batch, None).unwrap();
    assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 1);
    // This cut registered too late to enter the installer's sampled set.
    let old = db.snapshot();
    let mut scan = old.range_batches(INDEX, &[], &[255]).unwrap();
    let mut rows = scan.next().unwrap().unwrap();
    assert_eq!(rows.len(), 64);
    resume.send(()).unwrap();
    assert_eq!(wait.recv_timeout(TIMEOUT).unwrap(), 2);
    resume.send(()).unwrap();
    assert_eq!(result.recv_timeout(TIMEOUT).unwrap().unwrap().csn.get(), 4);
    let gap = db.snapshot();
    let mut absent = gap.range_batches(INDEX, &[80], &[81]).unwrap();
    for n in 5..=20u8 {
        db.commit(&[put(INDEX, &[80], &[n]), put(INDEX, &[80, n], &[n; 900])])
            .unwrap();
    }
    assert!(db.trim_cache().unwrap() > 1);
    assert_eq!(db.checkpoint().unwrap().get(), 20);
    assert_eq!(history(&db, INDEX, &[80]), [19, 4, 3]);
    assert!(absent.next().is_none());
    assert_eq!(gap.lookup(INDEX, &[80]).unwrap(), None);
    assert_eq!(gap.lookup(INDEX, &[80, 5]).unwrap(), None);
    for batch in scan {
        rows.extend(batch.unwrap());
    }
    let expected: Vec<_> = keys
        .iter()
        .map(|key| (key.to_vec(), key.to_vec()))
        .collect();
    assert_eq!(rows, expected);
    let current = db.snapshot().range(INDEX, &[80], &[81]).unwrap();
    assert_eq!(current.len(), 17);
    assert_eq!(current[0], (vec![80], vec![20]));
    drop(device);
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(db.snapshot().range(INDEX, &[80], &[81]).unwrap(), current);
    db.commit(&[put(INDEX, &[80], &[21])]).unwrap();
    drop(db);
    let db = reopen(dir.path()).unwrap();
    assert_eq!(history(&db, INDEX, &[80]), [20]);
}

#[test]
fn interrupted_outcome_after_shortcut_preserves_the_rollback_image() {
    for point in ["partial-outcome", "durable"] {
        let dir = tempfile::tempdir().unwrap();
        let db = ResidentDatabase::create(dir.path()).unwrap();
        seed(&db);
        let old = db.snapshot();
        for _ in 2..=8 {
            db.commit(&[put(ROWS, b"r", b"old")]).unwrap();
        }
        assert_eq!(history(&db, ROWS, b"r"), [7, 1]);
        drop(old);
        db.checkpoint().unwrap();
        drop(db);
        crash(dir.path(), point);
        crash(dir.path(), "replay");
        let db = reopen(dir.path()).unwrap();
        assert_eq!(history(&db, ROWS, b"r"), [8]);
        let value = if point == "durable" { b"new" } else { b"old" };
        assert_eq!(
            db.snapshot().lookup(ROWS, b"r").unwrap(),
            Some(value.to_vec())
        );
        db.commit(&[put(ROWS, b"r", b"again")]).unwrap();
        drop(db);
        let db = reopen(dir.path()).unwrap();
        assert_eq!(
            db.snapshot().lookup(ROWS, b"r").unwrap(),
            Some(b"again".to_vec())
        );
    }
}
