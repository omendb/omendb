use super::*;
use crate::vnext::segment_log::segment_path;

fn recycle(path: &Path) -> CommitSeq {
    after_release(|| ResidentDatabase::recycle(path)).unwrap()
}

fn assert_files(path: &Path, epoch: u32) {
    let wal = path.join("wal");
    assert_eq!(fs::read_dir(&wal).unwrap().count(), 1);
    assert!(segment_path(&wal, u64::from(epoch)).is_file());
    assert!(undo_store::epoch_path(path, epoch).is_file());
    assert_eq!(
        fs::read_dir(path)
            .unwrap()
            .filter(|file| file
                .as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("undo"))
            .count(),
        1
    );
}

#[test]
fn staggered_leases_do_not_force_a_disk_read_per_invisible_version() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = ResidentDatabase::create(dir.path()).unwrap();
    let keys: Vec<_> = (0..96u8).map(|n| [n]).collect();
    for chunk in keys.chunks(MAX_WRITES) {
        let writes: Vec<_> = chunk.iter().map(|key| put(INDEX, key, key)).collect();
        db.commit(&writes).unwrap();
    }
    let old = db.reader();
    let mut scan = old.range_batches(INDEX, &[], &[255]).unwrap();
    assert_eq!(scan.next().unwrap().unwrap().len(), 64);
    db.commit(&[ResidentWrite {
        object: INDEX,
        key: &[80],
        value: None,
    }])
    .unwrap();
    let gap = db.reader();
    let mut leases = Vec::new();
    for n in 5..MAX_INSTALLS {
        db.commit(&[put(INDEX, &[80], &n.to_le_bytes())]).unwrap();
        leases.push(db.reader());
    }
    // Keep the newest cut strictly older than the predecessor being
    // copied. Its immutable suffix still links all the expired cuts.
    let pinned = leases.swap_remove(leases.len() - 2);
    assert_eq!(pinned.cut().get(), MAX_INSTALLS - 2);
    drop(leases);
    db.commit(&[put(INDEX, &[80], b"end")]).unwrap();
    db.trim_cache().unwrap();
    let checks = &undo_store::FRAME_CHECKS;
    for retired in [false, true] {
        if retired {
            db.rotate(u64::MAX).unwrap();
            db.commit(&[put(INDEX, &[80], b"new")]).unwrap();
        }
        for (reader, expected) in [
            (&old, Some(vec![80])),
            (&gap, None),
            (&pinned, Some((MAX_INSTALLS - 2).to_le_bytes().to_vec())),
        ] {
            checks.set(0);
            assert_eq!(reader.lookup(INDEX, &[80]).unwrap(), expected);
            assert_eq!(
                checks.get(),
                1,
                "cut={} retired={retired}",
                reader.cut().get()
            );
        }
    }
    checks.set(0);
    let rest = scan.next().unwrap().unwrap();
    assert_eq!(
        rest,
        keys[64..]
            .iter()
            .map(|key| (key.to_vec(), key.to_vec()))
            .collect::<Vec<_>>()
    );
    assert!(scan.next().is_none());
    assert_eq!(checks.get(), 1);
}

#[test]
fn a_suspended_scan_survives_two_full_epochs_but_blocks_a_second_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    let keys: Vec<_> = (0..96u8).map(|n| [n]).collect();
    for chunk in keys.chunks(32) {
        let writes: Vec<_> = chunk.iter().map(|key| put(INDEX, key, key)).collect();
        db.commit(&writes).unwrap();
    }
    let old = db.reader();
    let mut scan = old.range_batches(INDEX, &[], &[255]).unwrap();
    let mut rows = scan.next().unwrap().unwrap();
    assert_eq!(rows.len(), 64);
    db.commit(&[ResidentWrite {
        object: INDEX,
        key: &[80],
        value: None,
    }])
    .unwrap();
    let gap = db.reader();
    for n in 5..=2 * MAX_INSTALLS {
        let pos = db.commit(&[put(INDEX, &[80], &n.to_le_bytes())]).unwrap();
        assert_eq!(pos.csn.get(), n);
        if n == MAX_INSTALLS {
            db.trim_cache().unwrap();
            assert_eq!(db.rotate(u64::MAX).unwrap().get(), n);
            assert_files(path, 1);
        }
    }
    db.checkpoint().unwrap();
    assert!(matches!(
        db.rotate(u64::MAX),
        Err(ResidentError::EpochPressure)
    ));
    for batch in scan {
        rows.extend(batch.unwrap());
    }
    let expected: Vec<_> = keys
        .iter()
        .map(|key| (key.to_vec(), key.to_vec()))
        .collect();
    assert_eq!(rows, expected);
    drop(old);
    assert_eq!(gap.lookup(INDEX, &[80]).unwrap(), None);
    assert!(matches!(
        db.rotate(u64::MAX),
        Err(ResidentError::EpochPressure)
    ));
    drop(gap);
    assert_eq!(db.rotate(u64::MAX).unwrap().get(), 2 * MAX_INSTALLS);
    assert_files(path, 2);
    let value = (2 * MAX_INSTALLS).to_le_bytes();
    assert_eq!(
        db.snapshot().lookup(INDEX, &[80]).unwrap(),
        Some(value.to_vec())
    );
    assert_eq!(
        db.commit(&[put(INDEX, &[80], b"again")]).unwrap().csn.get(),
        2 * MAX_INSTALLS + 1
    );
    drop(db);
    assert_eq!(
        reopen(path)
            .unwrap()
            .snapshot()
            .lookup(INDEX, &[80])
            .unwrap(),
        Some(b"again".to_vec())
    );
}

#[test]
fn compacted_empty_epoch_preserves_only_the_cancelled_owner_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    drop(ResidentDatabase::create(path).unwrap());
    crash(path, "partial-outcome");
    crash(path, "recycle-renamed");
    crash(path, "replay");
    let db = reopen(path).unwrap();
    assert_eq!(db.core.writer.lock().unwrap().last_owner, 1);
    assert!(db.core.objects.iter().all(|object| object.get().is_none()));
    assert_eq!(db.checkpoint().unwrap().get(), 0);
    seed(&db);
    drop(db);
    let db = reopen(path).unwrap();
    assert_eq!(db.core.writer.lock().unwrap().last_owner, 2);
    assert_eq!(
        db.snapshot().created_at(ROWS).unwrap(),
        Some(CommitSeq::new(1))
    );
    update(&db);
    drop(db);
    assert_eq!(reopen(path).unwrap().snapshot().cut().get(), 2);
}

#[test]
fn interrupted_repack_selects_one_page_namespace_and_can_split_again() {
    let pages = |db: &ResidentDatabase| {
        db.snapshot()
            .object(ROWS)
            .unwrap()
            .unwrap()
            .tree
            .metadata()
            .next_page()
            .get()
    };
    for point in ["recycle-image", "recycle-synced", "recycle-renamed"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = ResidentDatabase::create(path).unwrap();
        let keys: Vec<_> = (0..96u8).rev().map(|n| [n]).collect();
        for chunk in keys.chunks(16) {
            let writes: Vec<_> = chunk.iter().map(|key| put(ROWS, key, &[7; 900])).collect();
            db.commit(&writes).unwrap();
        }
        db.checkpoint().unwrap();
        db.commit(&[ResidentWrite {
            object: ROWS,
            key: &[42],
            value: None,
        }])
        .unwrap();
        let before = pages(&db);
        let expected = db.snapshot().range(ROWS, &[], &[255]).unwrap();
        drop(db);
        crash(path, point);
        crash(path, "replay");
        let db = reopen(path).unwrap();
        if point == "recycle-renamed" {
            assert!(pages(&db) < before);
        } else {
            assert_eq!(pages(&db), before);
        }
        assert_eq!(db.snapshot().range(ROWS, &[], &[255]).unwrap(), expected);
        assert_eq!(db.snapshot().lookup(ROWS, &[42]).unwrap(), None);
        // The original epoch still uses a deletion boundary. Only the
        // complete successor may replace it with physical absence.
        let view = db.snapshot();
        let tree = &view.object(ROWS).unwrap().unwrap().tree;
        let physical = view
            .reader()
            .lookup(tree, &db.core.buffer, &[42], None, view.cut())
            .unwrap();
        assert_eq!(
            physical,
            if point == "recycle-renamed" {
                MvccLookup::NotFound
            } else {
                MvccLookup::Deleted
            }
        );
        let original = pages(&db);
        let extra: Vec<_> = (0..24u8).map(|n| [42, n]).collect();
        let writes: Vec<_> = extra.iter().map(|key| put(ROWS, key, &[8; 900])).collect();
        db.commit(&writes).unwrap();
        assert!(pages(&db) > original);
        let expected = db.snapshot().range(ROWS, &[], &[255]).unwrap();
        drop(db);
        let db = reopen(path).unwrap();
        assert_eq!(db.snapshot().range(ROWS, &[], &[255]).unwrap(), expected);
        assert_eq!(db.snapshot().lookup(ROWS, &[42]).unwrap(), None);
    }
}

#[test]
fn distinct_deleted_keys_do_not_accumulate_across_epochs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = tiny(path).unwrap();
    let mut compact_size = None;
    // A 48-byte key plus the version header and slot allows at most
    // four tombstones per leaf. These disjoint batches exceed 512 pages
    // even if every deleted key were packed without internal pages.
    for epoch in 0..6u8 {
        let keys: Vec<_> = (0..384u16)
            .map(|n| {
                let mut key = [epoch; 48];
                key[1..3].copy_from_slice(&n.to_be_bytes());
                key
            })
            .collect();
        for chunk in keys.chunks(12) {
            let writes: Vec<_> = chunk.iter().map(|k| put(ROWS, k, b"value")).collect();
            db.commit(&writes).unwrap();
        }
        let live = db.reader();
        for chunk in keys.chunks(12) {
            let writes: Vec<_> = chunk
                .iter()
                .map(|key| ResidentWrite {
                    object: ROWS,
                    key,
                    value: None,
                })
                .collect();
            db.commit(&writes).unwrap();
        }
        let gap = db.reader();
        db.checkpoint().unwrap();
        db.trim_cache().unwrap();
        db.rotate(u64::MAX).unwrap();
        let map = fs::metadata(path.join("resident.base")).unwrap().len();
        assert_eq!(*compact_size.get_or_insert(map), map);
        let view = db.snapshot();
        let tree = &view.object(ROWS).unwrap().unwrap().tree;
        assert_eq!(tree.metadata().next_page().get(), 1);
        assert_eq!(db.core.undo.durable_version(), None);
        assert_eq!(view.created_at(ROWS).unwrap(), Some(CommitSeq::new(1)));
        assert_eq!(view.lookup(ROWS, &keys[0]).unwrap(), None);
        assert!(view.range(ROWS, &[], &[255]).unwrap().is_empty());
        assert_eq!(live.range(ROWS, &[], &[255]).unwrap().len(), keys.len());
        assert_eq!(gap.lookup(ROWS, &keys[0]).unwrap(), None);
        drop(live);
        drop(gap);
        drop(db);
        db = reopen(path).unwrap();
        assert_eq!(
            db.snapshot().created_at(ROWS).unwrap(),
            Some(CommitSeq::new(1))
        );
        assert_eq!(db.snapshot().lookup(ROWS, &keys[0]).unwrap(), None);
    }
}

#[test]
fn purged_absence_still_certifies_and_an_old_cut_survives_reinsertion() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    let old = db.reader();
    db.commit(&[ResidentWrite {
        object: ROWS,
        key: b"r",
        value: None,
    }])
    .unwrap();
    let gap = db.reader();
    db.rotate(u64::MAX).unwrap();
    let recheck = db
        .waiter()
        .recheck(ROWS, b"r", std::time::Duration::ZERO)
        .unwrap();
    assert_eq!(recheck.value(), None);
    db.commit(&[put(ROWS, b"r", b"")]).unwrap();
    assert!(matches!(
        recheck.commit(&[put(ROWS, b"other", b"stale")]),
        Err(ResidentError::SerializationFailure)
    ));
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(b"old".to_vec()));
    assert_eq!(gap.lookup(ROWS, b"r").unwrap(), None);
    assert!(gap.range(ROWS, &[], &[255]).unwrap().is_empty());
    drop(old);
    drop(gap);
    drop(db);
    crash(path, "replay");
    let db = reopen(path).unwrap();
    assert_eq!(db.snapshot().lookup(ROWS, b"r").unwrap(), Some(Vec::new()));
    assert_eq!(
        db.snapshot().created_at(ROWS).unwrap(),
        Some(CommitSeq::new(1))
    );
    assert_eq!(db.snapshot().lookup(ROWS, b"other").unwrap(), None);
}

#[test]
fn rotation_repacks_sparse_levels_without_resurrecting_deletions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    let keys: Vec<_> = (0..256u32)
        .rev()
        .map(|n| {
            let mut key = n.to_be_bytes().to_vec();
            key.resize(4 + n as usize % 25, 7);
            key
        })
        .collect();
    let pages = |db: &ResidentDatabase| {
        db.snapshot()
            .object(ROWS)
            .unwrap()
            .unwrap()
            .tree
            .metadata()
            .next_page()
            .get()
    };
    let mut compact = None;
    for round in 0..3u8 {
        for chunk in keys.chunks(8) {
            let value = [round; 28];
            let writes: Vec<_> = chunk.iter().map(|key| put(ROWS, key, &value)).collect();
            db.commit(&writes).unwrap();
        }
        let old = db.reader();
        let mut scan = old.range_batches(ROWS, &[], &[255]).unwrap();
        let mut prior = scan.next().unwrap().unwrap();
        for chunk in keys.chunks(8) {
            let writes: Vec<_> = chunk
                .iter()
                .skip(1)
                .map(|key| ResidentWrite {
                    object: ROWS,
                    key,
                    value: None,
                })
                .collect();
            db.commit(&writes).unwrap();
        }
        let before = pages(&db);
        db.checkpoint().unwrap();
        let expected = db.snapshot().range(ROWS, &[], &[255]).unwrap();
        assert_eq!(expected.len(), 32);
        db.trim_cache().unwrap();
        let Err(ResidentError::CopyPressure { required }) = db.rotate(0) else {
            panic!("expected copy pressure")
        };
        assert_eq!(pages(&db), before);
        db.rotate(required).unwrap();
        assert!(pages(&db) < before);
        let map = fs::metadata(path.join("resident.base")).unwrap().len();
        let shape = (pages(&db), map);
        assert_eq!(*compact.get_or_insert(shape), shape);
        for batch in scan {
            prior.extend(batch.unwrap());
        }
        assert_eq!(prior.len(), keys.len());
        for ((key, value), original) in prior.iter().zip(keys.iter().rev()) {
            assert_eq!(key, original);
            assert_eq!(value, &[round; 28]);
        }
        drop(old);
        assert_eq!(db.snapshot().range(ROWS, &[], &[255]).unwrap(), expected);
        drop(db);
        crash(path, "replay");
        db = reopen(path).unwrap();
        assert_eq!(db.snapshot().range(ROWS, &[], &[255]).unwrap(), expected);
        for (i, key) in keys.iter().enumerate() {
            let value = if i % 8 == 0 {
                Some(vec![round; 28])
            } else {
                None
            };
            assert_eq!(db.snapshot().lookup(ROWS, key).unwrap(), value);
        }
        assert_eq!(db.snapshot().lookup(ROWS, b"absent").unwrap(), None);
    }
}

#[test]
fn full_epochs_reuse_space_without_reusing_positions_or_owners() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    assert!(matches!(
        ResidentDatabase::recycle(path),
        Err(ResidentError::Store(StoreError::Busy))
    ));
    let mut last = Lsn::new(0);
    let mut sizes = None;
    for epoch in 0..3u32 {
        let before = u64::from(epoch) * MAX_INSTALLS;
        let old = db.snapshot();
        assert_eq!(old.cut().get(), before);
        for n in 1..=MAX_INSTALLS {
            let csn = before + n;
            let pos = db.commit(&[put(ROWS, b"r", &csn.to_le_bytes())]).unwrap();
            assert_eq!(pos.csn.get(), csn);
            assert!(pos.lsn > last);
            assert_eq!(pos.lsn.segment(), u64::from(epoch));
            last = pos.lsn;
        }
        assert!(matches!(
            db.commit(&[put(ROWS, b"r", b"full")]),
            Err(ResidentError::RotationRequired)
        ));
        if epoch != 0 {
            assert_eq!(
                old.lookup(ROWS, b"r").unwrap(),
                Some(before.to_le_bytes().to_vec())
            );
        }
        assert_eq!(db.checkpoint().unwrap().get(), before + MAX_INSTALLS);
        drop(db);
        assert_eq!(recycle(path).get(), before + MAX_INSTALLS);
        assert_files(path, epoch + 1);
        let lengths = [
            segment_path(&path.join("wal"), u64::from(epoch + 1)),
            undo_store::epoch_path(path, epoch + 1),
            path.join("resident.images"),
        ]
        .map(|p| fs::metadata(p).unwrap().len());
        assert_eq!(lengths[1], undo_store::UNDO_HEADER_BYTES as u64);
        assert_eq!(*sizes.get_or_insert(lengths), lengths);
        db = reopen(path).unwrap();
        assert_eq!(
            db.core.writer.lock().unwrap().last_owner,
            before + MAX_INSTALLS
        );
        assert_eq!(
            db.snapshot().lookup(ROWS, b"r").unwrap(),
            Some((before + MAX_INSTALLS).to_le_bytes().to_vec())
        );
    }
}

#[test]
fn recycling_consumes_losers_and_remaps_only_their_rollback_images() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    // The interrupted update attempts to reinsert a deleted index key
    // and to delete a live one. Only the latter needs a rollback value.
    db.commit(&[put(INDEX, b"new", b"obsolete")]).unwrap();
    db.commit(&[ResidentWrite {
        object: INDEX,
        key: b"new",
        value: None,
    }])
    .unwrap();
    for _ in 0..2 {
        db.commit(&[put(ROWS, b"r", b"old")]).unwrap();
    }
    drop(db);
    crash(path, "partial-outcome");
    // A refused handoff trims the torn outcome without growing the old WAL.
    let selected = fs::read(path.join("resident.base")).unwrap();
    let images = fs::read(path.join("resident.images")).unwrap();
    let rotate = |bytes| after_release(|| ResidentDatabase::recycle_with_budget(path, bytes));
    let len = |file: &Path| fs::metadata(file).unwrap().len();
    let wal = path.join("wal");
    let truncated = len(&segment_path(&wal, 0));
    let Err(ResidentError::CopyPressure { required }) = rotate(0) else {
        panic!("expected copy pressure");
    };
    assert_eq!(len(&segment_path(&wal, 0)), truncated - redo::OUTCOME / 2);
    assert!(
        matches!(rotate(required - 1), Err(ResidentError::CopyPressure { required: n }) if n == required)
    );
    assert_files(path, 0);
    assert!(!path.join("resident.build").exists());
    assert_eq!(fs::read(path.join("resident.base")).unwrap(), selected);
    assert_eq!(fs::read(path.join("resident.images")).unwrap(), images);
    crash(path, "replay");
    assert_eq!(rotate(required).unwrap().get(), 5);
    assert_files(path, 1);
    assert_eq!(
        required,
        len(&segment_path(&wal, 1))
            + len(&undo_store::epoch_path(path, 1))
            + len(&path.join("resident.base"))
            + 2 * crate::vnext::page_image::page_image_bytes(PAGE_BYTES as u32).unwrap()
    );
    assert_eq!(rotate(0).unwrap().get(), 5);
    let db = reopen(path).unwrap();
    assert_eq!(db.core.writer.lock().unwrap().last_owner, 6);
    assert_eq!(db.core.undo.durable_version().unwrap().get(), 2);
    assert_eq!(db.snapshot().lookup(INDEX, b"new").unwrap(), None);
    for id in 1..=2 {
        assert_eq!(
            db.core.undo.get(VersionId::new(id)).unwrap().undo_head(),
            None
        );
    }
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"old".to_vec())
    );
    assert_eq!(
        db.snapshot().range(INDEX, b"", b"z").unwrap(),
        vec![(b"old".to_vec(), b"r".to_vec())]
    );
    update(&db);
    assert_eq!(db.checkpoint().unwrap().get(), 6);
    drop(db);
    assert_eq!(recycle(path).get(), 6);
    let db = reopen(path).unwrap();
    assert_eq!(db.core.writer.lock().unwrap().last_owner, 7);
    assert_eq!(db.core.undo.durable_version(), None);
    assert_eq!(db.snapshot().lookup(INDEX, b"old").unwrap(), None);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"new".to_vec())
    );
}

#[test]
fn process_loss_during_rotation_never_needs_a_live_readers_files() {
    for point in [
        "rotate-synced",
        "rotate-renamed",
        "rotate-retired",
        #[cfg(target_os = "macos")]
        "rotate-undo-released",
        "rotate-ack",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = ResidentDatabase::create(path).unwrap();
        seed(&db);
        drop(db);
        crash(path, point);
        crash(path, "replay");
        let db = reopen(path).unwrap();
        assert_eq!(
            db.core.wal.segment().resident_epoch(),
            u64::from(point != "rotate-synced")
        );
        check_recovered_pair(&db, 2, false, point == "rotate-ack");
        let csn = db.commit(&[put(ROWS, b"next", b"ok")]).unwrap().csn;
        drop(db);
        let db = reopen(path).unwrap();
        assert_eq!(db.snapshot().cut(), csn);
        assert_eq!(
            db.snapshot().lookup(ROWS, b"next").unwrap(),
            Some(b"ok".to_vec())
        );
    }
}

#[test]
fn interrupted_recycling_selects_only_the_published_epoch() {
    for point in [
        "reserved",
        "history",
        "segment",
        "image",
        "images-synced",
        "created",
        "synced",
        "renamed",
        "published",
        "retired",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = ResidentDatabase::create(path).unwrap();
        seed(&db);
        db.checkpoint().unwrap();
        update(&db);
        drop(db);
        let published = matches!(point, "renamed" | "published" | "retired");
        let mut peak = None;
        for _ in 0..if published { 1 } else { 2 } {
            crash(path, &format!("recycle-{point}"));
            let size = fs::metadata(path.join("resident.images")).unwrap().len();
            assert_eq!(*peak.get_or_insert(size), size);
            crash(path, "replay");
            let db = reopen(path).unwrap();
            assert_eq!(db.core.wal.segment().resident_epoch(), u64::from(published));
            assert_files(path, u32::from(published));
            assert!(!path.join("resident.build").exists());
            assert!(!path.join("resident.reserve").exists());
            check_recovered_pair(&db, 2, false, false);
        }
        assert_eq!(recycle(path).get(), 2);
        assert_files(path, 1);
        crash(path, "follow-up");
        check_recovered_pair(&reopen(path).unwrap(), 2, false, true);
    }
}

#[test]
fn near_full_sparse_map_survives_repeated_replay_and_repack_loss() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    let base = path.join("resident.base");
    let arena = path.join("resident.images");
    let build = path.join("resident.build");
    let len = |file: &Path| fs::metadata(file).unwrap().len();
    // RD11: one object, one dense leaf and 17 sparse chunks per value.
    let map_bytes = |versions: u64| 160 + 32 + 16 + versions * 17 * 32;
    for key in 0..28u8 {
        db.commit(&[put(ROWS, &[key], &vec![key; overflow::MAX_VALUE])])
            .unwrap();
    }
    db.checkpoint().unwrap();
    assert_eq!(len(&base), map_bytes(28));
    let arena_bytes = len(&arena);
    db.commit(&[put(ROWS, &[0], &vec![99; overflow::MAX_VALUE])])
        .unwrap();
    assert_eq!(db.pressure().current.allocated_pages, Some(494));
    drop(db);

    // Reconstruct the last overwrite from WAL, then from a full map.
    // Interrupted publication may leave the new map only in scratch.
    crash(path, "checkpoint-synced");
    assert_eq!(len(&base), map_bytes(28));
    assert_eq!(len(&build), map_bytes(29));
    crash(path, "replay-materialized");
    crash(path, "checkpoint-renamed");
    assert_eq!(len(&base), map_bytes(29));
    let selected = fs::read(&base).unwrap();
    crash(path, "recycle-synced");
    assert_eq!(len(&build), map_bytes(28));
    let staged = fs::read(&build).unwrap();
    let lengths = || {
        [0, 1].map(|epoch| {
            [
                len(&segment_path(&path.join("wal"), u64::from(epoch))),
                len(&undo_store::epoch_path(path, epoch)),
            ]
        })
    };
    let both = lengths();
    // Exit after restoring the buffer but before reclaiming either pair.
    // Rebuilding must reuse the same slots and not extend either log.
    let interrupt = |expected: &[u8]| {
        for _ in 0..2 {
            crash(path, "replay-materialized");
            assert_eq!(fs::read(&base).unwrap(), expected);
            assert_eq!(len(&arena), arena_bytes);
            assert_eq!(lengths(), both);
        }
    };
    interrupt(&selected);
    crash(path, "recycle-synced");
    assert_eq!(fs::read(&build).unwrap(), staged);
    interrupt(&selected);
    crash(path, "recycle-renamed");
    interrupt(&staged);

    checkpoint::DENY_EXTENTS.set(true);
    let db = reopen(path).unwrap();
    checkpoint::DENY_EXTENTS.set(false);
    assert_files(path, 1);
    assert!(!build.exists());
    assert_eq!(db.pressure().current.allocated_pages, Some(477));
    let expected: Vec<_> = (0..28u8)
        .map(|key| {
            (
                vec![key],
                vec![if key == 0 { 99 } else { key }; overflow::MAX_VALUE],
            )
        })
        .collect();
    assert_eq!(db.snapshot().range(ROWS, &[], &[255]).unwrap(), expected);
    drop(db);
    let mut db = reopen(path).unwrap();
    assert_eq!(db.snapshot().cut().get(), 29);
    for key in 1..28u8 {
        db.commit(&[ResidentWrite {
            object: ROWS,
            key: &[key],
            value: None,
        }])
        .unwrap();
    }
    db.rotate(u64::MAX).unwrap();
    assert_eq!(len(&base), map_bytes(1));
    assert_eq!(len(&arena), arena_bytes);
    assert_files(path, 2);
    db.commit(&[put(ROWS, &[1], &vec![1; overflow::MAX_VALUE])])
        .unwrap();
    drop(db);
    let db = reopen(path).unwrap();
    assert_eq!(
        db.snapshot().range(ROWS, &[], &[255]).unwrap(),
        expected[..2]
    );
}

#[test]
fn interrupted_reclamation_resumes_on_either_side_of_selection() {
    for (point, selected) in [("recycle-synced", 0u32), ("recycle-renamed", 1)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = ResidentDatabase::create(path).unwrap();
        seed(&db);
        update(&db);
        drop(db);
        crash(path, point);
        let base = fs::read(path.join("resident.base")).unwrap();
        let abandoned = 1 - selected;
        let wal = segment_path(&path.join("wal"), u64::from(abandoned));
        let undo = undo_store::epoch_path(path, abandoned);
        assert!(wal.is_file() && undo.is_file());

        // Offline recovery loses the process between unlinking the two
        // components. Ordinary open must finish without another handoff.
        crash(path, "recycle-reclaim-wal");
        assert!(!wal.exists() && undo.is_file());
        crash(path, "replay");
        let db = reopen(path).unwrap();
        assert_files(path, selected);
        assert_eq!(fs::read(path.join("resident.base")).unwrap(), base);
        check_recovered_pair(&db, 2, false, false);
        db.commit(&[put(ROWS, b"after", b"ok"), put(INDEX, b"ok", b"after")])
            .unwrap();
        drop(db);
        check_recovered_pair(&reopen(path).unwrap(), 2, false, true);
        assert_files(path, selected);
    }
}

#[cfg(target_os = "macos")]
#[test]
fn retired_undo_releases_spare_blocks_but_keeps_the_indexed_prefix() {
    use std::io::Read;
    use std::os::unix::fs::MetadataExt;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    // F_PREALLOCATE can be available where F_TRANSFEREXTENTS is not.
    let supported = {
        let source = tempfile::tempfile_in(path).unwrap();
        let sink = tempfile::tempfile_in(path).unwrap();
        crate::space::reserve_file(&source, 64 * 1024).unwrap();
        match crate::space::transfer_spare(&source, &sink) {
            Ok(()) => true,
            Err(e) if e.raw_os_error() == Some(libc::ENOTSUP) => false,
            Err(e) => panic!("extent transfer probe: {e}"),
        }
    };
    let mut db = ResidentDatabase::create(path).unwrap();
    let keys: Vec<_> = (0..24u8).map(|i| [i]).collect();
    let original: Vec<_> = keys.iter().map(|key| put(ROWS, key, &[7; 400])).collect();
    db.commit(&original).unwrap();
    let old = db.reader();
    let edits: Vec<_> = keys.iter().map(|key| put(ROWS, key, b"later")).collect();
    db.commit(&edits).unwrap();
    let undo = undo_store::epoch_path(path, 0);
    let prefix = fs::read(&undo).unwrap();
    assert!(prefix.len() > 4096 && !prefix.len().is_multiple_of(4096));
    let mut pinned = fs::File::open(&undo).unwrap();
    let allocated = || pinned.metadata().unwrap().blocks() * 512;
    let before = allocated();
    assert!(matches!(
        db.rotate(0),
        Err(ResidentError::CopyPressure { .. })
    ));
    assert_eq!(allocated(), before);
    db.rotate(u64::MAX).unwrap();
    assert!(!undo.exists());
    if supported {
        let after = allocated();
        assert!(
            after < before / 2,
            "retired undo: {before} -> {after} bytes"
        );
    }
    let mut retained = Vec::new();
    pinned.read_to_end(&mut retained).unwrap();
    assert_eq!(retained, prefix);
    drop(pinned);
    db.commit(&[put(ROWS, &[0], b"new")]).unwrap();
    for key in &keys {
        assert_eq!(old.lookup(ROWS, key).unwrap(), Some(vec![7; 400]));
    }
    drop(old);
    drop(db);
    let db = reopen(path).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, &[0]).unwrap(),
        Some(b"new".to_vec())
    );
}

#[cfg(target_os = "macos")]
#[test]
fn repeated_process_loss_does_not_stack_physical_epoch_grants() {
    use std::os::unix::fs::MetadataExt;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    drop(db);
    let wal = segment_path(&path.join("wal"), 0);
    let undo = undo_store::epoch_path(path, 0);
    let future = undo_store::UndoLimits {
        records: MAX_INSTALLS as usize * MAX_WRITES,
        payload: Layout::Standard.undo().payload,
    };
    for _ in 0..4 {
        crash(path, "follow-up");
        crash(path, "recycle-segment");
        // Allow allocation rounding, but not another whole epoch. A volume
        // can also release unused blocks on close, so require no lower bound.
        for (file, grant) in [(&wal, CONFIG.segment_bytes), (&undo, future.frame_bytes())] {
            let metadata = fs::metadata(file).unwrap();
            let allocated = metadata.blocks() * 512;
            assert!(
                allocated < grant + grant / 2,
                "{file:?}: logical={}, allocated={allocated}, grant={grant}",
                metadata.len()
            );
        }
    }
    let mut db = reopen(path).unwrap();
    assert_files(path, 0);
    assert_eq!(db.snapshot().cut().get(), 5);
    db.rotate(u64::MAX).unwrap();
    db.commit(&[put(ROWS, b"r", b"new")]).unwrap();
    drop(db);
    let db = reopen(path).unwrap();
    assert_files(path, 1);
    assert_eq!(db.snapshot().cut().get(), 6);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"new".to_vec())
    );
}

#[test]
fn cleanup_failure_precedes_loser_sealing_and_preserves_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    drop(db);
    crash(path, "installed");
    let wal = segment_path(&path.join("wal"), 0);
    let installation = fs::read(&wal).unwrap();
    let obstacle = path.join("resident.build");
    fs::create_dir(&obstacle).unwrap();
    assert!(matches!(reopen(path), Err(ResidentError::Io(_))));
    assert!(matches!(
        after_release(|| ResidentDatabase::recycle(path)),
        Err(ResidentError::Io(_))
    ));
    assert_eq!(fs::read(&wal).unwrap(), installation);
    fs::remove_dir(obstacle).unwrap();
    crash(path, "seal");
    let db = reopen(path).unwrap();
    assert_eq!(fs::metadata(&wal).unwrap().len(), installation.len() as u64);
    check_recovered_pair(&db, 1, true, false);
    drop(db);
    crash(path, "follow-up");
    check_recovered_pair(&reopen(path).unwrap(), 1, true, true);
}

#[test]
fn abandoned_rollback_images_cannot_replace_a_retry_in_the_same_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    drop(db);
    crash(path, "partial-outcome");
    crash(path, "recycle-segment");
    let history = undo_store::epoch_path(path, 1);
    let stale = fs::read(&history).unwrap();

    // The old epoch remains writable. The next build reuses the same
    // prospective epoch and undo IDs but must preserve a different row.
    let db = reopen(path).unwrap();
    db.commit(&[put(ROWS, b"r", b"now")]).unwrap();
    drop(db);
    crash(path, "partial-outcome");
    assert_eq!(recycle(path).get(), 2);
    let selected = fs::read(&history).unwrap();
    assert_eq!(selected.len(), stale.len());
    assert_ne!(selected, stale);
    fs::write(&history, stale).unwrap();
    assert!(matches!(
        reopen(path),
        Err(ResidentError::Invalid("invalid checkpoint anchor"))
    ));
    fs::write(&history, selected).unwrap();
    let db = reopen(path).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(b"now".to_vec())
    );
}

#[test]
fn selected_epoch_damage_never_falls_back_to_the_retired_files() {
    for undo in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = ResidentDatabase::create(path).unwrap();
        seed(&db);
        drop(db);
        crash(path, "recycle-published");
        let file = |epoch| {
            if undo {
                undo_store::epoch_path(path, epoch)
            } else {
                segment_path(&path.join("wal"), u64::from(epoch))
            }
        };
        assert!(file(0).is_file());
        fs::remove_file(file(1)).unwrap();
        assert!(reopen(path).is_err());
        assert!(file(0).is_file());
        fs::copy(file(0), file(1)).unwrap();
        assert!(reopen(path).is_err());
    }
}
