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
            Err(ResidentError::Limit)
        ));
        if epoch != 0 {
            assert_eq!(
                old.lookup(ROWS, b"r").unwrap(),
                MvccLookup::Found(before.to_le_bytes().to_vec())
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
            MvccLookup::Found((before + MAX_INSTALLS).to_le_bytes().to_vec())
        );
    }
}

#[test]
fn recycling_seals_losers_and_remaps_only_their_rollback_images() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    for _ in 0..4 {
        db.commit(&[put(ROWS, b"r", b"old")]).unwrap();
    }
    drop(db);
    crash(path, "partial-outcome");
    assert_eq!(recycle(path).get(), 5);
    assert_files(path, 1);
    let db = reopen(path).unwrap();
    assert_eq!(db.core.writer.lock().unwrap().last_owner, 6);
    assert_eq!(db.core.undo.durable_version().unwrap().get(), 2);
    for id in 1..=2 {
        assert_eq!(
            db.core.undo.get(VersionId::new(id)).unwrap().undo_head(),
            None
        );
    }
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(b"old".to_vec())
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
    assert_eq!(
        db.snapshot().lookup(INDEX, b"old").unwrap(),
        MvccLookup::Deleted
    );
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        MvccLookup::Found(b"new".to_vec())
    );
}

#[test]
fn interrupted_recycling_selects_only_the_published_epoch() {
    for point in [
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
            check_recovered_pair(&db, 2, false, false);
        }
        assert_eq!(recycle(path).get(), 2);
        assert_files(path, 1);
        crash(path, "follow-up");
        check_recovered_pair(&reopen(path).unwrap(), 2, false, true);
    }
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
        MvccLookup::Found(b"now".to_vec())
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
        fs::copy(file(0), file(1)).unwrap();
        assert!(reopen(path).is_err());
    }
}
