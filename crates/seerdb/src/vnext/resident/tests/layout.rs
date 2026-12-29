use super::*;

#[test]
fn full_width_fences_and_rollback_survive_handoff() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    assert_eq!(db.core.buffer.page_size(), 4096);
    assert_eq!(db.core.wal.segment().segment_bytes(), 21_196_896);
    let large = [3; MAX_INLINE];
    db.commit(&[put(ROWS, b"r", &large)]).unwrap();
    // Every separator needs the final byte. Descending insertion forces
    // repeated splits on the fenced side, including internal promotions.
    let keys: Vec<_> = (0..128u8)
        .map(|n| {
            let mut key = [7; 955];
            key[954] = n;
            key
        })
        .collect();
    for chunk in keys.rchunks(16) {
        // Alternate empty inline entries with one-chunk references. Both
        // have a maximum-width key and the same physical leaf cost.
        let writes: Vec<_> = chunk
            .iter()
            .rev()
            .map(|key| {
                put(
                    INDEX,
                    key,
                    if key[954] % 2 == 0 { &key[954..] } else { b"" },
                )
            })
            .collect();
        db.commit(&writes).unwrap();
    }
    let expected: Vec<_> = keys
        .iter()
        .map(|key| {
            let value = if key[954] % 2 == 0 {
                vec![key[954]]
            } else {
                Vec::new()
            };
            (key.to_vec(), value)
        })
        .collect();
    let before = db.snapshot();
    let meta = before.object(INDEX).unwrap().unwrap().tree.metadata();
    // At most five children per internal and four entries per leaf.
    assert!(meta.next_page().get() > 32);
    let end = db.core.wal.segment().resident_end().unwrap();
    for rejected in [put(INDEX, &[7; 956], b"x"), put(INDEX, &[8; 956], b"")] {
        assert!(matches!(
            db.commit(&[put(ROWS, b"r", b"bad"), rejected]),
            Err(ResidentError::Tree(BTreeError::EntryTooLarge))
        ));
        assert_eq!(db.snapshot().cut(), before.cut());
        assert_eq!(db.core.wal.segment().resident_end().unwrap(), end);
    }
    assert_eq!(db.core.undo.durable_version(), None);
    assert_eq!(db.checkpoint().unwrap(), before.cut());
    assert!(db.trim_cache().unwrap() > 32);
    assert_eq!(before.range(INDEX, &[], &[255]).unwrap(), expected);
    drop(db);

    // An interrupted replacement leaves a tiny loser over a wide value.
    crash(path, "wide-loser");
    crash(path, "replay");
    let mut db = reopen(path).unwrap();
    let old = db.reader();
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(large.to_vec()));
    assert_eq!(old.range(INDEX, &[], &[255]).unwrap(), expected);
    db.rotate(u64::MAX).unwrap();
    assert_eq!(db.core.undo.durable_version(), Some(VersionId::new(1)));
    db.commit(&[
        put(ROWS, b"r", &[4; MAX_INLINE]),
        ResidentWrite {
            object: INDEX,
            key: &keys[63],
            value: None,
        },
    ])
    .unwrap();
    assert_eq!(old.lookup(INDEX, &keys[63]).unwrap(), Some(Vec::new()));
    assert_eq!(old.lookup(ROWS, b"r").unwrap(), Some(large.to_vec()));
    drop(old);
    drop(db);
    let db = reopen(path).unwrap();
    assert_eq!(db.snapshot().lookup(INDEX, &keys[63]).unwrap(), None);
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(vec![4; MAX_INLINE])
    );
    db.commit(&[put(INDEX, &keys[63], b"")]).unwrap();
    drop(db);
    assert_eq!(
        reopen(path)
            .unwrap()
            .snapshot()
            .range(INDEX, &[], &[255])
            .unwrap(),
        expected
    );
}

#[test]
fn reject_unknown_or_inconsistent_layout_before_repairing_tails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    seed(&db);
    drop(db);
    let map = path.join("resident.base");
    let selected = fs::read(&map).unwrap();
    assert_eq!(&selected[..4], b"RD10");
    let files = [
        path.join("wal/wal-00000000.seg"),
        undo_store::epoch_path(path, 0),
    ];
    let tails = files.each_ref().map(|file| {
        let mut bytes = fs::read(file).unwrap();
        bytes.push(1);
        fs::write(file, &bytes).unwrap();
        bytes
    });
    for marker in [b"RDB9", b"T510"] {
        let mut wrong = selected[..selected.len() - 4].to_vec();
        wrong[..4].copy_from_slice(marker);
        wrong.extend_from_slice(&crc32c::crc32c(&wrong).to_le_bytes());
        fs::write(&map, wrong).unwrap();
        assert!(matches!(reopen(path), Err(ResidentError::Invalid(_))));
        assert!(matches!(
            after_release(|| ResidentDatabase::recycle(path)),
            Err(ResidentError::Invalid(_))
        ));
        for (file, tail) in files.iter().zip(&tails) {
            assert_eq!(fs::read(file).unwrap(), *tail);
        }
    }
    fs::write(map, selected).unwrap();
    let db = reopen(path).unwrap();
    for (file, tail) in files.iter().zip(&tails) {
        assert_eq!(fs::read(file).unwrap(), tail[..tail.len() - 1]);
    }
    update(&db);
    drop(db);
    assert_eq!(reopen(path).unwrap().snapshot().cut().get(), 2);
}
