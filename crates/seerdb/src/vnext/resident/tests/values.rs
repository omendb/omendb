use super::*;
use overflow::MAX_VALUE as MAX;
use std::time::Duration;

#[test]
fn inline_boundary_maximum_key_and_cold_undo_are_independent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    let key = [9; 955];
    let large: Vec<_> = (0..MAX).map(|n| (n ^ (n >> 8)) as u8).collect();
    let too_big = vec![1; MAX + 1];
    let before = db.core.wal.segment().resident_end().unwrap();
    assert!(matches!(
        db.commit(&[put(ROWS, &key, &too_big), put(ROWS, &key, b"")]),
        Err(ResidentError::Limit)
    ));
    assert_eq!(db.core.wal.segment().resident_end().unwrap(), before);
    db.commit(&[
        put(ROWS, &key, &large),
        put(ROWS, b"a", &[1; MAX_INLINE]),
        put(ROWS, b"a", &[2; MAX_INLINE + 1]),
    ])
    .unwrap();
    let old = db.reader();
    assert_eq!(db.trim_cache().unwrap(), 19);
    assert_eq!(old.lookup(ROWS, &key).unwrap(), Some(large.clone()));
    for size in [4092, 4093, 8192, 955, 954] {
        let v = vec![size as u8; size];
        db.commit(&[put(ROWS, &key, &v)]).unwrap();
        assert_eq!(db.snapshot().lookup(ROWS, &key).unwrap(), Some(v));
    }
    db.commit(&[ResidentWrite {
        object: ROWS,
        key: &key,
        value: None,
    }])
    .unwrap();
    db.checkpoint().unwrap();
    db.trim_cache().unwrap();
    assert_eq!(db.snapshot().lookup(ROWS, &key).unwrap(), None);
    db.rotate(u64::MAX).unwrap();
    assert_eq!(db.trim_cache().unwrap(), 2);
    assert_eq!(
        old.range(ROWS, &[], b"z").unwrap(),
        vec![
            (key.to_vec(), large),
            (b"a".to_vec(), vec![2; MAX_INLINE + 1])
        ]
    );
    drop(old);
    db.commit(&[put(ROWS, &key, b"x")]).unwrap();
    drop(db);
    let db = reopen(path).unwrap();
    let waiter = db.waiter();
    let found = waiter.recheck(ROWS, &key, Duration::from_secs(1)).unwrap();
    assert_eq!(found.value(), Some(b"x".as_slice()));
    found.commit(&[put(ROWS, &key, b"")]).unwrap();
    drop(db);
    assert_eq!(
        reopen(path).unwrap().snapshot().lookup(ROWS, &key).unwrap(),
        Some(vec![])
    );
}

#[test]
fn page_pressure_does_not_take_an_owner_or_destroy_the_prior_value() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let mut db = ResidentDatabase::create(path).unwrap();
    let value = vec![1; MAX];
    let keys: Vec<_> = (0..MAX_WRITES as u8).map(|n| [n]).collect();
    let writes: Vec<_> = keys.iter().map(|k| put(ROWS, k, &value)).collect();
    assert!(matches!(
        db.commit(&writes),
        Err(ResidentError::Buffer(BufferError::NoVictim))
    ));
    assert_eq!(db.snapshot().created_at(ROWS).unwrap(), None);
    for n in 1..=29 {
        db.commit(&[put(ROWS, b"r", &vec![n; MAX])]).unwrap();
    }
    let before = db.core.wal.segment().resident_end().unwrap();
    assert!(matches!(
        db.commit(&[put(ROWS, b"r", &value)]),
        Err(ResidentError::Buffer(BufferError::NoVictim))
    ));
    assert_eq!(db.core.wal.segment().resident_end().unwrap(), before);
    assert_eq!(db.core.writer.lock().unwrap().last_owner, 29);
    db.rotate(u64::MAX).unwrap();
    assert_eq!(
        db.snapshot().lookup(ROWS, b"r").unwrap(),
        Some(vec![29; MAX])
    );
    assert_eq!(db.commit(&[put(ROWS, b"r", &value)]).unwrap().csn.get(), 30);
    drop(db);
    assert_eq!(
        reopen(path).unwrap().snapshot().lookup(ROWS, b"r").unwrap(),
        Some(value)
    );
}

#[test]
fn terminal_loser_and_interrupted_repack_keep_only_the_large_rollback() {
    for point in ["recycle-image", "recycle-renamed"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let db = ResidentDatabase::create(path).unwrap();
        db.commit(&[put(ROWS, b"r", &[4; 8100])]).unwrap();
        db.checkpoint().unwrap();
        drop(db);
        crash(path, "overflow-loser");
        crash(path, "seal");
        crash(path, point);
        crash(path, "replay");
        let mut db = reopen(path).unwrap();
        assert_eq!(
            db.snapshot().lookup(ROWS, b"r").unwrap(),
            Some(vec![4; 8100])
        );
        assert_eq!(db.snapshot().created_at(INDEX).unwrap(), None);
        db.rotate(u64::MAX).unwrap();
        assert_eq!(db.trim_cache().unwrap(), 3);
        db.commit(&[put(ROWS, b"r", b"after")]).unwrap();
        drop(db);
        assert_eq!(
            reopen(path).unwrap().snapshot().lookup(ROWS, b"r").unwrap(),
            Some(b"after".to_vec())
        );
    }
}

#[test]
fn valid_wal_frames_cannot_substitute_omit_or_reorder_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let db = ResidentDatabase::create(path).unwrap();
    db.commit(&[put(ROWS, b"r", &[4; 9000])]).unwrap();
    drop(db);
    let file = path.join("wal/wal-00000000.seg");
    let bytes = fs::read(&file).unwrap();
    let (header, body) = bytes.split_at(crate::vnext::segment_log::WAL_HEADER_BYTES);
    for case in 0..4 {
        let (mut records, status) = parse_log_prefix(body);
        assert_eq!(status, LogParseStatus::Complete);
        let [
            _,
            LogRecord::ResidentInstall { images, .. },
            LogRecord::ResidentOutcome { digest, .. },
        ] = records.as_mut_slice()
        else {
            panic!()
        };
        let stride = 16 + PAGE_BYTES;
        let end = images.len();
        match case {
            0 => images.truncate(end - stride),
            1 => images[end - stride + 16] ^= 1,
            2 => images[end - stride] ^= 1,
            _ => images[end - stride * 2..].rotate_left(stride),
        }
        *digest = crc32c::crc32c(images);
        let mut altered = header.to_vec();
        for record in records {
            altered.extend(record.to_bytes().unwrap());
        }
        fs::write(&file, altered).unwrap();
        assert!(reopen(path).is_err());
    }
    fs::write(file, bytes).unwrap();
    let db = reopen(path).unwrap();
    db.checkpoint().unwrap();
    drop(db);
    // Remove the last sparse placement and repair the manifest CRC. The
    // selected tree still requires the first chunk; WAL is not a fallback.
    let map = path.join("resident.base");
    let mut bytes = fs::read(&map).unwrap();
    bytes.truncate(bytes.len() - 4 - 32);
    bytes.extend_from_slice(&crc32c::crc32c(&bytes).to_le_bytes());
    fs::write(map, bytes).unwrap();
    assert!(reopen(path).is_err());
}
