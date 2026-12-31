//! Immutable version pages share the resident pool, WAL and image arena.
//! The install identity survives owner folding, splits and undo copying.
//! Reserve the high object bit for installer IDs; page numbers pair the
//! original write ordinal with the zero-based chunk. No mutable next links.

use super::*;
use OrderedMvccReadError::InvalidOverflow;

pub(super) const MAX_VALUE: usize = 64 * 1024;

pub(super) fn chunks(page: usize, key: &[u8], len: usize) -> usize {
    if len <= BTreeObject::resident_inline_budget(page).saturating_sub(key.len()) {
        0
    } else {
        (4 + len).div_ceil(page)
    }
}

pub(super) fn is_chunk(key: PageKey) -> bool {
    key.object().get() & PENDING != 0
}

pub(super) fn identity(key: PageKey) -> InstallIdentity {
    InstallIdentity::new(
        TxnId::new(key.object().get() & !PENDING),
        (key.page().get() >> 32) as u32,
    )
}

fn address(id: InstallIdentity, n: usize) -> PageKey {
    PageKey::new(
        StorageObjectId::new(PENDING | id.txn_id().get()),
        PageId::new((u64::from(id.ordinal()) << 32) | n as u64),
    )
}

fn checksum(id: InstallIdentity, bytes: &[u8]) -> u32 {
    let crc = crc32c::crc32c(&id.txn_id().get().to_le_bytes());
    let crc = crc32c::crc32c_append(crc, &id.ordinal().to_le_bytes());
    crc32c::crc32c_append(crc, bytes)
}

pub(in crate::vnext) fn reference(page: usize, effect: &FinalEffect) -> Option<MvccValue> {
    (chunks(page, effect.key(), effect.value().len()) != 0)
        .then(|| MvccValue::Overflow(checksum(effect.install_identity(), effect.value())))
}

pub(super) fn install(buffer: &BufferPool, effect: &FinalEffect) -> Result<(), ResidentError> {
    let mut rest = effect.value();
    let page = buffer.page_size();
    for n in 0..chunks(page, effect.key(), rest.len()) {
        let mut bytes = vec![0; page];
        let start = if n == 0 {
            bytes[..4].copy_from_slice(&(rest.len() as u32).to_le_bytes());
            4
        } else {
            0
        };
        let take = rest.len().min(page - start);
        bytes[start..start + take].copy_from_slice(&rest[..take]);
        rest = &rest[take..];
        buffer.create_page(address(effect.install_identity(), n), &bytes)?;
    }
    Ok(())
}

pub(in crate::vnext) fn read(
    buffer: &BufferPool,
    record: &MvccRecord,
    expected: u32,
) -> Result<Vec<u8>, OrderedMvccReadError> {
    decode(
        buffer.page_size(),
        record.install_identity(),
        expected,
        |key, bytes| {
            let pin = buffer.pin(key).map_err(BTreeError::from)?;
            bytes.extend_from_slice(&pin.read().map_err(BTreeError::from)?);
            Ok(())
        },
    )
}

pub(super) fn length(bytes: &[u8]) -> Result<usize, OrderedMvccReadError> {
    let word = bytes.first_chunk::<4>().ok_or(InvalidOverflow)?;
    let len = u32::from_le_bytes(*word) as usize;
    if !(1..=MAX_VALUE).contains(&len) {
        return Err(InvalidOverflow);
    }
    Ok(len)
}

// Live reads and restart use the same bounded decoder. Copy one chunk
// per pin and release it before asking the buffer for the next.
pub(super) fn decode(
    page: usize,
    identity: Option<InstallIdentity>,
    expected: u32,
    mut fetch: impl FnMut(PageKey, &mut Vec<u8>) -> Result<(), OrderedMvccReadError>,
) -> Result<Vec<u8>, OrderedMvccReadError> {
    let id = identity.ok_or(InvalidOverflow)?;
    if id.ordinal() as usize >= MAX_WRITES || id.txn_id().get() >= PENDING {
        return Err(InvalidOverflow);
    }
    let mut bytes = Vec::with_capacity(page);
    fetch(address(id, 0), &mut bytes)?;
    let len = length(&bytes)?;
    let count = (len + 4).div_ceil(page);
    bytes.reserve_exact((count - 1) * page);
    for n in 1..count {
        fetch(address(id, n), &mut bytes)?;
    }
    if bytes.len() != count * page
        || bytes[4 + len..].iter().any(|&b| b != 0)
        || checksum(id, &bytes[4..4 + len]) != expected
    {
        return Err(InvalidOverflow);
    }
    bytes.drain(..4);
    bytes.truncate(len);
    Ok(bytes)
}
