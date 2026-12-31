//! Read one captured segment boundary without materializing the segment.
//! Only exclusive open can repair an incomplete final frame.

use super::*;
use crate::vnext::log::{RECORD_HEADER_SIZE, decode_complete_record, frame_size};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::io::{BufReader, Take};

const SCRATCH_LIMIT: usize = 64 * 1024;

#[cfg(test)]
thread_local! {
    pub(in crate::vnext) static FRAME_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(PartialEq)]
enum Tail {
    Strict,
    Recovering,
    Torn,
}

pub(in crate::vnext) struct SegmentReader {
    tail: Tail,
    input: BufReader<Take<File>>,
    end: usize,
    offset: usize,
    max_frame: u64,
    scratch: Vec<u8>,
    anchor: Option<Sha256>,
}

impl SegmentReader {
    pub(super) fn open(
        file: File,
        path: &Path,
        store: StoreIncarnation,
        segment: u64,
        limit: u64,
        max_frame: u64,
        cut: Option<u64>,
    ) -> io::Result<Self> {
        let end = match cut {
            Some(end) => end,
            None => file.metadata()?.len(),
        };
        if end > limit || end > Lsn::MAX_OFFSET || end < WAL_HEADER_BYTES as u64 {
            return Err(corrupt("invalid WAL segment length"));
        }
        // Take below BufReader: even read-ahead cannot cross a live cut.
        let mut input = BufReader::new(file.take(end));
        let mut header = [0; WAL_HEADER_BYTES];
        input.read_exact(&mut header)?;
        decode_wal_header(&header, store, segment, path)?;
        Ok(Self {
            tail: Tail::Strict,
            input,
            end: usize::try_from(end).map_err(|_| corrupt("WAL segment too large"))?,
            offset: WAL_HEADER_BYTES,
            max_frame,
            scratch: Vec::new(),
            // Only a captured checkpoint prefix needs an independent digest.
            // CRC32C over frames ending in their own CRC32C would not
            // distinguish different valid frames of the same length.
            anchor: cut.map(|_| Sha256::new_with_prefix(header)),
        })
    }

    pub(super) fn begin_recovery(&mut self) {
        self.tail = Tail::Recovering;
    }

    pub(super) fn verified_end(self) -> io::Result<u64> {
        self.check_length()?;
        if self.offset != self.end && self.tail != Tail::Torn {
            return Err(corrupt("incomplete WAL validation"));
        }
        Ok(self.offset as u64)
    }

    pub(super) fn check_length(&self) -> io::Result<()> {
        if self.input.get_ref().get_ref().metadata()?.len() != self.end as u64 {
            return Err(corrupt("WAL segment changed during recovery"));
        }
        Ok(())
    }

    pub(in crate::vnext) fn position(&self) -> usize {
        self.offset
    }

    pub(in crate::vnext) fn end(&self) -> usize {
        self.end
    }

    pub(in crate::vnext) fn anchor(&self) -> io::Result<[u8; 32]> {
        let hash = self
            .anchor
            .as_ref()
            .ok_or_else(|| corrupt("not a captured WAL prefix"))?;
        Ok(hash.clone().finalize().into())
    }

    // Live checkpoints need only the anchor. At startup this same pass
    // replaces the container scan, so check every covered frame too.
    pub(in crate::vnext) fn hash_through(&mut self, end: usize) -> io::Result<()> {
        if !(self.offset..=self.end).contains(&end) {
            return Err(corrupt("invalid WAL checksum boundary"));
        }
        if self.tail == Tail::Recovering {
            while self.offset < end {
                self.record()?;
            }
            if self.offset != end {
                return Err(corrupt("WAL anchor splits a frame"));
            }
            return Ok(());
        }
        while self.offset < end {
            let n = (end - self.offset).min(SCRATCH_LIMIT);
            self.scratch.resize(n, 0);
            self.input.read_exact(&mut self.scratch)?;
            self.hash_scratch();
            self.offset += n;
        }
        Ok(())
    }

    fn hash_scratch(&mut self) {
        if let Some(hash) = &mut self.anchor {
            hash.update(&self.scratch);
        }
    }

    /// None means an incomplete frame. Stop at the last verified offset.
    /// A short device read *inside* the captured extent is an I/O failure.
    pub(super) fn scan(&mut self) -> io::Result<Option<LogRecord>> {
        let remaining = self.end - self.offset;
        if remaining < RECORD_HEADER_SIZE {
            return Ok(None);
        }
        self.scratch.resize(RECORD_HEADER_SIZE, 0);
        self.input.read_exact(&mut self.scratch)?;
        let size = frame_size(&self.scratch).ok_or_else(|| corrupt("invalid WAL frame header"))?;
        if size as u64 > self.max_frame {
            return Err(corrupt("WAL frame exceeds format limit"));
        }
        if size > remaining {
            return Ok(None);
        }
        // Don't geometrically grow past the maximum admitted frame.
        self.scratch.reserve_exact(size - RECORD_HEADER_SIZE);
        self.scratch.resize(size, 0);
        self.input
            .read_exact(&mut self.scratch[RECORD_HEADER_SIZE..])?;
        #[cfg(test)]
        FRAME_CHECKS.set(FRAME_CHECKS.get() + 1);
        // Hash the original framing before the decoder can compact an
        // owned installation. A decode error invalidates the entire scan.
        self.hash_scratch();
        // Only captured resident prefixes carry an anchor. Keep reusing
        // scratch for ordinary mutation streams and small resident frames.
        let bytes = if self.anchor.is_some() && size > SCRATCH_LIMIT {
            Cow::Owned(std::mem::take(&mut self.scratch))
        } else {
            Cow::Borrowed(self.scratch.as_slice())
        };
        let record = decode_complete_record(bytes).ok_or_else(|| corrupt("invalid WAL frame"))?;
        self.offset += size;
        Ok(Some(record))
    }

    // Only the uncovered suffix at exclusive startup may end in a torn
    // frame. Keep the captured extent intact for the final length check.
    pub(in crate::vnext) fn suffix_record(&mut self) -> io::Result<Option<LogRecord>> {
        if self.tail != Tail::Recovering {
            return self.record().map(Some);
        }
        let record = self.scan()?;
        if record.is_none() {
            self.tail = Tail::Torn;
        }
        Ok(record)
    }

    pub(in crate::vnext) fn record(&mut self) -> io::Result<LogRecord> {
        self.scan()?.ok_or_else(|| corrupt("incomplete WAL frame"))
    }
}

#[test]
fn large_install_keeps_the_verified_allocation_across_the_outcome_read() {
    use crate::vnext::{TxnId, ids::test_incarnation};

    let store = test_incarnation(7);
    let owner = TxnId::new(1);
    let images: Vec<_> = (0..SCRATCH_LIMIT).map(|i| i as u8).collect();
    let outcome = LogRecord::ResidentOutcome {
        owner,
        commit: None,
        digest: crc32c::crc32c(&images),
    };
    let install = LogRecord::ResidentInstall { owner, images };
    let frame = install.to_bytes().unwrap();
    let mut bytes = encode_wal_header(store, 0).to_vec();
    bytes.extend_from_slice(&frame);
    let crossing = bytes.len();
    bytes.extend_from_slice(&outcome.to_bytes().unwrap());
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&bytes).unwrap();
    file.rewind().unwrap();
    let end = bytes.len() as u64;
    let mut reader =
        SegmentReader::open(file, Path::new("test"), store, 0, end, end, Some(end)).unwrap();
    reader.begin_recovery();
    reader.scratch = Vec::with_capacity(frame.len());
    let original = reader.scratch.as_ptr();
    let record = reader.record().unwrap();
    assert_eq!(
        reader.anchor().unwrap(),
        <[u8; 32]>::from(Sha256::digest(&bytes[..crossing]))
    );
    assert_eq!(reader.suffix_record().unwrap(), Some(outcome));
    assert_eq!(reader.verified_end().unwrap(), end);
    assert_eq!(record, install);
    let LogRecord::ResidentInstall { images, .. } = record else {
        unreachable!()
    };
    assert_eq!(images.as_ptr(), original);
}
