//! Checkpoint-only placement. No working map or append frontier is
//! authoritative here: an interrupted build may leave arbitrary bytes in
//! every unselected slot, including a partial final image.

use super::*;
use crate::vnext::page_image::{self, IMAGE_FILE_HEADER_SIZE};
use std::io::{Seek, SeekFrom};

const NAME: &str = "resident.images";
const HEADER: u64 = IMAGE_FILE_HEADER_SIZE as u64;
pub(super) const SIZE: u64 =
    page_image::page_image_bytes(PAGE_BYTES as u32).expect("fixed resident image fits u64");
// Even replacing every selected image must not touch an old dependency.
const SLOTS: usize = 2 * FRAMES;
const LIMIT: u64 = HEADER + SLOTS as u64 * SIZE;

pub(in crate::vnext::resident::redo) struct Arena {
    file: File,
    store: StoreIncarnation,
    pinned: [bool; SLOTS],
    cursor: usize,
}

impl Arena {
    pub(super) fn create(wal: &SegmentedFileLogDevice) -> Result<Self, ResidentError> {
        let dir = wal.resident_directory();
        let mut file = File::create_new(dir.join(NAME))?;
        file.write_all(&page_image::encode_file_header(
            wal.store(),
            PAGE_BYTES as u32,
        ))?;
        file.sync_all()?;
        durable_fs::fsync_dir(dir)?;
        Ok(Self::new(file, wal.store()))
    }

    pub(super) fn open(wal: &SegmentedFileLogDevice) -> Result<Self, ResidentError> {
        let mut file = File::options()
            .read(true)
            .write(true)
            .open(wal.resident_directory().join(NAME))?;
        if file.metadata()?.len() > LIMIT {
            return Err(Invalid("checkpoint image arena exceeds capacity"));
        }
        let mut bytes = [0; IMAGE_FILE_HEADER_SIZE];
        file.read_exact(&mut bytes)?;
        let header = page_image::decode_file_header(&bytes)?;
        if header.store() != wal.store() || header.page_bytes() != PAGE_BYTES as u32 {
            return Err(Invalid("wrong checkpoint image arena"));
        }
        Ok(Self::new(file, wal.store()))
    }

    fn new(file: File, store: StoreIncarnation) -> Self {
        Self {
            file,
            store,
            pinned: [false; SLOTS],
            cursor: 0,
        }
    }

    // Pin before replay. Replacing a page in the private replay map must
    // not release its old slot while the old manifest can still win.
    pub(super) fn read(
        &mut self,
        key: PageKey,
        location: ImageLocation,
        coverage: PageDependencies,
    ) -> Result<Image, ResidentError> {
        let offset = location.offset();
        if offset >= LIMIT || !page_image::is_image_offset(offset, PAGE_BYTES as u32) {
            return Err(Invalid("checkpoint image outside arena"));
        }
        let slot = ((offset - HEADER) / SIZE) as usize;
        if std::mem::replace(&mut self.pinned[slot], true) {
            return Err(Invalid("duplicate checkpoint image slot"));
        }
        self.file.seek(SeekFrom::Start(offset))?;
        let mut frame = [0; SIZE as usize];
        self.file.read_exact(&mut frame)?;
        let (meta, payload) = page_image::decode_image(&frame, self.store, PAGE_BYTES as u32)?;
        if meta.key() != key
            || meta.location() != location
            || meta.dependencies().required_wal().segment() != coverage.required_wal().segment()
            || coverage.merged(meta.dependencies()) != coverage
        {
            return Err(Invalid("checkpoint image does not match map"));
        }
        Ok(Image {
            bytes: payload.to_vec(),
            location: Some(location),
        })
    }

    /// Placement consumes the lowest unpinned slots in order. Reserve
    /// through the last one. Only the map makes a slot readable.
    pub(super) fn reserve(&self, copies: usize) -> Result<(), ResidentError> {
        if copies != 0 {
            let last = self
                .pinned
                .iter()
                .enumerate()
                .filter(|(_, pinned)| !**pinned)
                .nth(copies - 1)
                .ok_or(Invalid("checkpoint image grant exhausted"))?
                .0;
            let end = HEADER + (last + 1) as u64 * SIZE;
            if end > self.file.metadata()?.len() {
                reserve_extent(&self.file, end)?;
                // Record growth even if the first copy is interrupted. On
                // macOS reservations append at physical EOF; retries must
                // not keep reserving the same unfilled tail.
                self.file.set_len(end)?;
            }
        }
        Ok(())
    }

    pub(super) fn place(
        &mut self,
        key: PageKey,
        image: &Image,
        dependencies: PageDependencies,
    ) -> Result<ImageLocation, ResidentError> {
        if let Some(location) = image.location {
            return Ok(location);
        }
        while self.cursor < SLOTS && self.pinned[self.cursor] {
            self.cursor += 1;
        }
        if self.cursor == SLOTS {
            return Err(Invalid("checkpoint image grant exhausted"));
        }
        let offset = HEADER + self.cursor as u64 * SIZE;
        self.cursor += 1;
        let frame = page_image::encode_image(
            self.store,
            key,
            offset,
            PAGE_BYTES as u32,
            dependencies,
            &image.bytes,
        )?;
        let (meta, _) = page_image::decode_image(&frame, self.store, PAGE_BYTES as u32)?;
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.write_all(&frame)?;
        #[cfg(test)]
        tests::checkpoint::stage("image");
        Ok(meta.location())
    }

    pub(super) fn sync(&self) -> Result<(), ResidentError> {
        if self.cursor != 0 {
            self.file.sync_all()?;
            #[cfg(test)]
            tests::checkpoint::stage("images-synced");
        }
        Ok(())
    }
}
