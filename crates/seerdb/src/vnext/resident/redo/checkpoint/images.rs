//! Checkpoint-only placement. No working map or append frontier is
//! authoritative here: an interrupted build may leave arbitrary bytes in
//! every unselected slot, including a partial final image.

use super::*;
use crate::vnext::page_image::{self, IMAGE_FILE_HEADER_SIZE};
use std::io::{Seek, SeekFrom};

const NAME: &str = "resident.images";
const HEADER: u64 = IMAGE_FILE_HEADER_SIZE as u64;
// Even replacing every selected image must not touch an old dependency.
const SLOTS: usize = 2 * FRAMES;

fn limit(layout: Layout) -> u64 {
    HEADER + SLOTS as u64 * layout.image_bytes()
}

pub(in crate::vnext::resident::redo) struct Arena {
    pub(super) layout: Layout,
    file: File,
    store: StoreIncarnation,
    pinned: [bool; SLOTS],
    cursor: usize,
}

impl Arena {
    pub(super) fn create(
        layout: Layout,
        wal: &SegmentedFileLogDevice,
    ) -> Result<Self, ResidentError> {
        let dir = wal.resident_directory();
        let mut file = File::create_new(dir.join(NAME))?;
        file.write_all(&page_image::encode_file_header(
            wal.store(),
            layout.page_bytes() as u32,
        ))?;
        file.sync_all()?;
        durable_fs::fsync_dir(dir)?;
        Ok(Self::new(layout, file, wal.store()))
    }

    pub(super) fn open(
        layout: Layout,
        wal: &SegmentedFileLogDevice,
    ) -> Result<Self, ResidentError> {
        let mut file = File::options()
            .read(true)
            .write(true)
            .open(wal.resident_directory().join(NAME))?;
        Self::check_header(&mut file, wal.store(), layout)?;
        Ok(Self::new(layout, file, wal.store()))
    }

    // Startup checks the arena before opening either repairable log.
    pub(super) fn verify_layout(
        store: &StoreDirectory,
        layout: Layout,
    ) -> Result<(), ResidentError> {
        let mut file = File::open(store.directory().join(NAME))?;
        Self::check_header(&mut file, store.incarnation(), layout)
    }

    fn check_header(
        file: &mut File,
        store: StoreIncarnation,
        layout: Layout,
    ) -> Result<(), ResidentError> {
        if file.metadata()?.len() > limit(layout) {
            return Err(Invalid("checkpoint image arena exceeds capacity"));
        }
        let mut bytes = [0; IMAGE_FILE_HEADER_SIZE];
        file.read_exact(&mut bytes)?;
        let header = page_image::decode_file_header(&bytes)?;
        if header.store() != store || header.page_bytes() != layout.page_bytes() as u32 {
            return Err(Invalid("wrong checkpoint image arena"));
        }
        Ok(())
    }

    fn new(layout: Layout, file: File, store: StoreIncarnation) -> Self {
        Self {
            layout,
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
        let layout = self.layout;
        let offset = location.offset();
        if offset >= limit(layout)
            || !page_image::is_image_offset(offset, layout.page_bytes() as u32)
        {
            return Err(Invalid("checkpoint image outside arena"));
        }
        let slot = ((offset - HEADER) / layout.image_bytes()) as usize;
        if std::mem::replace(&mut self.pinned[slot], true) {
            return Err(Invalid("duplicate checkpoint image slot"));
        }
        self.file.seek(SeekFrom::Start(offset))?;
        let mut frame = vec![0; layout.image_bytes() as usize];
        self.file.read_exact(&mut frame)?;
        let (meta, payload) =
            page_image::decode_image(&frame, self.store, layout.page_bytes() as u32)?;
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

    pub(super) fn full_extent(&self) -> io::Result<bool> {
        Ok(self.file.metadata()?.len() == limit(self.layout))
    }

    /// Protect a full replacement even with every selected slot pinned.
    /// Length describes capacity, never which slots contain valid images.
    pub(super) fn reserve_all(&self) -> Result<(), ResidentError> {
        if !self.full_extent()? {
            reserve_extent(&self.file, limit(self.layout))?;
            // Record growth before copying. Repeated macOS reservations
            // would otherwise append at physical EOF after interruptions.
            self.file.set_len(limit(self.layout))?;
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
        let layout = self.layout;
        let offset = HEADER + self.cursor as u64 * layout.image_bytes();
        self.cursor += 1;
        let frame = page_image::encode_image(
            self.store,
            key,
            offset,
            layout.page_bytes() as u32,
            dependencies,
            &image.bytes,
        )?;
        let (meta, _) = page_image::decode_image(&frame, self.store, layout.page_bytes() as u32)?;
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
