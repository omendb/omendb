//! Disposable cache backing, never a checkpoint dependency. One slot per
//! spilled logical page, protected by frame ownership and a per-open index.

use super::*;
use crate::vnext::page_image;
use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

const SIZE: u64 = page_image::page_image_bytes(PAGE_BYTES as u32).expect("fixed image size");

pub(super) struct Scratch {
    path: PathBuf,
    store: StoreIncarnation,
    state: Mutex<State>,
}

struct State {
    file: Option<File>,
    locations: HashMap<PageKey, ImageLocation>,
}

impl Scratch {
    pub(super) fn new(wal: &SegmentedFileLogDevice) -> Self {
        Self {
            path: wal.resident_directory().join("resident.spill"),
            store: wal.store(),
            state: Mutex::new(State {
                file: None,
                locations: HashMap::with_capacity(FRAMES),
            }),
        }
    }

    fn create(&self) -> io::Result<File> {
        // Never adopt contents left by a crash between create and unlink.
        match std::fs::remove_file(&self.path) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let file = File::create_new(&self.path)?;
        std::fs::remove_file(&self.path)?;
        Ok(file)
    }
}

impl PageIo for Scratch {
    fn read_page(&self, key: PageKey, destination: &mut [u8]) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("spill poisoned"))?;
        let location = *state
            .locations
            .get(&key)
            .ok_or_else(|| io::Error::other("missing spill slot"))?;
        let file = state
            .file
            .as_mut()
            .ok_or_else(|| io::Error::other("missing spill file"))?;
        file.seek(SeekFrom::Start(location.offset()))?;
        let mut frame = [0; SIZE as usize];
        file.read_exact(&mut frame)?;
        #[cfg(test)]
        tests::spill::after_io();
        let (meta, bytes) = page_image::decode_image(&frame, self.store, PAGE_BYTES as u32)
            .map_err(io::Error::other)?;
        if meta.key() != key || meta.location() != location || bytes.len() != destination.len() {
            return Err(io::Error::other("wrong spill image"));
        }
        destination.copy_from_slice(bytes);
        Ok(())
    }

    fn write_page(&self, key: PageKey, source: &[u8]) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("spill poisoned"))?;
        let offset = match state.locations.get(&key) {
            Some(location) => location.offset(),
            None if state.locations.len() < FRAMES => {
                page_image::IMAGE_FILE_HEADER_SIZE as u64 + SIZE * state.locations.len() as u64
            }
            None => return Err(io::Error::other("spill grant exhausted")),
        };
        // No durable dependency is satisfied by this private copy. A failed
        // overwrite leaves the dirty frame authoritative until a full retry.
        let frame = page_image::encode_image(
            self.store,
            key,
            offset,
            PAGE_BYTES as u32,
            PageDependencies::none(),
            source,
        )
        .map_err(io::Error::other)?;
        let (meta, _) = page_image::decode_image(&frame, self.store, PAGE_BYTES as u32)
            .map_err(io::Error::other)?;
        if state.file.is_none() {
            state.file = Some(self.create()?);
        }
        let file = state.file.as_mut().expect("opened spill file");
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(&frame)?;
        #[cfg(test)]
        tests::spill::after_io();
        state.locations.insert(key, meta.location());
        Ok(())
    }
}
