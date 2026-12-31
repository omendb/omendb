//! Platform-specific file extent reservation.
//!
//! This module owns the physical allocation effects used by publication and
//! WAL admission. [`super::Device`] owns page I/O and logical file lifecycle;
//! callers use these helpers when they need a keep-size reservation before a
//! durability-critical write.

use std::fs::File;
use std::io;

#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::os::fd::AsRawFd;

// Only count the data fork. st_blocks can include unrelated resource-fork
// storage. Engine files grow by appending or extending from logical EOF;
// this is not a test for holes in an arbitrary existing byte range.
#[cfg(target_os = "macos")]
fn data_allocation(file: &File) -> io::Result<u64> {
    // getattrlist packs attributes on four-byte boundaries after a u32 size.
    #[repr(C, packed(4))]
    struct Allocation {
        size: u32,
        bytes: libc::off_t,
    }
    let mut attrs = libc::attrlist {
        bitmapcount: libc::ATTR_BIT_MAP_COUNT,
        reserved: 0,
        commonattr: 0,
        volattr: 0,
        dirattr: 0,
        fileattr: libc::ATTR_FILE_DATAALLOCSIZE,
        forkattr: 0,
    };
    let mut result = Allocation { size: 0, bytes: 0 };
    // SAFETY: both pointers refer to live, initialized, writable objects.
    // The only requested attribute is one off_t and the buffer size
    // includes the returned length word.
    let status = unsafe {
        libc::fgetattrlist(
            file.as_raw_fd(),
            (&raw mut attrs).cast(),
            (&raw mut result).cast(),
            size_of::<Allocation>(),
            0,
        )
    };
    if status == -1 {
        return Err(io::Error::last_os_error());
    }
    if result.size as usize != size_of::<Allocation>() || result.bytes < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid data fork allocation",
        ));
    }
    Ok(result.bytes as u64)
}

/// Move only preallocated space past logical EOF to a file about to close.
/// APFS leaves the source's readable bytes and both file lengths unchanged.
#[cfg(target_os = "macos")]
pub(crate) fn transfer_spare(source: &File, sink: &File) -> io::Result<()> {
    // SAFETY: both descriptors are live throughout the call. F_TRANSFEREXTENTS
    // takes the destination descriptor as an integer, not a pointer.
    let result = unsafe {
        libc::fcntl(
            source.as_raw_fd(),
            libc::F_TRANSFEREXTENTS,
            sink.as_raw_fd(),
        )
    };
    if result == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Reserve a file extent before a durability-critical write.
pub(crate) fn preallocate_file(file: &File, length: u64) -> io::Result<()> {
    let _ = reserve_file(file, length)?;
    // Keep the logical length contract explicit for callers that intentionally
    // want a visible preallocated extent. Keep-size WAL admission uses
    // `reserve_file` directly so the logical WAL length remains its true
    // append frontier.
    file.set_len(length)
}

/// Reserve physical blocks through `length` while preserving the current
/// logical file length.
pub(crate) fn reserve_file(file: &File, length: u64) -> io::Result<bool> {
    let current = file.metadata()?.len();
    if current >= length {
        return Ok(true);
    }

    #[cfg(target_os = "linux")]
    {
        let offset = libc::off_t::try_from(current).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "preallocation offset overflows",
            )
        })?;
        let size = libc::off_t::try_from(length - current).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "preallocation length overflows",
            )
        })?;
        // SAFETY: the descriptor is borrowed from a live `File`, and the
        // checked offsets/lengths are valid `off_t` values.
        let result =
            unsafe { libc::fallocate(file.as_raw_fd(), libc::FALLOC_FL_KEEP_SIZE, offset, size) };
        if result != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(true)
    }

    #[cfg(target_os = "macos")]
    {
        // F_PEOFPOSMODE adds bytes at physical EOF. APFS can retain the
        // unused tail across close and process loss. Charge only growth
        // beyond both the logical end and existing data-fork allocation.
        let covered = current.max(data_allocation(file)?);
        if covered >= length {
            return Ok(true);
        }
        let size = libc::off_t::try_from(length - covered).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "preallocation length overflows",
            )
        })?;
        // A contiguous attempt can allocate a partial extent even when
        // the request cannot fit. Never follow it with a second full grant.
        let mut store = libc::fstore_t {
            fst_flags: libc::F_ALLOCATEALL,
            fst_posmode: libc::F_PEOFPOSMODE,
            fst_offset: 0,
            fst_length: size,
            fst_bytesalloc: 0,
        };
        // SAFETY: the descriptor is borrowed from a live File and the
        // writable argument has the platform's F_PREALLOCATE layout.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_PREALLOCATE, &mut store) } == -1 {
            return Err(io::Error::last_os_error());
        }
        if store.fst_bytesalloc < size && data_allocation(file)? < length {
            return Err(io::ErrorKind::StorageFull.into());
        }
        Ok(true)
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (file, length);
        Ok(false)
    }
}

#[cfg(all(test, target_os = "macos"))]
#[test]
fn reserve_reuses_only_data_fork_blocks_and_preserves_the_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("log");
    std::fs::write(&path, b"prefix").unwrap();
    // This fork contributes to st_blocks but cannot cover a log append.
    std::fs::write(path.join("..namedfork/rsrc"), vec![1; 256 * 1024]).unwrap();
    for _ in 0..2 {
        let file = File::options().read(true).write(true).open(&path).unwrap();
        for target in [128 * 1024, 192 * 1024] {
            assert!(reserve_file(&file, target).unwrap());
            let allocated = data_allocation(&file).unwrap();
            assert!(allocated >= target);
            assert!(reserve_file(&file, target).unwrap());
            assert_eq!(data_allocation(&file).unwrap(), allocated);
            assert_eq!(std::fs::read(&path).unwrap(), b"prefix");
        }
    }
}
