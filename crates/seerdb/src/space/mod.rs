//! File management and page allocation.
//!
//! This module handles the on-disk storage format and I/O operations.
//! On Linux, it supports O_DIRECT for bypassing the page cache.

mod device;
mod preallocation;

pub use device::{Device, DeviceOptions};
#[cfg(target_os = "macos")]
pub(crate) use preallocation::transfer_spare;
pub(crate) use preallocation::{preallocate_file, reserve_file};
