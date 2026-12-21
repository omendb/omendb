//! Multi-version concurrency control.
//!
//! This module separates logical record-version visibility from the Page
//! Mapping Table (PMT), which tracks physical page locations in the
//! out-of-place B-tree. Snapshot reads use transaction status and an
//! append-oriented store of logical before-images.

mod pmt;
mod version_store;

pub use pmt::{PMT, PageMapping};
pub(crate) use version_store::{
    CurrentRecord, VersionStore, decode_current, encode_current, resolve_commit, visible_current,
};
#[cfg(test)]
pub(crate) use version_store::{fail_next_compaction_rename, fail_next_version_sync};
