//! Repack a validated resident tree into a disjoint epoch. No reader or
//! WAL record in the source epoch can follow the new logical page IDs.

use super::page_v4::{self, HEADER_SIZE, InternalEntryOwned, LeafValueOwned, PageRef};
use super::{BTreeError, BTreeObject};
use crate::vnext::{MvccRecord, MvccValue, PageId, RecordOwner};

impl BTreeObject {
    /// Return bottom-up images (root last), or None if a different choice
    /// of separator keys would grow this object's allocation.
    pub(crate) fn pack_resident<'a>(
        pages: impl ExactSizeIterator<Item = &'a [u8]>,
        page_size: usize,
        created: bool,
    ) -> Result<Option<Vec<Vec<u8>>>, BTreeError> {
        let limit = pages.len();
        let mut entries = Vec::new();
        for (id, bytes) in pages.enumerate() {
            let bad = |reason| BTreeError::Corruption {
                page: PageId::new(id as u64),
                reason,
            };
            let page = PageRef::parse(bytes).map_err(|e| bad(e.0))?;
            if !page.is_leaf() {
                continue;
            }
            for entry in page.leaf_entries_owned().map_err(|e| bad(e.0))? {
                let LeafValueOwned::Inline(value) = &entry.value else {
                    return Err(bad("expected inline resident record"));
                };
                let record =
                    MvccRecord::from_bytes(value).map_err(|_| bad("invalid resident record"))?;
                // This is a complete new epoch. Old readers and their
                // absence boundaries remain in the predecessor. A loser
                // can itself be a delete: only its surviving history counts.
                match record.owner() {
                    RecordOwner::Frozen(_) if matches!(record.value(), MvccValue::Tombstone) => {}
                    RecordOwner::Aborted(_) if record.undo_head().is_none() => {}
                    RecordOwner::Transaction(_) => {
                        return Err(bad("pending owner at epoch handoff"));
                    }
                    _ => entries.push(entry),
                }
            }
        }
        if entries.is_empty() && created {
            let root = page_v4::empty_leaf(page_size).map_err(|_| BTreeError::EntryTooLarge)?;
            return Ok(Some(vec![root]));
        }
        // Allocation order is not key order after splits.
        entries.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        let mut out = Vec::with_capacity(limit);
        let mut level = Vec::new();
        let mut leaves = entries.as_slice();
        while !leaves.is_empty() {
            if out.len() == limit {
                return Ok(None);
            }
            let mut used = HEADER_SIZE;
            let mut n = 0;
            for (i, entry) in leaves.iter().enumerate() {
                used += page_v4::leaf_entry_cost(entry).map_err(|_| BTreeError::EntryTooLarge)?;
                let fence = leaves.get(i + 1).map_or(0, |next| next.key.len());
                if used + fence > page_size {
                    break;
                }
                n += 1;
            }
            if n == 0 {
                return Err(BTreeError::EntryTooLarge);
            }
            let id = PageId::new(out.len() as u64);
            let high = leaves.get(n).map(|next| next.key.as_slice());
            let bytes = page_v4::build_leaf(
                page_size,
                high,
                high.map(|_| PageId::new(id.get() + 1)),
                &leaves[..n],
            )
            .map_err(|e| BTreeError::Corruption {
                page: id,
                reason: e.0,
            })?;
            level.push(InternalEntryOwned {
                key: leaves[0].key.clone(),
                child: id,
            });
            out.push(bytes);
            leaves = &leaves[n..];
        }

        while level.len() > 1 {
            let mut parents = Vec::new();
            let mut children = level.as_slice();
            while !children.is_empty() {
                if out.len() == limit {
                    return Ok(None);
                }
                // The first child lives in the header. Every other child
                // costs a slot, separator and pointer. The quarter-page
                // admission bound guarantees at least four children fit,
                // so we can always leave two instead of a unary tail.
                let mut used = HEADER_SIZE;
                let mut n = 1;
                for (i, child) in children.iter().enumerate().skip(1) {
                    used += page_v4::separator_cost(&child.key);
                    let fence = children.get(i + 1).map_or(0, |next| next.key.len());
                    if used + fence > page_size {
                        break;
                    }
                    n += 1;
                }
                if n + 1 == children.len() {
                    n -= 1;
                }
                if n < 2 {
                    return Err(BTreeError::EntryTooLarge);
                }
                let id = PageId::new(out.len() as u64);
                let high = children.get(n).map(|next| next.key.as_slice());
                let bytes = page_v4::build_internal(
                    page_size,
                    high,
                    high.map(|_| PageId::new(id.get() + 1)),
                    children[0].child,
                    &children[1..n],
                )
                .map_err(|e| BTreeError::Corruption {
                    page: id,
                    reason: e.0,
                })?;
                parents.push(InternalEntryOwned {
                    key: children[0].key.clone(),
                    child: id,
                });
                out.push(bytes);
                children = &children[n..];
            }
            level = parents;
        }
        Ok(Some(out))
    }
}
