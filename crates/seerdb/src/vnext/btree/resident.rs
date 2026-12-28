//! Validate the complete resident graph before admitting any recovered reader.

use super::page_v4::{LeafValueOwned, PageRef, fits_resident_split};
use super::{BTreeError, BTreeObject};
use crate::vnext::{BufferPool, CommitSeq, MvccRecord, PageId, PageKey, RecordOwner};
use std::collections::HashSet;

impl BTreeObject {
    pub(crate) fn validate_resident(
        &self,
        buffer: &BufferPool,
        outcomes: &[Option<CommitSeq>],
        creator: crate::vnext::TxnId,
        undo: u64,
    ) -> Result<(), BTreeError> {
        let bound = self.metadata().next_page();
        let mut seen = HashSet::new();
        // In-order children carry their inclusive low keys down each level.
        let mut level: Vec<(PageId, Option<Vec<u8>>)> = vec![(self.root(), None)];
        while !level.is_empty() {
            let mut children = Vec::new();
            let mut leaf_level = None;
            for (i, (id, low)) in level.iter().enumerate() {
                let bad = |reason| BTreeError::Corruption { page: *id, reason };
                if *id >= bound || !seen.insert(*id) {
                    return Err(bad("invalid or repeated child"));
                }
                let guard = buffer.pin(PageKey::new(self.descriptor().id(), *id))?;
                let bytes = guard.read()?;
                let page = PageRef::parse(&bytes).map_err(|e| bad(e.0))?;
                page.validate_full().map_err(|e| bad(e.0))?;
                let next = level.get(i + 1);
                let high = next.and_then(|(_, key)| key.as_deref());
                if page.right_sibling() != next.map(|(id, _)| *id)
                    || page.high_fence().map_err(|e| bad(e.0))? != high
                    || leaf_level
                        .replace(page.is_leaf())
                        .is_some_and(|old| old != page.is_leaf())
                    || page.count() == 0
                {
                    return Err(bad("inconsistent resident tree level"));
                }
                let mut preceding: Option<Vec<u8>> = None;
                let mut check = |key: &[u8]| {
                    if low.as_deref().is_some_and(|min| key < min)
                        || high.is_some_and(|max| key >= max)
                        || preceding.as_deref().is_some_and(|prev| key <= prev)
                    {
                        return Err(bad("invalid resident key order or fence"));
                    }
                    preceding = Some(key.to_vec());
                    Ok(())
                };
                if let Some(first) = page.leftmost_child() {
                    children.push((first, low.clone()));
                    for entry in page.internal_entries_owned().map_err(|e| bad(e.0))? {
                        check(&entry.key)?;
                        children.push((entry.child, Some(entry.key)));
                    }
                } else {
                    for entry in page.leaf_entries_owned().map_err(|e| bad(e.0))? {
                        check(&entry.key)?;
                        if !fits_resident_split(buffer.page_size(), &entry) {
                            return Err(bad("record exceeds resident split bound"));
                        }
                        let LeafValueOwned::Inline(value) = entry.value else {
                            return Err(bad("expected inline resident record"));
                        };
                        let record = MvccRecord::from_bytes(&value)
                            .map_err(|_| bad("invalid resident record"))?;
                        let RecordOwner::Transaction(owner) = record.owner() else {
                            return Err(bad("expected resident decision owner"));
                        };
                        if !(1..=outcomes.len() as u64).contains(&owner.get())
                            || (outcomes[owner.get() as usize - 1].is_some()
                                && (owner < creator
                                    || outcomes[creator.get() as usize - 1].is_none()))
                            || record.install_identity().is_none()
                            || record.undo_head().is_some_and(|id| id.get() > undo)
                        {
                            return Err(bad("unresolved resident version"));
                        }
                    }
                }
            }
            level = children;
        }
        if seen.len() as u64 != bound.get() {
            return Err(BTreeError::Corruption {
                page: self.root(),
                reason: "unreachable resident pages",
            });
        }
        Ok(())
    }
}
