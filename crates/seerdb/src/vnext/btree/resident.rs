//! Validate the complete resident graph before admitting any recovered reader.

use super::page_v4::{LeafValueOwned, PageRef, fits_resident_split};
use super::{BTreeError, BTreeObject};
use crate::vnext::{CommitSeq, MvccRecord, PageId, RecordOwner, TxnId};
use std::collections::HashSet;

impl BTreeObject {
    /// Live cleanup and replay perform the same fixed-width owner rewrite.
    /// No earlier pending tag may cross an installation boundary.
    pub(crate) fn resolve_resident(
        id: PageId,
        bytes: &[u8],
        owner: TxnId,
        commit: Option<CommitSeq>,
        prior_cut: CommitSeq,
        mut installed: impl FnMut(&MvccRecord),
    ) -> Result<Option<Vec<u8>>, BTreeError> {
        let bad = |reason| BTreeError::Corruption { page: id, reason };
        Self::rewrite_resident(id, bytes, |record| {
            let identity = record
                .install_identity()
                .ok_or_else(|| bad("missing install identity"))?;
            match record.owner() {
                RecordOwner::Transaction(txn) if txn == owner => {
                    installed(record);
                    let terminal = commit.map_or(RecordOwner::Aborted(owner), RecordOwner::Frozen);
                    Ok(Some(MvccRecord::with_install_identity(
                        terminal,
                        record.undo_head(),
                        identity,
                        record.value().clone(),
                    )))
                }
                RecordOwner::Frozen(csn) if csn <= prior_cut && identity.txn_id() < owner => {
                    Ok(None)
                }
                RecordOwner::Aborted(txn) if txn < owner => Ok(None),
                _ => Err(bad("invalid resident owner transfer")),
            }
        })
    }

    pub(crate) fn rewrite_resident<E: From<BTreeError>>(
        id: PageId,
        bytes: &[u8],
        mut rewrite: impl FnMut(&MvccRecord) -> Result<Option<MvccRecord>, E>,
    ) -> Result<Option<Vec<u8>>, E> {
        let bad = |reason| BTreeError::Corruption { page: id, reason };
        let page = PageRef::parse(bytes).map_err(|e| bad(e.0))?;
        page.validate_full().map_err(|e| bad(e.0))?;
        if !page.is_leaf() {
            return Ok(None);
        }
        let mut entries = page.leaf_entries_owned().map_err(|e| bad(e.0))?;
        let mut changed = false;
        for entry in &mut entries {
            let LeafValueOwned::Inline(value) = &mut entry.value else {
                return Err(bad("expected inline resident record").into());
            };
            let record =
                MvccRecord::from_bytes(value).map_err(|_| bad("invalid resident record"))?;
            if let Some(rewritten) = rewrite(&record)? {
                *value = rewritten
                    .to_bytes()
                    .map_err(|_| bad("invalid terminal record"))?;
                changed = true;
            }
        }
        if !changed {
            return Ok(None);
        }
        super::page_v4::build_leaf(
            bytes.len(),
            page.high_fence().map_err(|e| bad(e.0))?,
            page.right_sibling(),
            &entries,
        )
        .map(Some)
        .map_err(|e| bad(e.0).into())
    }

    pub(crate) fn validate_resident<'a>(
        &self,
        image: impl Fn(PageId) -> Option<&'a [u8]>,
        created: Option<CommitSeq>,
        cut: CommitSeq,
        last_owner: u64,
        undo: u64,
        mut valid_value: impl FnMut(&MvccRecord) -> bool,
    ) -> Result<(), BTreeError> {
        let bound = self.metadata().next_page();
        // An open tree has at least its root. Minimum fanout two
        // requires at least 2^(depth-1) leaves within this allocation.
        let levels = bound.get().ilog2() + 1;
        let mut seen = HashSet::new();
        // In-order children carry their inclusive low keys down each level.
        let mut level: Vec<(PageId, Option<Vec<u8>>)> = vec![(self.root(), None)];
        let mut depth = 0;
        while !level.is_empty() {
            depth += 1;
            if depth > levels || level.len() > bound.get() as usize {
                return Err(BTreeError::Corruption {
                    page: self.root(),
                    reason: "resident tree exceeds allocation bound",
                });
            }
            let mut children = Vec::new();
            let mut leaf_level = None;
            for (i, (id, low)) in level.iter().enumerate() {
                let bad = |reason| BTreeError::Corruption { page: *id, reason };
                if *id >= bound || !seen.insert(*id) {
                    return Err(bad("invalid or repeated child"));
                }
                let bytes = image(*id).ok_or_else(|| bad("missing resident page"))?;
                let page = PageRef::parse(bytes).map_err(|e| bad(e.0))?;
                page.validate_full().map_err(|e| bad(e.0))?;
                let next = level.get(i + 1);
                let high = next.and_then(|(_, key)| key.as_deref());
                if page.right_sibling() != next.map(|(id, _)| *id)
                    || page.high_fence().map_err(|e| bad(e.0))? != high
                    || leaf_level
                        .replace(page.is_leaf())
                        .is_some_and(|old| old != page.is_leaf())
                    // Purging the last key retains a committed object's
                    // identity as one empty leaf, never an empty subtree.
                    || (page.count() == 0 && !(created.is_some() && page.is_leaf() && bound.get() == 1))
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
                        if !super::page_v4::fits_resident_separator(bytes.len(), &entry.key) {
                            return Err(bad("separator exceeds resident split bound"));
                        }
                        check(&entry.key)?;
                        children.push((entry.child, Some(entry.key)));
                    }
                } else {
                    for entry in page.leaf_entries_owned().map_err(|e| bad(e.0))? {
                        check(&entry.key)?;
                        if !fits_resident_split(bytes.len(), &entry) {
                            return Err(bad("record exceeds resident split bound"));
                        }
                        let LeafValueOwned::Inline(value) = entry.value else {
                            return Err(bad("expected inline resident record"));
                        };
                        let record = MvccRecord::from_bytes(&value)
                            .map_err(|_| bad("invalid resident record"))?;
                        let valid = match record.owner() {
                            RecordOwner::Frozen(csn) => {
                                created.is_some_and(|start| start <= csn && csn <= cut)
                            }
                            RecordOwner::Aborted(_) => true,
                            RecordOwner::Transaction(_) => false,
                        };
                        if !valid_value(&record) {
                            return Err(bad("invalid resident version payload"));
                        }
                        if !valid
                            || record
                                .install_identity()
                                .is_none_or(|id| id.txn_id().get() > last_owner)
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
