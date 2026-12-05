// SPDX-License-Identifier: Apache-2.0

use crate::{END, Snapshot, page::Page};
use std::io;

/// Leaf layout in ascending key order. Blocks are 4096 bytes. Each gap or
/// backward step starts a new run. An empty tree has zero runs.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct LeafLayout {
    pub leaves: u64,
    pub blocks: u64,
    pub runs: u64,
    /// Always zero in the Rust format. Its links use direct file addresses.
    pub remapped: u64,
}

impl Snapshot {
    /// Inspect child links without loading non-root leaves. May warm the
    /// branch cache. Use verify() to check leaf contents and checksums.
    pub fn leaf_layout(&self) -> io::Result<LeafLayout> {
        fn walk(
            snap: &Snapshot,
            node: &Page,
            upper: &[u8],
            visit: &mut impl FnMut(u64) -> io::Result<()>,
        ) -> io::Result<()> {
            for i in 0..node.len() {
                if node.height == 2 {
                    visit(node.child(i))?;
                } else {
                    let hi = node.upper(i, upper);
                    let child = snap.tree.child(node, i, hi)?;
                    walk(snap, &child, hi, visit)?;
                }
            }
            Ok(())
        }

        let mut layout = LeafLayout::default();
        let mut next = 0;
        let mut visit = |id| {
            let blocks = self.tree.pager.borrow().block_range(id)?;
            layout.leaves += 1;
            layout.blocks += blocks.end - blocks.start;
            layout.runs += u64::from(blocks.start != next);
            next = blocks.end;
            Ok(())
        };
        if let Some(root) = self.top()? {
            if root.height == 1 {
                visit(self.root.id)?;
            } else {
                walk(self, &root, END, &mut visit)?;
            }
        }
        Ok(layout)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;

    #[test]
    fn count_runs_at_each_snapshot() -> io::Result<()> {
        let dir = std::env::temp_dir().join(format!("redwood-layout-{}", std::process::id()));
        std::fs::create_dir(&dir)?;
        let path = dir.join("db");
        let mut store = Store::open_with_cache(&path, 0)?;
        assert_eq!(store.snapshot().leaf_layout()?, LeafLayout::default());
        for i in 1..=3 {
            store.set(&[i], &[i; 5000])?;
        }
        store.commit()?;
        let pinned = store.snapshot();
        let packed = LeafLayout {
            leaves: 3,
            blocks: 6,
            runs: 1,
            remapped: 0,
        };
        assert_eq!(pinned.leaf_layout()?, packed);
        // Replace only the middle two-block leaf, creating a forward
        // gap followed by a backward step in the new snapshot.
        store.set(&[2], &[9; 5000])?;
        store.commit()?;
        assert_eq!(pinned.leaf_layout()?, packed);
        let scattered = LeafLayout { runs: 3, ..packed };
        assert_eq!(store.snapshot().leaf_layout()?, scattered);
        drop(pinned);
        drop(store);
        assert_eq!(Store::open(&path)?.snapshot().leaf_layout()?, scattered);
        std::fs::remove_dir_all(dir)
    }
}
