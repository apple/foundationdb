// SPDX-License-Identifier: Apache-2.0

use crate::{Store, page::Page, pager::Pager};
use std::io::{self, ErrorKind};

#[test]
fn last_child_must_respect_ancestor_bound() -> io::Result<()> {
    let dir = std::env::temp_dir().join(format!("redwood-bounds-{}", std::process::id()));
    std::fs::create_dir(&dir)?;
    let path = dir.join("db");
    let mut pager = Pager::open(&path)?;
    pager.recover_free(|_, _| unreachable!())?;

    // Every page is sorted and has a valid checksum. The root splits at
    // 0x64, but the left subtree has a grandchild with a key of 0xc8.
    // Neither check against a local sibling catches this violation.
    let mut put = |height, rows: &[(&[u8], &[u8])]| -> io::Result<[u8; 8]> {
        let page = Page::pack(height, rows);
        assert_eq!(page.len(), rows.len());
        Ok(pager.write(&page.encoded)?.to_le_bytes())
    };
    let a = put(1, &[(&[0], b"a")])?;
    let b = put(1, &[(&[0xc8], b"b")])?;
    let c = put(1, &[(&[0x64], b"c")])?;
    let left = put(2, &[(&[0], &a), (&[0xc8], &b)])?;
    let right = put(2, &[(&[0x64], &c)])?;
    let left = put(3, &[(&[0], &left)])?;
    let right = put(3, &[(&[0x64], &right)])?;
    let root = put(4, &[(&[0], &left), (&[0x64], &right)])?;
    pager.commit(u64::from_le_bytes(root), 1, u64::MAX)?;
    drop(pager);

    let store = Store::open(&path)?;
    let snap = store.snapshot();
    assert_eq!(snap.verify().unwrap_err().kind(), ErrorKind::InvalidData);
    // Without the inherited bound a forward scan returned 00, c8, 64,
    // even though the caller requested only keys below 65 (hex).
    for rows in [10, -10] {
        assert_eq!(
            snap.range(b"", &[0x65], rows, 100).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    assert_eq!(
        snap.get_ref(&[0]).err().unwrap().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(snap.get(&[0x64])?.as_deref(), Some(&b"c"[..]));
    // Both readers share the first branch level. The inherited upper
    // bound must still reject its malformed descendant on demand.
    let copies = snap.share().run(2, 1 << 20, |_, view| {
        assert_eq!(view.get(&[0]).unwrap_err().kind(), ErrorKind::InvalidData);
        assert_eq!(view.get(&[0x64])?.as_deref(), Some(&b"c"[..]));
        Ok(view.tree.load(u64::from_le_bytes(right))?.encoded.clone())
    })?;
    assert!(std::sync::Arc::ptr_eq(&copies[0], &copies[1]));
    drop(snap);
    drop(store);
    std::fs::remove_dir_all(dir)
}
