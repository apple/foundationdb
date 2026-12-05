// SPDX-License-Identifier: Apache-2.0

//! Examples from docs/cpp-spec.md, using durable files and explicit versions.
use redwood::{END, Snapshot, Store};
use std::io;
use std::path::PathBuf;

struct TestDir(PathBuf);

impl TestDir {
    fn new(name: &str) -> io::Result<Self> {
        let dir = std::env::temp_dir().join(format!("redwood-{name}-{}", std::process::id()));
        std::fs::create_dir(&dir)?;
        Ok(Self(dir))
    }
    fn open(&self) -> io::Result<Store> {
        Store::open_with_cache(self.0.join("orders"), 0)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const A: &[u8] = b"order/101";
const B: &[u8] = b"order/102";
const C: &[u8] = b"order/103";
const D: &[u8] = b"order/104";

fn check_orders(s: &Snapshot) -> io::Result<()> {
    assert_eq!(s.version(), 14);
    assert!(s.get(A)?.is_none());
    assert_eq!(s.get_prefix(B, 2)?.as_deref(), Some(&b"pa"[..]));
    assert_eq!(s.get(C)?, Some(vec![]));

    let paid = (B, b"paid".as_slice());
    let empty = (C, b"".as_slice());
    for (rows, bytes, expected, more) in [
        (0, 100, &[][..], false),
        (3, 12, &[paid], true),
        (3, 22, &[paid, empty], true),
        (2, 100, &[paid, empty], true),
        (-3, 10, &[empty, paid], true),
        (-3, 100, &[empty, paid], false),
    ] {
        let result = s.range_ref(A, D, rows, bytes)?;
        assert_eq!(result.more, more, "rows={rows}, bytes={bytes}");
        assert_eq!(result.iter().collect::<Vec<_>>(), expected);
    }
    Ok(())
}

#[test]
fn orders_before_after_and_on_reopen() -> io::Result<()> {
    let dir = TestDir::new("orders")?;
    let mut store = dir.open()?;
    store.set(A, b"new")?;
    store.set(B, b"new")?;
    store.set(C, b"")?;
    store.commit_at(10, -1)?;
    let reader = store.snapshot();
    store.clear(A, C)?;
    store.set(B, b"paid")?;
    let before = store.snapshot().range(A, D, 4, 100)?;
    assert_eq!(
        before.rows,
        vec![
            (A.to_vec(), b"new".to_vec()),
            (B.to_vec(), b"new".to_vec()),
            (C.to_vec(), vec![]),
        ]
    );
    store.commit_at(14, 10)?;
    assert_eq!(store.snapshot_at(12)?.version(), 10);
    assert_eq!(reader.range(A, D, 4, 100)?, before);
    check_orders(&store.snapshot())?;
    drop(reader);
    drop(store);
    let reopened = dir.open()?;
    assert!(reopened.snapshot_at(12).is_err());
    check_orders(&reopened.snapshot())
}

#[test]
fn binary_boundaries_and_overlapping_mutations() -> io::Result<()> {
    let dir = TestDir::new("binary")?;
    let mut store = dir.open()?;
    let k: &[u8] = b"\xff\xff";
    let after: &[u8] = b"\xff\xff\0";
    let high: &[u8] = b"\xff\xff\xff\xff\xfe\xff";
    assert_eq!(END, &[255; 5]);
    for key in [b"".as_slice(), k, after, high] {
        store.set(key, key)?;
    }
    assert!(store.set(END, b"reserved").is_err());
    assert!(store.set(b"\xff\xff\xff\xff\xff\0", b"beyond end").is_err());
    store.commit()?;

    store.clear(k, after)?;
    store.commit()?;
    assert!(store.snapshot().get(k)?.is_none());
    assert_eq!(store.snapshot().get(after)?.as_deref(), Some(after));

    store.clear(b"", high)?;
    store.set(k, b"discard")?;
    store.set(after, b"discard")?;
    store.clear(k, END)?;
    store.set(after, b"\x80\x00")?;
    store.set(high, b"")?;
    store.commit()?;
    let rows = store.snapshot().range_ref(b"", END, 5, 100)?;
    assert!(!rows.more);
    assert_eq!(
        rows.iter().collect::<Vec<_>>(),
        [(after, &b"\x80\x00"[..]), (high, &b""[..])]
    );
    Ok(())
}

#[test]
fn descending_oversized_keys_do_not_add_a_level_per_commit() -> io::Result<()> {
    let dir = TestDir::new("descending")?;
    let mut store = dir.open()?;
    // Every key is larger than a block. No two share a prefix. Inserting
    // a new minimum repeatedly splits the leftmost path in the tree.
    const N: u8 = 80;
    for i in (0..N).rev() {
        store.set(&[i; 5000], &[i])?;
        store.commit()?;
    }
    drop(store);
    let s = dir.open()?.snapshot();
    assert!(s.verify()? < 2 * usize::from(N));
    let entries = s.range_ref(b"", END, 100, usize::MAX)?;
    assert_eq!(entries.len(), usize::from(N));
    for (i, (key, value)) in (0..N).zip(entries.iter()) {
        assert_eq!(key, &[i; 5000]);
        assert_eq!(value, &[i]);
    }
    Ok(())
}
