// SPDX-License-Identifier: Apache-2.0

use redwood::Store;

#[cfg(not(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
#[test]
fn direct_is_explicitly_unsupported() {
    let path = std::env::temp_dir().join(format!("redwood-unsupported-{}", std::process::id()));
    assert!(!path.exists());
    assert_eq!(
        Store::open_direct(&path, 0).err().unwrap().kind(),
        std::io::ErrorKind::Unsupported
    );
    assert!(!path.exists());
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod linux {
    use super::*;
    use std::fs;
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;

    // Match by inode because creation unlinks the temporary filename.
    fn check_descriptor(path: &Path, direct: bool) {
        let file = path.metadata().unwrap();
        let mut count = 0;
        for fd in fs::read_dir("/proc/self/fd").unwrap() {
            let fd = fd.unwrap();
            let Ok(m) = fd.path().metadata() else {
                continue;
            };
            if (m.dev(), m.ino()) != (file.dev(), file.ino()) {
                continue;
            }
            let info =
                fs::read_to_string(Path::new("/proc/self/fdinfo").join(fd.file_name())).unwrap();
            let octal = info.lines().find_map(|l| l.strip_prefix("flags:")).unwrap();
            let flags = u32::from_str_radix(octal.trim(), 8).unwrap();
            let mask = if cfg!(target_arch = "aarch64") {
                0x10000
            } else {
                0x4000
            };
            assert_eq!(flags & mask != 0, direct);
            count += 1;
        }
        assert_eq!(count, 1);
    }

    #[test]
    fn direct_create_reopen_and_switch_modes() {
        let dir = std::env::temp_dir().join(format!("redwood-direct-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let path = dir.join("db");
        let mut store = Store::open_direct(&path, 0).unwrap();
        check_descriptor(&path, true);
        // Force several batches, multi-block pages and reads without the shared cache.
        let big = vec![0x55; 128_009];
        for i in 0..300u16 {
            store.set(&i.to_be_bytes(), &[i as u8; 4_000]).unwrap();
        }
        store.set(b"big", &big).unwrap();
        store.commit().unwrap();
        store
            .clear(&100u16.to_be_bytes(), &200u16.to_be_bytes())
            .unwrap();
        store.commit().unwrap();
        drop(store);

        let store = Store::open_direct(&path, 0).unwrap();
        check_descriptor(&path, true);
        assert!(store.snapshot().verify().unwrap() > 1);
        assert_eq!(store.snapshot().get(b"big").unwrap().unwrap(), big);
        let view = store
            .snapshot()
            .range_ref(b"", b"big", 400, usize::MAX)
            .unwrap();
        assert_eq!(view.len(), 200);
        for ((key, value), i) in view.iter().zip((0..100u16).chain(200..300)) {
            assert_eq!(key, i.to_be_bytes());
            assert_eq!(value, [i as u8; 4_000]);
        }
        drop(store);

        let mut store = Store::open(&path).unwrap();
        check_descriptor(&path, false);
        store.set(b"big", b"small").unwrap();
        store.commit().unwrap();
        drop(store);

        let store = Store::open_direct(&path, 0).unwrap();
        store.snapshot().verify().unwrap();
        assert_eq!(store.snapshot().get(b"big").unwrap().unwrap(), b"small");
        drop(store);
        fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn sparse_updates_across_branches() -> std::io::Result<()> {
    use redwood::{END, Snapshot};
    use std::collections::BTreeMap;

    fn check(s: &Snapshot, rows: &BTreeMap<Vec<u8>, Vec<u8>>) -> std::io::Result<()> {
        s.verify()?;
        let result = s.range_ref(b"", END, 256, usize::MAX)?;
        assert!(!result.more);
        assert!(
            result
                .iter()
                .eq(rows.iter().map(|(k, v)| (k.as_slice(), v.as_slice())))
        );
        Ok(())
    }

    let dir = std::env::temp_dir().join(format!("redwood-sparse-{}", std::process::id()));
    std::fs::create_dir(&dir)?;
    let path = dir.join("db");
    let open = || {
        if cfg!(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )) {
            Store::open_direct(&path, 128 << 10)
        } else {
            Store::open_with_cache(&path, 128 << 10)
        }
    };
    let key = |i: u8| vec![i; 1100];
    let mut store = open()?;
    let mut rows = BTreeMap::new();
    // One two-block leaf per even key. Long, distinct separators force
    // additional branch levels. Reopen to start the update with a cold cache.
    for i in (0..192).step_by(2) {
        let value = vec![i; 5000];
        store.set(&key(i), &value)?;
        rows.insert(key(i), value);
    }
    store.commit()?;
    let layout = store.snapshot().leaf_layout()?;
    assert!(store.snapshot().verify()? as u64 > layout.leaves + 1);
    drop(store);
    let mut store = open()?;
    let pinned = store.snapshot();
    let original = rows.clone();

    // Remove whole interior branches. Modify distant leaves on both sides,
    // insert in gaps, and restore one key inside the cleared interval.
    store.clear(&key(32), &key(144))?;
    rows.retain(|k, _| !(32..144).contains(&k[0]));
    for round in 0..3 {
        for i in [190, 0, 177, 12, 160, 25, 144, 30, 80] {
            let value = vec![i + round; 9000];
            store.set(&key(i), &value)?;
            rows.insert(key(i), value);
        }
        store.commit()?;
        check(&store.snapshot(), &rows)?;
    }
    check(&pinned, &original)?;
    drop(pinned);
    drop(store);
    check(&open()?.snapshot(), &rows)?;
    std::fs::remove_dir_all(dir)
}
