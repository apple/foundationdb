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
