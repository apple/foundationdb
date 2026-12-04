// SPDX-License-Identifier: Apache-2.0
use std::{fs, io, path::Path};

pub fn key(i: usize) -> [u8; 32] {
    let mut k = [b'/'; 32];
    k[8..12].copy_from_slice(&((i / 256) as u32).to_be_bytes());
    k[28..].copy_from_slice(&(i as u32).to_be_bytes());
    k
}

pub fn value(i: usize) -> [u8; 100] {
    let mut v = [b'v'; 100];
    v[..4].copy_from_slice(&(i as u32).to_be_bytes());
    v
}

pub fn read_bytes() -> io::Result<u64> {
    fs::read_to_string("/proc/self/io")?
        .lines()
        .find_map(|line| {
            line.strip_prefix("read_bytes:")
                .and_then(|s| s.trim().parse().ok())
        })
        .ok_or_else(|| io::Error::other("missing read_bytes"))
}

pub fn check_direct(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    // Creation unlinks the temporary name still shown by /proc/self/fd.
    let db = path.metadata()?;
    let direct = if cfg!(target_arch = "aarch64") {
        0x10000
    } else {
        0x4000
    };
    let mut found = false;
    for e in fs::read_dir("/proc/self/fd")? {
        let e = e?;
        let Ok(m) = e.path().metadata() else { continue };
        if (m.dev(), m.ino()) == (db.dev(), db.ino()) {
            let info = fs::read_to_string(Path::new("/proc/self/fdinfo").join(e.file_name()))?;
            let flags = info
                .lines()
                .find_map(|l| l.strip_prefix("flags:"))
                .and_then(|s| u32::from_str_radix(s.trim(), 8).ok())
                .expect("missing file flags");
            assert_ne!(flags & direct, 0, "database opened without O_DIRECT");
            found = true;
        }
    }
    assert!(found, "no descriptor for database");
    Ok(())
}

pub fn probes(queries: usize, stride: usize, jitter: usize) -> Vec<usize> {
    let mut state = 42u32;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        state as usize
    };
    let mut starts: Vec<_> = (0..queries).collect();
    if stride != 0 && jitter != 0 {
        for i in (1..queries).rev() {
            starts.swap(i, next() % (i + 1));
        }
    }
    for i in &mut starts {
        *i = *i * stride + if jitter != 0 { next() % jitter } else { 0 };
    }
    starts
}
