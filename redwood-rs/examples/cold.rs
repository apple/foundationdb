// SPDX-License-Identifier: Apache-2.0

//! Linux direct-I/O comparison. Mirrors the C++ Redwood cold test.
use redwood::Store;
use std::{fs, io, path::Path, time::Instant};

const COUNT: usize = 1 << 20;
const CACHE: usize = 8 << 20;

fn key(i: usize) -> [u8; 32] {
    let mut k = [b'/'; 32];
    k[8..12].copy_from_slice(&((i / 256) as u32).to_be_bytes());
    k[28..].copy_from_slice(&(i as u32).to_be_bytes());
    k
}

fn value(i: usize) -> [u8; 100] {
    let mut v = [b'v'; 100];
    v[..4].copy_from_slice(&(i as u32).to_be_bytes());
    v
}

fn check_value(mut hash: u64, bytes: &[u8], i: usize) -> u64 {
    assert_eq!(bytes, value(i));
    for &b in &bytes[..4] {
        hash = (hash ^ u64::from(b)).wrapping_mul(1099511628211);
    }
    hash
}

fn read_bytes() -> io::Result<u64> {
    fs::read_to_string("/proc/self/io")?
        .lines()
        .find_map(|line| {
            line.strip_prefix("read_bytes:")
                .and_then(|s| s.trim().parse().ok())
        })
        .ok_or_else(|| io::Error::other("missing read_bytes"))
}

fn check_direct(path: &Path) -> io::Result<()> {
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

fn probes(queries: usize, stride: usize, jitter: usize) -> Vec<usize> {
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

fn main() -> io::Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .expect("pass a fresh database path");
    let path = Path::new(&path);
    assert!(!path.exists());
    let mut store = Store::open_direct(path, CACHE)?;
    check_direct(path)?;
    for i in 0..COUNT {
        store.set(&key(i), &value(i))?;
        if (i + 1) % 8192 == 0 {
            store.commit()?;
        }
    }
    drop(store);

    for (name, queries, rows, stride, jitter) in [
        ("point", 8192, 1_i32, 128, 32),
        ("forward", 4096, 64, 256, 96),
        ("reverse", 4096, -64, 256, 96),
        ("sweep", 1024, 1024, 1024, 0),
        ("random", 16384, 1, 0, COUNT),
    ] {
        let starts = probes(queries, stride, jitter);
        let before = read_bytes()?;
        let start = Instant::now();
        let store = Store::open_direct(path, CACHE)?;
        let reopen_seconds = start.elapsed().as_secs_f64();
        let reopen_bytes = read_bytes()? - before;
        check_direct(path)?;

        let length = rows.unsigned_abs() as usize;
        let mut hash = 14695981039346656037;
        let before = read_bytes()?;
        let start = Instant::now();
        for i in starts {
            let lo = key(i);
            if length == 1 {
                let v = store.snapshot().get_ref(&lo)?.unwrap();
                hash = check_value(hash, &v, i);
            } else {
                let hi = key(i + length);
                let result = store.snapshot().range_ref(&lo, &hi, rows, 1 << 30)?;
                assert_eq!(result.len(), length);
                assert!(result.more);
                for (j, (k, v)) in result.iter().enumerate() {
                    let n = i + if rows > 0 { j } else { length - 1 - j };
                    assert_eq!(k, key(n));
                    hash = check_value(hash, v, n);
                }
            }
        }
        let seconds = start.elapsed().as_secs_f64();
        let bytes = read_bytes()? - before;
        println!(
            "COLD,{name},{queries},{},{seconds:.9},{bytes},{hash},{reopen_seconds:.9},{reopen_bytes}",
            queries * length
        );
    }
    Ok(())
}
