// SPDX-License-Identifier: Apache-2.0

//! Linux direct-I/O comparison. Mirrors the C++ Redwood cold test.
use redwood::Store;
use std::{io, path::Path, time::Instant};

mod common;
use common::{check_direct, key, probes, read_bytes, value};

const COUNT: usize = 1 << 20;
const CACHE: usize = 8 << 20;

fn check_value(mut hash: u64, bytes: &[u8], i: usize) -> u64 {
    assert_eq!(bytes, value(i));
    for &b in &bytes[..4] {
        hash = (hash ^ u64::from(b)).wrapping_mul(1099511628211);
    }
    hash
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
