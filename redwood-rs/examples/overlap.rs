// SPDX-License-Identifier: Apache-2.0

//! Compare serialized work with overlapping reads of the same pinned version.
#[path = "common/affinity.rs"]
mod affinity;
#[allow(dead_code)]
mod common;

use affinity::{Ready, check_cpu, pin, reads};
use common::{check_direct, key, value};
use redwood::{END, Snapshot, Store};
use std::{io, path::Path, thread, time::Instant};

const GROUPS: usize = 2048;
const STRIDE: usize = 192;
const COUNT: usize = GROUPS * STRIDE;
const UPDATED: usize = 1 << 31;
const CACHE: usize = 2 << 20;

fn base(j: usize) -> usize {
    (j * 167 % GROUPS) * STRIDE + 64
}

fn digest(v: &[u8]) -> u64 {
    let x = u32::from_be_bytes(v[..4].try_into().unwrap());
    u64::from(x).wrapping_mul(1099511628211).rotate_left(x)
}

struct Sample {
    start: Instant,
    stop: Instant,
    hash: u64,
    bytes: u64,
}

fn read(s: &Snapshot, id: usize, n: usize) -> io::Result<Sample> {
    let before = reads()?;
    let mut hash = 0u64;
    let start = Instant::now();
    for j in id * GROUPS / n..(id + 1) * GROUPS / n {
        let i = base(j);
        let rows = s.range_ref(&key(i), &key(i + 4), 4, usize::MAX)?;
        assert!(rows.more && rows.len() == 4);
        for (t, (k, v)) in rows.iter().enumerate() {
            assert_eq!(k, key(i + t));
            assert_eq!(v, value(i + t));
            hash = hash.wrapping_add(digest(v));
        }
    }
    Ok(Sample {
        start,
        stop: Instant::now(),
        hash,
        bytes: reads()? - before,
    })
}

fn write(store: &mut Store) -> io::Result<(Instant, Instant)> {
    let start = Instant::now();
    for j in 0..GROUPS {
        let i = base(j);
        store.set(&key(i), &value(i | UPDATED))?;
        store.clear(&key(i + 1), &key(i + 3))?;
        if (j + 1) % 256 == 0 {
            store.commit()?;
        }
    }
    Ok((start, Instant::now()))
}

fn latest(path: &Path) -> io::Result<u64> {
    let store = Store::open_direct(path, CACHE)?;
    let mut ids = (0..COUNT).filter(|i| !matches!(i % STRIDE, 65 | 66));
    let mut hash = 0u64;
    let more = store
        .snapshot()
        .scan(b"", END, i32::MAX, usize::MAX, |k, v| {
            let i = ids.next().expect("unexpected row");
            assert_eq!(k, key(i));
            assert_eq!(v, value(if i % STRIDE == 64 { i | UPDATED } else { i }));
            hash = hash.wrapping_add(digest(v));
        })?;
    assert!(!more && ids.next().is_none());
    assert_eq!(hash, 844085229958853504);
    Ok(hash)
}

fn main() -> io::Result<()> {
    let path = std::env::args_os().nth(1).expect("pass a fresh file path");
    let path = Path::new(&path);
    let cpus: Vec<usize> = std::env::args()
        .nth(2)
        .expect("writer CPU followed by reader CPUs")
        .split(',')
        .map(|s| s.parse().unwrap())
        .collect();
    let n = cpus.len() - 1;
    assert!(matches!(n, 0 | 1 | 2 | 4 | 8));
    assert!(cpus.iter().enumerate().all(|(i, c)| !cpus[..i].contains(c)));
    pin(cpus[0])?;
    check_cpu(cpus[0])?;
    assert!(!path.exists());
    let mut store = Store::open_direct(path, CACHE)?;
    for i in 0..COUNT {
        store.set(&key(i), &value(i))?;
        if (i + 1) % 8192 == 0 {
            store.commit()?;
        }
    }
    drop(store);
    assert!(path.metadata()?.len() >= 32 << 20);

    let begin = Instant::now();
    let mut store = Store::open_direct(path, CACHE)?;
    check_direct(path)?;
    let shared = store.snapshot().share();
    let ready = Ready::default();
    let ((w0, w1), parts) = if n == 0 {
        let writes = write(&mut store)?;
        (writes, vec![read(&shared.reader(CACHE), 0, 1)?])
    } else {
        thread::scope(|scope| -> io::Result<_> {
            let mut handles = Vec::new();
            for (i, &cpu) in cpus[1..].iter().enumerate() {
                let (shared, ready) = (&shared, &ready);
                handles.push(scope.spawn(move || -> io::Result<Sample> {
                    pin(cpu)?;
                    check_cpu(cpu)?;
                    let s = shared.reader(CACHE / n);
                    ready.wait(n + 1)?;
                    let sample = read(&s, i, n)?;
                    check_cpu(cpu)?;
                    Ok(sample)
                }));
            }
            ready.wait(n + 1)?;
            let writes = write(&mut store)?;
            let parts = handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect::<io::Result<Vec<_>>>()?;
            Ok((writes, parts))
        })?
    };
    check_cpu(cpus[0])?;
    drop(shared);
    drop(store);
    let total = begin.elapsed().as_secs_f64();
    let r0 = parts.iter().map(|p| p.start).min().unwrap();
    let r1 = parts.iter().map(|p| p.stop).max().unwrap();
    // Require a common intersection. The union of reader intervals then
    // has no gaps, so its overlap with the writer is one interval too.
    if n != 0 {
        let last_start = parts.iter().map(|p| p.start).max().unwrap();
        let first_stop = parts.iter().map(|p| p.stop).min().unwrap();
        assert!(last_start.max(w0) < first_stop.min(w1));
    }
    let overlap = r1
        .min(w1)
        .saturating_duration_since(r0.max(w0))
        .as_secs_f64();
    let bytes: u64 = parts.iter().map(|p| p.bytes).sum();
    assert!(bytes >= 4 << 20);
    let old = parts.iter().fold(0u64, |h, p| h.wrapping_add(p.hash));
    assert_eq!(old, 17442443983720624128);
    let new = latest(path)?;
    let read_s = (r1 - r0).as_secs_f64();
    let write_s = (w1 - w0).as_secs_f64();
    println!("{n},{read_s:.9},{write_s:.9},{overlap:.9},{total:.9},{bytes},{old},{new}");
    Ok(())
}
