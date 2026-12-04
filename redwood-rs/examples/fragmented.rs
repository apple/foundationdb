// SPDX-License-Identifier: Apache-2.0
//! Mirrors the Linux fragmented test in bench/kvstore/RedwoodCompare.cpp.
use redwood::Store;
use std::{fs, io, path::Path, time::Instant};

mod common;
#[path = "common/fragmented.rs"]
mod workload;
use common::{check_direct, key, probes, read_bytes, value};
use workload::{
    BASIS, CACHE, COUNT, OVERWRITTEN, PHASES, Phase, REOPENED, limits, starts, verify, verify_scan,
};

fn write_bytes() -> io::Result<u64> {
    fs::read_to_string("/proc/self/io")?
        .lines()
        .find_map(|line| line.strip_prefix("write_bytes:")?.trim().parse().ok())
        .ok_or_else(|| io::Error::other("missing write_bytes"))
}

struct Timer {
    read: u64,
    written: u64,
    start: Instant,
}

impl Timer {
    fn new() -> io::Result<Self> {
        Ok(Self {
            read: read_bytes()?,
            written: write_bytes()?,
            start: Instant::now(),
        })
    }

    fn finish(self, name: &str, ops: usize, rows: usize, hash: u64) -> io::Result<()> {
        let seconds = self.start.elapsed().as_secs_f64();
        let read = read_bytes()? - self.read;
        let written = write_bytes()? - self.written;
        println!("FRAG,{name},{ops},{rows},{seconds:.9},{read},{written},{hash}");
        Ok(())
    }
}

fn layout(store: &Store, stage: &str) -> io::Result<()> {
    let info = store.snapshot().leaf_layout()?;
    println!(
        "LAYOUT,{stage},{},{},{},{}",
        info.leaves, info.blocks, info.runs, info.remapped
    );
    Ok(())
}

fn reopen(path: &Path, name: &str) -> io::Result<Store> {
    let before = read_bytes()?;
    let start = Instant::now();
    let store = Store::open_direct(path, CACHE)?;
    let seconds = start.elapsed().as_secs_f64();
    println!("REOPEN,{name},{seconds:.9},{}", read_bytes()? - before);
    check_direct(path)?;
    Ok(store)
}

fn load(path: &Path) -> io::Result<()> {
    assert!(!path.exists());
    let mut store = Store::open_direct(path, CACHE)?;
    let timer = Timer::new()?;
    for i in 0..COUNT {
        if i % 256 != 16 {
            store.set(&key(i), &value(i))?;
        }
        if (i + 1) % 8192 == 0 {
            store.commit()?;
        }
    }
    timer.finish("insert", COUNT - COUNT / 256, 0, 0)?;
    check_direct(path)?;
    layout(&store, "before")?;

    let order = probes(COUNT / 256, 256, 1);
    let timer = Timer::new()?;
    for &base in &order {
        let i = base + 16;
        store.set(&key(i), &value(i))?;
    }
    store.commit()?;
    timer.finish("fill", order.len(), 0, 0)?;

    let timer = Timer::new()?;
    for &base in &order {
        let i = base + 64 + base / 256 % 32;
        store.set(&key(i), &value(i | OVERWRITTEN))?;
    }
    store.commit()?;
    timer.finish("overwrite", order.len(), 0, 0)?;

    let timer = Timer::new()?;
    let mut count = 0;
    for &base in &order {
        let (begin, length) = match base / 256 % 64 {
            60 => (base, 1024),
            61.. => continue,
            _ => (base + 128, 8),
        };
        store.clear(&key(begin), &key(begin + length))?;
        store.set(&key(begin), b"")?;
        count += 2;
    }
    store.commit()?;
    timer.finish("clear", count, 0, 0)?;
    drop(store);

    let mut store = reopen(path, "after_reopen")?;
    let timer = Timer::new()?;
    count = 0;
    for &base in &order {
        if base / 256 % 64 < 60 {
            let i = base + 224;
            store.set(&key(i), &value(i | REOPENED))?;
            count += 1;
        }
    }
    store.commit()?;
    timer.finish("after_reopen", count, 0, 0)?;
    drop(store);
    let store = Store::open_direct(path, CACHE)?;
    check_direct(path)?;
    layout(&store, "after")
}

fn query(path: &Path, phase: Phase) -> io::Result<()> {
    let (name, queries, width, _, _) = phase;
    let ids = starts(phase);
    let store = reopen(path, name)?;
    let mut hash = BASIS;
    let mut count = 0;
    let timer = Timer::new()?;
    for (q, &i) in ids.iter().enumerate() {
        let lo = key(i);
        let s = store.snapshot();
        if name == "prefix" {
            let prefix = [0, 4, 128][q % 3];
            let v = s.get_prefix(&lo, prefix)?;
            hash = verify(hash, i, v.as_deref(), prefix);
            count += usize::from(v.is_some());
        } else if width == 1 {
            let v = s.get_ref(&lo)?;
            hash = verify(hash, i, v.as_deref(), 100);
            count += usize::from(v.is_some());
        } else {
            let hi = key(i + width.unsigned_abs() as usize);
            let (limit, bytes) = limits(phase, q);
            let rows = s.range_ref(&lo, &hi, limit, bytes)?;
            let (n, h) = verify_scan(hash, i, limit, bytes, rows.iter(), rows.more);
            count += n;
            hash = h;
        }
    }
    timer.finish(name, queries, count, hash)
}

fn grouped_query(path: &Path, phase: Phase) -> io::Result<()> {
    const DEPTH: usize = 64;
    let (name, queries, width, _, _) = phase;
    assert_eq!(queries % DEPTH, 0);
    let ids = starts(phase);
    let store = reopen(path, name)?;
    let mut hash = BASIS;
    let mut count = 0;
    let timer = Timer::new()?;
    for group in ids.as_chunks::<DEPTH>().0 {
        let s = store.snapshot();
        let bounds: [_; DEPTH] = std::array::from_fn(|j| {
            let i = group[j];
            let lo = key(i);
            let hi = if width == 1 {
                lo
            } else {
                key(i + width.unsigned_abs() as usize)
            };
            (lo, hi)
        });
        let ranges: [_; DEPTH] =
            std::array::from_fn(|j| (bounds[j].0.as_slice(), bounds[j].1.as_slice()));
        s.prefetch_ranges(&ranges)?;
        for (&i, (lo, hi)) in group.iter().zip(ranges) {
            if width == 1 {
                let v = s.get_ref(lo)?;
                hash = verify(hash, i, v.as_deref(), 100);
                count += usize::from(v.is_some());
            } else {
                let rows = s.range_ref(lo, hi, width, 1 << 30)?;
                let (n, h) = verify_scan(hash, i, width, 1 << 30, rows.iter(), rows.more);
                count += n;
                hash = h;
            }
        }
    }
    timer.finish(name, queries, count, hash)
}

fn main() -> io::Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .expect("pass a fresh database path");
    let path = Path::new(&path);
    let grouped = std::env::args_os().nth(2).is_some_and(|arg| {
        assert_eq!(arg, "--grouped");
        true
    });
    let stage = std::env::var("REDWOOD_FRAGMENT_STAGE").unwrap_or_else(|_| "all".into());
    match stage.as_str() {
        "all" => load(path)?,
        "prepare" if !grouped => return load(path),
        "read" if !grouped => assert!(path.is_file()),
        _ => panic!("invalid REDWOOD_FRAGMENT_STAGE"),
    }
    if grouped {
        println!("GROUP,64");
    }
    for phase in PHASES {
        if !grouped {
            query(path, phase)?;
        } else if matches!(phase.0, "random" | "forward" | "reverse") {
            grouped_query(path, phase)?;
        }
    }
    Ok(())
}
