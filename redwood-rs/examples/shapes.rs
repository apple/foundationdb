// SPDX-License-Identifier: Apache-2.0

//! Mirrors the Linux direct I/O profiles in RedwoodShapes.inc.
#[allow(dead_code)] // This workload supplies its own keys and values.
mod common;

use common::{check_direct, probes, read_bytes};
use redwood::Store;
use std::{fs, io, os::unix::fs::MetadataExt, path::Path, time::Instant};

const CACHE: usize = 2 << 20;
const QUERIES: usize = 512;
const WIDTH: usize = 8;
const LIMIT: usize = 4096;

struct Record {
    key: [u8; 128],
    value: Vec<u8>,
}

fn record(i: usize, profile: &str) -> Record {
    let mut key = [b'/'; 128];
    let offset = if profile == "low" { 0 } else { 124 };
    let id = (i as u32).to_be_bytes();
    key[offset..offset + 4].copy_from_slice(&id);
    let len = if profile == "overflow" {
        [0, 31, 128, 4000, 4080, 5000, 8200, 65536][i % 8]
    } else {
        [64, 96, 128, 224][i % 4]
    };
    let mut value = vec![i as u8; len];
    if len != 0 {
        value[..4].copy_from_slice(&id);
    }
    Record { key, value }
}

fn fold(hash: u64, index: usize, len: usize) -> u64 {
    (hash ^ ((index as u64) << 32) ^ len as u64).wrapping_mul(1099511628211)
}

fn run(path: &Path, profile: &str) -> io::Result<()> {
    let n = if profile == "overflow" { 2048 } else { 65536 };
    let records: Vec<_> = (0..n).map(|i| record(i, profile)).collect();
    let indices = probes(QUERIES, 0, n - WIDTH);
    assert!(!path.exists());
    let mut store = Store::open_direct(path, CACHE)?;
    let before = read_bytes()?;
    let start = Instant::now();
    for chunk in records.chunks(n / 8) {
        for row in chunk {
            store.set(&row.key, &row.value)?;
        }
        store.commit()?;
    }
    let seconds = start.elapsed().as_secs_f64();
    println!(
        "SHAPE,{profile},insert,{n},{n},{seconds:.9},0,{},0",
        read_bytes()? - before
    );
    check_direct(path)?;
    let layout = store.snapshot().leaf_layout()?;
    drop(store);
    let file = fs::metadata(path)?;
    println!(
        "SIZE,{profile},{},{},{},{},{},{}",
        file.len(),
        file.blocks() * 512,
        layout.leaves,
        layout.blocks,
        layout.runs,
        layout.remapped
    );

    for phase in ["point", "prefix", "range"] {
        let start = Instant::now();
        let store = Store::open_direct(path, CACHE)?;
        let reopened = start.elapsed().as_secs_f64();
        check_direct(path)?;
        let snap = store.snapshot();
        let mut count = 0;
        let mut hash = 14695981039346656037;
        let before = read_bytes()?;
        let start = Instant::now();
        for &i in &indices {
            let Record { key, value } = &records[i];
            match phase {
                "point" => {
                    assert_eq!(&*snap.get_ref(key)?.unwrap(), value.as_slice());
                    hash = fold(hash, i, value.len());
                    count += 1;
                }
                "prefix" => {
                    let len = value.len().min(16);
                    assert_eq!(snap.get_prefix(key, 16)?.unwrap(), value[..len]);
                    hash = fold(hash, i, len);
                    count += 1;
                }
                "range" => {
                    let rows = snap.range_ref(key, &records[i + WIDTH].key, WIDTH as i32, LIMIT)?;
                    assert!(rows.more && rows.len() <= WIDTH);
                    let mut bytes = 0;
                    for (j, (k, v)) in rows.iter().enumerate() {
                        assert!(bytes < LIMIT);
                        assert_eq!(k, records[i + j].key);
                        assert_eq!(v, records[i + j].value);
                        bytes += 128 + v.len();
                        hash = fold(hash, i + j, v.len());
                        count += 1;
                    }
                    assert!(bytes >= LIMIT || rows.len() == WIDTH);
                }
                _ => unreachable!(),
            }
        }
        let seconds = start.elapsed().as_secs_f64();
        println!(
            "SHAPE,{profile},{phase},{QUERIES},{count},{seconds:.9},{hash},{},{reopened:.9}",
            read_bytes()? - before
        );
    }
    Ok(())
}

fn main() -> io::Result<()> {
    let dir = std::env::args_os().nth(1).expect("pass an empty directory");
    for profile in ["low", "high", "overflow"] {
        run(&Path::new(&dir).join(profile), profile)?;
    }
    Ok(())
}
