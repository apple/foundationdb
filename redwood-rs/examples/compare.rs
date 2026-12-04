//! Replay the same workload as bench/kvstore/RedwoodCompare.cpp.
#[allow(dead_code)]
mod common;

use redwood::Store;
use std::io;
use std::time::Instant;

const COUNT: usize = 1 << 18;
const BATCH: usize = 8192;
const CACHE: usize = 256 << 20;
const WIDTH: usize = 64;
const BASIS: u64 = 14695981039346656037;

fn report(name: &str, start: Instant, ops: usize, check: u64) {
    let seconds = start.elapsed().as_secs_f64();
    println!("COMPARE,{name},{ops},{seconds:.9},{check}");
}

fn next(state: &mut u32) -> usize {
    *state ^= *state << 13;
    *state ^= *state >> 17;
    *state ^= *state << 5;
    *state as usize
}

fn mix(hash: u64, byte: u8) -> u64 {
    (hash ^ u64::from(byte)).wrapping_mul(1099511628211)
}

fn main() -> io::Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .expect("pass a fresh database path");
    assert!(!std::path::Path::new(&path).exists());
    let direct = std::env::var("REDWOOD_COMPARE_DIRECT").as_deref() == Ok("1");
    let open = || {
        if direct {
            Store::open_direct(&path, CACHE)
        } else {
            Store::open_with_cache(&path, CACHE)
        }
    };
    let mut store = open()?;
    let keys: Vec<_> = (0..=COUNT as u32)
        .map(|i| {
            let mut key = [b'/'; 32];
            key[8..12].copy_from_slice(&(i / 256).to_be_bytes());
            key[28..].copy_from_slice(&i.to_be_bytes());
            key
        })
        .collect();
    let values: Vec<_> = (0..COUNT as u32)
        .map(|i| {
            let mut value = [b'v'; 100];
            value[..4].copy_from_slice(&i.to_be_bytes());
            value
        })
        .collect();

    let mut state = 42;
    let start = Instant::now();
    for i in 0..COUNT {
        store.set(&keys[i], &values[i])?;
        if (i + 1) % BATCH == 0 {
            store.commit()?;
        }
    }
    report("insert", start, COUNT, 0);
    if direct {
        common::check_direct(path.as_ref())?;
    }

    for i in (0..COUNT).step_by(BATCH) {
        let rows = store
            .snapshot()
            .range_ref(&keys[i], &keys[i + BATCH], 1 << 30, 1 << 30)?;
        assert_eq!(rows.len(), BATCH);
        for (j, (key, value)) in rows.iter().enumerate() {
            assert_eq!(key, keys[i + j]);
            assert_eq!(value, values[i + j]);
        }
    }

    let mut hash = BASIS;
    let start = Instant::now();
    for _ in 0..COUNT {
        let index = next(&mut state) % COUNT;
        let value = store.snapshot().get_ref(&keys[index])?.unwrap();
        hash = mix(hash, value[3]);
    }
    report("point", start, COUNT, hash);

    for (name, direction) in [("forward", 1), ("reverse", -1)] {
        let mut hash = BASIS;
        let start = Instant::now();
        for _ in 0..COUNT / 8 {
            let first = next(&mut state) % (COUNT - WIDTH + 1);
            let rows = store.snapshot().range_ref(
                &keys[first],
                &keys[first + WIDTH],
                direction * WIDTH as i32,
                1 << 30,
            )?;
            assert_eq!(rows.len(), WIDTH);
            assert!(rows.more);
            for (key, value) in rows.iter() {
                hash = mix(mix(hash, key[31]), value[3]);
            }
        }
        report(name, start, COUNT / 8, hash);
    }

    for mixed in [false, true] {
        let ops = if mixed { COUNT / 4 } else { COUNT / 2 };
        let start = Instant::now();
        for (i, value) in values[..ops].iter().enumerate() {
            let index = next(&mut state) % COUNT;
            if mixed && i % 4 == 0 {
                store.clear(&keys[index], &keys[COUNT.min(index + 8)])?;
            } else {
                store.set(&keys[index], value)?;
            }
            if (i + 1) % BATCH == 0 {
                store.commit()?;
            }
        }
        report(if mixed { "mixed" } else { "overwrite" }, start, ops, 0);
        if mixed {
            drop(store);
            store = open()?;
            if direct {
                common::check_direct(path.as_ref())?;
                println!("DIRECT,verified");
            }
        }
        let mut hash = BASIS;
        let mut size = 0;
        for i in (0..COUNT).step_by(BATCH) {
            let rows = store
                .snapshot()
                .range_ref(&keys[i], &keys[i + BATCH], 1 << 30, 1 << 30)?;
            assert!(!rows.more);
            size += rows.len();
            for (key, value) in rows.iter() {
                assert_eq!(key.len(), 32);
                assert_eq!(value.len(), 100);
                for &byte in key.iter().chain(value) {
                    hash = mix(hash, byte);
                }
            }
        }
        let name = if mixed { "reopen" } else { "updated" };
        println!("COMPARE,{name},{size},0,{hash}");
    }
    let mut hash = BASIS;
    for i in 0..1024 {
        let j = next(&mut state) % (COUNT - 16);
        let prefix = store.snapshot().get_prefix(&keys[j], i % 5)?;
        hash = mix(hash, u8::from(prefix.is_some()));
        if let Some(prefix) = prefix {
            for b in prefix {
                hash = mix(hash, b);
            }
        }
        let rows = store.snapshot().range_ref(
            &keys[j],
            &keys[j + 16],
            (i % 11) as i32 - 5,
            131 + i % 267,
        )?;
        hash = mix(mix(hash, rows.len() as u8), u8::from(rows.more));
        for (key, value) in rows.iter() {
            hash = mix(mix(hash, key[31]), value[3]);
        }
    }
    println!("COMPARE,limits,1024,0,{hash}");
    Ok(())
}
