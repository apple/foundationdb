// SPDX-License-Identifier: Apache-2.0
//! Run on a file prepared by examples/fragmented with REDWOOD_FRAGMENT_STAGE=prepare.
use redwood::{Snapshot, Store};
use std::{io, path::Path, time::Instant};

#[path = "common/affinity.rs"]
mod affinity;
use affinity::{Ready, check_cpu, pin, reads};

#[allow(dead_code)]
mod common;
#[allow(dead_code)]
#[path = "common/fragmented.rs"]
mod workload;

use common::{check_direct, key};
use workload::{BASIS, CACHE, PHASES, starts, verify, verify_scan};

const LANES: usize = 8;
const WINDOW: usize = 1024;
const REPEATS: usize = 256;

fn lane(
    s: &Snapshot,
    ids: &[usize],
    width: i32,
    (mut rows, mut hash): (usize, u64),
    repeats: usize,
) -> io::Result<(usize, u64)> {
    let length = width.unsigned_abs() as usize;
    for _ in 0..repeats {
        for &i in ids {
            if width == 1 {
                let v = s.get_ref(&key(i))?;
                hash = verify(hash, i, v.as_deref(), 100);
                rows += usize::from(v.is_some());
            } else {
                let r = s.range_ref(&key(i), &key(i + length), width, 1 << 30)?;
                let (n, h) = verify_scan(hash, i, width, 1 << 30, r.iter(), r.more);
                rows += n;
                hash = h;
            }
        }
    }
    Ok((rows, hash))
}

fn run(path: &Path, cpus: &[usize], name: &str, ids: &[usize], width: i32) -> io::Result<()> {
    let warm = name.starts_with("warm_");
    let repeats = if warm { REPEATS } else { 1 };
    let workers = cpus.len();
    let grouped = name.starts_with("grouped_");
    let per_lane = ids.len() / LANES;
    assert_eq!(per_lane * LANES, ids.len());

    let ready = Ready::default();
    let start = Instant::now();
    let store = Store::open_direct(path, 0)?;
    check_direct(path)?;
    let shared = store.snapshot().share();
    let parts = shared.run(workers, CACHE, |worker, s| {
        pin(cpus[worker])?;
        check_cpu(cpus[worker])?;
        let n = ids.len() / workers;
        let lanes = ids[worker * n..(worker + 1) * n].chunks(per_lane);
        if warm {
            for ids in lanes.clone() {
                lane(s, ids, width, (0, BASIS), 1)?;
            }
        }
        let before = reads()?;
        ready.wait(workers)?;
        let first = Instant::now();
        let mut checks = vec![(0, BASIS); LANES / workers];
        if grouped {
            // Eight successive requests from each of eight fixed lanes.
            // Keep the same 64 inputs per batch for every worker count.
            assert_eq!(per_lane % 8, 0);
            let span = if width == 1 {
                0
            } else {
                width.unsigned_abs() as usize
            };
            for batch in 0..per_lane / 8 {
                let requests = lanes.clone().map(|ids| &ids[batch * 8..batch * 8 + 8]);
                let bounds: Vec<_> = requests
                    .clone()
                    .flatten()
                    .map(|&i| (key(i), key(i + span)))
                    .collect();
                let ranges: Vec<_> = bounds
                    .iter()
                    .map(|(a, b)| (a.as_slice(), b.as_slice()))
                    .collect();
                s.prefetch_ranges(&ranges)?;
                for (ids, result) in requests.zip(&mut checks) {
                    *result = lane(s, ids, width, *result, 1)?;
                }
                ready.wait(workers * (batch + 2))?;
            }
        } else {
            for (ids, result) in lanes.zip(&mut checks) {
                *result = lane(s, ids, width, *result, repeats)?;
            }
        }
        let last = Instant::now();
        let bytes = reads()? - before;
        check_cpu(cpus[worker])?;
        Ok((first, last, bytes, checks))
    })?;
    drop(shared);
    drop(store);
    let total = start.elapsed().as_secs_f64();
    let first = parts.iter().map(|p| p.0).min().unwrap();
    let last = parts.iter().map(|p| p.1).max().unwrap();
    let seconds = (last - first).as_secs_f64();
    let bytes = parts.iter().map(|p| p.2).sum::<u64>();
    let mut rows = 0;
    let mut digest = 0u64;
    // Eight fixed lanes keep the digest independent of worker count.
    for (count, hash) in parts.into_iter().flat_map(|p| p.3) {
        rows += count;
        digest = digest.rotate_left(7) ^ hash;
    }
    let ops = repeats * ids.len();
    println!("PAR,{workers},{name},{ops},{rows},{seconds:.9},{total:.9},{bytes},{digest}");
    Ok(())
}

fn main() -> io::Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .expect("pass prepared store path");
    let path = Path::new(&path);
    assert!(path.is_file());
    let cpus: Vec<usize> = std::env::args()
        .nth(2)
        .expect("pass comma-separated CPU IDs")
        .split(',')
        .map(|s| s.parse().unwrap())
        .collect();
    assert!(matches!(cpus.len(), 1 | 2 | 4 | 8));
    for (name, width) in [
        ("warm_point", 1_i32),
        ("warm_forward", 64),
        ("warm_reverse", -64),
    ] {
        let len = width.unsigned_abs() as usize;
        let n = WINDOW / len;
        let ids: Vec<_> = (0..LANES * n)
            .map(|i| (i / n) * WINDOW + (i * 167 % n) * len)
            .collect();
        run(path, &cpus, name, &ids, width)?;
    }
    for phase in PHASES {
        if matches!(
            phase.0,
            "forward" | "reverse" | "sweep" | "reverse_sweep" | "random"
        ) {
            let ids = starts(phase);
            run(path, &cpus, phase.0, &ids, phase.2)?;
            if matches!(phase.0, "forward" | "reverse" | "random") {
                run(path, &cpus, &format!("grouped_{}", phase.0), &ids, phase.2)?;
            }
        }
    }
    Ok(())
}
