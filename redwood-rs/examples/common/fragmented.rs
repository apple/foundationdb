// SPDX-License-Identifier: Apache-2.0
//! Stateless query descriptions and expected values for the fragmented store.
use crate::common::{key, probes, value};

pub const COUNT: usize = 1 << 18;
pub const CACHE: usize = 2 << 20;
pub const BASIS: u64 = 14695981039346656037;
pub const MISSING: usize = 1 << 28;
pub const EMPTY: usize = 1 << 29;
pub const REOPENED: usize = 1 << 30;
pub const OVERWRITTEN: usize = 1 << 31;

pub fn tag(i: usize) -> usize {
    let group = i / 256;
    let slot = i % 256;
    match (group % 64, slot) {
        (60, 0) => EMPTY,
        (60.., _) => MISSING,
        (_, 128) => EMPTY,
        (_, 129..=135) => MISSING,
        (_, 224) => REOPENED,
        (_, n) if n == 64 + group % 32 => OVERWRITTEN,
        _ => 0,
    }
}

pub fn verify(mut hash: u64, i: usize, bytes: Option<&[u8]>, prefix: usize) -> u64 {
    let status = tag(i);
    let expected = value(i | status);
    assert_eq!(bytes.is_some(), status != MISSING);
    if let Some(v) = bytes {
        let size = if status == EMPTY { 0 } else { 100.min(prefix) };
        assert_eq!(v, &expected[..size]);
    }
    for b in &expected[..4] {
        hash = (hash ^ u64::from(*b)).wrapping_mul(1099511628211);
    }
    hash
}

// Phase, query count, signed width, stride, jitter.
pub type Phase = (&'static str, usize, i32, usize, usize);
pub const PHASES: [Phase; 8] = [
    ("point", 2048, 1, 128, 32),
    ("forward", 1024, 64, 256, 96),
    ("reverse", 1024, -64, 256, 96),
    ("sweep", 256, 1024, 1024, 0),
    ("reverse_sweep", 256, -1024, 1024, 0),
    ("random", 4096, 1, 0, COUNT),
    ("prefix", 16384, 1, 0, 256),
    ("limited", 1024, 64, 256, 96),
];

pub fn starts((name, n, _, stride, jitter): Phase) -> Vec<usize> {
    let mut ids = probes(n, stride, jitter);
    if name == "reverse_sweep" {
        ids.reverse();
    }
    ids
}

pub fn limits(phase: Phase, q: usize) -> (i32, usize) {
    if phase.0 == "limited" {
        (if q % 2 == 1 { -phase.2 } else { phase.2 }, 133)
    } else {
        (phase.2, 1 << 30)
    }
}

pub fn verify_scan<'a>(
    mut hash: u64,
    start: usize,
    limit: i32,
    mut bytes: usize,
    mut entries: impl Iterator<Item = (&'a [u8], &'a [u8])>,
    more: bool,
) -> (usize, u64) {
    let width = limit.unsigned_abs() as usize;
    let mut seen = 0;
    for j in 0..width {
        let i = start + if limit < 0 { width - 1 - j } else { j };
        if tag(i) == MISSING {
            continue;
        }
        let (k, v) = entries.next().expect("missing row");
        assert_eq!(k, key(i));
        hash = verify(hash, i, Some(v), 100);
        seen += 1;
        bytes = bytes.saturating_sub(k.len() + v.len());
        if bytes == 0 {
            break;
        }
    }
    assert!(entries.next().is_none());
    assert_eq!(more, seen == width || bytes == 0);
    (seen, hash)
}
