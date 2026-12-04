// SPDX-License-Identifier: Apache-2.0

use redwood::{END, MAX_KEY, MAX_VALUE, RangeResult, Snapshot, Store};
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;

type Map = BTreeMap<Vec<u8>, Vec<u8>>;

struct Db(PathBuf);
impl Db {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "redwood-{}-{}",
            std::process::id(),
            std::thread::current().name().unwrap()
        ));
        std::fs::create_dir(&dir).unwrap();
        Self(dir.join("test.db"))
    }
    fn open(&self, cache: usize) -> Store {
        Store::open_with_cache(&self.0, cache).unwrap()
    }
}
impl Drop for Db {
    fn drop(&mut self) {
        std::fs::remove_dir_all(self.0.parent().unwrap()).unwrap();
    }
}

#[test]
fn ranges_and_prefixes() -> io::Result<()> {
    let db = Db::new();
    let mut s = db.open(0);
    assert_eq!(s.snapshot().version(), -1);
    s.set(b"", b"")?;
    s.set(b"\0", b"hello")?;
    s.set(b"\xff", b"world")?;
    assert!(s.snapshot().get(b"")?.is_none());
    assert_eq!(s.commit()?, 0);
    let snap = s.snapshot();
    assert_eq!(snap.get(b"")?, Some(vec![]));
    assert_eq!(snap.get_prefix(b"\0", 0)?, Some(vec![]));
    assert_eq!(snap.get_prefix(b"\0", 3)?, Some(b"hel".to_vec()));
    assert!(snap.get_prefix(b"missing", 0)?.is_none());
    for (rows, bytes, n, more) in [
        (0, 1, 0, false),
        (3, 13, 3, true),
        (4, 13, 3, false),
        (4, 1, 2, true),
        (4, 6, 2, true),
        (4, 7, 3, true),
        (-4, 6, 1, true),
        (-4, 12, 2, true),
        (i32::MIN, 13, 3, false),
    ] {
        let v = snap.range_ref(b"", END, rows, bytes)?;
        assert_eq!((v.len(), v.more), (n, more));
    }
    assert!(snap.range(b"", END, 3, 0).is_err());
    assert!(s.set(END, b"").is_err());
    assert!(s.clear(b"q", b"a").is_err());
    assert!(s.set(&vec![0; MAX_KEY + 1], b"").is_err());
    assert!(s.set(b"k", &vec![0; MAX_VALUE + 1]).is_err());
    assert_eq!(s.commit()?, 1);
    assert_eq!(s.snapshot().verify()?, 1);
    Ok(())
}

#[test]
fn history_gaps_expiry_and_lock_lifetime() -> io::Result<()> {
    let db = Db::new();
    let mut s = db.open(0);
    s.set(b"k", b"ten")?;
    s.commit_at(10, 10)?;
    s.commit_at(10, 10)?;
    assert!(s.clear(b"a", b"a").is_err());
    let first = s.snapshot();
    s.set(b"k", b"twenty")?;
    assert!(s.commit_at(10, 10).is_err());
    s.commit_at(20, 10)?;
    s.commit_at(30, 15)?;
    assert_eq!(s.snapshot_at(19)?.version(), 10);
    assert_eq!(s.snapshot_at(29)?.version(), 20);
    assert_eq!(s.snapshot_at(999)?.version(), 30);
    s.commit_at(40, 20)?;
    assert!(s.snapshot_at(19).is_err());
    s.clear(b"", END)?;
    s.commit()?;
    assert_eq!(s.snapshot().verify()?, 0);
    drop(s);
    assert!(Store::open(&db.0).is_err());
    assert_eq!(first.verify()?, 1);
    let value = first.get_ref(b"k")?.unwrap();
    let rows = first.range_ref(b"", END, 10, 100)?;
    drop(first);
    let mut s = db.open(8192);
    assert_eq!(s.snapshot().version(), 41);
    assert!(s.snapshot_at(40).is_err());
    for _ in 0..6 {
        s.set(b"k", b"replacement")?;
        s.commit()?;
    }
    assert_eq!(&*value, b"ten");
    assert_eq!(rows.iter().next().unwrap().1, b"ten");
    Ok(())
}

#[test]
fn oversized_keys_and_values_and_root_collapse() -> io::Result<()> {
    let db = Db::new();
    let mut s = db.open(0);
    let mut k = vec![0; MAX_KEY];
    for i in 0..17 {
        k[0] = i;
        s.set(&k, &vec![i; if i == 16 { MAX_VALUE } else { 65535 }])?;
    }
    s.commit()?;
    let old = s.snapshot();
    assert!(old.verify()? > 17);
    s.clear(b"", &k)?;
    s.commit()?;
    assert_eq!(s.snapshot().verify()?, 1);
    assert_eq!(s.snapshot().get(&k)?, Some(vec![16; MAX_VALUE]));
    assert_eq!(old.range_ref(b"", END, -100, usize::MAX)?.len(), 17);
    drop(old);
    drop(s);
    assert_eq!(db.open(0).snapshot().verify()?, 1);
    Ok(())
}

fn expected(m: &Map, begin: &[u8], end: &[u8], limit: i32, bytes: usize) -> RangeResult {
    let mut rows = vec![];
    let mut count = 0;
    let mut more = false;
    let mut it = m.range(begin.to_vec()..end.to_vec());
    for _ in 0..limit.unsigned_abs() {
        let Some((k, v)) = (if limit < 0 { it.next_back() } else { it.next() }) else {
            break;
        };
        rows.push((k.clone(), v.clone()));
        count += k.len() + v.len();
        if count >= bytes || rows.len() == limit.unsigned_abs() as usize {
            more = true;
            break;
        }
    }
    RangeResult { rows, more }
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

fn key(n: usize) -> Vec<u8> {
    if n == 0 {
        return vec![];
    }
    let mut k = b"account/\0".to_vec();
    k.extend_from_slice(&(n as u16).to_be_bytes());
    k
}

fn check(s: &Snapshot, m: &Map, r: &mut Rng) -> io::Result<()> {
    s.verify()?;
    let all = s.range_ref(b"", END, i32::MAX, usize::MAX)?;
    assert!(!all.more);
    assert!(
        all.iter()
            .eq(m.iter().map(|(k, v)| (k.as_slice(), v.as_slice())))
    );
    for _ in 0..32 {
        let a = r.below(16000);
        let b = r.below(16000);
        let lo = key(a.min(b));
        let hi = key(a.max(b));
        let limit = r.below(101) as i32 - 50;
        let bytes = r.below(20000) + 1;
        assert_eq!(s.get(&lo)?.as_ref(), m.get(&lo));
        assert_eq!(
            s.range(&lo, &hi, limit, bytes)?,
            expected(m, &lo, &hi, limit, bytes)
        );
    }
    Ok(())
}

#[test]
fn randomized_model_snapshots_and_reopen() -> io::Result<()> {
    let db = Db::new();
    let mut r = Rng(0xfdb5eed);
    let mut model = Map::new();
    let mut s = db.open(65536);
    // Start above the lowest possible key. The tree must accept new minima.
    for n in 1000..15000 {
        let value = vec![n as u8; 120];
        s.set(&key(n), &value)?;
        model.insert(key(n), value);
    }
    s.commit()?;
    assert!(s.snapshot().verify()? > 400);
    for cycle in 0..6 {
        let old = s.snapshot();
        let old_model = model.clone();
        for _ in 0..6 {
            for _ in 0..300 {
                let a = r.below(16000);
                let k = key(a);
                if r.below(8) == 0 {
                    let end = key(a + 1 + r.below(80));
                    s.clear(&k, &end)?;
                    model.retain(|x, _| x < &k || x >= &end);
                } else {
                    let v = vec![r.below(256) as u8; r.below(240)];
                    s.set(&k, &v)?;
                    model.insert(k, v);
                }
            }
            s.commit()?;
            check(&s.snapshot(), &model, &mut r)?;
        }
        check(&old, &old_model, &mut r)?;
        drop(old);
        s.set(b"never committed", b"discard")?;
        drop(s);
        s = db.open([0, 8192, 16 << 20][cycle % 3]);
        check(&s.snapshot(), &model, &mut r)?;
    }
    s.clear(b"", END)?;
    s.set(b"", b"reborn")?;
    s.commit()?;
    assert_eq!(s.snapshot().verify()?, 1);
    assert_eq!(s.snapshot().get(b"")?, Some(b"reborn".to_vec()));
    Ok(())
}

#[test]
fn recovery_checks_backup_before_any_allocation() -> io::Result<()> {
    let db = Db::new();
    let mut s = db.open(0);
    s.set(b"a", b"old")?;
    s.commit()?;
    s.set(b"a", b"new")?;
    s.commit()?;
    drop(s);
    // Block 2 was the first root. Only the backup still references it.
    let mut damaged = std::fs::read(&db.0)?;
    damaged[2 * 4096 + 16] ^= 1;
    std::fs::write(&db.0, &damaged)?;
    let mut s = db.open(0);
    assert_eq!(s.snapshot().get(b"a")?.as_deref(), Some(&b"new"[..]));
    s.set(b"b", b"x")?;
    assert_eq!(s.commit().unwrap_err().kind(), io::ErrorKind::InvalidData);
    assert!(s.commit().is_err());
    assert!(s.snapshot().get(b"b")?.is_none());
    assert_eq!(std::fs::read(&db.0)?, damaged);
    Ok(())
}

#[test]
fn speculative_reads_respect_limits_and_report_required_corruption() -> io::Result<()> {
    let db = Db::new();
    let mut s = db.open(0);
    for i in 0..64u8 {
        s.set(&[i], &[i; 3000])?;
    }
    s.commit()?;
    drop(s);
    // One row per block. Damage the second leaf, which a limited scan
    // can read speculatively without returning any rows from that leaf.
    let mut damaged = std::fs::read(&db.0)?;
    damaged[3 * 4096 + 16] ^= 1;
    std::fs::write(&db.0, &damaged)?;
    let check = |s: Store| -> io::Result<()> {
        let snap = s.snapshot();
        let first = snap.range_ref(b"", END, 64, 512)?;
        assert_eq!(first.len(), 1);
        assert!(first.more);
        // Duplicate points, an overlapping range and a damaged leaf.
        // A hint cannot turn the damaged leaf into a valid cache entry.
        snap.prefetch_ranges(&[(&[1], &[1]), (&[1], &[1]), (&[0], &[6])])?;
        assert!(snap.prefetch_ranges(&[(END, b"")]).is_err());
        let reverse = snap.range_ref(b"", END, -62, usize::MAX)?;
        assert!(reverse.iter().map(|(k, _)| k[0]).eq((2..64).rev()));
        assert!(snap.range_ref(b"", END, 2, usize::MAX).is_err());
        assert!(snap.get(&[1]).is_err());
        Ok(())
    };
    check(db.open(1 << 20))?;
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    check(Store::open_direct(&db.0, 1 << 20)?)?;
    Ok(())
}

#[test]
fn grouped_hints_exceeding_cache_budget_keep_the_same_results() -> io::Result<()> {
    let db = Db::new();
    let mut s = db.open(0);
    // Long shared keys make the decoded leaves larger than their file blocks.
    let keys: Vec<_> = (0..400u16)
        .map(|i| {
            let mut k = vec![42; 1200];
            k.extend_from_slice(&i.to_be_bytes());
            k
        })
        .collect();
    for (i, k) in keys.iter().enumerate() {
        s.set(k, &[i as u8; 300])?;
    }
    s.commit()?;
    drop(s);
    for limit in [0, 16 << 10, 64 << 10, 1 << 20] {
        let s = db.open(limit).snapshot();
        let ranges: Vec<_> = keys.iter().rev().map(|k| (k.as_slice(), END)).collect();
        s.prefetch_ranges(&ranges)?;
        let rows = s.range_ref(b"", END, -401, usize::MAX)?;
        assert!(!rows.more);
        assert_eq!(rows.len(), keys.len());
        for (i, (k, v)) in (0..keys.len()).rev().zip(rows.iter()) {
            assert_eq!(k, keys[i]);
            assert_eq!(v, [i as u8; 300]);
        }
    }
    Ok(())
}
