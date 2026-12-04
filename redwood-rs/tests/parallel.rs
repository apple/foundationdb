// SPDX-License-Identifier: Apache-2.0

use redwood::{END, SharedSnapshot, Snapshot, Store};
use std::io::{self, ErrorKind};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;

struct Db(PathBuf);

impl Db {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("redwood-parallel-{}-{name}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        Self(dir.join("db"))
    }

    fn locked(&self) {
        assert_eq!(
            Store::open(&self.0).err().unwrap().kind(),
            ErrorKind::WouldBlock
        );
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        std::fs::remove_dir_all(self.0.parent().unwrap()).unwrap();
    }
}

#[test]
fn handle_then_reader_outlive_pruned_history_and_writer() -> io::Result<()> {
    fn send_sync<T: Send + Sync>() {}
    send_sync::<SharedSnapshot>();

    let db = Db::new("lock");
    let mut store = Store::open(&db.0)?;
    store.set(b"x", b"old")?;
    store.commit_at(10, 10)?;
    store.set(b"x", b"new")?;
    store.commit_at(30, 10)?;
    let shared = store.snapshot_at(17)?.share();
    assert_eq!(shared.version(), 10);
    for v in 40..46 {
        store.set(b"x", &[v as u8])?;
        store.commit_at(v, v)?;
    }
    assert!(store.snapshot_at(17).is_err());
    drop(store);
    db.locked();

    let shared = thread::spawn(move || {
        let reader = shared.reader(0);
        drop(shared);
        assert_eq!(reader.version(), 10);
        reader.share()
    })
    .join()
    .unwrap();
    let reader = shared.reader(0);
    drop(shared);
    db.locked();
    assert_eq!(reader.get(b"x")?.as_deref(), Some(&b"old"[..]));
    drop(reader);
    assert_eq!(Store::open(&db.0)?.snapshot().get(b"x")?, Some(vec![45]));
    Ok(())
}

#[test]
fn active_readers_survive_clears_then_release_pages() -> io::Result<()> {
    fn replace(store: &mut Store, round: u8) -> io::Result<()> {
        store.clear(b"", END)?;
        for k in 0..32 {
            if round.is_multiple_of(2) || !(8..24).contains(&k) {
                store.set(&[k], &[round + k; 3000])?;
            }
        }
        store.commit()?;
        Ok(())
    }

    fn check_old(reader: &Snapshot) {
        assert_eq!(reader.version(), 0);
        let rows = reader.range_ref(b"", END, -33, usize::MAX).unwrap();
        assert!(!rows.more);
        assert_eq!(rows.len(), 32);
        for (i, (k, v)) in (0..32).rev().zip(rows.iter()) {
            assert_eq!(k, [i]);
            assert_eq!(v, [i; 3000]);
        }
    }

    let db = Db::new("reuse");
    let mut store = if cfg!(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    )) {
        Store::open_direct(&db.0, 32 << 10)?
    } else {
        Store::open_with_cache(&db.0, 32 << 10)?
    };
    replace(&mut store, 0)?;
    thread::scope(|scope| -> io::Result<()> {
        let mut workers = Vec::new();
        for budget in [0, 32 << 10] {
            let shared = store.snapshot().share();
            let (ready, started) = mpsc::channel();
            let (tick, rounds) = mpsc::channel();
            workers.push(tick);
            scope.spawn(move || {
                let reader = shared.reader(budget);
                drop(shared);
                ready.send(()).unwrap();
                for () in rounds {
                    check_old(&reader);
                }
                check_old(&reader);
                reader.verify().unwrap();
            });
            started.recv().unwrap();
        }
        for round in 1..=8 {
            for worker in &workers {
                worker.send(()).unwrap();
            }
            replace(&mut store, round)?;
            assert!(store.snapshot_at(0).is_err());
        }
        // Dropping senders wakes readers even if a writer error unwinds the scope.
        Ok(())
    })?;

    let pinned_size = db.0.metadata()?.len();
    for round in 9..=24 {
        replace(&mut store, round)?;
    }
    // Allow two full rounds of growth for the backup root and delayed reuse.
    // A leaked pin would grow the file on every round.
    assert!(db.0.metadata()?.len() <= pinned_size + 2 * 33 * 4096);
    drop(store);
    let latest = Store::open_with_cache(&db.0, 0)?.snapshot();
    latest.verify()?;
    for k in 0..32 {
        assert_eq!(latest.get(&[k])?, Some(vec![24 + k; 3000]));
    }
    Ok(())
}

#[test]
fn workers_return_in_order_and_join_on_errors_and_panics() -> io::Result<()> {
    let db = Db::new("workers");
    let shared = Store::open(&db.0)?.snapshot().share();
    for n in [0, 257] {
        assert_eq!(
            shared.run(n, 0, |_, _| Ok(())).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    let expected = [23, 11, 5, 17];
    let results = shared.clone().run(4, 3, |i, reader| {
        assert_eq!(reader.version(), -1);
        assert!(reader.get(b"absent")?.is_none());
        Ok(&expected[i])
    })?;
    assert!(results.into_iter().eq(expected.iter()));

    let completed = AtomicUsize::new(0);
    let fail = |i: usize, _: &Snapshot| -> io::Result<()> {
        if i == 0 {
            return Err(io::Error::new(ErrorKind::InvalidData, "callback failed"));
        }
        completed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    assert_eq!(
        shared.run(4, 0, fail).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(completed.swap(0, Ordering::SeqCst), 3);
    let panic = catch_unwind(AssertUnwindSafe(|| {
        shared.run(4, 0, |i, reader| {
            assert_ne!(i, 1, "callback panicked");
            fail(i, reader)
        })
    }));
    assert!(panic.is_err());
    assert_eq!(completed.load(Ordering::SeqCst), 2);
    assert_eq!(shared.run(1, 0, |_, reader| reader.verify())?, [0]);
    Ok(())
}

#[test]
fn branch_directory_uses_the_pinned_version_and_skips_damaged_siblings() -> io::Result<()> {
    let db = Db::new("branches");
    let mut store = Store::open(&db.0)?;
    let key = |i: u16| i.to_be_bytes();
    for i in 0..320 {
        store.set(&key(i), &[i as u8; 3000])?;
    }
    store.commit()?;
    // 320 one-block leaves, two branch blocks and a root. The two branch
    // blocks fit the shared directory allowance only with the aggregate budget.
    assert_eq!(store.snapshot().leaf_layout()?.leaves, 320);
    assert_eq!(store.snapshot().verify()?, 323);
    let pinned = store.snapshot().share();
    for i in 1..=4 {
        store.set(&key(0), &[i; 3000])?;
        store.commit()?;
    }
    assert!(store.snapshot_at(0).is_err());
    drop(store);
    pinned.run(4, 128 << 10, |worker, s| {
        for i in (worker as u16..320).step_by(4) {
            assert_eq!(s.get(&key(i))?.unwrap(), [i as u8; 3000]);
        }
        Ok(())
    })?;
    drop(pinned);

    // The right branch survived every update. Its payload starts after
    // two file headers, the original leaves, the left branch and a 16-byte header.
    let mut data = std::fs::read(&db.0)?;
    let offset = (2 + 320 + 1) * 4096 + 16;
    assert_eq!(data[offset], 2);
    data[offset] ^= 1;
    std::fs::write(&db.0, data)?;
    let latest = Store::open(&db.0)?.snapshot().share();
    latest.run(4, 128 << 10, |_, s| {
        s.prefetch_ranges(&[(&key(0), &key(0)), (&key(319), &key(319))])?;
        assert_eq!(s.get(&key(0))?.unwrap(), [4; 3000]);
        assert_eq!(s.get(&key(319)).unwrap_err().kind(), ErrorKind::InvalidData);
        Ok(())
    })?;
    Ok(())
}
