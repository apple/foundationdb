// SPDX-License-Identifier: Apache-2.0

use crate::tree::Directory;
use crate::{ReadSource, Root, Snapshot, Tree, invalid};
use std::cell::OnceCell;
use std::io;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::thread;

/// A committed version that can cross thread boundaries. Clones and
/// their readers keep the file open and delay reuse of retired pages.
#[derive(Clone)]
pub struct SharedSnapshot {
    source: Arc<ReadSource>,
    version: i64,
}

impl Snapshot {
    /// Share this version, including its original file boundary. Cached
    /// pages and returned views remain local to their owning thread.
    pub fn share(&self) -> SharedSnapshot {
        SharedSnapshot {
            source: self.root.source.clone(),
            version: self.version(),
        }
    }
}

impl SharedSnapshot {
    pub fn version(&self) -> i64 {
        self.version
    }

    /// Create a thread-local reader with its own cache and I/O buffers.
    /// The reader holds the same version pin even if this handle is dropped.
    pub fn reader(&self, cache_bytes: usize) -> Snapshot {
        let pager = self.source.reader();
        Snapshot {
            root: Rc::new(Root {
                source: self.source.clone(),
                version: self.version,
                id: pager.root(),
                page: OnceCell::new(),
            }),
            tree: Rc::new(Tree::new(pager, cache_bytes)),
        }
    }

    /// Run one callback per worker, with indices starting at zero.
    /// Share a small index and divide the remaining reader cache. This budget is
    /// additional to the writer's cache. Use 1 to 256 workers.
    ///
    /// All threads join before return. Results or the first I/O error
    /// follow index order. Worker panics propagate to the caller.
    pub fn run<T: Send>(
        &self,
        workers: usize,
        cache_bytes: usize,
        f: impl Fn(usize, &Snapshot) -> io::Result<T> + Sync,
    ) -> io::Result<Vec<T>> {
        if !(1..=256).contains(&workers) {
            return Err(invalid("expected 1 to 256 readers"));
        }
        // A callback may wait for its peers. If a spawn fails, release
        // the gate without running any callbacks and let the scope join.
        let directory = (workers > 1).then(|| Arc::new(Directory::new(workers, cache_bytes)));
        let gate = Mutex::new(false);
        thread::scope(|scope| {
            let mut ready = gate.lock().unwrap();
            let mut threads = Vec::with_capacity(workers);
            for i in 0..workers {
                let bytes = cache_bytes / workers + usize::from(i < cache_bytes % workers);
                let (f, gate) = (&f, &gate);
                let directory = directory.clone();
                threads.push(thread::Builder::new().spawn_scoped(scope, move || {
                    if !*gate.lock().unwrap() {
                        return Err(io::Error::other("reader startup cancelled"));
                    }
                    let mut reader = self.reader(bytes);
                    Rc::get_mut(&mut reader.tree).unwrap().directory = directory;
                    f(i, &reader)
                })?);
            }
            *ready = true;
            drop(ready);
            threads
                .into_iter()
                .map(|worker| match worker.join() {
                    Ok(result) => result,
                    Err(panic) => std::panic::resume_unwind(panic),
                })
                .collect()
        })
    }
}
