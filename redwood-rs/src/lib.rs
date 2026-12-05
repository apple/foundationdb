// SPDX-License-Identifier: Apache-2.0

//! Standalone Redwood prototype with one writer and optional concurrent readers. Uses a distinct on-disk format.
mod batch;
#[cfg(test)]
mod bounds_tests;
mod disk;
mod layout;
mod page;
mod pager;
mod parallel;
mod tree;

use batch::Batch;
pub use layout::LeafLayout;
use page::Page;
pub use page::{END, MAX_KEY, MAX_VALUE};
use pager::{Pager, ReadSource};
pub use parallel::SharedSnapshot;
use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::io;
use std::ops::Deref;
use std::path::Path;
use std::rc::Rc;
use std::sync::{Arc, Weak};
use tree::Tree;

fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

fn check_range(begin: &[u8], end: &[u8]) -> io::Result<()> {
    if begin > end || end > END {
        return Err(invalid("range must satisfy begin <= end <= END"));
    }
    Ok(())
}

/// A single writer. Dropping it discards pending mutations. Readers keep the
/// exclusive file lock until the last snapshot is dropped.
pub struct Store {
    current: Snapshot,
    history: BTreeMap<i64, Snapshot>,
    pins: BTreeMap<i64, Weak<ReadSource>>,
    batch: Batch,
    failed: bool,
}

struct Root {
    source: Arc<ReadSource>,
    version: i64,
    id: u64,
    page: OnceCell<Rc<Page>>,
}

/// An immutable view of a durable commit. Cloning a view pins the same version.
#[derive(Clone)]
pub struct Snapshot {
    tree: Rc<Tree>,
    root: Rc<Root>,
}

/// A value backed by a decoded leaf. It can outlive the snapshot and the file.
pub struct Value {
    leaf: Rc<Page>,
    slot: usize,
}

impl Deref for Value {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        self.leaf.row(self.slot).1
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct RangeResult {
    pub rows: Vec<(Vec<u8>, Vec<u8>)>,
    pub more: bool,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_with_cache(path, 64 << 20)
    }

    /// The budget covers decoded page storage. Pinned pages, pending writes
    /// and bookkeeping are additional. Zero disables the shared cache.
    pub fn open_with_cache(path: impl AsRef<Path>, cache_bytes: usize) -> io::Result<Self> {
        Self::from_pager(Pager::open(path)?, cache_bytes)
    }

    /// Open or create a file with Linux O_DIRECT. Uses the same format and
    /// cache budget as open_with_cache. Returns Unsupported outside x86-64
    /// and AArch64 Linux. Never retries a failed direct I/O as buffered I/O.
    pub fn open_direct(path: impl AsRef<Path>, cache_bytes: usize) -> io::Result<Self> {
        Self::from_pager(Pager::open_direct(path)?, cache_bytes)
    }

    fn from_pager(pager: Pager, cache_bytes: usize) -> io::Result<Self> {
        let version =
            i64::try_from(i128::from(pager.version()) - 1).map_err(|_| page::corrupt())?;
        let root = Rc::new(Root {
            version,
            id: pager.root(),
            source: Arc::new(pager.read_source()),
            page: OnceCell::new(),
        });
        let current = Snapshot {
            tree: Rc::new(Tree::new(pager, cache_bytes)),
            root,
        };
        Ok(Self {
            current,
            history: BTreeMap::new(),
            pins: BTreeMap::new(),
            batch: Batch::default(),
            failed: false,
        })
    }

    fn writable(&self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other(
                "commit failed, close and reopen the store",
            ));
        }
        Ok(())
    }

    /// Copy a mutation into the pending batch. The last mutation wins.
    pub fn set(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.writable()?;
        if key >= END || key.len() > MAX_KEY || value.len() > MAX_VALUE {
            return Err(invalid("key or value outside supported bounds"));
        }
        self.batch.set(key, value);
        Ok(())
    }

    /// Remove all keys in [begin, end) at the next commit.
    pub fn clear(&mut self, begin: &[u8], end: &[u8]) -> io::Result<()> {
        self.writable()?;
        check_range(begin, end)?;
        if begin == end {
            return Err(invalid("empty clear"));
        }
        self.batch.clear(begin, end);
        Ok(())
    }

    pub fn snapshot(&self) -> Snapshot {
        self.current.clone()
    }

    /// Return the last retained commit at or below the requested version.
    pub fn snapshot_at(&self, version: i64) -> io::Result<Snapshot> {
        if version >= self.current.version() {
            return Ok(self.snapshot());
        }
        self.history
            .range(..=version)
            .next_back()
            .map(|(_, s)| s.clone())
            .ok_or_else(|| invalid("version too old"))
    }

    /// Publish the next version. As in the key-value store adapter, new
    /// readers can only acquire the latest commit. Existing readers stay valid.
    pub fn commit(&mut self) -> io::Result<u64> {
        let v = self
            .current
            .version()
            .checked_add(1)
            .ok_or_else(|| invalid("version overflow"))?;
        self.commit_at(v, v)?;
        Ok(v as u64)
    }

    /// Commit at a caller-selected version and keep history back to the
    /// commit at or below oldest. Reopening restores only the latest version.
    pub fn commit_at(&mut self, version: i64, oldest: i64) -> io::Result<()> {
        self.writable()?;
        if version == self.current.version() && oldest <= version && self.batch.is_empty() {
            return Ok(());
        }
        if version <= self.current.version() || oldest > version {
            return Err(invalid("invalid commit version or history boundary"));
        }
        let keep = if oldest == version {
            version
        } else {
            self.snapshot_at(oldest)?.version()
        };
        let tree = &self.current.tree;
        // Any I/O failure may leave unpublished pages or an uncertain commit.
        // Never allow a second writer attempt on that allocation state.
        self.failed = true;
        // Readers never allocate. Validate both roots and reconstruct the
        // free runs once, before the first possible allocation or retire.
        tree.pager
            .borrow_mut()
            .recover_free(|p, id| tree::live_pages(p, id, Some(tree)))?;
        let id = tree.apply(self.current.root.id, self.batch.normalize())?;
        self.pins.retain(|_, w| w.strong_count() > 0);
        let oldest_pin = self
            .pins
            .first_key_value()
            .map_or(self.current.version(), |(&v, _)| v);
        // The pager reserves zero for the initial state, which the tree calls -1.
        tree.pager
            .borrow_mut()
            .commit(id, version as u64 + 1, (oldest_pin as i128 + 1) as u64)?;
        let root = Rc::new(Root {
            version,
            id,
            source: Arc::new(tree.pager.borrow().read_source()),
            page: OnceCell::new(),
        });
        let next = Snapshot {
            tree: tree.clone(),
            root,
        };
        let old = std::mem::replace(&mut self.current, next);
        self.pins
            .insert(old.version(), Arc::downgrade(&old.root.source));
        if old.version() >= keep {
            self.history.insert(old.version(), old);
        }
        while self
            .history
            .first_key_value()
            .is_some_and(|(&v, _)| v < keep)
        {
            self.history.pop_first();
        }
        self.batch.reset();
        self.failed = false;
        Ok(())
    }
}

impl Snapshot {
    pub fn version(&self) -> i64 {
        self.root.version
    }

    fn top(&self) -> io::Result<Option<Rc<Page>>> {
        if self.root.id == 0 {
            return Ok(None);
        }
        if let Some(p) = self.root.page.get() {
            return Ok(Some(p.clone()));
        }
        let p = self.tree.load_root(self.root.id)?;
        let _ = self.root.page.set(p.clone());
        Ok(Some(p))
    }

    /// Check the entire tree from disk, including checksums, heights, child
    /// boundaries, cycles and key order. Return the number of live nodes.
    pub fn verify(&self) -> io::Result<usize> {
        Ok(tree::live_pages(&self.tree.pager.borrow(), self.root.id, None)?.len())
    }

    /// Hint that the next reads will cover these half-open key ranges.
    /// Equal bounds request a single key. One thread batches missing
    /// pages across requests. The cache may omit or evict pages. Call the
    /// normal read methods to get results and check for I/O errors.
    pub fn prefetch_ranges(&self, ranges: &[(&[u8], &[u8])]) -> io::Result<()> {
        for &(begin, end) in ranges {
            check_range(begin, end)?;
        }
        if !ranges.is_empty()
            && let Some(root) = self.top()?
        {
            self.tree.prefetch_ranges(&root, ranges);
        }
        Ok(())
    }

    pub fn get_ref(&self, key: &[u8]) -> io::Result<Option<Value>> {
        let Some(root) = self.top()? else {
            return Ok(None);
        };
        let p = self.tree.seek(root, key, END)?;
        let i = p.bound(key, false);
        if i < p.len() && p.key(i) == key {
            Ok(Some(Value { leaf: p, slot: i }))
        } else {
            Ok(None)
        }
    }

    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.get_prefix(key, usize::MAX)
    }

    pub fn get_prefix(&self, key: &[u8], max_len: usize) -> io::Result<Option<Vec<u8>>> {
        Ok(self
            .get_ref(key)?
            .map(|v| v[..v.len().min(max_len)].to_vec()))
    }

    pub fn range(
        &self,
        begin: &[u8],
        end: &[u8],
        rows: i32,
        bytes: usize,
    ) -> io::Result<RangeResult> {
        let mut result = RangeResult {
            rows: Vec::new(),
            more: false,
        };
        result.more = self.scan(begin, end, rows, bytes, |k, v| {
            result.rows.push((k.to_vec(), v.to_vec()))
        })?;
        Ok(result)
    }

    /// Visit rows without copying their keys or values.
    pub fn scan(
        &self,
        begin: &[u8],
        end: &[u8],
        rows: i32,
        bytes: usize,
        mut visit: impl FnMut(&[u8], &[u8]),
    ) -> io::Result<bool> {
        let range = self.range_ref(begin, end, rows, bytes)?;
        for (k, v) in range.iter() {
            visit(k, v);
        }
        Ok(range.more)
    }

    /// Pin the matching leaf slices. Negative rows scan backwards.
    /// more is true on hitting either limit, even on the last matching key.
    pub fn range_ref(
        &self,
        begin: &[u8],
        end: &[u8],
        rows: i32,
        bytes: usize,
    ) -> io::Result<RangeView> {
        check_range(begin, end)?;
        if bytes == 0 {
            return Err(invalid("byte limit must be positive"));
        }
        let mut result = RangeView {
            chunks: vec![],
            len: 0,
            reverse: rows < 0,
            more: false,
        };
        if rows != 0
            && begin != end
            && let Some(p) = self.top()?
        {
            let mut scan = Scan {
                tree: &self.tree,
                rows: rows.unsigned_abs() as usize,
                bytes,
                result: &mut result,
            };
            result.more = scan.walk(p, END, Some(begin), Some(end))?;
        }
        Ok(result)
    }
}

/// Rows backed by immutable leaves. No file lock or snapshot is needed to
/// keep these rows alive.
pub struct RangeView {
    chunks: Vec<(Rc<Page>, usize, usize)>,
    len: usize,
    reverse: bool,
    pub more: bool,
}

impl RangeView {
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.chunks.iter().flat_map(move |(p, first, last)| {
            (0..last - first).map(move |n| {
                p.row(if self.reverse {
                    last - 1 - n
                } else {
                    first + n
                })
            })
        })
    }
}

struct Scan<'a> {
    tree: &'a Tree,
    rows: usize,
    bytes: usize,
    result: &'a mut RangeView,
}

impl Scan<'_> {
    fn walk(
        &mut self,
        p: Rc<Page>,
        upper: &[u8],
        begin: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> io::Result<bool> {
        let first = begin.map_or(0, |key| {
            if p.height == 1 {
                p.bound(key, false)
            } else {
                p.route(key)
            }
        });
        let last = end.map_or(p.len(), |key| p.bound(key, false));
        if first >= last {
            return Ok(false);
        }
        if p.height == 1 {
            let reverse = self.result.reverse;
            let bounds = |n| {
                if reverse {
                    (last - n, last)
                } else {
                    (first, first + n)
                }
            };
            let size = |n| {
                let (l, r) = bounds(n);
                p.bytes(l, r)
            };
            let mut n = (last - first).min(self.rows);
            // Include the first row that reaches or crosses the byte limit.
            if size(n) >= self.bytes {
                let mut lo = 1;
                while lo < n {
                    let mid = (lo + n) / 2;
                    if size(mid) >= self.bytes {
                        n = mid;
                    } else {
                        lo = mid + 1;
                    }
                }
            }
            self.rows -= n;
            self.bytes = self.bytes.saturating_sub(size(n));
            let (l, r) = bounds(n);
            self.result.chunks.push((p, l, r));
            self.result.len += n;
            return Ok(self.rows == 0 || self.bytes == 0);
        }
        let mut slots = first..last;
        while let Some(i) = if self.result.reverse {
            slots.next_back()
        } else {
            slots.next()
        } {
            if p.height == 2 && !slots.is_empty() && self.rows > 1 && self.bytes >= 512 {
                // Cap speculative work for wide key intervals with small
                // limits. The row estimate is only a read-ahead hint.
                let max = (slots.len() + 1)
                    .min(self.rows.div_ceil(8) + 1)
                    .min(self.bytes.div_ceil(pager::PAYLOAD_SIZE) + 1);
                self.tree.prefetch(&p, i, self.result.reverse, max);
            }
            let hi = p.upper(i, upper);
            let child = self.tree.child(&p, i, hi)?;
            if self.walk(
                child,
                hi,
                begin.filter(|_| i == first),
                end.filter(|_| i + 1 == last),
            )? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
