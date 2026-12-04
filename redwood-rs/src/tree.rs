// SPDX-License-Identifier: Apache-2.0

use crate::batch::{Changes, Row};
use crate::page::{END, Page, corrupt};
use crate::pager::{BLOCK, PREFETCH_BLOCKS, Pager};
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::rc::Rc;
use std::sync::{Arc, OnceLock};

// Second-chance eviction. Readers can retain pages after eviction.
struct Cache {
    map: HashMap<u64, (Rc<Page>, Cell<bool>)>,
    clock: VecDeque<u64>,
    used: usize,
    limit: usize,
}

impl Cache {
    fn insert(&mut self, id: u64, page: Rc<Page>) {
        self.insert_for(id, page, |_, _| false);
    }

    fn insert_for(&mut self, id: u64, page: Rc<Page>, requested: impl Fn(u64, &Page) -> bool) {
        if let Some((old, _)) = self.map.get(&id) {
            self.used -= old.cost();
        } else {
            self.clock.push_back(id);
        }
        self.used += page.cost();
        self.map.insert(id, (page, Cell::new(false)));
        // Prefer the current read group for two clock passes. If the
        // group itself exceeds the budget, evict normally.
        let mut protected = self.clock.len() * 2;
        while self.used > self.limit {
            let victim = self.clock.pop_front().unwrap();
            protected = protected.saturating_sub(1);
            if self.map[&victim].1.replace(false)
                || (protected > 0 && requested(victim, &self.map[&victim].0))
            {
                self.clock.push_back(victim);
            } else {
                self.used -= self.map.remove(&victim).unwrap().0.cost();
            }
        }
    }
}

// Scoped to one immutable root. The first reader loads small indexes
// during its first query. Local wrappers share the underlying page data.
pub(crate) struct Directory {
    workers: usize,
    budget: usize,
    pages: OnceLock<Vec<(u64, Page)>>,
}

impl Directory {
    pub fn new(workers: usize, budget: usize) -> Self {
        Self {
            workers,
            budget,
            pages: OnceLock::new(),
        }
    }

    fn load(&self, root: &Page, pager: &Pager) -> Vec<(u64, Page)> {
        if root.height < 3 || root.len() > crate::disk::GROUP_DEPTH {
            return Vec::new();
        }
        let mut ids: Vec<_> = (0..root.len()).map(|i| root.child(i)).collect();
        let blocks: usize = ids.iter().map(|&id| Pager::block_count(id)).sum();
        if blocks > (self.budget / (8 * BLOCK)).min(crate::disk::GROUP_DEPTH) {
            return Vec::new();
        }
        let mut pages = Vec::new();
        let mut remaining = self.budget / 3;
        pager.prefetch(&mut ids, |id, bytes| {
            // A missing or corrupt page falls back to a normal read.
            // Every demand read still checks the parent key interval.
            if let Ok(p) = Page::decode(bytes.to_vec())
                && p.height + 1 == root.height
            {
                let cost = p.cost() + size_of::<Page>() * self.workers;
                if cost <= remaining {
                    remaining -= cost;
                    pages.push((id, p));
                }
            }
        });
        pages
    }
}

pub struct Tree {
    pub(crate) directory: Option<Arc<Directory>>,
    pub pager: RefCell<Pager>,
    cache: RefCell<Cache>,
}

// Follow branch links before writes to rebuild allocation state. A full check also
// reads each leaf. Check that each node occupies its assigned key interval.
pub fn live_pages(pager: &Pager, root: u64, recovering: Option<&Tree>) -> io::Result<Vec<u64>> {
    fn walk(
        pager: &Pager,
        id: u64,
        bounds: Row<'_>,
        height: u8,
        recovering: Option<&Tree>,
        seen: &mut HashSet<u64>,
    ) -> io::Result<()> {
        if !seen.insert(id) {
            return Err(corrupt());
        }
        if height == 1 && recovering.is_some() {
            return Ok(());
        }
        let p = match recovering {
            Some(tree) => tree.load_from(id, || pager.read(id))?,
            None => Rc::new(Page::decode(pager.read(id)?)?),
        };
        if (height != 0 && (p.height != height || p.key(0) != bounds.0))
            || p.key(p.len() - 1) >= bounds.1
        {
            return Err(corrupt());
        }
        if p.height > 1 {
            for i in 0..p.len() {
                if p.height > 2
                    && let Some(tree) = recovering
                {
                    tree.prefetch_children(pager, &p, i..p.len());
                }
                let hi = p.upper(i, bounds.1);
                walk(
                    pager,
                    p.child(i),
                    (p.key(i), hi),
                    p.height - 1,
                    recovering,
                    seen,
                )?;
            }
        }
        Ok(())
    }
    let mut seen = HashSet::new();
    if root != 0 {
        walk(pager, root, (&[], END), 0, recovering, &mut seen)?;
    }
    Ok(seen.into_iter().collect())
}

struct Link {
    first: Vec<u8>,
    id: [u8; 8],
}

impl Tree {
    pub fn new(pager: Pager, limit: usize) -> Self {
        Self {
            directory: None,
            pager: RefCell::new(pager),
            cache: RefCell::new(Cache {
                map: HashMap::new(),
                clock: VecDeque::new(),
                used: 0,
                limit,
            }),
        }
    }
    pub fn load_root(&self, id: u64) -> io::Result<Rc<Page>> {
        let Some(d) = &self.directory else {
            return self.load(id);
        };
        let pager = self.pager.borrow();
        let root = Rc::new(Page::decode(pager.read(id)?)?);
        let pages = d.pages.get_or_init(|| d.load(&root, &pager));
        let mut cache = self.cache.borrow_mut();
        debug_assert!(cache.map.is_empty());
        // Install pinned pages outside the eviction clock. Only these
        // immutable readers use this path. Charge the shared storage
        // once across all workers, plus one local wrapper per worker.
        let mut shared = 0;
        for (id, page) in pages {
            shared += page.cost() + size_of::<Page>() * d.workers;
            cache
                .map
                .insert(*id, (Rc::new(page.clone()), Cell::new(false)));
        }
        cache.limit = cache.limit.saturating_sub(shared.div_ceil(d.workers));
        Ok(root)
    }

    pub fn load(&self, id: u64) -> io::Result<Rc<Page>> {
        self.load_from(id, || self.pager.borrow().read(id))
    }
    fn load_from(
        &self,
        id: u64,
        read: impl FnOnce() -> io::Result<Vec<u8>>,
    ) -> io::Result<Rc<Page>> {
        if let Some((p, bit)) = self.cache.borrow().map.get(&id) {
            bit.set(true);
            return Ok(p.clone());
        }
        let p = Rc::new(Page::decode(read()?)?);
        self.cache.borrow_mut().insert(id, p.clone());
        Ok(p)
    }
    pub fn child(&self, p: &Page, i: usize, hi: &[u8]) -> io::Result<Rc<Page>> {
        // A branch fans out to many leaves. Fetch a few sibling branches
        // on a miss to amortize seeks as a cold tree fills its cache.
        if p.height > 2 && !self.cache.borrow().map.contains_key(&p.child(i)) {
            self.prefetch_children(&self.pager.borrow(), p, i..p.len().min(i + 8));
        }
        let next = self.load(p.child(i))?;
        if next.height != p.height - 1 || next.key(0) != p.key(i) || next.key(next.len() - 1) >= hi
        {
            return Err(corrupt());
        }
        Ok(next)
    }

    // Borrow the upper bound from the branch that owns the separator.
    // Child validation requires the height to decrease at every hop.
    pub fn seek(&self, p: Rc<Page>, key: &[u8], upper: &[u8]) -> io::Result<Rc<Page>> {
        if p.height == 1 {
            return Ok(p);
        }
        let i = p.route(key);
        let hi = p.upper(i, upper);
        self.seek(self.child(&p, i, hi)?, key, hi)
    }

    // The caller supplies child indices in demand order. Request only
    // missing pages and leave room for their decoded keys and new nodes.
    fn prefetch_children(
        &self,
        pager: &Pager,
        parent: &Page,
        indices: impl Iterator<Item = usize>,
    ) {
        self.prefetch_ids(pager, parent.height - 1, indices.map(|i| parent.child(i)));
    }

    fn prefetch_ids(&self, pager: &Pager, height: u8, pages: impl Iterator<Item = u64>) {
        let mut cache = self.cache.borrow_mut();
        let mut blocks = (cache.limit / (4 * BLOCK)).min(256);
        let mut ids = [0; crate::disk::DEPTH];
        let mut count = 0;
        for id in pages {
            if cache.map.contains_key(&id) {
                if count == 0 {
                    return;
                }
                continue;
            }
            let n = Pager::block_count(id);
            if n > blocks {
                break;
            }
            blocks -= n;
            ids[count] = id;
            count += 1;
            if count == ids.len() {
                break;
            }
        }
        if count >= 2 {
            pager.prefetch(&mut ids[..count], |id, bytes| {
                if let Ok(page) = Page::decode(bytes.to_vec())
                    && page.height == height
                    && page.cost() <= cache.limit
                {
                    cache.insert(id, Rc::new(page));
                }
            });
        }
    }

    pub fn prefetch(&self, parent: &Page, i: usize, reverse: bool, max: usize) {
        self.prefetch_children(
            &self.pager.borrow(),
            parent,
            (0..max.min(PREFETCH_BLOCKS)).map(|j| if reverse { i - j } else { i + j }),
        );
    }

    // Visit one level at a time. Merge the requests for a shared child,
    // but keep their separate key bounds when descending into that page.
    // Bound both the number of links and the bytes of speculative I/O.
    pub fn prefetch_ranges(&self, root: &Page, ranges: &[Row<'_>]) {
        let budget = self.cache.borrow().limit;
        let limit = (budget / (2 * BLOCK)).min(crate::disk::GROUP_DEPTH);
        if root.height == 1 || limit < 2 {
            return;
        }
        fn collect<'a>(p: &Page, range: Row<'a>, out: &mut Vec<(u64, Row<'a>)>, limit: usize) {
            let (begin, end) = range;
            let first = p.route(begin);
            let last = if begin == end {
                first + 1
            } else {
                p.bound(end, false)
            };
            for i in (first..last).take(limit - out.len()) {
                out.push((p.child(i), range));
            }
        }
        // A small directory of leaf links is useful across many groups.
        // Read it together on the first large batch. Limit the encoded
        // size to one eighth of the cache to leave room for decoded keys.
        if root.height == 3
            && ranges.len() >= root.len()
            && root.len() <= crate::disk::DEPTH
            && (0..root.len())
                .map(|i| Pager::block_count(root.child(i)))
                .sum::<usize>()
                <= limit / 4
        {
            self.prefetch_children(&self.pager.borrow(), root, 0..root.len());
        }
        let mut requests = Vec::new();
        for &range in ranges.iter().take(limit) {
            collect(root, range, &mut requests, limit);
        }
        let mut seen = HashSet::new();
        for height in (1..root.height).rev() {
            let mut missing = Vec::new();
            let mut blocks = limit;
            {
                let cache = self.cache.borrow();
                for &(id, _) in &requests {
                    if !seen.insert(id) {
                        continue;
                    }
                    if let Some((_, bit)) = cache.map.get(&id) {
                        bit.set(true);
                    } else if Pager::block_count(id) <= blocks {
                        blocks -= Pager::block_count(id);
                        missing.push(id);
                    }
                }
            }
            // Sort all the missing pages together so adjacent blocks
            // from different queries can share a single read.
            if !missing.is_empty() {
                self.pager.borrow().prefetch(&mut missing, |id, bytes| {
                    if let Ok(p) = Page::decode(bytes.to_vec())
                        && p.height == height
                        && p.cost() <= budget
                    {
                        self.cache
                            .borrow_mut()
                            .insert_for(id, Rc::new(p), |k, p| p.height > 1 || seen.contains(&k));
                    }
                });
            }
            if height == 1 {
                break;
            }
            let mut next = Vec::new();
            for (id, range) in requests {
                // Never force a read of an evicted or damaged speculative
                // page. The regular walk still checks inherited bounds.
                if let Some((p, _)) = self.cache.borrow().map.get(&id)
                    && p.height == height
                {
                    collect(p, range, &mut next, limit);
                }
            }
            requests = next;
        }
    }

    pub fn apply(&self, root: u64, c: Changes<'_>) -> io::Result<u64> {
        if c.sets.is_empty() && c.clears.is_empty() {
            return Ok(root);
        }
        let mut links = Vec::new();
        let mut height = 1;
        if root == 0 {
            self.pack(1, &c.sets, &mut links)?;
        } else {
            let p = self.load(root)?;
            height = p.height;
            self.update(
                &p,
                root,
                END,
                (&c.sets, &c.clears),
                &mut links,
                &mut VecDeque::new(),
            )?;
        }
        while links.len() > 1 {
            height += 1;
            if height > 64 {
                return Err(io::Error::other("tree too deep"));
            }
            let mut parents = vec![];
            self.branch(height, &links, &mut parents)?;
            links = parents;
        }
        let Some(top) = links.first() else {
            return Ok(0);
        };
        let mut id = u64::from_le_bytes(top.id);
        // A large clear may leave only one path through the top levels.
        while height > 1 {
            let p = self.load(id)?;
            if p.len() != 1 {
                break;
            }
            self.pager.borrow_mut().retire(id);
            id = p.child(0);
            height -= 1;
        }
        Ok(id)
    }
    fn write(&self, p: Page, out: &mut Vec<Link>) -> io::Result<()> {
        let id = self.pager.borrow_mut().write(&p.encoded)?;
        out.push(Link {
            first: p.key(0).to_vec(),
            id: id.to_le_bytes(),
        });
        self.cache.borrow_mut().insert(id, Rc::new(p));
        Ok(())
    }

    fn pack(&self, height: u8, mut rows: &[Row<'_>], out: &mut Vec<Link>) -> io::Result<()> {
        while !rows.is_empty() {
            let p = Page::pack(height, rows);
            rows = &rows[p.len()..];
            self.write(p, out)?;
        }
        Ok(())
    }

    fn branch(&self, height: u8, links: &[Link], out: &mut Vec<Link>) -> io::Result<()> {
        let rows: Vec<_> = links
            .iter()
            .map(|l| (l.first.as_slice(), l.id.as_slice()))
            .collect();
        self.pack(height, &rows, out)
    }

    fn retire_subtree(&self, id: u64, height: u8) -> io::Result<()> {
        if height > 1 {
            let p = self.load(id)?;
            if p.height != height {
                return Err(corrupt());
            }
            for i in 0..p.len() {
                self.retire_subtree(p.child(i), height - 1)?;
            }
        }
        self.pager.borrow_mut().retire(id);
        Ok(())
    }

    // Each call replaces one node with zero or more nodes at the same height.
    // A clear can cross many child intervals. A set belongs to exactly one.
    fn update(
        &self,
        p: &Page,
        id: u64,
        upper: &[u8],
        (mut sets, mut clears): (&[Row<'_>], &[Row<'_>]),
        out: &mut Vec<Link>,
        pending: &mut VecDeque<u64>,
    ) -> io::Result<()> {
        self.pager.borrow_mut().retire(id);
        if p.height == 1 {
            if clears.is_empty()
                && let Some(updated) = p.replace(sets)
            {
                return self.write(updated, out);
            }
            let mut rows = Vec::with_capacity(p.len() + sets.len());
            for i in 0..p.len() {
                let row = p.row(i);
                while !sets.is_empty() && sets[0].0 < row.0 {
                    rows.push(sets[0]);
                    sets = &sets[1..];
                }
                if !sets.is_empty() && sets[0].0 == row.0 {
                    continue;
                }
                while !clears.is_empty() && clears[0].1 <= row.0 {
                    clears = &clears[1..];
                }
                if clears.is_empty() || clears[0].0 > row.0 {
                    rows.push(row);
                }
            }
            rows.extend_from_slice(sets);
            return self.pack(1, &rows, out);
        }
        let plan = plan(p, upper, sets, clears);
        let mut children = Vec::with_capacity(plan.len());
        for (i, action) in plan.iter().enumerate() {
            let child = p.child(i);
            match action {
                Action::Keep => children.push(Link {
                    first: p.key(i).to_vec(),
                    id: child.to_le_bytes(),
                }),
                Action::Remove => self.retire_subtree(child, p.height - 1)?,
                Action::Modify(sets, clears) => {
                    if p.height == 3 && pending.is_empty() {
                        self.look_ahead(p, upper, &plan, i, pending)?;
                    } else if p.height == 2 {
                        let pager = self.pager.borrow();
                        if pending.is_empty() {
                            self.prefetch_children(&pager, p, modified(&plan, i));
                        } else {
                            self.prefetch_ids(&pager, 1, pending.iter().copied());
                            debug_assert_eq!(pending.front(), Some(&child));
                            pending.pop_front();
                        }
                    }
                    let hi = p.upper(i, upper);
                    let next = self.child(p, i, hi)?;
                    self.update(&next, child, hi, (sets, clears), &mut children, pending)?;
                }
            }
        }
        self.branch(p.height, &children, out)
    }

    // Sparse updates can touch few leaves under each branch. Collect an
    // ordered window of modified leaf IDs across branch boundaries. Only
    // the IDs live outside the cache. Stop at a parent boundary so the
    // next window starts with a complete branch.
    fn look_ahead(
        &self,
        p: &Page,
        upper: &[u8],
        actions: &[Action<'_>],
        i: usize,
        pending: &mut VecDeque<u64>,
    ) -> io::Result<()> {
        let limit = self.cache.borrow().limit;
        if limit < 16 * BLOCK || !self.pager.borrow().direct() {
            return Ok(());
        }
        let mut budget = limit / 8;
        self.prefetch_children(&self.pager.borrow(), p, modified(actions, i).take(16));
        for j in modified(actions, i).take(16) {
            let Action::Modify(sets, clears) = actions[j] else {
                unreachable!()
            };
            let hi = p.upper(j, upper);
            let branch = self.child(p, j, hi)?;
            let leaves = plan(&branch, hi, sets, clears);
            pending.extend(modified(&leaves, 0).map(|k| branch.child(k)));
            budget = budget.saturating_sub(branch.cost());
            if budget == 0 || pending.len() >= crate::disk::DEPTH * 2 {
                break;
            }
        }
        Ok(())
    }
}

enum Action<'a> {
    Keep,
    Remove,
    Modify(&'a [Row<'a>], &'a [Row<'a>]),
}

fn modified<'a>(plan: &'a [Action<'a>], start: usize) -> impl Iterator<Item = usize> + 'a {
    (start..plan.len()).filter(|&j| matches!(plan[j], Action::Modify(..)))
}

// A clear can span several children. Each set belongs to one child.
fn plan<'a>(
    p: &Page,
    upper: &[u8],
    mut sets: &'a [Row<'a>],
    mut clears: &'a [Row<'a>],
) -> Vec<Action<'a>> {
    let mut plan = Vec::with_capacity(p.len());
    for i in 0..p.len() {
        let lo = p.key(i);
        let hi = p.upper(i, upper);
        let n = if sets.first().is_some_and(|s| s.0 < hi) {
            sets.partition_point(|s| s.0 < hi)
        } else {
            0
        };
        while !clears.is_empty() && clears[0].1 <= lo {
            clears = &clears[1..];
        }
        let m = clears.partition_point(|c| c.0 < hi);
        plan.push(if n == 0 && m == 0 {
            Action::Keep
        } else if n == 0 && clears[0].0 <= lo && clears[0].1 >= hi {
            Action::Remove
        } else {
            Action::Modify(&sets[..n], &clears[..m])
        });
        sets = &sets[n..];
    }
    plan
}
