// SPDX-License-Identifier: Apache-2.0

use crate::batch::{Changes, Row};
use crate::page::{END, Page, corrupt};
use crate::pager::{BLOCK, PREFETCH_BLOCKS, Pager};
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::rc::Rc;

// Second-chance eviction. Readers can retain pages after eviction.
struct Cache {
    map: HashMap<u64, (Rc<Page>, Cell<bool>)>,
    clock: VecDeque<u64>,
    used: usize,
    limit: usize,
}

impl Cache {
    fn insert(&mut self, id: u64, page: Rc<Page>) {
        if let Some((old, _)) = self.map.get(&id) {
            self.used -= old.cost();
        } else {
            self.clock.push_back(id);
        }
        self.used += page.cost();
        self.map.insert(id, (page, Cell::new(false)));
        while self.used > self.limit {
            let victim = self.clock.pop_front().unwrap();
            if self.map[&victim].1.replace(false) {
                self.clock.push_back(victim);
            } else {
                self.used -= self.map.remove(&victim).unwrap().0.cost();
            }
        }
    }
}

pub struct Tree {
    pub pager: RefCell<Pager>,
    cache: RefCell<Cache>,
}

// Follow branch links before writes to rebuild allocation state. A full check also
// reads each leaf. Check that each node occupies its assigned key interval.
pub fn live_pages(pager: &Pager, root: u64, full: bool) -> io::Result<Vec<u64>> {
    fn walk(
        pager: &Pager,
        id: u64,
        bounds: Row<'_>,
        height: u8,
        full: bool,
        seen: &mut HashSet<u64>,
    ) -> io::Result<()> {
        if !seen.insert(id) {
            return Err(corrupt());
        }
        if height == 1 && !full {
            return Ok(());
        }
        let p = Page::decode(pager.read(id)?)?;
        if (height != 0 && (p.height != height || p.key(0) != bounds.0))
            || p.key(p.len() - 1) >= bounds.1
        {
            return Err(corrupt());
        }
        if p.height > 1 {
            for i in 0..p.len() {
                let hi = p.upper(i, bounds.1);
                walk(pager, p.child(i), (p.key(i), hi), p.height - 1, full, seen)?;
            }
        }
        Ok(())
    }
    let mut seen = HashSet::new();
    if root != 0 {
        walk(pager, root, (&[], END), 0, full, &mut seen)?;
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
            pager: RefCell::new(pager),
            cache: RefCell::new(Cache {
                map: HashMap::new(),
                clock: VecDeque::new(),
                used: 0,
                limit,
            }),
        }
    }
    pub fn load(&self, id: u64) -> io::Result<Rc<Page>> {
        if let Some((p, bit)) = self.cache.borrow().map.get(&id) {
            bit.set(true);
            return Ok(p.clone());
        }
        let p = Rc::new(Page::decode(self.pager.borrow().read(id)?)?);
        self.cache.borrow_mut().insert(id, p.clone());
        Ok(p)
    }
    pub fn child(&self, p: &Page, i: usize, hi: &[u8]) -> io::Result<Rc<Page>> {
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

    // Only group uncached, physically adjacent leaves within the requested
    // interval. Stop at a gap or cached page. Each block is still validated
    // separately and charged to the regular cache.
    pub fn prefetch(&self, parent: &Page, i: usize, reverse: bool, max: usize) {
        let mut cache = self.cache.borrow_mut();
        // Budget an extra block per leaf for its decoded key index.
        let n = max.min(PREFETCH_BLOCKS).min(cache.limit / (2 * BLOCK));
        if n < 2 {
            return;
        }
        let id = parent.child(i);
        if cache.map.contains_key(&id) {
            return;
        }
        let mut prev = id;
        let mut count = 1;
        for j in 1..n {
            let next = parent.child(if reverse { i - j } else { i + j });
            let adjacent = if reverse {
                Pager::adjacent(next, prev)
            } else {
                Pager::adjacent(prev, next)
            };
            if !adjacent || cache.map.contains_key(&next) {
                break;
            }
            prev = next;
            count += 1;
        }
        if count > 1 {
            self.pager
                .borrow()
                .prefetch(if reverse { prev } else { id }, count, |id, bytes| {
                    if let Ok(page) = Page::decode(bytes.to_vec())
                        && page.height == 1
                        && page.cost() <= cache.limit
                    {
                        cache.insert(id, Rc::new(page));
                    }
                });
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
            self.update(&p, root, END, &c.sets, &c.clears, &mut links)?;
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
        mut sets: &[Row<'_>],
        mut clears: &[Row<'_>],
        out: &mut Vec<Link>,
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
        let mut children = Vec::with_capacity(p.len());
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
            let child = p.child(i);
            if n == 0 && m == 0 {
                children.push(Link {
                    first: lo.to_vec(),
                    id: child.to_le_bytes(),
                });
            } else if n == 0 && clears[0].0 <= lo && clears[0].1 >= hi {
                self.retire_subtree(child, p.height - 1)?;
            } else {
                let next = self.child(p, i, hi)?;
                self.update(&next, child, hi, &sets[..n], &clears[..m], &mut children)?;
            }
            sets = &sets[n..];
        }
        self.branch(p.height, &children, out)
    }
}
