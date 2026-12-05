// SPDX-License-Identifier: Apache-2.0

//! Convert ordered mutations to disjoint clears and a sorted list of surviving sets.
use std::collections::BinaryHeap;

pub type Row<'a> = (&'a [u8], &'a [u8]);

#[derive(Default)]
pub struct Batch {
    arena: Vec<u8>,
    sets: Vec<(usize, usize, usize)>,
    clears: Vec<(Vec<u8>, Vec<u8>, usize)>,
}

pub struct Changes<'a> {
    pub sets: Vec<Row<'a>>,
    pub clears: Vec<Row<'a>>,
}

impl Batch {
    pub fn set(&mut self, key: &[u8], value: &[u8]) {
        let start = self.arena.len();
        self.arena.extend_from_slice(key);
        self.arena.extend_from_slice(value);
        self.sets.push((start, start + key.len(), self.arena.len()));
    }

    pub fn clear(&mut self, begin: &[u8], end: &[u8]) {
        if begin < end {
            // This clear supersedes exactly those sets whose index is below the count.
            self.clears
                .push((begin.to_vec(), end.to_vec(), self.sets.len()));
        }
    }

    pub fn is_empty(&self) -> bool {
        self.clears.is_empty() && self.sets.is_empty()
    }

    pub fn reset(&mut self) {
        self.sets.clear();
        self.arena.clear();
        self.clears.clear();
    }

    pub fn normalize(&mut self) -> Changes<'_> {
        let key = |i: usize| {
            let (start, mid, _) = self.sets[i];
            &self.arena[start..mid]
        };
        let mut order: Vec<_> = (0..self.sets.len()).collect();
        order.sort_unstable_by(|&i, &j| key(i).cmp(key(j)).then(j.cmp(&i)));
        order.dedup_by(|i, j| key(*i) == key(*j));

        self.clears.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut clears: Vec<Row<'_>> = Vec::new();
        for (begin, end, _) in &self.clears {
            if let Some(last) = clears.last_mut()
                && begin.as_slice() <= last.1
            {
                last.1 = last.1.max(end.as_slice());
                continue;
            }
            clears.push((begin, end));
        }

        // Visit sets in key order. Only the latest covering clear can erase a set.
        // Discard expired intervals when they reach the top of the heap.
        let mut active = BinaryHeap::new();
        let mut pending = self.clears.iter().peekable();
        let mut sets = Vec::with_capacity(order.len());
        for i in order {
            let k = key(i);
            while let Some((_, end, count)) = pending.next_if(|c| c.0.as_slice() <= k) {
                active.push((*count, end.as_slice()));
            }
            while active.peek().is_some_and(|&(_, end)| end <= k) {
                active.pop();
            }
            if active.peek().is_none_or(|&(count, _)| count <= i) {
                let (_, mid, end) = self.sets[i];
                sets.push((k, &self.arena[mid..end]));
            }
        }
        Changes { sets, clears }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_clears_and_boundary_sets() {
        let mut b = Batch::default();
        b.set(b"", b"");
        b.set(b"b", b"old");
        b.set(b"c", b"old");
        b.clear(b"a", b"z");
        b.set(b"b", b"new");
        b.set(b"c", b"new");
        b.clear(b"b", b"c");
        b.clear(b"z", b"zz");
        b.set(b"z", b"");
        b.set(b"z", b"last");
        let changes = b.normalize();
        let expected: &[Row] = &[(b"", b""), (b"c", b"new"), (b"z", b"last")];
        assert_eq!(changes.sets, expected);
        assert_eq!(changes.clears, [(b"a".as_slice(), b"zz".as_slice())]);
        b.reset();
        assert!(b.normalize().sets.is_empty());
    }

    #[test]
    fn exhaustive_short_batches() {
        // Four sets, six half-open clears. Compare all 100,000 five-step
        // histories to direct execution over a small populated key space.
        for mut n in 0..100_000 {
            let mut b = Batch::default();
            let mut expected = [Some(9u8); 4];
            for step in 0..5 {
                let op = n % 10;
                n /= 10;
                if op < 4 {
                    b.set(&[op as u8], &[step]);
                    expected[op] = Some(step);
                } else {
                    let (l, r) = [(0, 1), (0, 3), (1, 2), (1, 4), (2, 3), (3, 4)][op - 4];
                    b.clear(&[l as u8], &[r as u8]);
                    expected[l..r].fill(None);
                }
            }
            let changes = b.normalize();
            let mut actual = [Some(9u8); 4];
            for (l, r) in changes.clears {
                actual[l[0] as usize..r[0] as usize].fill(None);
            }
            for (k, v) in changes.sets {
                actual[k[0] as usize] = Some(v[0]);
            }
            assert_eq!(actual, expected);
        }
    }
}
