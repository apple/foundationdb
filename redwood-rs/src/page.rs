// SPDX-License-Identifier: Apache-2.0

//! A node is a sorted sequence of (key, value) or (lower bound, child ID).
//! Store prefix deltas on disk. Decode once into a contiguous, searchable arena.
use crate::{
    batch::Row,
    pager::{BLOCK, PAYLOAD_SIZE},
};
use std::{io, sync::Arc};

pub const MAX_KEY: usize = 65535;
pub const MAX_VALUE: usize = 1 << 20;
pub const END: &[u8] = &[255; 5];
const MAX_DECODED: usize = 2 << 20;
const HEADER: usize = 3;

pub fn corrupt() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Redwood tree page")
}

// The index is immutable and can be shared by same-size replacements.
// Values stay in the encoded bytes, so there is just one cached copy.
struct Slot {
    key: std::ops::Range<u32>,
    value: std::ops::Range<u32>,
    end: u32, // cumulative decoded key and value bytes through this row
}

struct Index {
    keys: Vec<u8>,
    slots: Vec<Slot>,
}

impl Index {
    fn new(count: usize, keys: usize) -> Self {
        Self {
            keys: Vec::with_capacity(keys),
            slots: Vec::with_capacity(count),
        }
    }
    fn push(&mut self, k: usize, start: usize, v: usize) {
        let m = self.keys.len();
        self.slots.push(Slot {
            key: (m - k) as u32..m as u32,
            value: start as u32..(start + v) as u32,
            end: self.slots.last().map_or(0, |s| s.end) + (k + v) as u32,
        });
    }
    fn key(&self, slot: &Slot) -> &[u8] {
        &self.keys[slot.key.start as usize..slot.key.end as usize]
    }
}

#[derive(Clone)]
pub struct Page {
    pub height: u8,
    index: Arc<Index>,
    pub encoded: Arc<Vec<u8>>,
}

fn prefix(a: &[u8], b: &[u8]) -> usize {
    let len = a.len().min(b.len());
    let mut i = 0;
    while i + 8 <= len {
        let x = u64::from_le_bytes(a[i..i + 8].try_into().unwrap());
        let y = u64::from_le_bytes(b[i..i + 8].try_into().unwrap());
        if x != y {
            return i + ((x ^ y).trailing_zeros() / 8) as usize;
        }
        i += 8;
    }
    while i < len && a[i] == b[i] {
        i += 1;
    }
    i
}

fn take<'a>(src: &mut &'a [u8], len: usize) -> io::Result<&'a [u8]> {
    let (head, rest) = src.split_at_checked(len).ok_or_else(corrupt)?;
    *src = rest;
    Ok(head)
}

fn short(src: &mut &[u8]) -> io::Result<usize> {
    Ok(u16::from_le_bytes(take(src, 2)?.try_into().unwrap()) as usize)
}

impl Page {
    pub fn len(&self) -> usize {
        self.index.slots.len()
    }
    pub fn cost(&self) -> usize {
        self.index.keys.capacity()
            + std::mem::size_of::<Slot>() * self.index.slots.capacity()
            + self.encoded.capacity()
            + size_of::<Vec<u8>>()
            + std::mem::size_of::<Self>()
            + std::mem::size_of::<Index>()
    }
    pub fn row(&self, i: usize) -> Row<'_> {
        let slot = &self.index.slots[i];
        (
            self.index.key(slot),
            &self.encoded[slot.value.start as usize..slot.value.end as usize],
        )
    }
    pub fn bytes(&self, first: usize, last: usize) -> usize {
        let before = if first == 0 {
            0
        } else {
            self.index.slots[first - 1].end
        };
        (self.index.slots[last - 1].end - before) as usize
    }
    pub fn key(&self, i: usize) -> &[u8] {
        self.index.key(&self.index.slots[i])
    }
    // Copy the packed page once. Use the full merge for insertions and
    // changes in length. Never modify a page visible to an older reader.
    pub fn replace(&self, sets: &[Row<'_>]) -> Option<Self> {
        let mut updated = None;
        for &(key, value) in sets {
            let i = self.bound(key, false);
            let slot = self.index.slots.get(i)?;
            if self.index.key(slot) != key || slot.value.len() != value.len() {
                return None;
            }
            let next = updated.get_or_insert_with(|| self.clone());
            Arc::make_mut(&mut next.encoded)[slot.value.start as usize..slot.value.end as usize]
                .copy_from_slice(value);
        }
        updated
    }
    // The last child inherits the next separator from higher in the tree.
    pub fn upper<'a>(&'a self, i: usize, inherited: &'a [u8]) -> &'a [u8] {
        if i + 1 == self.len() {
            inherited
        } else {
            self.key(i + 1)
        }
    }

    pub fn child(&self, i: usize) -> u64 {
        u64::from_le_bytes(self.row(i).1.try_into().unwrap())
    }
    // Find the first key >= the target, or > it when strict is true.
    pub fn bound(&self, key: &[u8], strict: bool) -> usize {
        self.index.slots.partition_point(|slot| {
            let k = self.index.key(slot);
            if strict { k <= key } else { k < key }
        })
    }
    pub fn route(&self, key: &[u8]) -> usize {
        self.bound(key, true).saturating_sub(1)
    }

    pub fn decode(encoded: Vec<u8>) -> io::Result<Self> {
        let mut src = encoded.as_slice();
        let height = take(&mut src, 1)?[0];
        let count = short(&mut src)?;
        if !(1..=64).contains(&height) || count == 0 || count > src.len() / 6 {
            return Err(corrupt());
        }
        let mut index = Index::new(count, 0);
        let mut decoded = 0;
        let mut prev = 0..0;
        for i in 0..count {
            let shared = short(&mut src)?;
            let suffix = short(&mut src)?;
            let mut v = short(&mut src)?;
            if v == 65535 {
                v = u32::from_le_bytes(take(&mut src, 4)?.try_into().unwrap()) as usize;
            }
            let k = shared + suffix;
            let l = index.keys.len();
            if shared > prev.len()
                || k > MAX_KEY
                || v > MAX_VALUE
                || decoded + k + v > MAX_DECODED
                || (height > 1 && v != 8)
            {
                return Err(corrupt());
            }
            decoded += k + v;
            if i == 0 {
                index.keys.reserve((k * count).min(MAX_DECODED));
            }
            index
                .keys
                .extend_from_within(prev.start..prev.start + shared);
            index.keys.extend_from_slice(take(&mut src, suffix)?);
            index.push(k, encoded.len() - src.len(), v);
            let value = take(&mut src, v)?;
            let key = &index.keys[l..];
            if key >= END
                || (i > 0 && &index.keys[prev.clone()] >= key)
                || (height > 1 && value == [0; 8])
            {
                return Err(corrupt());
            }
            prev = l..l + k;
        }
        if !src.is_empty() {
            return Err(corrupt());
        }
        Ok(Self {
            height,
            index: Arc::new(index),
            encoded: Arc::new(encoded),
        })
    }

    /// Pack a prefix of the input. Allow one oversized leaf row or four
    /// oversized child links so a split can keep two links on each side.
    pub fn pack(height: u8, rows: &[Row<'_>]) -> Self {
        let mut size = HEADER;
        let mut decoded = 0;
        let mut prev: &[u8] = &[];
        let mut shared = [0u16; PAYLOAD_SIZE / 6 + 1];
        let mut n = 0;
        let mut key_bytes = 0;
        for &(k, v) in rows {
            let common = prefix(prev, k);
            let cost = 6 + k.len() - common + v.len() + if v.len() >= 65535 { 4 } else { 0 };
            // A long unshared suffix can leave very few links in one
            // block. Grow branches toward 128 links, using at most four
            // blocks. Narrow links still fill one block as before.
            let budget = if height > 1 && n < 128 {
                PAYLOAD_SIZE + 3 * BLOCK
            } else {
                PAYLOAD_SIZE
            };
            if n >= (if height == 1 { 1 } else { 4 })
                && (size + cost > budget || decoded + k.len() + v.len() > MAX_DECODED)
            {
                break;
            }
            shared[n] = common as u16;
            size += cost;
            key_bytes += k.len();
            decoded += k.len() + v.len();
            prev = k;
            n += 1;
        }
        // Balance a small overflow to leave space for subsequent inserts.
        if n >= 4 && n < rows.len() && rows.len() - n < n / 2 {
            n = rows.len().div_ceil(2);
            key_bytes = rows[..n].iter().map(|(k, _)| k.len()).sum();
        }
        let mut out = Vec::with_capacity(size);
        out.push(height);
        out.extend_from_slice(&(n as u16).to_le_bytes());
        let mut index = Index::new(n, key_bytes);
        for (i, &(k, v)) in rows[..n].iter().enumerate() {
            index.keys.extend_from_slice(k);
            let suffix = &k[shared[i] as usize..];
            out.extend_from_slice(&shared[i].to_le_bytes());
            out.extend_from_slice(&(suffix.len() as u16).to_le_bytes());
            out.extend_from_slice(&(v.len().min(65535) as u16).to_le_bytes());
            if v.len() >= 65535 {
                out.extend_from_slice(&(v.len() as u32).to_le_bytes());
            }
            out.extend_from_slice(suffix);
            index.push(k.len(), out.len(), v.len());
            out.extend_from_slice(v);
        }
        Self {
            height,
            index: Arc::new(index),
            encoded: Arc::new(out),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn long_unshared_branch_keys_use_more_blocks() {
        let id = 1u64.to_le_bytes();
        for width in [4, 64, 128] {
            let keys: Vec<_> = (0..512u32)
                .map(|i| {
                    let mut k = vec![0; width];
                    k[..4].copy_from_slice(&i.to_be_bytes());
                    k
                })
                .collect();
            let rows: Vec<Row<'_>> = keys.iter().map(|k| (k.as_slice(), id.as_slice())).collect();
            let branch = Page::pack(2, &rows);
            let leaf = Page::pack(1, &rows);
            assert!(leaf.encoded.len() <= PAYLOAD_SIZE);
            assert!(branch.encoded.len() <= PAYLOAD_SIZE + 3 * BLOCK);
            match width {
                4 => {
                    assert_eq!(branch.len(), leaf.len());
                    assert!(branch.len() > 128);
                }
                64 => assert_eq!(branch.len(), 128),
                128 => assert!(branch.len() < 128 && branch.len() >= 3 * leaf.len()),
                _ => unreachable!(),
            }
            let p = Page::decode(Arc::unwrap_or_clone(branch.encoded)).unwrap();
            for (i, expected) in rows[..p.len()].iter().enumerate() {
                assert_eq!(p.row(i), *expected);
            }
        }
    }

    #[test]
    fn same_size_overwrite_keeps_index_and_old_values() {
        let p = Page::pack(1, &[(b"a", b"one"), (b"ab", b"two")]);
        let q = p.replace(&[(b"a", b"new"), (b"ab", b"new")]).unwrap();
        assert!(Arc::ptr_eq(&p.index, &q.index));
        assert_eq!(p.row(0).1, b"one");
        let decoded = Page::decode(Arc::unwrap_or_clone(q.encoded)).unwrap();
        assert_eq!(decoded.row(0).1, b"new");
        assert_eq!(decoded.row(1).1, b"new");
        assert!(p.replace(&[(b"a", b"new"), (b"ab", b"longer")]).is_none());
        assert!(p.replace(&[(b"aa", b"new")]).is_none());
        assert_eq!(p.row(1).1, b"two");
    }
    #[test]
    fn deltas_round_trip_and_truncation_fails() {
        let rows: &[Row] = &[
            (b"", b""),
            (b"aaaaaaaaaaaaab", b"1"),
            (b"aaaaaaaaaaaaac", b"2"),
        ];
        let mut bytes = Arc::unwrap_or_clone(Page::pack(1, rows).encoded);
        let p = Page::decode(bytes.clone()).unwrap();
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(p.row(i), *row);
        }
        assert_eq!(bytes.len(), HEADER + 3 * 6 + 14 + 1 + 2);
        for n in 0..bytes.len() {
            assert!(Page::decode(bytes[..n].to_vec()).is_err());
        }
        bytes[3] = 1;
        assert!(Page::decode(bytes.clone()).is_err());
    }
}
