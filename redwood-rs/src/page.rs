// SPDX-License-Identifier: Apache-2.0

//! A node is a sorted sequence of (key, value) or (lower bound, child ID).
//! Store prefix deltas on disk. Decode once into a contiguous, searchable arena.
use crate::{batch::Row, pager::PAYLOAD_SIZE};
use std::io;

pub const MAX_KEY: usize = 65535;
pub const MAX_VALUE: usize = 1 << 20;
pub const END: &[u8] = &[255; 5];
const MAX_DECODED: usize = 2 << 20;
const HEADER: usize = 3;

pub fn corrupt() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Redwood tree page")
}

#[derive(Default)]
pub struct Page {
    pub height: u8,
    offsets: Vec<[u32; 3]>,
    data: Vec<u8>,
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
        self.offsets.len()
    }
    pub fn cost(&self) -> usize {
        self.data.capacity() + 12 * self.offsets.capacity() + std::mem::size_of::<Self>()
    }
    pub fn row(&self, i: usize) -> Row<'_> {
        let [l, m, r] = self.offsets[i];
        (
            &self.data[l as usize..m as usize],
            &self.data[m as usize..r as usize],
        )
    }
    pub fn bytes(&self, first: usize, last: usize) -> usize {
        (self.offsets[last - 1][2] - self.offsets[first][0]) as usize
    }
    pub fn key(&self, i: usize) -> &[u8] {
        self.row(i).0
    }
    pub fn child(&self, i: usize) -> u64 {
        u64::from_le_bytes(self.row(i).1.try_into().unwrap())
    }
    // Find the first key >= the target, or > it when strict is true.
    pub fn bound(&self, key: &[u8], strict: bool) -> usize {
        self.offsets.partition_point(|&[l, m, _]| {
            let k = &self.data[l as usize..m as usize];
            if strict { k <= key } else { k < key }
        })
    }
    pub fn route(&self, key: &[u8]) -> usize {
        self.bound(key, true).saturating_sub(1)
    }

    pub fn decode(mut src: &[u8]) -> io::Result<Self> {
        let height = take(&mut src, 1)?[0];
        let count = short(&mut src)?;
        if !(1..=64).contains(&height) || count == 0 || count > src.len() / 6 {
            return Err(corrupt());
        }
        let mut p = Self {
            height,
            offsets: Vec::with_capacity(count),
            data: Vec::with_capacity(src.len().min(MAX_DECODED)),
        };
        let mut prev = 0..0;
        for i in 0..count {
            let shared = short(&mut src)?;
            let suffix = short(&mut src)?;
            let mut v = short(&mut src)?;
            if v == 65535 {
                v = u32::from_le_bytes(take(&mut src, 4)?.try_into().unwrap()) as usize;
            }
            let k = shared + suffix;
            let l = p.data.len();
            if shared > prev.len()
                || k > MAX_KEY
                || v > MAX_VALUE
                || l + k + v > MAX_DECODED
                || (height > 1 && v != 8)
            {
                return Err(corrupt());
            }
            p.data.extend_from_within(prev.start..prev.start + shared);
            p.data.extend_from_slice(take(&mut src, suffix + v)?);
            prev = l..l + k;
            p.offsets
                .push([l as u32, (l + k) as u32, (l + k + v) as u32]);
            if p.key(i) >= END
                || (i > 0 && p.key(i - 1) >= p.key(i))
                || (height > 1 && p.child(i) == 0)
            {
                return Err(corrupt());
            }
        }
        if !src.is_empty() {
            return Err(corrupt());
        }
        Ok(p)
    }

    /// Pack a prefix of the input. Allow one oversized leaf row or four
    /// oversized child links so a split can keep two links on each side.
    pub fn pack(height: u8, rows: &[Row<'_>], out: &mut Vec<u8>) -> Self {
        let mut size = HEADER;
        let mut decoded = 0;
        let mut prev: &[u8] = &[];
        let mut shared = [0u16; PAYLOAD_SIZE / 6 + 1];
        let mut n = 0;
        for &(k, v) in rows {
            let common = prefix(prev, k);
            let cost = 6 + k.len() - common + v.len() + if v.len() >= 65535 { 4 } else { 0 };
            if n >= (if height == 1 { 1 } else { 4 })
                && (size + cost > PAYLOAD_SIZE || decoded + k.len() + v.len() > MAX_DECODED)
            {
                break;
            }
            shared[n] = common as u16;
            size += cost;
            decoded += k.len() + v.len();
            prev = k;
            n += 1;
        }
        // Balance a small overflow to leave space for subsequent inserts.
        if n >= 4 && n < rows.len() && rows.len() - n < n / 2 {
            n = rows.len().div_ceil(2);
            decoded = rows[..n].iter().map(|(k, v)| k.len() + v.len()).sum();
        }
        out.clear();
        out.reserve(size);
        out.push(height);
        out.extend_from_slice(&(n as u16).to_le_bytes());
        let mut page = Self {
            height,
            offsets: Vec::with_capacity(n),
            data: Vec::with_capacity(decoded),
        };
        for (i, &(k, v)) in rows[..n].iter().enumerate() {
            let l = page.data.len();
            page.data.extend_from_slice(k);
            page.data.extend_from_slice(v);
            page.offsets
                .push([l as u32, (l + k.len()) as u32, page.data.len() as u32]);
            let suffix = &k[shared[i] as usize..];
            out.extend_from_slice(&shared[i].to_le_bytes());
            out.extend_from_slice(&(suffix.len() as u16).to_le_bytes());
            out.extend_from_slice(&(v.len().min(65535) as u16).to_le_bytes());
            if v.len() >= 65535 {
                out.extend_from_slice(&(v.len() as u32).to_le_bytes());
            }
            out.extend_from_slice(suffix);
            out.extend_from_slice(v);
        }
        page
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn deltas_round_trip_and_truncation_fails() {
        let rows: &[Row] = &[
            (b"", b""),
            (b"aaaaaaaaaaaaab", b"1"),
            (b"aaaaaaaaaaaaac", b"2"),
        ];
        let mut bytes = vec![];
        Page::pack(1, rows, &mut bytes);
        let p = Page::decode(&bytes).unwrap();
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(p.row(i), *row);
        }
        assert_eq!(bytes.len(), HEADER + 3 * 6 + 14 + 1 + 2);
        for n in 0..bytes.len() {
            assert!(Page::decode(&bytes[..n]).is_err());
        }
        bytes[3] = 1;
        assert!(Page::decode(&bytes).is_err());
    }
}
