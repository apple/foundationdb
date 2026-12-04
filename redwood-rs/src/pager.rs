// SPDX-License-Identifier: Apache-2.0

//! Copy-on-write page store. See docs/pager.md for the on-disk layout and sync order.

use crate::disk::{DEPTH, Disk, Run};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub(crate) const BLOCK: usize = 4096;
pub(crate) const PREFETCH_BLOCKS: usize = 32;
const HEADER: usize = 16;
pub(crate) const PAYLOAD_SIZE: usize = BLOCK - HEADER;
const MAX_SPAN: u64 = 4096;
const START_BITS: u32 = 40;
const MAX_END: u64 = 1 << START_BITS;
const BATCH: usize = 1 << 20;
const MAGIC: &[u8; 8] = b"REDWOODR";
const FORMAT: u32 = 1;

// Linux assigns different flag bits to O_DIRECT on these architectures.
fn direct_flag() -> io::Result<i32> {
    if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        Ok(0x4000)
    } else if cfg!(all(target_os = "linux", target_arch = "aarch64")) {
        Ok(0x10000)
    } else {
        Err(io::Error::new(
            ErrorKind::Unsupported,
            "direct I/O requires x86-64 or AArch64 Linux",
        ))
    }
}

// Metadata always occupies one whole block.
#[repr(C, align(4096))]
struct HeaderBlock([u8; BLOCK]);

// Keep a block-aligned window inside a reusable Vec. No custom allocator or
// raw pointer access is needed. Growth can move the allocation, so preserve
// the existing batch at the new alignment offset before appending.
#[derive(Default)]
struct BlockBuffer {
    data: Vec<u8>,
    skip: usize,
    len: usize,
}

impl BlockBuffer {
    fn bytes(&self) -> &[u8] {
        &self.data[self.skip..self.skip + self.len]
    }

    fn resize(&mut self, len: usize) -> &mut [u8] {
        debug_assert!(len.is_multiple_of(BLOCK));
        if self.skip + len > self.data.len() {
            self.data.resize(len + BLOCK - 1, 0);
            let skip = self.data.as_ptr().align_offset(BLOCK);
            if self.skip != skip {
                self.data.copy_within(self.skip..self.skip + self.len, skip);
                self.skip = skip;
            }
        }
        self.len = len;
        &mut self.data[self.skip..self.skip + len]
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

fn start(id: u64) -> u64 {
    id & (MAX_END - 1)
}

fn span(id: u64) -> u64 {
    id >> START_BITS
}

fn check_id(id: u64, end: u64) -> io::Result<()> {
    if start(id) < 2 || !(1..=MAX_SPAN).contains(&span(id)) || start(id) + span(id) > end {
        return Err(invalid("page ID outside the data area"));
    }
    Ok(())
}

fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

fn crc32c_soft(mut crc: u32, bytes: &[u8]) -> u32 {
    for &b in bytes {
        crc ^= b as u32;
        for _ in 0..8 {
            crc = (crc >> 1) ^ ((crc & 1).wrapping_neg() & 0x82f6_3b78);
        }
    }
    !crc
}

#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
#[cfg_attr(target_arch = "x86_64", target_feature(enable = "sse4.2"))]
#[cfg_attr(target_arch = "aarch64", target_feature(enable = "crc"))]
fn crc32c_fast(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    let (words, tail) = bytes.as_chunks::<8>();
    for word in words {
        let word = u64::from_le_bytes(*word);
        #[cfg(target_arch = "x86_64")]
        let next = std::arch::x86_64::_mm_crc32_u64(crc as u64, word) as u32;
        #[cfg(target_arch = "aarch64")]
        let next = std::arch::aarch64::__crc32cd(crc, word);
        crc = next;
    }
    crc32c_soft(crc, tail)
}

fn crc32c(bytes: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("sse4.2") {
        // SAFETY: The preceding feature check guards the SSE4.2 instructions.
        return unsafe { crc32c_fast(bytes) };
    }
    #[cfg(target_arch = "aarch64")]
    if std::arch::is_aarch64_feature_detected!("crc") {
        // SAFETY: The preceding feature check guards the ARM CRC instructions.
        return unsafe { crc32c_fast(bytes) };
    }
    crc32c_soft(!0, bytes)
}

#[derive(Clone, Copy)]
struct Meta {
    slot: u32,
    version: u64,
    root: u64,
    end: u64,
}

impl Meta {
    fn encode(self) -> HeaderBlock {
        let mut aligned = HeaderBlock([0; BLOCK]);
        let block = &mut aligned.0;
        block[..8].copy_from_slice(MAGIC);
        block[8..12].copy_from_slice(&FORMAT.to_le_bytes());
        block[12..16].copy_from_slice(&self.slot.to_le_bytes());
        block[16..24].copy_from_slice(&self.version.to_le_bytes());
        block[24..32].copy_from_slice(&self.root.to_le_bytes());
        block[32..40].copy_from_slice(&self.end.to_le_bytes());
        let checksum = crc32c(&block[..BLOCK - 4]);
        block[BLOCK - 4..].copy_from_slice(&checksum.to_le_bytes());
        aligned
    }

    fn read(file: &File, slot: u32) -> io::Result<Option<Self>> {
        let mut aligned = HeaderBlock([0; BLOCK]);
        file.read_exact_at(&mut aligned.0, slot as u64 * BLOCK as u64)?;
        let block = &aligned.0;
        if crc32c(&block[..BLOCK - 4]) != u32_at(block, BLOCK - 4) {
            return Ok(None);
        }
        if &block[..8] != MAGIC || u32_at(block, 8) != FORMAT {
            return Err(invalid("unrecognized Redwood Rust format"));
        }
        if slot != u32_at(block, 12) {
            return Err(invalid("misdirected root header"));
        }
        let version = u64_at(block, 16);
        let root = u64_at(block, 24);
        let end = u64_at(block, 32);
        if !(2..=MAX_END).contains(&end) || (version == 0 && (root != 0 || end != 2)) {
            return Err(invalid("invalid root header"));
        }
        if root != 0 {
            check_id(root, end)?;
        }
        Ok(Some(Self {
            slot,
            version,
            root,
            end,
        }))
    }
}

// A crash before the hard link can leave a temporary file, but cannot leave
// a partial database at path. hard_link never replaces a racing creator.
fn create(path: &Path, parent: &Path, mut options: OpenOptions) -> io::Result<File> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let (tmp, file) = loop {
        let serial = NEXT.fetch_add(1, Ordering::Relaxed);
        let tmp = parent.join(format!(".redwood-{}-{serial}.init", std::process::id()));
        if tmp.file_name() == path.file_name() {
            continue;
        }
        match options.create_new(true).open(&tmp) {
            Ok(file) => break (tmp, file),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    };
    let result = (|| {
        file.try_lock()?;
        for slot in 0..2 {
            let meta = Meta {
                slot,
                version: 0,
                root: 0,
                end: 2,
            };
            file.write_all_at(&meta.encode().0, slot as u64 * BLOCK as u64)?;
        }
        file.sync_all()?;
        fs::hard_link(&tmp, path)
    })();
    let cleanup = fs::remove_file(&tmp);
    result?;
    cleanup?;
    Ok(file)
}

// Track contiguous runs in both orders. Address order lets adjacent
// retirements merge. Size order avoids a linear search for a large record.
#[derive(Default)]
struct Free {
    blocks: u64,
    by_start: BTreeMap<u64, u64>,
    by_size: BTreeSet<(u64, u64)>,
}

impl Free {
    fn insert(&mut self, start: u64, len: u64) {
        self.blocks += len;
        self.by_start.insert(start, len);
        self.by_size.insert((len, start));
    }

    fn remove(&mut self, start: u64, len: u64) {
        self.blocks -= len;
        self.by_start.remove(&start);
        self.by_size.remove(&(len, start));
    }

    fn put(&mut self, mut begin: u64, mut end: u64) {
        if let Some((&prev, &len)) = self.by_start.range(..begin).next_back() {
            assert!(prev + len <= begin, "double retire");
            if prev + len == begin {
                self.remove(prev, len);
                begin = prev;
            }
        }
        if let Some((&next, &len)) = self.by_start.range(begin..).next() {
            assert!(end <= next, "double retire");
            if end == next {
                self.remove(next, len);
                end += len;
            }
        }
        self.insert(begin, end - begin);
    }

    // For a stream of ordinary writes, favor runs of at least 32 KiB.
    // Allow shorter fragments to coalesce until free blocks reach 20%
    // of the file. Small files and multi-block records use best fit.
    fn allocate(&mut self, needed: u64, next: u64, end: u64) -> Option<u64> {
        if needed == 1 && (256..MAX_END).contains(&end) {
            if let Some(&len) = self.by_start.get(&next) {
                return Some(self.consume(next, len, 1));
            }
            if self.blocks < end / 5 {
                let &(len, start) = self.by_size.range((8, 0)..).next()?;
                return Some(self.consume(start, len, 1));
            }
        }
        self.take(needed)
    }

    fn take(&mut self, needed: u64) -> Option<u64> {
        let &(len, start) = self.by_size.range((needed, 0)..).next()?;
        Some(self.consume(start, len, needed))
    }

    fn consume(&mut self, start: u64, len: u64, needed: u64) -> u64 {
        self.remove(start, len);
        if len > needed {
            self.insert(start + needed, len - needed);
        }
        start
    }
}

enum State {
    ReadOnly,
    Open,
    Writable,
    Failed,
}

// Immutable data a reader needs. Keep the same descriptor and lock,
// even if the writer closes. All file access uses explicit offsets.
pub(crate) struct ReadSource {
    file: Arc<File>,
    current: Meta,
    direct: bool,
}

impl ReadSource {
    pub fn reader(&self) -> Pager {
        Pager::new(
            self.file.clone(),
            self.current,
            None,
            self.direct,
            State::ReadOnly,
        )
    }
}

pub(crate) struct Pager {
    file: Arc<File>,
    current: Meta,
    backup: Option<Meta>,
    end: u64,
    free: Free,
    // Each entry records the first version that no longer needs these IDs.
    deferred: VecDeque<(u64, Vec<u64>)>,
    retired: Vec<u64>,
    runs: Vec<Run>,
    disk: RefCell<Disk>,
    batch: BlockBuffer,
    read_buf: RefCell<BlockBuffer>,
    state: State,
}

impl Pager {
    pub(crate) fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_flags(path.as_ref(), 0)
    }

    pub(crate) fn open_direct(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_flags(path.as_ref(), direct_flag()?)
    }

    fn open_flags(path: &Path, flags: i32) -> io::Result<Self> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let mut options = OpenOptions::new();
        options.read(true).write(true).custom_flags(flags);
        let file = match options.open(path) {
            Ok(file) => {
                file.try_lock()?;
                file
            }
            Err(e) if e.kind() == ErrorKind::NotFound => create(path, parent, options)?,
            Err(e) => return Err(e),
        };
        let (current, backup) = match (Meta::read(&file, 0)?, Meta::read(&file, 1)?) {
            (Some(a), Some(b)) if a.version >= b.version => (a, Some(b)),
            (Some(a), Some(b)) => (b, Some(a)),
            (Some(a), None) | (None, Some(a)) => (a, None),
            (None, None) => return Err(invalid("both Redwood root headers failed verification")),
        };
        if backup.is_some_and(|prev| {
            prev.end > current.end || (current.version != 0 && prev.version == current.version)
        }) {
            return Err(invalid("inconsistent root headers"));
        }
        if current.end > file.metadata()?.len() / BLOCK as u64 {
            return Err(invalid("truncated Redwood database"));
        }
        // A previous process may have died after publishing a header or
        // linking the file but before syncing it. Finish before reusing pages.
        file.sync_all()?;
        File::open(parent)?.sync_all()?;
        Ok(Self::new(
            Arc::new(file),
            current,
            backup,
            flags != 0,
            State::Open,
        ))
    }

    pub(crate) fn read_source(&self) -> ReadSource {
        ReadSource {
            file: self.file.clone(),
            current: self.current,
            direct: self.direct(),
        }
    }

    fn new(
        file: Arc<File>,
        current: Meta,
        backup: Option<Meta>,
        direct: bool,
        state: State,
    ) -> Self {
        Self {
            file,
            current,
            backup,
            end: current.end,
            free: Free::default(),
            deferred: VecDeque::new(),
            retired: Vec::new(),
            runs: Vec::new(),
            disk: RefCell::new(Disk::new(direct)),
            batch: BlockBuffer::default(),
            read_buf: RefCell::default(),
            state,
        }
    }

    pub(crate) fn block_range(&self, id: u64) -> io::Result<std::ops::Range<u64>> {
        check_id(id, self.end)?;
        Ok(start(id)..start(id) + span(id))
    }

    pub(crate) fn root(&self) -> u64 {
        self.current.root
    }

    pub(crate) fn version(&self) -> u64 {
        self.current.version
    }

    /// Prepare for writes once per open. tree must enumerate every page reachable from
    /// the supplied root, including the root itself.
    pub(crate) fn recover_free(
        &mut self,
        mut tree: impl FnMut(&Self, u64) -> io::Result<Vec<u64>>,
    ) -> io::Result<()> {
        if matches!(self.state, State::Writable) {
            return Ok(());
        }
        if !matches!(self.state, State::Open) {
            return Err(io::Error::other("pager recovery requires reopen"));
        }
        self.state = State::Failed;
        let mut live = Vec::new();
        for header in [Some(self.current), self.backup].into_iter().flatten() {
            if header.root == 0 || (header.slot != self.current.slot && header.root == self.root())
            {
                continue;
            }
            let ids = tree(self, header.root)?;
            if !ids.contains(&header.root) {
                return Err(invalid("tree walk omitted its root"));
            }
            for id in ids {
                check_id(id, header.end)?;
                live.push((start(id), id, header.slot != self.current.slot));
            }
        }
        live.sort_unstable();
        let mut cursor = 2;
        let mut prev = None;
        let mut backup_only = Vec::new();
        for (first, id, backup) in live {
            // Only the same ID used once by each tree can overlap.
            if backup && prev == Some((id, false)) {
                prev = Some((id, true));
                continue;
            }
            if cursor > first {
                return Err(invalid("overlapping data pages"));
            }
            if cursor < first {
                self.free.insert(cursor, first - cursor);
            }
            if backup {
                backup_only.push(id);
            }
            cursor = first + span(id);
            prev = Some((id, backup));
        }
        if cursor < self.end {
            self.free.insert(cursor, self.end - cursor);
        }
        if !backup_only.is_empty() {
            self.deferred.push_back((self.version(), backup_only));
        }
        self.state = State::Writable;
        Ok(())
    }

    pub(crate) fn read(&self, id: u64) -> io::Result<Vec<u8>> {
        check_id(id, self.end)?;
        let pos = start(id) * BLOCK as u64;
        let length = span(id) as usize * BLOCK;
        let mut offset = 0;
        for run in &self.runs {
            if pos >= run.pos && pos + length as u64 <= run.pos + run.len as u64 {
                let begin = offset + (pos - run.pos) as usize;
                let buf = &self.batch.bytes()[begin..begin + length];
                return Ok(Self::payload(id, buf)?.to_vec());
            }
            offset += run.len;
        }
        let mut scratch = self.read_buf.borrow_mut();
        let buf = scratch.resize(length);
        self.file.read_exact_at(buf, pos)?;
        Ok(Self::payload(id, buf)?.to_vec())
    }

    /// Read committed blocks only. Sort in disk order and combine neighbors.
    /// Failure keeps the page out of cache. A required demand read reports
    /// the error. Never serve data from an unverified speculative read.
    pub(crate) fn prefetch(&self, ids: &mut [u64], mut visit: impl FnMut(u64, &[u8])) {
        if !(1..=crate::disk::GROUP_DEPTH).contains(&ids.len()) {
            return;
        }
        ids.sort_unstable_by_key(|&id| start(id));
        let mut runs: Vec<Run> = Vec::new();
        let mut total = 0;
        for &id in ids.iter() {
            if check_id(id, self.end).is_err() {
                return;
            }
            let len = span(id) as usize * BLOCK;
            total += len;
            if total > BATCH {
                return;
            }
            let pos = start(id) * BLOCK as u64;
            if let Some(last) = runs.last_mut()
                && last.pos + last.len as u64 == pos
            {
                last.len += len;
            } else {
                runs.push(Run { pos, len });
            }
        }
        let mut scratch = self.read_buf.borrow_mut();
        let buf = scratch.resize(total);
        if self
            .disk
            .borrow_mut()
            .transfer(&self.file, buf, &runs, false)
            .is_err()
        {
            return;
        }
        let mut offset = 0;
        for &id in ids.iter() {
            let end = offset + span(id) as usize * BLOCK;
            if let Ok(data) = Self::payload(id, &buf[offset..end]) {
                visit(id, data);
            }
            offset = end;
        }
    }

    pub(crate) fn direct(&self) -> bool {
        self.disk.borrow().direct
    }

    pub(crate) fn block_count(id: u64) -> usize {
        span(id) as usize
    }

    fn payload(id: u64, buf: &[u8]) -> io::Result<&[u8]> {
        debug_assert_eq!(buf.len(), span(id) as usize * BLOCK);
        let size = u32_at(buf, 4) as usize;
        if u64_at(buf, 8) != id
            || size > buf.len() - HEADER
            || (size + HEADER).div_ceil(BLOCK) != span(id) as usize
        {
            return Err(invalid("invalid data page ID or length"));
        }
        if crc32c(&buf[4..HEADER + size]) != u32_at(buf, 0) {
            return Err(invalid("data page checksum mismatch"));
        }
        Ok(&buf[HEADER..HEADER + size])
    }

    fn check_writable(&self) -> io::Result<()> {
        if !matches!(self.state, State::Writable) {
            return Err(io::Error::other("pager requires recovery"));
        }
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.batch.len != 0 {
            let buf = self.batch.resize(self.batch.len);
            if let Err(e) = self
                .disk
                .get_mut()
                .transfer(&self.file, buf, &self.runs, true)
            {
                self.state = State::Failed;
                return Err(e);
            }
            self.batch.len = 0;
            self.runs.clear();
        }
        Ok(())
    }

    pub(crate) fn write(&mut self, payload: &[u8]) -> io::Result<u64> {
        self.check_writable()?;
        if payload.len() > BLOCK * MAX_SPAN as usize - HEADER {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "page payload too large",
            ));
        }
        let count = (payload.len() + HEADER).div_ceil(BLOCK) as u64;
        let next = self
            .runs
            .last()
            .map_or(0, |r| (r.pos + r.len as u64) / BLOCK as u64);
        let first = if let Some(block) = self.free.allocate(count, next, self.end) {
            block
        } else {
            if self.end + count > MAX_END {
                return Err(io::Error::other("Redwood file too large"));
            }
            self.end += count;
            self.end - count
        };
        let id = first | (count << START_BITS);
        let pos = first * BLOCK as u64;
        if self.batch.len >= BATCH
            || (first != next && (self.runs.len() >= DEPTH || !self.disk.get_mut().direct))
        {
            self.flush()?;
        }
        let len = count as usize * BLOCK;
        if let Some(last) = self.runs.last_mut()
            && first == next
        {
            last.len += len;
        } else {
            self.runs.push(Run { pos, len });
        }
        let offset = self.batch.len;
        let block = &mut self.batch.resize(offset + count as usize * BLOCK)[offset..];
        block[4..8].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        block[8..HEADER].copy_from_slice(&id.to_le_bytes());
        let end = HEADER + payload.len();
        block[HEADER..end].copy_from_slice(payload);
        block[end..].fill(0);
        let checksum = crc32c(&block[4..end]);
        block[..4].copy_from_slice(&checksum.to_le_bytes());
        Ok(id)
    }

    /// Each displaced page must be retired exactly once. It must be absent
    /// from the new root and all later roots until its ID is allocated again.
    pub(crate) fn retire(&mut self, id: u64) {
        self.retired.push(id);
    }

    pub(crate) fn commit(
        &mut self,
        root: u64,
        version: u64,
        oldest_snapshot: u64,
    ) -> io::Result<()> {
        self.check_writable()?;
        if version <= self.version() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "version must increase",
            ));
        }
        if root != 0 {
            check_id(root, self.end)?;
        }
        let next = Meta {
            slot: 1 - self.current.slot,
            version,
            root,
            end: self.end,
        };

        // Once any write or sync fails, the durable version is unknown.
        // Do not publish in memory or reuse pages until recovery.
        self.state = State::Failed;
        self.flush()?;
        self.file.sync_data()?;
        self.file
            .write_all_at(&next.encode().0, next.slot as u64 * BLOCK as u64)?;
        self.file.sync_data()?;

        let safe = oldest_snapshot.min(self.version());
        self.backup = Some(self.current);
        self.current = next;
        if !self.retired.is_empty() {
            self.deferred
                .push_back((version, std::mem::take(&mut self.retired)));
        }
        while self.deferred.front().is_some_and(|(v, _)| *v <= safe) {
            let (_, ids) = self.deferred.pop_front().unwrap();
            for id in ids {
                self.free.put(start(id), start(id) + span(id));
            }
        }
        self.state = State::Writable;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    struct Db(PathBuf);

    impl Db {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let dir = std::env::temp_dir().join(format!(
                "redwood-pager-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&dir).unwrap();
            Self(dir.join("store"))
        }

        fn open(&self) -> Pager {
            let mut pager = Pager::open(&self.0).unwrap();
            pager.recover_free(|_, root| Ok(vec![root])).unwrap();
            pager
        }
    }

    impl Drop for Db {
        fn drop(&mut self) {
            fs::remove_dir_all(self.0.parent().unwrap()).unwrap();
        }
    }

    fn replace(pager: &mut Pager, data: &[u8], oldest: u64) -> u64 {
        if pager.root() != 0 {
            pager.retire(pager.root());
        }
        let id = pager.write(data).unwrap();
        pager.commit(id, pager.version() + 1, oldest).unwrap();
        id
    }

    #[test]
    fn allocation_favors_long_runs_but_limits_skipped_space() {
        let mut free = Free::default();
        free.put(2, 3);
        free.put(10, 18);
        assert_eq!(free.allocate(1, 0, 400), Some(10));
        for next in 11..18 {
            assert_eq!(free.allocate(1, next, 400), Some(next));
        }
        // Defer the fragment unless the file is small, full or has
        // enough free space to stop growing.
        assert_eq!(free.blocks, 1);
        assert_eq!(free.allocate(1, 18, 400), None);
        assert_eq!(free.allocate(1, 18, 200), Some(2));
        free.put(2, 3);
        assert_eq!(free.allocate(1, 18, MAX_END), Some(2));
        for i in 0..80 {
            free.put(2 + 2 * i, 3 + 2 * i);
        }
        assert_eq!(free.blocks, 80);
        assert_eq!(free.allocate(1, 0, 400), Some(2));
        assert_eq!(free.blocks, 79);
        assert_eq!(free.allocate(1, 0, 400), None);
        free.put(5, 6);
        assert_eq!(free.allocate(3, 0, 400), Some(4));
    }

    #[test]
    fn fragmented_runs_rejoin() {
        let mut free = Free::default();
        free.put(2, 1024);
        let mut held = Vec::new();
        let mut seed = 41u64;
        for _ in 0..5000 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            if !held.is_empty() && seed & 0x80 == 0 {
                let idx = (seed as usize >> 8) % held.len();
                let (begin, end) = held.swap_remove(idx);
                free.put(begin, end);
            } else {
                let needed = (seed >> 8) % 64 + 1;
                if let Some(begin) = free.take(needed) {
                    assert!(begin >= 2 && begin + needed <= 1024);
                    for &(lo, hi) in &held {
                        assert!(begin + needed <= lo || begin >= hi);
                    }
                    held.push((begin, begin + needed));
                }
            }
        }
        for (begin, end) in held {
            free.put(begin, end);
        }
        assert_eq!(free.take(1022), Some(2));
        assert!(free.by_start.is_empty());
        assert!(free.by_size.is_empty());
    }

    #[test]
    fn io_buffers_stay_aligned() {
        let mut batch = BlockBuffer::default();
        for count in 1..=512 {
            let bytes = batch.resize(count * BLOCK);
            assert_eq!(bytes.as_ptr().align_offset(BLOCK), 0);
            bytes[(count - 1) * BLOCK..].fill(count as u8);
        }
        for (i, block) in batch.bytes().as_chunks::<BLOCK>().0.iter().enumerate() {
            assert_eq!(block, &[(i + 1) as u8; BLOCK]);
        }
        let header = Meta {
            slot: 0,
            version: 0,
            root: 0,
            end: 2,
        }
        .encode();
        assert_eq!(header.0.as_ptr().align_offset(BLOCK), 0);
        if direct_flag().is_err() {
            assert_eq!(
                Pager::open_direct("unused").err().unwrap().kind(),
                ErrorKind::Unsupported
            );
        }
    }

    #[test]
    fn crc32c_vectors() {
        assert_eq!(crc32c(b""), 0);
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
        let data: Vec<_> = (0..4096).map(|i| i as u8).collect();
        for offset in 0..8 {
            for end in 4088..4096 {
                let sub = &data[offset..end];
                assert_eq!(crc32c(sub), crc32c_soft(!0, sub));
            }
        }
    }

    #[test]
    fn boundaries_and_lock() {
        let db = Db::new();
        let mut pager = db.open();
        assert_eq!(pager.version(), 0);
        assert_eq!(
            Pager::open(&db.0).err().unwrap().kind(),
            ErrorKind::WouldBlock
        );
        for n in [0, PAYLOAD_SIZE, PAYLOAD_SIZE + 1, BATCH + 1] {
            let data = vec![5; n];
            let id = pager.write(&data).unwrap();
            assert_eq!(span(id) as usize, (n + HEADER).div_ceil(BLOCK));
            assert_eq!(pager.read(id).unwrap(), data);
            if pager.root() != 0 {
                pager.retire(pager.root());
            }
            assert!(pager.commit(id, pager.version(), u64::MAX).is_err());
            pager.commit(id, pager.version() + 1, u64::MAX).unwrap();
            drop(pager);
            pager = db.open();
            assert_eq!(pager.read(pager.root()).unwrap(), data);
        }
    }

    #[test]
    fn snapshot_protects_old_pages() {
        let db = Db::new();
        let mut pager = db.open();
        let old = replace(&mut pager, b"old", 1);
        for _ in 0..6 {
            replace(&mut pager, b"new", 1);
            assert_eq!(pager.read(old).unwrap(), b"old");
        }
        replace(&mut pager, b"released", u64::MAX);
        assert_eq!(replace(&mut pager, b"reused", u64::MAX), old);
    }

    #[test]
    fn repeated_reopen_reuses_space_and_protects_backup() {
        let db = Db::new();
        for n in 1..=16 {
            let mut pager = db.open();
            replace(&mut pager, &[n], u64::MAX);
            assert!(pager.file.metadata().unwrap().len() <= 5 * BLOCK as u64);
        }
        let mut pager = db.open();
        pager.write(b"unpublished").unwrap();
        pager.flush().unwrap();
        pager
            .file
            .write_all_at(&[0], pager.current.slot as u64 * BLOCK as u64)
            .unwrap();
        drop(pager);
        let mut pager = db.open();
        assert_eq!(pager.version(), 15);
        assert_eq!(pager.read(pager.root()).unwrap(), [15]);
        replace(&mut pager, b"repair", u64::MAX);
        drop(pager);
        let pager = db.open();
        assert_eq!(pager.version(), 16);
        assert_eq!(pager.read(pager.root()).unwrap(), b"repair");
    }

    #[test]
    fn torn_header_and_unpublished_tail() {
        let db = Db::new();
        let mut pager = db.open();
        let first = replace(&mut pager, b"first", u64::MAX);
        let next = pager.write(b"unpublished").unwrap();
        pager.flush().unwrap();
        pager.file.sync_data().unwrap();
        let torn = Meta {
            slot: 1 - pager.current.slot,
            version: 2,
            root: next,
            end: pager.end,
        };
        pager
            .file
            .write_all_at(
                &torn.encode().0[..BLOCK / 2],
                torn.slot as u64 * BLOCK as u64,
            )
            .unwrap();
        drop(pager);
        let mut pager = db.open();
        assert_eq!(pager.root(), first);
        assert_eq!(pager.read(first).unwrap(), b"first");
        assert!(pager.read(next).is_err());
        assert_eq!(replace(&mut pager, b"second", u64::MAX), next);
    }

    #[test]
    fn refuse_invalid_files_and_future_format() {
        let db = Db::new();
        for bad in [vec![], vec![0; BLOCK * 2]] {
            fs::write(&db.0, &bad).unwrap();
            assert!(Pager::open(&db.0).is_err());
            assert_eq!(fs::read(&db.0).unwrap(), bad);
        }
        fs::remove_file(&db.0).unwrap();
        let pager = db.open();
        let mut block = pager.current.encode().0;
        block[8] += 1;
        let checksum = crc32c(&block[..BLOCK - 4]);
        block[BLOCK - 4..].copy_from_slice(&checksum.to_le_bytes());
        pager.file.write_all_at(&block, 0).unwrap();
        drop(pager);
        assert!(Pager::open(&db.0).is_err());
    }

    #[test]
    fn reject_misdirected_corrupt_and_truncated_pages() {
        let db = Db::new();
        let mut pager = db.open();
        let a = replace(&mut pager, b"aaaa", u64::MAX);
        let b = replace(&mut pager, b"bbbb", u64::MAX);
        let pos = start(b) * BLOCK as u64;
        pager.file.write_all_at(b"x", pos + HEADER as u64).unwrap();
        assert!(pager.read(b).is_err());
        let mut copy = [0; BLOCK];
        pager
            .file
            .read_exact_at(&mut copy, start(a) * BLOCK as u64)
            .unwrap();
        pager.file.write_all_at(&copy, pos).unwrap();
        assert!(pager.read(b).is_err());
        pager.file.set_len(pos).unwrap();
        drop(pager);
        assert!(Pager::open(&db.0).is_err());
    }

    #[test]
    fn reject_overlapping_or_duplicate_tree_pages() {
        let db = Db::new();
        let mut pager = db.open();
        let root = replace(&mut pager, &[0; BLOCK], u64::MAX);
        drop(pager);
        let other = (start(root) + 1) | (1 << START_BITS);
        for ids in [vec![], vec![root, root], vec![root, other], vec![root, 0]] {
            let mut pager = Pager::open(&db.0).unwrap();
            assert!(pager.recover_free(|_, _| Ok(ids.clone())).is_err());
            assert!(pager.write(b"bad").is_err());
        }
    }

    #[test]
    fn shared_pages_stay_live() {
        let db = Db::new();
        let mut pager = db.open();
        let child = pager.write(b"child").unwrap();
        let first = replace(&mut pager, b"parent", u64::MAX);
        replace(&mut pager, b"another parent", u64::MAX);
        drop(pager);
        let mut pager = Pager::open(&db.0).unwrap();
        pager.recover_free(|_, root| Ok(vec![root, child])).unwrap();
        replace(&mut pager, b"third", u64::MAX);
        assert_eq!(replace(&mut pager, b"fourth", u64::MAX), first);
        assert_eq!(pager.read(child).unwrap(), b"child");
    }

    #[test]
    fn failed_write_requires_reopen() {
        let db = Db::new();
        let mut pager = db.open();
        let old = replace(&mut pager, b"good", u64::MAX);
        let id = pager.write(b"bad").unwrap();
        let locked = std::mem::replace(&mut pager.file, Arc::new(File::open(&db.0).unwrap()));
        assert!(pager.commit(id, 2, u64::MAX).is_err());
        pager.file = locked;
        assert_eq!(pager.read(old).unwrap(), b"good");
        assert!(pager.write(b"retry").is_err());
        assert!(pager.commit(id, 2, u64::MAX).is_err());
        assert!(pager.recover_free(|_, root| Ok(vec![root])).is_err());
        drop(pager);
        let pager = db.open();
        assert_eq!(pager.root(), old);
    }
}
