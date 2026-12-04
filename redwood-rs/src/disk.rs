// SPDX-License-Identifier: Apache-2.0

//! Transfer one packed buffer to or from several file offsets. Linux direct
//! I/O can overlap independent requests without creating worker threads.
use std::{fs::File, io, os::unix::fs::FileExt};

pub(crate) const DEPTH: usize = 64;
// A group of independent requests can cover more pages than one scan.
pub(crate) const GROUP_DEPTH: usize = 256;

#[derive(Clone, Copy)]
pub(crate) struct Run {
    pub pos: u64,
    pub len: usize,
}

pub(crate) struct Disk {
    pub direct: bool,
    #[cfg(all(
        target_os = "linux",
        target_arch = "x86_64",
        target_pointer_width = "64"
    ))]
    queue: Option<linux::Queue>,
}

impl Disk {
    pub fn new(direct: bool) -> Self {
        Self {
            direct,
            #[cfg(all(
                target_os = "linux",
                target_arch = "x86_64",
                target_pointer_width = "64"
            ))]
            queue: None,
        }
    }

    pub fn transfer(
        &mut self,
        file: &File,
        buf: &mut [u8],
        runs: &[Run],
        write: bool,
    ) -> io::Result<()> {
        #[cfg(all(
            target_os = "linux",
            target_arch = "x86_64",
            target_pointer_width = "64"
        ))]
        if self.direct && runs.len() > 1 {
            if self.queue.is_none() {
                self.queue = Some(linux::Queue::new()?);
            }
            return self
                .queue
                .as_mut()
                .unwrap()
                .transfer(file, buf, runs, write);
        }
        let mut offset = 0;
        for r in runs {
            let part = &mut buf[offset..offset + r.len];
            if write {
                file.write_all_at(part, r.pos)?;
            } else {
                file.read_exact_at(part, r.pos)?;
            }
            offset += r.len;
        }
        Ok(())
    }
}

#[cfg(all(
    target_os = "linux",
    target_arch = "x86_64",
    target_pointer_width = "64"
))]
mod linux {
    use super::*;
    use std::{ffi::c_long, os::fd::AsRawFd, ptr};

    // Native x86-64 Linux ABI, matching fdbrpc/linux_kaio.h.
    unsafe extern "C" {
        fn syscall(number: c_long, ...) -> c_long;
    }
    const SETUP: c_long = 206;
    const DESTROY: c_long = 207;
    const GETEVENTS: c_long = 208;
    const SUBMIT: c_long = 209;

    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct Request {
        data: u64,
        key: u32,
        rw_flags: u32,
        op: u16,
        priority: i16,
        fd: u32,
        buf: u64,
        len: u64,
        pos: i64,
        reserved: u64,
        flags: u32,
        eventfd: u32,
    }
    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct Event {
        data: u64,
        request: u64,
        result: i64,
        result2: i64,
    }
    const _: () = assert!(size_of::<Request>() == 64 && size_of::<Event>() == 32);

    pub(super) struct Queue(u64);

    impl Queue {
        pub fn new() -> io::Result<Self> {
            let mut id = 0u64;
            // SAFETY: io_setup writes one context handle to the supplied address.
            if unsafe { syscall(SETUP, DEPTH, &mut id as *mut u64) } < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(Self(id))
        }

        pub fn transfer(
            &mut self,
            file: &File,
            buf: &mut [u8],
            runs: &[Run],
            write: bool,
        ) -> io::Result<()> {
            if runs.len() > DEPTH {
                self.batch::<GROUP_DEPTH>(file, buf, runs, write)
            } else {
                self.batch::<DEPTH>(file, buf, runs, write)
            }
        }

        fn batch<const N: usize>(
            &mut self,
            file: &File,
            buf: &mut [u8],
            runs: &[Run],
            write: bool,
        ) -> io::Result<()> {
            assert!(runs.len() <= N);
            let mut requests = [Request::default(); N];
            let mut events = [Event::default(); N];
            let mut ptrs = [ptr::null_mut(); N];
            let mut remaining = buf;
            for (i, r) in runs.iter().enumerate() {
                // split_at_mut checks the lengths and prevents aliasing between
                // kernel requests. Nothing accesses the buffer until completion.
                let (part, rest) = remaining.split_at_mut(r.len);
                remaining = rest;
                requests[i] = Request {
                    data: i as u64,
                    op: u16::from(write),
                    fd: file.as_raw_fd() as u32,
                    buf: part.as_mut_ptr() as u64,
                    len: r.len as u64,
                    pos: r.pos as i64,
                    ..Request::default()
                };
            }
            for (p, r) in ptrs.iter_mut().zip(&mut requests) {
                *p = r;
            }
            // Take ownership for the duration of the syscall loop. On any
            // error or unwind io_destroy waits before the requests or buffer
            // can be dropped. Only a completely drained queue is reusable.
            let mut active = Queue(std::mem::take(&mut self.0));
            if active.0 == 0 {
                active = Queue::new()?;
            }
            let mut done = 0;
            while done < runs.len() {
                // SAFETY: ptrs contains live, writable iocbs for the entire call.
                // Their disjoint buffers stay borrowed until completion or destroy.
                let n =
                    unsafe { syscall(SUBMIT, active.0, runs.len() - done, ptrs[done..].as_ptr()) };
                if n < 0 {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return Err(err);
                }
                if n == 0 {
                    return Err(io::Error::other("empty AIO submission"));
                }
                // The queue guarantees room for DEPTH requests. For a
                // larger group, drain the accepted prefix and resubmit
                // the rest if the kernel returns a short submission.
                let mut left = n as usize;
                while left > 0 {
                    // SAFETY: left <= n <= N. The kernel writes at most
                    // left events. A null timeout waits for completion.
                    let got = unsafe {
                        syscall(
                            GETEVENTS,
                            active.0,
                            left,
                            left,
                            events.as_mut_ptr(),
                            ptr::null::<u8>(),
                        )
                    };
                    if got < 0 {
                        let err = io::Error::last_os_error();
                        if err.kind() == io::ErrorKind::Interrupted {
                            continue;
                        }
                        return Err(err);
                    }
                    for e in &events[..got as usize] {
                        if e.result < 0 {
                            return Err(io::Error::from_raw_os_error(-e.result as i32));
                        }
                        if e.result as usize != runs[e.data as usize].len || e.result2 != 0 {
                            return Err(io::Error::other("short direct I/O"));
                        }
                    }
                    left -= got as usize;
                }
                done += n as usize;
            }
            self.0 = std::mem::take(&mut active.0);
            Ok(())
        }
    }

    impl Drop for Queue {
        fn drop(&mut self) {
            // SAFETY: this object exclusively owns the context. If the kernel
            // cannot confirm teardown, never release possibly active buffers.
            if self.0 != 0 && unsafe { syscall(DESTROY, self.0) } != 0 {
                std::process::abort();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::OpenOptions;
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    use std::os::unix::fs::OpenOptionsExt;

    #[test]
    fn out_of_order_io_and_short_read() -> io::Result<()> {
        const BLOCK: usize = 4096;
        #[repr(align(4096))]
        struct Buffer([u8; BLOCK * 3]);
        let mut buf = Buffer([0; BLOCK * 3]);
        let mut options = OpenOptions::new();
        options.read(true).write(true).create_new(true);
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        options.custom_flags(0x4000);
        let path = std::env::temp_dir().join(format!("redwood-disk-{}", std::process::id()));
        let f = options.open(&path)?;
        std::fs::remove_file(path)?;
        let mut disk = Disk::new(true);
        let at = |block: usize| Run {
            pos: (block * BLOCK) as u64,
            len: BLOCK,
        };
        for (i, p) in buf.0.as_chunks_mut::<BLOCK>().0.iter_mut().enumerate() {
            p.fill(i as u8 + 1);
        }
        disk.transfer(&f, &mut buf.0, &[at(5), at(1), at(3)], true)?;
        // Short read beyond EOF while two other requests can still be active.
        assert!(
            disk.transfer(&f, &mut buf.0, &[at(1), at(6), at(5)], false)
                .is_err()
        );
        buf.0.fill(0);
        disk.transfer(&f, &mut buf.0, &[at(3), at(1), at(5)], false)?;
        assert_eq!(
            buf.0.as_chunks::<BLOCK>().0,
            &[[3; BLOCK], [2; BLOCK], [1; BLOCK]]
        );
        Ok(())
    }
}
