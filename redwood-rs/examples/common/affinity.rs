// SPDX-License-Identifier: Apache-2.0
//! Linux worker affinity, I/O accounting, and synchronization.
use std::sync::{Condvar, Mutex};
use std::time::Duration;
use std::{fs, io, process::Command};

pub fn pin(cpu: usize) -> io::Result<()> {
    let thread = fs::read_link("/proc/thread-self")?;
    let result = Command::new("taskset")
        .args(["-pc", &cpu.to_string()])
        .arg(thread.file_name().unwrap())
        .output()?;
    if !result.status.success() {
        return Err(io::Error::other(
            String::from_utf8_lossy(&result.stderr).to_string(),
        ));
    }
    Ok(())
}

pub fn check_cpu(cpu: usize) -> io::Result<()> {
    let status = fs::read_to_string("/proc/thread-self/status")?;
    let list = status
        .lines()
        .find_map(|l| l.strip_prefix("Cpus_allowed_list:"));
    assert_eq!(list.unwrap().trim(), cpu.to_string());
    Ok(())
}

pub fn reads() -> io::Result<u64> {
    fs::read_to_string("/proc/thread-self/io")?
        .lines()
        .find_map(|l| l.strip_prefix("read_bytes:")?.trim().parse().ok())
        .ok_or_else(|| io::Error::other("missing worker read_bytes"))
}

// A setup failure or missing worker must not leave its peers stuck at a barrier.
#[derive(Default)]
pub struct Ready(Mutex<usize>, Condvar);

impl Ready {
    pub fn wait(&self, target: usize) -> io::Result<()> {
        let mut n = self.0.lock().unwrap();
        *n += 1;
        if *n == target {
            self.1.notify_all();
        } else {
            let (n, _) = self
                .1
                .wait_timeout_while(n, Duration::from_secs(30), |n| *n < target)
                .unwrap();
            if *n < target {
                return Err(io::Error::other("worker barrier timed out"));
            }
        }
        Ok(())
    }
}
