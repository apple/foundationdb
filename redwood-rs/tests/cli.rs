// SPDX-License-Identifier: Apache-2.0

use std::io::{BufRead, BufReader, Write};
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};

struct Db(PathBuf);

impl Db {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("redwood-cli-{}-{name}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }

    fn start(&self) -> Child {
        Command::new(env!("CARGO_BIN_EXE_redwood"))
            .arg(self.0.join("db"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    fn run(&self, input: &str) -> Output {
        let mut child = self.start();
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        child.wait_with_output().unwrap()
    }

    fn check(&self, input: &str, expected: &str) {
        let out = self.run(input);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(out.stdout, expected.as_bytes());
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn kill_after_acknowledged_commit() {
    let db = Db::new("kill");
    let mut child = db.start();
    let mut replies = BufReader::new(child.stdout.take().unwrap()).lines();
    for (command, expected) in [
        ("set 01 08", "pending"),
        ("set 02 02", "pending"),
        ("commit", "committed 0"),
        ("set 01 05", "pending"),
        ("clear 02 03", "pending"),
        ("get 01", "value 08"),
        ("get 02", "value 02"),
    ] {
        writeln!(child.stdin.as_mut().unwrap(), "{command}").unwrap();
        assert_eq!(replies.next().unwrap().unwrap(), expected);
    }
    // Keep stdin open so the child cannot exit normally before the kill.
    child.kill().unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(9));
    db.check(
        "verify\nget 01\nget 02\nset 01 05\nset 02 05\ncommit\n",
        "verified 0 1\nvalue 08\nvalue 02\npending\npending\ncommitted 1\n",
    );
    db.check(
        "verify\nget 01\nget 02\n",
        "verified 1 1\nvalue 05\nvalue 05\n",
    );
}

#[test]
fn binary_ranges_and_eof() {
    let db = Db::new("binary");
    db.check(
        "set - -\nset 00 FF\nset ff 0001\nget 00\ncommit\nrange - ffffffffff -2 100\nclear - ff\n",
        "pending\npending\npending\nmissing\ncommitted 0\nrow ff 0001\nrow 00 ff\nmore true\npending\n",
    );
    db.check(
        "get -\nrange - ff 3 100\nclear - ff\ncommit\nget 00\nget ff\n",
        "value -\nrow - -\nrow 00 ff\nmore false\npending\ncommitted 1\nmissing\nvalue 0001\n",
    );
}

#[test]
fn malformed_command_stops_before_commit() {
    let db = Db::new("invalid");
    for bad in [
        "set 00 F",
        "set 00 +1",
        "set 00 é",
        "clear 02 01",
        "commit extra",
    ] {
        let out = db.run(&format!("set 00 01\n{bad}\ncommit\n"));
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("line 2"));
    }
    db.check("verify\nget 00\n", "verified -1 0\nmissing\n");
}
