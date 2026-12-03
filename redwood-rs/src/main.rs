// SPDX-License-Identifier: Apache-2.0

use redwood::Store;
use std::io::{self, BufRead, Write};

const HELP: &str = "Usage: redwood FILE
Commands on stdin:
  set KEY VALUE
  clear BEGIN END
  commit
  get KEY
  range BEGIN END ROWS BYTES
  verify
Use hex for keys and values, - for empty bytes, ffffffffff for the upper bound.
Reads see only committed changes. End of input discards pending changes.";

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn decode(hex: &str) -> io::Result<Vec<u8>> {
    if hex == "-" {
        return Ok(Vec::new());
    }
    if !hex.len().is_multiple_of(2) || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(invalid("expected hex byte pairs or -"));
    }
    Ok((0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect())
}

fn encode(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return "-".into();
    }
    const DIGITS: &[u8] = b"0123456789abcdef";
    let mut hex = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        hex.push(DIGITS[(b >> 4) as usize] as char);
        hex.push(DIGITS[(b & 15) as usize] as char);
    }
    hex
}

fn execute(store: &mut Store, line: &str, out: &mut impl Write) -> io::Result<()> {
    let words: Vec<_> = line.split_ascii_whitespace().take(6).collect();
    match words.as_slice() {
        [] => Ok(()),
        ["set", key, value] => {
            store.set(&decode(key)?, &decode(value)?)?;
            writeln!(out, "pending")
        }
        ["clear", begin, end] => {
            store.clear(&decode(begin)?, &decode(end)?)?;
            writeln!(out, "pending")
        }
        ["commit"] => writeln!(out, "committed {}", store.commit()?),
        ["get", key] => match store.snapshot().get_ref(&decode(key)?)? {
            Some(value) => writeln!(out, "value {}", encode(&value)),
            None => writeln!(out, "missing"),
        },
        ["range", begin, end, rows, bytes] => {
            let rows = rows.parse().map_err(|_| invalid("invalid row limit"))?;
            let bytes = bytes.parse().map_err(|_| invalid("invalid byte limit"))?;
            let view = store
                .snapshot()
                .range_ref(&decode(begin)?, &decode(end)?, rows, bytes)?;
            for (k, v) in view.iter() {
                writeln!(out, "row {} {}", encode(k), encode(v))?;
            }
            writeln!(out, "more {}", view.more)
        }
        ["verify"] => {
            let snapshot = store.snapshot();
            writeln!(
                out,
                "verified {} {}",
                snapshot.version(),
                snapshot.verify()?
            )
        }
        _ => Err(invalid(
            "unknown command or wrong argument count, see --help",
        )),
    }
}

fn run() -> io::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().ok_or_else(|| invalid(HELP))?;
    if args.next().is_some() {
        return Err(invalid(HELP));
    }
    if path == "--help" || path == "-h" {
        println!("{HELP}");
        return Ok(());
    }
    if path.as_encoded_bytes().starts_with(b"-") {
        return Err(invalid(HELP));
    }
    let mut store = Store::open(path)?;
    let mut out = io::BufWriter::new(io::stdout().lock());
    for (i, line) in io::stdin().lock().lines().enumerate() {
        execute(&mut store, &line?, &mut out)
            .map_err(|err| io::Error::new(err.kind(), format!("line {}: {err}", i + 1)))?;
        out.flush()?;
    }
    Ok(())
}

fn main() {
    if let Err(err) = run() {
        eprintln!("{err}");
        std::process::exit(1);
    }
}
