# Run the standalone Rust store

Run these commands from `redwood-rs` on a local Unix filesystem with Rust 1.89 or later. The program needs no FoundationDB server or C++ build. Use a fresh path for the example. The file uses the [Rust pager format](pager.md).

```sh
cargo build --release --offline --bin redwood
dir=$(mktemp -d)
target/release/redwood "$dir/accounts" <<'COMMANDS'
set 01 08
set 02 02
commit
set 01 05
set 02 05
get 01
commit
COMMANDS
printf 'verify\nrange - ffffffffff 10 100\n' | target/release/redwood "$dir/accounts"
```

Alice's key is `01` and Bob's key is `02`. They start with 8 and 2 tokens. The second batch transfers 3 tokens to Bob. Until the second commit, `get 01` still returns `value 08`. After reopening, the second process should print the following lines.

```text
verified 1 1
row 01 05
row 02 05
more false
```

## Commands

The [program](../src/main.rs) reads one command per line from standard input. It opens the specified file or creates it if missing. It holds an exclusive lock until it exits. For interactive use, run `target/release/redwood FILE` and press Ctrl-D to end input.

Keys and values use pairs of hexadecimal digits. Use `-` for empty bytes. The exclusive upper bound of the key space is `ffffffffff`. Limits and versions are decimal. Blank lines have no effect.

| Input | Output and effect |
| --- | --- |
| `set KEY VALUE` | Prints `pending`. Adds a write to the batch. |
| `clear BEGIN END` | Prints `pending`. Removes keys from `BEGIN` inclusive to `END` exclusive at commit. |
| `commit` | Prints `committed VERSION` after both syncs succeed. |
| `get KEY` | Prints `value HEX`, `value -` for an empty value, or `missing`. |
| `range BEGIN END ROWS BYTES` | Prints one `row KEY VALUE` per result in the same half-open interval, then `more true` or `more false`. |
| `verify` | Checks the current tree from disk. Prints `verified VERSION NODE_COUNT`. A new file reports `verified -1 0`. |

A negative row limit reverses the scan. A zero row limit returns no rows. The byte limit must be positive. A whole row can exceed the remaining byte limit. `more true` means the scan reached a limit. It can also occur on the final matching row.

Reads use the latest committed version. End of input discards any pending batch. An invalid command stops the program with an error on standard error and a nonzero exit code. Earlier acknowledged commits remain durable under the [filesystem assumptions](pager.md#filesystem-assumptions). If the program stops during a commit or fails to print its reply, reopen and check the stored version and values.
