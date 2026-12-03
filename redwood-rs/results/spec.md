# C++ specification checks

Reviewed the [storage specification](../docs/cpp-spec.md) and the [worked example](../docs/how-it-works.md) against [FoundationDB revision 25d8e2c](https://github.com/apple/foundationdb/commit/25d8e2c080fd4403e99638bad7ae538f2c0f6023). The GitHub commit API and the local checkout both reported tree `bd2d719e3adc6622069175754887d5358031c521`.

| Check | Result |
| --- | --- |
| Source references | All 122 labels resolved. The 112 distinct line ranges exist across eight source files at the pinned revision. |
| Worked example | All six range cases matched a separate sorted-map calculation, including the `more` flag. |
| Markdown | Both documents rendered with markdown-it-py 4.2.0. All nine tables and both relative links resolved. |
| Diagrams | Rendered all three Mermaid diagrams in headless Chromium with Mermaid 11.12.1 and inspected the labels and arrows. |
| SQLite comparison | Checked against sections 2 to 2.2 of [Write-Ahead Logging](https://www.sqlite.org/wal.html). |

These checks cover the documents. They do not run either engine, inject crashes, establish file compatibility, or measure throughput.

## Repeat the source and example checks

Run from the repository root with Python 3 and the pinned Git revision available.

```sh
python3 - <<'PY'
from pathlib import Path
from subprocess import check_output
import re

rev = "25d8e2c080fd4403e99638bad7ae538f2c0f6023"
origin = f"https://github.com/apple/foundationdb/blob/{rev}/"
ranges = set()
files = {}
for name in ("cpp-spec", "how-it-works"):
    text = Path(f"redwood-rs/docs/{name}.md").read_text()
    refs = re.findall(r"^\[([^]]+)\]: (.+)$", text, re.M)
    assert len(set(k.lower() for k, _ in refs)) == len(refs)
    for label, url in refs:
        assert f"[{label}]" in text.split("\n[" + refs[0][0] + "]: ")[0]
        assert url.startswith(origin)
        path, lo, hi = re.fullmatch(r"(.+)#L(\d+)-L(\d+)", url[len(origin):]).groups()
        if path not in files:
            files[path] = check_output(["git", "show", f"{rev}:{path}"]).splitlines()
        assert 1 <= int(lo) <= int(hi) <= len(files[path])
        ranges.add(url)
    print(name, len(refs), "source references")
print(len(ranges), "distinct ranges in",len(files),"files")

spec = Path("redwood-rs/docs/cpp-spec.md").read_text()
tests = re.findall(r"^\| (-?\d+) \| (\d+) \| ([^|]+) \| (true|false) \|$", spec, re.M)
assert len(tests) == 6
old = {"order/101": "new", "order/102": "new", "order/103": ""}
new = {k: v for k, v in old.items() if not "order/101" <= k < "order/103"}
new["order/102"] = "paid"
for rows, size, expected, flag in tests:
    keys = sorted(new, reverse=int(rows) < 0)[:abs(int(rows))]
    more = False
    total = 0
    actual = []
    for k in keys:
        actual.append(k.split("/")[1])
        total += len(k) + len(new[k])
        more = total >= int(size) or len(actual) == abs(int(rows))
        if more:
            break
    assert (", ".join(actual) or "none") == expected
    assert more == (flag == "true")
print(len(tests), "range examples passed")
PY
```
