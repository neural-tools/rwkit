# rwkit

Read and write text, JSON, JSON Lines and YAML with the same API for plain and
compressed files. Compression follows the filename by default.

```python
import rwkit as rw

rw.write_json("config.json.gz", {"language": "de"}, indent=2)
config = rw.read_json("config.json.gz")
```

## Installation

Python 3.12 or newer is required. The base package uses only the standard library.

```sh
uv add rwkit
# Or with pip
pip install rwkit
```

YAML is the only optional dependency. Install it with `uv add 'rwkit[yaml]'`
or `pip install 'rwkit[yaml]'`.

**Zstandard requires Python 3.14+** with the standard-library
`compression.zstd` module. No extra is needed. On Python 3.12 and 3.13, rwkit 3
raises `RuntimeError` for Zstandard requests. If you need Zstandard on those
versions, use `rwkit[zstd]==2.0.0`.

## Text and lines

```python
import rwkit as rw

rw.write_text("message.txt", "Hello")
rw.write_text("message.txt", "!", mode="a")
assert rw.read_text("message.txt") == "Hello!"

rw.write_lines("items.txt.xz", ["one", "", "two"])
rw.write_lines("items.txt.xz", "three", mode="a")
assert rw.read_lines("items.txt.xz") == ["one", "", "two", "three"]
```

- `write_text` adds no newline. `write_lines` adds one LF after each input string.
  A single string counts as one item. Pass strings without line terminators.
- `read_text` normalizes CR, CRLF and LF to LF. `read_lines` removes the terminator
  of each line and preserves blank lines. Empty files produce an empty list.
- All functions default to UTF-8. Pass `encoding="latin-1"`, for example, to
  select a different codec for both reading and writing.

## JSON and YAML

```python
import rwkit as rw

data = {"city": "Zürich", "temperatures": [4, 7, 8]}
rw.write_json("weather.json", data, indent=2, sort_keys=True, ensure_ascii=False)
assert rw.read_json("weather.json") == data

# Requires the yaml extra
rw.write_yaml("weather.yaml.gz", data)
assert rw.read_yaml("weather.yaml.gz") == data
```

JSON output defaults to `indent=None`, `sort_keys=False` and `ensure_ascii=True`.
YAML uses PyYAML's safe loader and dumper. Use portable data types. For example,
a Python tuple is saved as a YAML sequence and read back as a list.

## Streaming and batches

```python
import rwkit as rw

rw.write_jsonl("rows.jsonl.gz", ({"id": i} for i in range(1000)))

for row in rw.iter_jsonl("rows.jsonl.gz"):
    print(row["id"])

for batch in rw.read_jsonl("rows.jsonl.gz", chunk_size=100):
    print(len(batch))
```

| Format | Read into memory | Iterate one item at a time | Write an iterable |
| --- | --- | --- | --- |
| Text lines | `read_lines` | `iter_lines` | `write_lines` |
| JSON Lines | `read_jsonl` | `iter_jsonl` | `write_jsonl` |

Both list readers accept a positive integer `chunk_size` to return an iterator
over lists. The last list may be shorter. When stopping an iterator early,
use `contextlib.closing` with `iter_lines` or `iter_jsonl` for prompt cleanup.

`write_jsonl` accepts a single mapping, string or JSON scalar, or an iterable
of records. Use `[[1, 2]]` to write a single array record. An empty iterable
writes zero records. Both `sort_keys` and `ensure_ascii` work as for JSON.
Blank or malformed records raise `json.JSONDecodeError` with the filename and
one-based record number.

## Writing files

| Mode | Behavior |
| --- | --- |
| `"w"` (default) | Replace the destination only after the new file is complete |
| `"x"` | Create a new file exclusively, raising `FileExistsError` if it exists |
| `"a"` | Append text, lines or JSONL to a plain file or compressed stream |

Use `create_parents=True` to create missing directories. Overwrites stage a
temporary file in the destination directory and use atomic replacement.
This needs directory write access and enough space for the new file.
Existing symlinks are followed. Replacement preserves ordinary permission
bits, but creates a new inode, so hard links still reference the old contents.
New files follow the same permission rules as Python's `open()`, including
the process umask on POSIX. Exclusive creation uses
a hard link and requires filesystem support for it.

Append writes directly and can leave partial results if interrupted.
Line and JSONL appends check for a missing final newline and insert it when
needed. This can require reading the entire compressed stream, so batch
records into one call when possible. Use one writer per destination.

## Compression

The default `compression="infer"` uses the filename suffix, ignoring case.
Unknown suffixes select plain files. Pass `compression=None` to disable inference
or select a format explicitly, even without a matching extension.

```python
import rwkit as rw

rw.write_text("backup", "Hello", compression="tar.gz", compression_level=6)
assert rw.read_text("backup", compression="tar.gz") == "Hello"
```

| Suffix | Compression | Level |
| --- | --- | --- |
| `.gz` | `gzip` | 0–9 |
| `.bz2` | `bz2` | 1–9 |
| `.xz` | `xz` | 0–9 |
| `.zip` | `zip` (DEFLATE) | 0–9 |
| `.tar` | `tar` | No compression |
| `.tar.gz`, `.tgz` | `tar.gz` | 0–9 |
| `.tar.bz2` | `tar.bz2` | 1–9 |
| `.tar.xz` | `tar.xz` | 0–9 |
| `.zst`, `.zstd` | `zstd` (Python 3.14+) | Native Zstandard levels |

Omit `compression_level` for the codec default. TAR and ZIP archives must
contain exactly one file and do not support append. The member created by
rwkit is named `data`. TAR writes buffer the member to determine its size,
spilling to temporary storage above 8 MiB.

## Migrating from 2.x

- Pass optional arguments by keyword. Use `chunk_size` and `compression_level`.
  They replace `chunksize` and `level`, which are no longer accepted.
- Remove `mode` from read calls. Writes accept `"w"`, `"x"` and, where
  supported, `"a"`. Use `compression="tar.gz"` in place of `mode="w:gz"`.
  The `.tgz` extension still selects `tar.gz` automatically.
- Use Python 3.14+ for Zstandard. Remove the `zstd` extra.
- Check code that relied on empty files producing a blank line, trailing
  blank lines disappearing, or the platform's default encoding.
- JSONL treats tuples and other iterables as sequences of records. Wrap an
  array in an outer list to write it as one record.

## Development

Run the base and YAML suites in separate environments. CI tests both on
Python 3.12–3.15 on Linux and Windows. Ruff and ty run in isolated tool environments.

```sh
uv run --isolated --locked python -m unittest discover
uv run --isolated --locked --extra yaml python -m unittest discover
uv sync --locked --all-extras
uvx ruff@0.17.8 check .
uvx ruff@0.17.8 format --check .
uvx ty@1.5.0 check src tests
uvx ty@1.5.0 check src tests --python-version 3.14
uv build
```

The test suite checks peak traced memory for streaming reads, writes and
compressed appends. Run `uv run --locked python -m tests.test_performance`
for a local benchmark of plain and gzip JSONL throughput and memory use.
Timings are informational because hardware and system load vary.

## License

[Apache License 2.0](LICENSE)
