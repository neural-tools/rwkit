"""JSON documents and streaming JSON Lines."""

from __future__ import annotations

import json
from collections.abc import Generator, Iterable, Iterator, Mapping
from pathlib import Path
from typing import Any, overload

from .common import collect, open_file
from .io_text import iter_lines, write_lines


def read_json(
    filename: str | Path,
    *,
    encoding: str = "utf-8",
    compression: str | None = "infer",
) -> Any:
    """Read a single JSON document, including scalar values.

    Use encoding to override UTF-8. Compression follows the filename suffix.
    Pass compression=None for plain files or a format name to override it.
    """
    with open_file(filename, "r", compression, encoding=encoding) as f:
        return json.load(f)


def write_json(
    filename: str | Path,
    data: Any,
    *,
    mode: str = "w",
    encoding: str = "utf-8",
    compression: str | None = "infer",
    compression_level: int | None = None,
    create_parents: bool = False,
    indent: int | str | None = None,
    ensure_ascii: bool = True,
    sort_keys: bool = False,
) -> None:
    """Write one JSON document with a final newline.

    Use encoding to override UTF-8. Compression follows the filename suffix.
    Pass compression=None for plain files or a format name to override it.
    Mode "w" replaces atomically and "x" creates exclusively.
    indent, ensure_ascii and sort_keys follow json.dump.
    Set create_parents=True to create missing directories. Omit
    compression_level to use the default for the selected codec.
    """
    with open_file(
        filename,
        mode,
        compression,
        compression_level,
        encoding=encoding,
        create_parents=create_parents,
        allowed=("w", "x"),
    ) as f:
        json.dump(
            data, f, indent=indent, ensure_ascii=ensure_ascii, sort_keys=sort_keys
        )
        f.write("\n")


def iter_jsonl(
    filename: str | Path,
    *,
    encoding: str = "utf-8",
    compression: str | None = "infer",
) -> Generator[Any, None, None]:
    """Yield one JSON value per line. Blank lines are invalid records.

    Use encoding to override UTF-8. Compression follows the filename suffix.
    Pass compression=None for plain files or a format name to override it.
    JSONDecodeError identifies the filename and one-based record number.
    Close the generator when stopping early to release the file promptly.
    """
    for number, line in enumerate(
        iter_lines(filename, encoding=encoding, compression=compression), 1
    ):
        try:
            record = json.loads(line)
        except json.JSONDecodeError as exc:
            raise json.JSONDecodeError(
                f"{filename}, record {number}: {exc.msg}", line, exc.pos
            ) from exc
        yield record


@overload
def read_jsonl(
    filename: str | Path,
    *,
    chunk_size: None = None,
    encoding: str = "utf-8",
    compression: str | None = "infer",
) -> list[Any]: ...


@overload
def read_jsonl(
    filename: str | Path,
    *,
    chunk_size: int,
    encoding: str = "utf-8",
    compression: str | None = "infer",
) -> Iterator[list[Any]]: ...


def read_jsonl(
    filename: str | Path,
    *,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    chunk_size: int | None = None,
) -> list[Any] | Iterator[list[Any]]:
    """Return all records or lazily yield lists of up to chunk_size records.

    Use encoding to override UTF-8. Compression follows the filename suffix.
    Pass compression=None for plain files or a format name to override it.
    chunk_size must be a positive integer when provided.
    JSONDecodeError identifies the filename and one-based record number.
    """
    records = iter_jsonl(filename, encoding=encoding, compression=compression)
    return collect(records, chunk_size)


def write_jsonl(
    filename: str | Path,
    data: Any,
    *,
    mode: str = "w",
    encoding: str = "utf-8",
    compression: str | None = "infer",
    compression_level: int | None = None,
    create_parents: bool = False,
    ensure_ascii: bool = True,
    sort_keys: bool = False,
) -> None:
    """Stream JSON records. Wrap a single array in an outer list.

    Use encoding to override UTF-8. Compression follows the filename suffix.
    Pass compression=None for plain files or a format name to override it.
    Mode "w" replaces atomically and "x" creates exclusively.
    Mode "a" appends directly outside TAR and ZIP archives.
    Appending inserts a missing record separator when needed.
    A mapping, string or scalar is one record. Other iterables supply records.
    Set create_parents=True to create missing directories. Omit
    compression_level to use the default for the selected codec.
    """
    if isinstance(data, (str, bytes, Mapping)) or not isinstance(data, Iterable):
        data = (data,)
    lines = (
        json.dumps(item, ensure_ascii=ensure_ascii, sort_keys=sort_keys)
        for item in data
    )
    write_lines(
        filename,
        lines,
        mode=mode,
        encoding=encoding,
        compression=compression,
        compression_level=compression_level,
        create_parents=create_parents,
    )
