"""JSON documents and streaming JSON Lines."""

from __future__ import annotations

import json
from collections.abc import Generator, Iterable, Iterator, Mapping
from pathlib import Path
from typing import Any, overload

from .common import collect, open_file, option
from .io_text import iter_lines, write_lines


def read_json(
    filename: str | Path,
    *,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    mode: str = "r",
) -> Any:
    """Read a single JSON document, including scalar values."""
    with open_file(filename, mode, compression, encoding=encoding, allowed=("r",)) as f:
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
    level: int | None = None,
) -> None:
    """Write one JSON document with a final newline."""
    with open_file(
        filename,
        mode,
        compression,
        option(compression_level, level, "compression_level and level"),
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
    mode: str = "r",
) -> Generator[Any, None, None]:
    """Yield JSON records, reporting the filename and line on malformed input."""
    for number, line in enumerate(
        iter_lines(filename, encoding=encoding, compression=compression, mode=mode), 1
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
    chunksize: None = None,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    mode: str = "r",
) -> list[Any]: ...


@overload
def read_jsonl(
    filename: str | Path,
    *,
    chunk_size: int,
    chunksize: None = None,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    mode: str = "r",
) -> Iterator[list[Any]]: ...


@overload
def read_jsonl(
    filename: str | Path,
    *,
    chunk_size: None = None,
    chunksize: int,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    mode: str = "r",
) -> Iterator[list[Any]]: ...


def read_jsonl(
    filename: str | Path,
    *,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    chunk_size: int | None = None,
    chunksize: int | None = None,
    mode: str = "r",
) -> list[Any] | Iterator[list[Any]]:
    """Return all records or lazily yield batches of up to chunk_size records."""
    records = iter_jsonl(
        filename, encoding=encoding, compression=compression, mode=mode
    )
    return collect(records, chunk_size, chunksize)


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
    level: int | None = None,
) -> None:
    """Write an iterable of records. Wrap a single array in an outer list."""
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
        level=level,
        create_parents=create_parents,
    )
