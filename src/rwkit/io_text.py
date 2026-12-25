"""Read and write text and newline-delimited records."""

from __future__ import annotations

from collections.abc import Generator, Iterable, Iterator
from itertools import chain
from pathlib import Path
from typing import overload

from .common import collect, open_file, option


def read_text(
    filename: str | Path,
    *,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    mode: str = "r",
) -> str:
    """Read the entire file with universal newline handling."""
    with open_file(filename, mode, compression, encoding=encoding, allowed=("r",)) as f:
        return f.read()


def iter_lines(
    filename: str | Path,
    *,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    mode: str = "r",
) -> Generator[str, None, None]:
    """Yield one line at a time, removing only its terminating newline."""
    with open_file(filename, mode, compression, encoding=encoding, allowed=("r",)) as f:
        for line in f:
            yield line.removesuffix("\n")


@overload
def read_lines(
    filename: str | Path,
    *,
    chunk_size: None = None,
    chunksize: None = None,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    mode: str = "r",
) -> list[str]: ...


@overload
def read_lines(
    filename: str | Path,
    *,
    chunk_size: int,
    chunksize: None = None,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    mode: str = "r",
) -> Iterator[list[str]]: ...


@overload
def read_lines(
    filename: str | Path,
    *,
    chunk_size: None = None,
    chunksize: int,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    mode: str = "r",
) -> Iterator[list[str]]: ...


def read_lines(
    filename: str | Path,
    *,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    chunk_size: int | None = None,
    chunksize: int | None = None,
    mode: str = "r",
) -> list[str] | Iterator[list[str]]:
    """Return all lines or lazily yield batches of up to chunk_size lines."""
    lines = iter_lines(filename, encoding=encoding, compression=compression, mode=mode)
    return collect(lines, chunk_size, chunksize)


def write_text(
    filename: str | Path,
    text: str,
    *,
    mode: str = "w",
    encoding: str = "utf-8",
    compression: str | None = "infer",
    compression_level: int | None = None,
    create_parents: bool = False,
    level: int | None = None,
) -> None:
    """Write text verbatim, without adding a newline."""
    if not isinstance(text, str):
        raise TypeError("text must be a string. Use write_lines() for multiple lines.")
    with open_file(
        filename,
        mode,
        compression,
        option(compression_level, level, "compression_level and level"),
        encoding=encoding,
        create_parents=create_parents,
        allowed=("w", "x", "a"),
    ) as f:
        f.write(text)


def write_lines(
    filename: str | Path,
    lines: str | Iterable[str],
    *,
    mode: str = "w",
    encoding: str = "utf-8",
    compression: str | None = "infer",
    compression_level: int | None = None,
    create_parents: bool = False,
    level: int | None = None,
) -> None:
    """Stream strings to the destination, adding a newline after each."""
    if isinstance(lines, str):
        lines = (lines,)
    have_records = True
    if mode == "a":
        # Do not insert a separator for an empty iterable, or before a
        # generator has successfully produced its first record.
        iterator = iter(lines)
        try:
            first = next(iterator)
        except StopIteration:
            have_records = False
            lines = ()
        else:
            if not isinstance(first, str):
                raise TypeError("Each line must be a string")
            lines = chain((first,), iterator)
    with open_file(
        filename,
        mode,
        compression,
        option(compression_level, level, "compression_level and level"),
        encoding=encoding,
        create_parents=create_parents,
        records=have_records,
        allowed=("w", "x", "a"),
    ) as f:
        for line in lines:
            if not isinstance(line, str):
                raise TypeError("Each line must be a string")
            f.write(line)
            f.write("\n")
