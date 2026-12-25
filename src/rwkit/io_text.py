"""Read and write text and newline-delimited records."""

from __future__ import annotations

from collections.abc import Generator, Iterable, Iterator
from itertools import chain
from pathlib import Path
from typing import overload

from .common import collect, open_file


def read_text(
    filename: str | Path,
    *,
    encoding: str = "utf-8",
    compression: str | None = "infer",
) -> str:
    """Read the entire file, normalizing CR, LF and CRLF to LF.

    Use encoding to override UTF-8. Compression follows the filename suffix.
    Pass compression=None for plain files or a format name to override it.
    """
    with open_file(filename, "r", compression, encoding=encoding) as f:
        return f.read()


def iter_lines(
    filename: str | Path,
    *,
    encoding: str = "utf-8",
    compression: str | None = "infer",
) -> Generator[str, None, None]:
    """Yield one line at a time, removing only its terminating newline.

    Use encoding to override UTF-8. Compression follows the filename suffix.
    Pass compression=None for plain files or a format name to override it.
    Close the generator when stopping early to release the file promptly.
    """
    with open_file(filename, "r", compression, encoding=encoding) as f:
        for line in f:
            yield line.removesuffix("\n")


@overload
def read_lines(
    filename: str | Path,
    *,
    chunk_size: None = None,
    encoding: str = "utf-8",
    compression: str | None = "infer",
) -> list[str]: ...


@overload
def read_lines(
    filename: str | Path,
    *,
    chunk_size: int,
    encoding: str = "utf-8",
    compression: str | None = "infer",
) -> Iterator[list[str]]: ...


def read_lines(
    filename: str | Path,
    *,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    chunk_size: int | None = None,
) -> list[str] | Iterator[list[str]]:
    """Return all lines or lazily yield lists of up to chunk_size lines.

    Use encoding to override UTF-8. Compression follows the filename suffix.
    Pass compression=None for plain files or a format name to override it.
    chunk_size must be a positive integer when provided.
    """
    lines = iter_lines(filename, encoding=encoding, compression=compression)
    return collect(lines, chunk_size)


def write_text(
    filename: str | Path,
    text: str,
    *,
    mode: str = "w",
    encoding: str = "utf-8",
    compression: str | None = "infer",
    compression_level: int | None = None,
    create_parents: bool = False,
) -> None:
    """Write one string verbatim without adding a newline.

    Use encoding to override UTF-8. Compression follows the filename suffix.
    Pass compression=None for plain files or a format name to override it.
    Mode "w" replaces atomically and "x" creates exclusively.
    Mode "a" appends directly outside TAR and ZIP archives.
    Set create_parents=True to create missing directories. Omit
    compression_level to use the default for the selected codec.
    """
    if not isinstance(text, str):
        raise TypeError("text must be a string. Use write_lines() for multiple lines.")
    with open_file(
        filename,
        mode,
        compression,
        compression_level,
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
) -> None:
    """Stream strings, adding one LF per item. A single string is one item.

    Use encoding to override UTF-8. Compression follows the filename suffix.
    Pass compression=None for plain files or a format name to override it.
    Mode "w" replaces atomically and "x" creates exclusively.
    Mode "a" appends directly outside TAR and ZIP archives.
    Appending inserts a missing record separator when needed.
    Set create_parents=True to create missing directories. Omit
    compression_level to use the default for the selected codec.
    """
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
        compression_level,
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
