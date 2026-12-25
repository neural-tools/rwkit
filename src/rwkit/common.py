"""Shared validation, text streams, and transactional file replacement."""

from __future__ import annotations

import codecs
import io
import os
import stat
import sys
import tempfile
from collections.abc import Generator, Iterable, Iterator
from contextlib import contextmanager
from itertools import batched
from pathlib import Path
from typing import Any

from ._compression import binary_stream, resolve_format


def collect[T](items: Iterable[T], size: int | None) -> list[T] | Iterator[list[T]]:
    if size is None:
        return list(items)
    if type(size) is not int or size < 1:
        raise ValueError("chunk_size must be a positive integer")
    return (list(group) for group in batched(items, size))


@contextmanager
def _destination(path: Path, mode: str) -> Generator[io.BufferedIOBase]:
    if mode == "r":
        with path.open("rb") as stream:
            yield stream
        return
    if mode == "a":
        with path.open("ab") as stream:
            yield stream
        return

    # Follow existing symlinks for overwrite, never for exclusive creation.
    if mode == "x" and os.path.lexists(path):
        raise FileExistsError(path)
    target = path.resolve() if path.is_symlink() else path
    permissions = None
    if target.exists():
        info = target.stat()
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"Expected a regular file: {target}")
        if not os.access(target, os.W_OK):
            raise PermissionError(target)
        permissions = stat.S_IMODE(info.st_mode) & 0o777

    # A private directory keeps incomplete data inaccessible. Opening the file
    # normally applies the OS creation policy without changing the process umask.
    with tempfile.TemporaryDirectory(dir=target.parent, prefix=".rwkit-") as tmp:
        staged = Path(tmp) / "data"
        with staged.open("xb") as stream:
            yield stream
        if permissions is not None:
            staged.chmod(permissions)
        if mode == "x":
            # Linking fails atomically if another writer created the file.
            os.link(staged, target)
        else:
            os.replace(staged, target)


@contextmanager
def _text(binary: Any, encoding: str, reading: bool) -> Generator[io.TextIOWrapper]:
    stream = io.TextIOWrapper(
        binary, encoding=encoding, newline=None if reading else "\n"
    )
    try:
        yield stream
    finally:
        # The outer context owns the stream (TAR still needs its spool).
        stream.detach()


def _write_encoding(
    path: Path, fmt: str | None, encoding: str, append: bool
) -> tuple[bytes, str]:
    # A compressed stream may not be seekable. Manage byte-order marks once
    # per logical file, including when appending a new compressed frame.
    name = codecs.lookup(encoding).name
    if name not in ("utf-8-sig", "utf-16", "utf-32"):
        return b"", encoding
    prefix = b""
    if append and path.exists() and path.stat().st_size:
        with path.open("rb") as raw, binary_stream(raw, fmt, True, None) as binary:
            prefix = binary.read(4)
    if name == "utf-8-sig":
        return (b"" if prefix else codecs.BOM_UTF8), "utf-8"
    little, big = (
        (codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)
        if name == "utf-16"
        else (codecs.BOM_UTF32_LE, codecs.BOM_UTF32_BE)
    )
    if prefix and not prefix.startswith((little, big)):
        raise UnicodeError(f"Existing {name} file has no byte order mark")
    use_le = prefix.startswith(little) if prefix else sys.byteorder == "little"
    mark = little if use_le else big
    return (b"" if prefix else mark), name + ("-le" if use_le else "-be")


def _needs_separator(path: Path, fmt: str | None, encoding: str) -> bool:
    if not path.exists() or not path.stat().st_size:
        return False
    with path.open("rb") as raw:
        if codecs.lookup(encoding).name in (
            "utf-8",
            "ascii",
            "iso8859-1",
        ):
            if fmt is None:
                raw.seek(-1, os.SEEK_END)
                return raw.read(1) not in (b"\r", b"\n")
            # Compressed files need a scan. Avoid decoding all existing records
            # when the encoding represents CR and LF as distinct single bytes.
            with binary_stream(raw, fmt, True, None) as binary:
                tail = b""
                while data := binary.read(256 * 1024):
                    tail = data[-1:]
                return tail not in (b"", b"\r", b"\n")
        with (
            binary_stream(raw, fmt, True, None) as binary,
            _text(binary, encoding, True) as f,
        ):
            last = ""
            while block := f.read(65536):
                last = block[-1]
            return bool(last and last != "\n")


@contextmanager
def open_file(
    filename: str | Path,
    mode: str,
    compression: str | None = "infer",
    compression_level: int | None = None,
    *,
    encoding: str = "utf-8",
    create_parents: bool = False,
    records: bool = False,
    allowed: tuple[str, ...] = ("r", "w", "x", "a"),
) -> Generator[io.TextIOWrapper]:
    """Open one logical text stream, independently of its on-disk format."""
    path = Path(filename)
    if path.is_dir():
        raise IsADirectoryError(path)
    if mode not in allowed:
        raise ValueError(f"Invalid mode {mode!r}, expected one of {allowed}")
    fmt = resolve_format(path, compression)
    reading = mode == "r"
    if mode == "a" and fmt and (fmt.startswith("tar") or fmt == "zip"):
        raise ValueError("Cannot append to TAR or ZIP archives")
    if reading:
        compression_level = None
    if compression_level is not None:
        if type(compression_level) is not int:
            raise TypeError("compression_level must be an integer")
        if fmt not in (None, "tar", "zstd"):
            low = 1 if fmt.endswith("bz2") else 0
            if not low <= compression_level <= 9:
                raise ValueError(f"Expected compression_level between {low} and 9")
    codecs.lookup(encoding)
    if create_parents and not reading:
        path.parent.mkdir(parents=True, exist_ok=True)
    separate = records and mode == "a" and _needs_separator(path, fmt, encoding)
    mark = b""
    if not reading:
        mark, encoding = _write_encoding(path, fmt, encoding, mode == "a")
    with (
        _destination(path, mode) as raw,
        binary_stream(raw, fmt, reading, compression_level) as binary,
    ):
        if mark:
            binary.write(mark)
        with _text(binary, encoding, reading) as stream:
            if separate:
                stream.write("\n")
            yield stream
