"""Compression detection and binary streams for single-file archives."""

from __future__ import annotations

import bz2
import gzip
import lzma
import sys
import tarfile
import tempfile
import zipfile
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Literal

_SUFFIXES = {
    ".tar.gz": "tar.gz",
    ".tar.bz2": "tar.bz2",
    ".tar.xz": "tar.xz",
    ".tar": "tar",
    ".tgz": "tar.gz",
    ".gz": "gzip",
    ".bz2": "bz2",
    ".xz": "xz",
    ".zip": "zip",
    ".zst": "zstd",
    ".zstd": "zstd",
}


def resolve_format(path: Path, compression: str | None, mode: str) -> str | None:
    if compression == "infer":
        name = path.name.lower()
        compression = next(
            (fmt for ext, fmt in _SUFFIXES.items() if name.endswith(ext)), None
        )
    if compression == "tgz":
        compression = "tar.gz"
    if ":" in mode:
        # Accept v2 TAR modes only when they agree with the selected format.
        fmt = "tar." + mode.partition(":")[2]
        if fmt not in ("tar.gz", "tar.bz2", "tar.xz") or compression not in (
            "tar",
            fmt,
        ):
            raise ValueError(f"Invalid TAR mode: {mode}")
        compression = fmt
    if compression is not None and compression not in _SUFFIXES.values():
        raise ValueError(f"Unsupported compression: {compression}")
    if compression == "zstd" and sys.version_info < (3, 14):
        raise RuntimeError("Zstandard requires Python 3.14 or newer in rwkit 3")
    return compression


@contextmanager
def _archive(raw: Any, fmt: str, reading: bool, level: int | None) -> Generator[Any]:
    if fmt == "zip":
        with zipfile.ZipFile(
            raw,
            "r" if reading else "w",
            compression=zipfile.ZIP_DEFLATED,
            compresslevel=level,
        ) as zf:
            if reading:
                members = zf.infolist()
                if len(members) != 1 or members[0].is_dir():
                    raise ValueError("ZIP archive must contain exactly one file")
                with zf.open(members[0]) as member:
                    yield member
            else:
                with zf.open("data", "w", force_zip64=True) as member:
                    yield member
        return

    if reading:
        with tarfile.open(fileobj=raw, mode="r:*") as tf:
            entry = tf.next()
            if entry is None or not entry.isfile() or tf.next() is not None:
                raise ValueError("TAR archive must contain exactly one regular file")
            member = tf.extractfile(entry)
            if member is None:
                raise ValueError("Unreadable TAR member")
            with member:
                yield member
        return

    codec = fmt.partition(".")[2]
    options: dict[str, Any] = {}
    if level is not None and codec:
        options["preset" if codec == "xz" else "compresslevel"] = level
    # TAR headers need the encoded byte count before the member is written.
    with tempfile.SpooledTemporaryFile(max_size=8 << 20) as spool:
        yield spool
        entry = tarfile.TarInfo("data")
        entry.size = spool.tell()
        spool.seek(0)
        modes: dict[str, Literal["w", "w:gz", "w:bz2", "w:xz"]] = {
            "": "w",
            "gz": "w:gz",
            "bz2": "w:bz2",
            "xz": "w:xz",
        }
        with tarfile.open(fileobj=raw, mode=modes[codec], **options) as tf:
            tf.addfile(entry, spool)


@contextmanager
def binary_stream(
    raw: Any, fmt: str | None, reading: bool, level: int | None
) -> Generator[Any]:
    mode = "rb" if reading else "wb"
    if fmt is None:
        yield raw
    elif fmt == "gzip":
        options = {} if level is None else {"compresslevel": level}
        with gzip.GzipFile(filename="", fileobj=raw, mode=mode, **options) as gz:
            yield gz
    elif fmt == "bz2":
        with bz2.BZ2File(raw, mode, compresslevel=9 if level is None else level) as bz:
            yield bz
    elif fmt == "xz":
        with lzma.LZMAFile(raw, mode, preset=level) as xz:
            yield xz
    elif fmt == "zstd" and sys.version_info >= (3, 14):
        from compression import zstd

        handle = (
            zstd.ZstdFile(raw, "rb")
            if reading
            else zstd.ZstdFile(raw, "wb", level=level)
        )
        with handle as zs:
            yield zs
    else:
        with _archive(raw, fmt, reading, level) as member:
            yield member
