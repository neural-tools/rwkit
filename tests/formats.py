"""Independent fixtures for checking rwkit against standard-library codecs."""

import bz2
import gzip
import lzma
import sys
import tarfile
import unittest
import zipfile
from collections.abc import Iterator
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

if sys.version_info >= (3, 14):
    from compression import zstd

FORMATS: dict[str, str | None] = {
    "": None,
    ".gz": "gzip",
    ".bz2": "bz2",
    ".xz": "xz",
    ".zip": "zip",
    ".tar": "tar",
    ".tgz": "tar.gz",
    ".tar.gz": "tar.gz",
    ".tar.bz2": "tar.bz2",
    ".tar.xz": "tar.xz",
}
if sys.version_info >= (3, 14):
    FORMATS.update({".zst": "zstd", ".zstd": "zstd"})

TAR_MODES: dict[str, Literal["w", "w:gz", "w:bz2", "w:xz"]] = {
    "tar": "w",
    "tar.gz": "w:gz",
    "tar.bz2": "w:bz2",
    "tar.xz": "w:xz",
}


def encode(data: bytes, fmt: str | None) -> bytes:
    if fmt is None:
        return data
    if fmt == "gzip":
        return gzip.compress(data)
    if fmt == "bz2":
        return bz2.compress(data)
    if fmt == "xz":
        return lzma.compress(data)
    if fmt == "zstd" and sys.version_info >= (3, 14):
        return zstd.compress(data)
    out = BytesIO()
    if fmt == "zip":
        with zipfile.ZipFile(out, "w") as archive:
            archive.writestr("example.txt", data)
    else:
        with tarfile.open(fileobj=out, mode=TAR_MODES[fmt]) as tf:
            entry = tarfile.TarInfo("example.txt")
            entry.size = len(data)
            tf.addfile(entry, BytesIO(data))
    return out.getvalue()


def decode(data: bytes, fmt: str | None) -> bytes:
    if fmt is None:
        return data
    if fmt == "gzip":
        return gzip.decompress(data)
    if fmt == "bz2":
        return bz2.decompress(data)
    if fmt == "xz":
        return lzma.decompress(data)
    if fmt == "zstd" and sys.version_info >= (3, 14):
        return zstd.decompress(data)
    if fmt == "zip":
        with zipfile.ZipFile(BytesIO(data)) as archive:
            assert archive.namelist() == ["data"]
            return archive.read("data")
    payload = decode(
        data, {"tar": None, "tar.gz": "gzip", "tar.bz2": "bz2", "tar.xz": "xz"}[fmt]
    )
    with tarfile.open(fileobj=BytesIO(payload), mode="r:") as tf:
        assert tf.getnames() == ["data"]
        member = tf.extractfile("data")
        assert member is not None
        with member:
            return member.read()


class FileTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def cases(self) -> Iterator[tuple[Path, str | None, str | None]]:
        """Exercise suffix inference and explicit formats with and without suffixes."""
        for suffix, fmt in FORMATS.items():
            for extension, compression in ((suffix, "infer"), (suffix, fmt), ("", fmt)):
                path = self.root / ("file" + extension)
                path.unlink(missing_ok=True)
                yield path, compression, fmt
