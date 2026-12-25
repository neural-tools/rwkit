import inspect
import os
import unittest
from unittest.mock import patch

import rwkit as rw

from .formats import FORMATS, FileTest, decode


class Formats(FileTest):
    def test_compression_levels(self):
        for suffix, fmt in FORMATS.items():
            for level in (None, *range(10)):
                with self.subTest(suffix=suffix, level=level):
                    path = self.root / ("file" + suffix)
                    if level == 0 and fmt in ("bz2", "tar.bz2"):
                        with self.assertRaises(ValueError):
                            rw.write_text(path, "x", compression_level=level)
                        continue
                    rw.write_text(path, "x", compression_level=level)
                    self.assertEqual(decode(path.read_bytes(), fmt), b"x")

    def test_overrides_and_case(self):
        path = self.root / "data.GZ"
        rw.write_text(path, "abc")
        self.assertEqual(decode(path.read_bytes(), "gzip"), b"abc")
        for fmt in (None, "bz2", "zip"):
            rw.write_text(path, "abc", compression=fmt)
            self.assertEqual(decode(path.read_bytes(), fmt), b"abc")
            self.assertEqual(rw.read_text(path, compression=fmt), "abc")

    def test_invalid_files(self):
        for suffix in FORMATS:
            with self.subTest(suffix=suffix):
                path = self.root / ("missing" + suffix)
                with self.assertRaises(FileNotFoundError):
                    rw.read_text(path)
                path.mkdir()
                for mode in ("w", "a", "x"):
                    with self.assertRaises(IsADirectoryError):
                        rw.write_text(path, "text", mode=mode)
                with self.assertRaises(IsADirectoryError):
                    rw.read_text(path)

    def test_public_signatures(self):
        for name in rw.__all__:
            with self.subTest(function=name):
                function = getattr(rw, name)
                params = inspect.signature(function).parameters
                self.assertTrue(inspect.getdoc(function))
                self.assertTrue({"level", "chunksize"}.isdisjoint(params))
                self.assertEqual("mode" in params, name.startswith("write_"))
                self.assertEqual(
                    "compression_level" in params, name.startswith("write_")
                )
                self.assertEqual(
                    "chunk_size" in params, name in ("read_lines", "read_jsonl")
                )
                self.assertEqual(params["compression"].default, "infer")
                self.assertEqual(params["encoding"].default, "utf-8")

    def test_invalid_format(self):
        path = self.root / "invalid"
        for fmt in ("?", "tgz", "tar:gz"):
            with self.assertRaises(ValueError):
                rw.write_text(path, "abc", compression=fmt)
        with self.assertRaises(ValueError):
            rw.write_text(path, "abc", compression="tar", mode="w:gz")
        self.assertFalse(path.exists())


class Permissions(FileTest):
    @unittest.skipUnless(os.name == "posix", "POSIX mode bits")
    def test_new_file_matches_open(self):
        for mask in (0o022, 0o027, 0o077):
            old = os.umask(mask)
            try:
                reference = self.root / str(mask)
                reference.write_bytes(b"")
                for mode in ("w", "x", "a"):
                    with self.subTest(mask=mask, mode=mode):
                        path = self.root / f"{mask}-{mode}.gz"
                        rw.write_text(path, "content", mode=mode)
                        self.assertEqual(path.stat().st_mode, reference.stat().st_mode)
            finally:
                os.umask(old)

    @unittest.skipUnless(os.name == "posix", "POSIX modes and symbolic links")
    def test_symlink_overwrite(self):
        path = self.root / "target"
        path.write_bytes(b"old")
        path.chmod(0o640)
        link = self.root / "link"
        link.symlink_to(path)
        with self.assertRaises(FileExistsError):
            rw.write_text(link, "x", mode="x")
        rw.write_text(link, "updated")
        self.assertTrue(link.is_symlink())
        self.assertEqual(path.read_bytes(), b"updated")
        self.assertEqual(path.stat().st_mode & 0o777, 0o640)

    def test_read_only(self):
        path = self.root / "locked"
        path.write_bytes(b"original")
        path.chmod(0o444)
        self.addCleanup(path.chmod, 0o600)
        if os.access(path, os.W_OK):
            self.skipTest("Current user can override read-only permissions")
        with self.assertRaises(PermissionError):
            rw.write_text(path, "changed")
        self.assertEqual(path.read_bytes(), b"original")

    def test_exclusive_race(self):
        path = self.root / "output"

        def lines():
            yield "pending"
            path.write_bytes(b"another writer")

        with self.assertRaises(FileExistsError):
            rw.write_lines(path, lines(), mode="x")
        self.assertEqual(path.read_bytes(), b"another writer")
        self.assertEqual(list(self.root.iterdir()), [path])

    def test_failed_replace(self):
        path = self.root / "file"
        path.write_bytes(b"old")
        with patch("os.replace", side_effect=PermissionError):
            with self.assertRaises(PermissionError):
                rw.write_text(path, "new")
        self.assertEqual(path.read_bytes(), b"old")
        self.assertEqual(list(self.root.iterdir()), [path])
