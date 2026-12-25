import gzip
import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

import rwkit as rw


class RegressionTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_failed_write(self):
        for suffix in ("", ".gz", ".zip", ".tar.xz"):
            with self.subTest(suffix=suffix):
                path = self.root / ("data" + suffix)
                rw.write_json(path, {"original": True})
                before = path.read_bytes()
                with self.assertRaises(TypeError):
                    rw.write_json(path, [1, set()])
                self.assertEqual(path.read_bytes(), before)

    def test_empty(self):
        path = self.root / "empty"
        for write, read in [
            (rw.write_lines, rw.read_lines),
            (rw.write_jsonl, rw.read_jsonl),
        ]:
            with self.subTest(write=write):
                write(path, [])
                self.assertEqual(path.read_bytes(), b"")
                self.assertEqual(read(path), [])
                self.assertEqual(list(read(path, chunksize=1)), [])

    def test_append_boundary(self):
        for suffix in ("", ".gz", ".xz", ".bz2"):
            with self.subTest(suffix=suffix):
                path = self.root / ("numbers" + suffix)
                rw.write_text(path, "1")
                rw.write_jsonl(path, [], mode="a")
                self.assertEqual(rw.read_text(path), "1")
                rw.write_jsonl(path, 2, mode="a")
                self.assertEqual(rw.read_jsonl(path), [1, 2])

    def test_blank_lines(self):
        for suffix in ("", ".gz", ".zip", ".tar.gz"):
            with self.subTest(suffix=suffix):
                path = self.root / ("lines" + suffix)
                rw.write_text(path, "\r\né\r字\r\n\n")
                expected = ["", "é", "字", ""]
                self.assertEqual(rw.read_lines(path), expected)
                self.assertEqual(
                    list(rw.read_lines(path, chunksize=2)), [expected[:2], expected[2:]]
                )

    def test_levels(self):
        path = self.root / "text.zip"
        rw.write_text(path, "x" * 10000)
        with zipfile.ZipFile(path) as archive:
            self.assertEqual(archive.infolist()[0].compress_type, zipfile.ZIP_DEFLATED)
        path = self.root / "text.gz"
        rw.write_text(path, "x" * 10000, level=0)
        self.assertGreater(path.stat().st_size, 10000)
        self.assertEqual(gzip.decompress(path.read_bytes()), b"x" * 10000)

    def test_archive_append(self):
        for suffix in (".tar", ".tar.gz", ".zip"):
            with self.subTest(suffix=suffix):
                path = self.root / ("archive" + suffix)
                with self.assertRaises(ValueError):
                    rw.write_text(path, "x", mode="a")
                self.assertFalse(path.exists())

    def test_encodings(self):
        for suffix in ("", ".gz", ".xz", ".bz2"):
            for encoding in ("utf-8", "latin-1", "utf-16", "utf-32", "utf-8-sig"):
                with self.subTest(suffix=suffix, encoding=encoding):
                    path = self.root / ("text" + suffix)
                    rw.write_text(path, "été", encoding=encoding)
                    rw.write_lines(path, ["café"], encoding=encoding, mode="a")
                    self.assertEqual(
                        rw.read_lines(path, encoding=encoding), ["été", "café"]
                    )
        path.write_bytes(b"\xff")
        with self.assertRaises(UnicodeDecodeError):
            rw.read_text(path, compression=None)

    def test_streaming(self):
        for fmt in (None, "tar.bz2", "tar.gz", "tar.xz", "zip", "gzip", "xz"):
            with self.subTest(fmt=fmt):
                path = self.root / "data"
                rows = [None, False, 0, "🔥", [1, 2], {"a": [3]}]
                rw.write_jsonl(path, iter(rows), compression=fmt, ensure_ascii=False)
                self.assertEqual(list(rw.iter_jsonl(path, compression=fmt)), rows)
                chunks = rw.read_jsonl(path, compression=fmt, chunk_size=4)
                self.assertEqual(list(chunks), [rows[:4], rows[4:]])
                iterator = rw.iter_lines(path, compression=fmt)
                self.assertEqual(next(iterator), "null")
                iterator.close()
                rw.write_lines(path, (str(i) for i in range(4)), compression=fmt)
                self.assertEqual(
                    list(rw.iter_lines(path, compression=fmt)), ["0", "1", "2", "3"]
                )

    def test_json_options(self):
        path = self.root / "new" / "config"
        with self.assertRaises(FileNotFoundError):
            rw.write_json(path, {})
        rw.write_json(
            path,
            {"b": 2, "a": "é"},
            sort_keys=True,
            ensure_ascii=False,
            indent=2,
            create_parents=True,
        )
        self.assertEqual(
            path.read_text(encoding="utf-8"), '{\n  "a": "é",\n  "b": 2\n}\n'
        )
        for value in (True, None, "value", 5, [1], [{"a": 1}]):
            rw.write_json(path, value)
            self.assertEqual(rw.read_json(path), value)

    def test_malformed_jsonl(self):
        path = self.root / "bad.jsonl"
        for line in ("{", ""):
            rw.write_lines(path, ["1", line])
            it = rw.iter_jsonl(path)
            self.assertEqual(next(it), 1)
            with self.assertRaisesRegex(json.JSONDecodeError, "bad.jsonl, record 2"):
                next(it)
            with self.assertRaises(json.JSONDecodeError):
                rw.read_jsonl(path)

    def test_validation(self):
        path = self.root / "bad.gz"
        for size in (0, -1, True, 1.5):
            for read in (rw.read_lines, rw.read_jsonl):
                with self.assertRaises(ValueError):
                    read(path, chunk_size=size)
        for mode in ("wb", "w+", "r", "wat"):
            with self.assertRaises(ValueError):
                rw.write_text(path, "x", mode=mode)
        with self.assertRaises(ValueError):
            rw.read_text(path, mode="rb")
        for level in (-1, 10):
            with self.assertRaises(ValueError):
                rw.write_text(path, "x", compression_level=level)
        with self.assertRaises(TypeError):
            rw.read_jsonl(path, chunk_size=1, chunksize=1)
        with self.assertRaises(TypeError):
            rw.write_lines(path, ["a", 1])
        self.assertFalse(path.exists())

    def test_exclusive_and_cleanup(self):
        path = self.root / "new"

        def broken():
            yield "first"
            raise RuntimeError("bad input")

        with self.assertRaises(RuntimeError):
            rw.write_lines(path, broken(), mode="x")
        self.assertEqual(list(self.root.iterdir()), [])
        rw.write_text(path, "original", mode="x")
        with self.assertRaises(FileExistsError):
            rw.write_text(path, "copy", mode="x")
        self.assertEqual(path.read_text(), "original")
        path.chmod(0o640)
        link = self.root / "link"
        link.symlink_to(path)
        rw.write_text(link, "updated")
        self.assertTrue(link.is_symlink())
        self.assertEqual(path.read_text(), "updated")
        self.assertEqual(path.stat().st_mode & 0o777, 0o640)

    def test_invalid_archives(self):
        import tarfile

        for names in ([], ["a", "b"], ["dir/"]):
            for suffix in (".zip", ".tar"):
                with self.subTest(names=names, suffix=suffix):
                    path = self.root / ("archive" + suffix)
                    if suffix == ".zip":
                        with zipfile.ZipFile(path, "w") as zf:
                            for name in names:
                                zf.writestr(name, b"")
                    else:
                        with tarfile.open(path, "w") as tf:
                            for name in names:
                                entry = tarfile.TarInfo(name)
                                if name.endswith("/"):
                                    entry.type = tarfile.DIRTYPE
                                tf.addfile(entry)
                    with self.assertRaises(ValueError):
                        rw.read_text(path)
        path.write_bytes(b"invalid")
        with self.assertRaises(tarfile.ReadError):
            rw.read_text(path)
        with self.assertRaises(zipfile.BadZipFile):
            rw.read_text(path, compression="zip")

    def test_zstandard(self):
        path = self.root / "data.zst"
        if sys.version_info < (3, 14):
            with self.assertRaisesRegex(RuntimeError, "3.14"):
                rw.write_text(path, "abc")
            self.assertFalse(path.exists())
            with self.assertRaisesRegex(RuntimeError, "3.14"):
                rw.read_text(path, compression="zstd")
        else:
            rw.write_text(path, "1", compression_level=0)
            rw.write_jsonl(path, 2, mode="a")
            self.assertEqual(rw.read_jsonl(path), [1, 2])

    def test_yaml_extra(self):
        from importlib.util import find_spec

        path = self.root / "data.yaml"
        if find_spec("yaml") is None:
            with self.assertRaisesRegex(ModuleNotFoundError, "rwkit"):
                rw.write_yaml(path, {})
            with self.assertRaisesRegex(ModuleNotFoundError, "rwkit"):
                rw.read_yaml(path)
            self.assertFalse(path.exists())
        else:
            rw.write_yaml(path, {"pair": (1, 2)})
            self.assertEqual(rw.read_yaml(path), {"pair": [1, 2]})
