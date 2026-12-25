import json

import rwkit as rw

from .formats import TAR_MODES, FileTest, decode, encode

DOCUMENT = {"A": "a", "B": 1, "C": 0.1, "D": True, "E": False, "F": None}
VALUES = [DOCUMENT, [DOCUMENT], 0, 0.1, True, False, None, "abc"]


class Json(FileTest):
    def test_document(self):
        for path, compression, fmt in self.cases():
            for value in VALUES:
                with self.subTest(path=path, compression=compression, value=value):
                    data = json.dumps(value).encode()
                    path.write_bytes(encode(data, fmt))
                    self.assertEqual(rw.read_json(path, compression=compression), value)
                    for mode in ("w", "x"):
                        if mode == "x":
                            path.unlink()
                        rw.write_json(path, value, mode=mode, compression=compression)
                        self.assertEqual(decode(path.read_bytes(), fmt), data + b"\n")
                        self.assertEqual(
                            rw.read_json(path, compression=compression), value
                        )
                    for mode in ("a", "?"):
                        with self.assertRaises(ValueError):
                            rw.write_json(
                                path, value, mode=mode, compression=compression
                            )

    def test_jsonl(self):
        data = "".join(json.dumps(v) + "\n" for v in VALUES).encode()
        for path, compression, fmt in self.cases():
            with self.subTest(path=path, compression=compression):
                path.write_bytes(encode(data, fmt))
                self.assertEqual(rw.read_jsonl(path, compression=compression), VALUES)
                path.unlink()
                rw.write_jsonl(path, VALUES, compression=compression, mode="x")
                self.assertEqual(decode(path.read_bytes(), fmt), data)
                for size in (*range(1, 11), 100, 1000):
                    chunks = rw.read_jsonl(
                        path, compression=compression, chunk_size=size
                    )
                    self.assertEqual(
                        list(chunks),
                        [VALUES[i : i + size] for i in range(0, len(VALUES), size)],
                    )
                for value in VALUES:
                    rw.write_jsonl(path, value, compression=compression)
                    expected = value if isinstance(value, list) else [value]
                    self.assertEqual(
                        rw.read_jsonl(path, compression=compression), expected
                    )
                if fmt in TAR_MODES or fmt == "zip":
                    with self.assertRaises(ValueError):
                        rw.write_jsonl(path, 1, compression=compression, mode="a")
                else:
                    rw.write_jsonl(path, [1, 2], compression=compression, mode="a")
                    self.assertEqual(
                        rw.read_jsonl(path, compression=compression), ["abc", 1, 2]
                    )
