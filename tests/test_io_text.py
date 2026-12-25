from typing import Any

import rwkit as rw

from .formats import TAR_MODES, FileTest, decode, encode


class Text(FileTest):
    def test_reject_non_strings(self):
        path = self.root / "text"
        inputs: list[Any] = [42, ["a"], b"abc", None]
        for value in inputs:
            with self.subTest(value=value), self.assertRaises(TypeError):
                rw.write_text(path, value)
        self.assertFalse(path.exists())

    def test_text(self):
        for path, compression, fmt in self.cases():
            for text in ("", "word", "é\n中文\n"):
                with self.subTest(path=path, compression=compression, text=text):
                    path.write_bytes(encode(text.encode(), fmt))
                    self.assertEqual(rw.read_text(path, compression=compression), text)
                    rw.write_text(path, text, compression=compression)
                    self.assertEqual(decode(path.read_bytes(), fmt), text.encode())
                    if fmt in TAR_MODES or fmt == "zip":
                        with self.assertRaises(ValueError):
                            rw.write_text(path, "x", mode="a", compression=compression)
                    else:
                        rw.write_text(path, "!", mode="a", compression=compression)
                        self.assertEqual(
                            rw.read_text(path, compression=compression), text + "!"
                        )

    def test_lines(self):
        lines = [str(i) for i in range(13)]
        content = ("\n".join(lines) + "\n").encode()
        for path, compression, fmt in self.cases():
            with self.subTest(path=path, compression=compression):
                path.write_bytes(encode(content, fmt))
                self.assertEqual(rw.read_lines(path, compression=compression), lines)
                path.unlink()
                rw.write_lines(path, lines, mode="x", compression=compression)
                self.assertEqual(decode(path.read_bytes(), fmt), content)
                for size in (*range(1, 11), 100, 1000):
                    chunks = rw.read_lines(
                        path, compression=compression, chunk_size=size
                    )
                    self.assertEqual(
                        list(chunks),
                        [lines[i : i + size] for i in range(0, len(lines), size)],
                    )
                if fmt in TAR_MODES or fmt == "zip":
                    with self.assertRaises(ValueError):
                        rw.write_lines(path, "x", mode="a", compression=compression)
                else:
                    rw.write_lines(path, "end", mode="a", compression=compression)
                    self.assertEqual(
                        rw.read_lines(path, compression=compression), [*lines, "end"]
                    )
