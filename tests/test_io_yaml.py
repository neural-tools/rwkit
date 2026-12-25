import unittest
from importlib.util import find_spec

import rwkit as rw

from .formats import FileTest, decode, encode


@unittest.skipUnless(find_spec("yaml"), "requires the yaml extra")
class Yaml(FileTest):
    def test_yaml(self):
        import yaml

        data = {"A": 1, "B": -0.1, "C": "c", "D": None}
        for path, compression, fmt in self.cases():
            with self.subTest(path=path, compression=compression):
                path.write_bytes(encode(yaml.safe_dump(data).encode(), fmt))
                self.assertEqual(rw.read_yaml(path, compression=compression), data)
                for mode in ("w", "x"):
                    if mode == "x":
                        path.unlink()
                    rw.write_yaml(path, data, compression=compression, mode=mode)
                    self.assertEqual(
                        yaml.safe_load(decode(path.read_bytes(), fmt)), data
                    )
                    self.assertEqual(rw.read_yaml(path, compression=compression), data)
                for mode in ("a", "?"):
                    with self.assertRaises(ValueError):
                        rw.write_yaml(path, data, compression=compression, mode=mode)
