"""Regression checks for streaming memory use and a local timing benchmark.

Run with python -m tests.test_performance to print timings. CI checks memory
and record counts only, since wall-clock thresholds vary across machines.
"""

import tracemalloc
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import rwkit as rw

from .formats import FileTest


def measure(operation: Callable[[], int]) -> tuple[int, int, float]:
    tracemalloc.start()
    try:
        start = perf_counter()
        count = operation()
        elapsed = perf_counter() - start
        return count, tracemalloc.get_traced_memory()[1], elapsed
    finally:
        tracemalloc.stop()


def write_records(path: Path, count: int) -> int:
    rw.write_jsonl(path, ({"i": i, "value": "a" * 128} for i in range(count)))
    return count


def readers(path: Path) -> dict[str, Callable[[], int]]:
    return {
        "iterator": lambda: sum(1 for _ in rw.iter_jsonl(path)),
        "batches": lambda: sum(map(len, rw.read_jsonl(path, chunk_size=64))),
        "list": lambda: len(rw.read_jsonl(path)),
    }


class Performance(FileTest):
    def test_streaming_memory(self):
        path = self.root / "records.jsonl"
        count = 8192
        _, peak, _ = measure(lambda: write_records(path, count))
        # The serialized input is over 1 MiB. Buffering all of it would fail.
        limit = path.stat().st_size // 2
        self.assertLess(peak, limit)
        for label, operation in readers(path).items():
            with self.subTest(reader=label):
                actual, peak, _ = measure(operation)
                self.assertEqual(actual, count)
                if label != "list":
                    self.assertLess(peak, limit)

    def test_compressed_append(self):
        path = self.root / "records.gz"
        rw.write_lines(path, ("a" * 1024 for _ in range(4096)))

        def append() -> int:
            rw.write_lines(path, "last", mode="a")
            return 1

        _, peak, _ = measure(append)
        self.assertLess(peak, 2 * 1024 * 1024)
        self.assertEqual(sum(1 for _ in rw.iter_lines(path)), 4097)


def benchmark(path: Path) -> None:
    operations = {"write": lambda: write_records(path, 50000), **readers(path)}
    for label, operation in operations.items():
        count, peak, seconds = measure(operation)
        print(
            f"{path.name:16} {label:10} {count / seconds:10,.0f} records/s "
            f"{peak / 2**20:6.2f} MiB peak"
        )


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        for filename in ("data.jsonl", "data.jsonl.gz"):
            benchmark(Path(directory) / filename)
