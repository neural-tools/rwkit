"""Optional YAML support for safe, portable data types."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from .common import open_file, option


def _yaml():
    try:
        import yaml
    except ModuleNotFoundError as exc:
        if exc.name != "yaml":
            raise
        raise ModuleNotFoundError(
            "YAML support requires PyYAML. Install with pip install 'rwkit[yaml]'"
        ) from exc
    return yaml


def read_yaml(
    filename: str | Path,
    *,
    encoding: str = "utf-8",
    compression: str | None = "infer",
    mode: str = "r",
) -> Any:
    """Read a single YAML document using PyYAML's safe loader."""
    yaml = _yaml()
    with open_file(filename, mode, compression, encoding=encoding, allowed=("r",)) as f:
        return yaml.safe_load(f)


def write_yaml(
    filename: str | Path,
    data: Any,
    *,
    mode: str = "w",
    encoding: str = "utf-8",
    compression: str | None = "infer",
    compression_level: int | None = None,
    create_parents: bool = False,
    level: int | None = None,
) -> None:
    """Write safe YAML without Python-specific tags, preserving key order."""
    yaml = _yaml()
    with open_file(
        filename,
        mode,
        compression,
        option(compression_level, level, "compression_level and level"),
        encoding=encoding,
        create_parents=create_parents,
        allowed=("w", "x"),
    ) as f:
        yaml.safe_dump(data, f, sort_keys=False)
