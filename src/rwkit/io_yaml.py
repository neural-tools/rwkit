"""Optional YAML support for safe, portable data types."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from .common import open_file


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
) -> Any:
    """Read one YAML document using the safe loader from the yaml extra.

    Use encoding to override UTF-8. Compression follows the filename suffix.
    Pass compression=None for plain files or a format name to override it.
    """
    yaml = _yaml()
    with open_file(filename, "r", compression, encoding=encoding) as f:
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
) -> None:
    """Write portable YAML with the yaml extra, preserving key order.

    Use encoding to override UTF-8. Compression follows the filename suffix.
    Pass compression=None for plain files or a format name to override it.
    Mode "w" replaces atomically and "x" creates exclusively.
    Set create_parents=True to create missing directories. Omit
    compression_level to use the default for the selected codec.
    """
    yaml = _yaml()
    with open_file(
        filename,
        mode,
        compression,
        compression_level,
        encoding=encoding,
        create_parents=create_parents,
        allowed=("w", "x"),
    ) as f:
        yaml.safe_dump(data, f, sort_keys=False)
