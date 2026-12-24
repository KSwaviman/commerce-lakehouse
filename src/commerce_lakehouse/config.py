"""Environment-specific configuration; independent of the Spark runtime."""

import os
import re
from dataclasses import dataclass
from pathlib import Path

from commerce_lakehouse.schemas import SourceContract

_VALID_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
SCHEMAS = frozenset({"landing", "bronze", "silver", "gold", "monitoring"})


def _validate_identifier(value: str, label: str) -> None:
    if not _VALID_IDENTIFIER.fullmatch(value):
        raise ValueError(f"Invalid {label}: {value!r}")


@dataclass(frozen=True, slots=True)
class PipelineConfig:
    """Configuration for a dedicated lakehouse namespace and landing path."""

    catalog: str = "commerce"
    source_root: Path | None = None

    def __post_init__(self) -> None:
        _validate_identifier(self.catalog, "catalog")
        if self.source_root is None:
            root = Path("/Volumes") / self.catalog / "landing" / "source_files"
            object.__setattr__(self, "source_root", root)

    @classmethod
    def from_env(cls) -> "PipelineConfig":
        root = os.environ.get("COMMERCE_SOURCE_ROOT")
        return cls(
            catalog=os.environ.get("COMMERCE_CATALOG", "commerce"),
            source_root=Path(root) if root else None,
        )

    def source_path(self, contract: SourceContract) -> Path:
        """Resolve a known source file within the configured landing directory."""
        if self.source_root is None:
            raise RuntimeError("Source root was not initialized")
        return self.source_root / contract.filename

    def table(self, layer: str, name: str) -> str:
        """Return a fully qualified, validated table identifier."""
        if layer not in SCHEMAS:
            raise ValueError(f"Unknown schema: {layer!r}")
        _validate_identifier(name, "table")
        return f"{self.catalog}.{layer}.{name}"
