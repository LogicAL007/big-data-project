from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ZONES = {
    "bronze": "Raw data exactly as received (immutable)",
    "silver": "Validated and conformed data",
    "gold": "Aggregated, published data products",
    "quarantine": "Rows rejected by data-quality rules, with reason codes",
    "gov": "Governance metadata: audit, provenance, catalog, data quality",
}
ROLES = ("engineer", "analyst", "viewer")
CLASSIFICATIONS = ("public", "internal", "sensitive:location")  # increasing sensitivity


@dataclass
class Contract:
    """A data contract: the governed definition of one table or Kafka topic.

    Contracts are YAML files in `governance/contracts/`. They hold the owner, description,
    source, schema, per-column classification, quality rules, retention and readers.
    Top-level YAML keys can be read as attributes, e.g. `contract.dataset`.

    Attributes:
        path: The contract's YAML file.
        raw: The parsed YAML.
    """

    path: Path
    raw: dict[str, Any]

    def __getattr__(self, name: str) -> Any:
        """Read a top-level contract key as an attribute.

        Called only for names that are not regular attributes, so `path` and `raw` keep
        their normal behaviour.

        Args:
            name: Top-level key, e.g. "dataset" or "owner".

        Returns:
            The key's value from the YAML.

        Raises:
            AttributeError: If the contract has no such key.
        """
        try:
            return self.raw[name]
        except KeyError:
            raise AttributeError(name) from None

    @property
    def sha256(self) -> str:
        """SHA-256 of the contract file, recorded with each table to trace which version applied."""
        return hashlib.sha256(self.path.read_bytes()).hexdigest()

    @property
    def db(self) -> str:
        """Hive database of the dataset, which is its lake zone (the part before the dot)."""
        return self.dataset.split(".", 1)[0]

    @property
    def table(self) -> str:
        """Table name without the database (the part after the dot)."""
        return self.dataset.split(".", 1)[1]

    @property
    def location(self) -> str:
        """HDFS directory of the table: `/lake/<zone>/<table>`."""
        return f"/lake/{self.zone}/{self.table}"

    @property
    def all_columns(self) -> list[dict[str, Any]]:
        """Regular columns followed by partition columns."""
        return self.columns + self.raw.get("partitioned_by", [])

    def col_class(self, col: dict[str, Any]) -> str:
        """Classify one column.

        A column may set its own classification, e.g. "sensitive:location" for coordinates;
        otherwise it inherits the dataset's.

        Args:
            col: Column definition from the contract.

        Returns:
            The column's classification.
        """
        return col.get("classification", self.classification)

    @property
    def sensitive_columns(self) -> list[str]:
        """Names of columns classified as sensitive, which privacy policies restrict."""
        return [c["name"] for c in self.all_columns if self.col_class(c).startswith("sensitive")]

    @property
    def effective_classification(self) -> str:
        """Highest classification of the dataset or any of its columns."""
        levels = [self.classification] + [self.col_class(c) for c in self.all_columns]
        return max(levels, key=CLASSIFICATIONS.index)

    @property
    def readers(self) -> list[str]:
        """Roles allowed to read the dataset; the engineer role is always included."""
        return sorted(set(self.raw.get("access", {}).get("read", [])) | {"engineer"}, key=ROLES.index)
