"""
Internal lineage data model.

Collectors emit `LineageEdge` objects, the stitcher converts them into
Purview/Atlas process entities. Keeping this representation source-agnostic
is what lets us treat ADF / UC / SQL uniformly downstream.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any


class AssetKind(str, Enum):
    """Purview/Atlas type names we map to.

    These match the built-in Purview type names so we don't need a custom
    typedef for the *assets* themselves — only for the process if we want
    custom attributes on it.
    """

    ADLS_GEN2_PATH = "azure_datalake_gen2_path"
    ADLS_GEN2_RESOURCE_SET = "azure_datalake_gen2_resource_set"
    UC_TABLE = "databricks_table"           # requires Databricks UC scan or custom typedef
    UC_EXTERNAL_TABLE = "databricks_table"  # treated identically; lineage is the differentiator
    SQL_TABLE = "azure_sql_table"
    SQL_DB_TABLE = "azure_sql_db_table"
    POWER_BI_DATASET = "powerbi_dataset"
    POWER_BI_REPORT = "powerbi_report"
    GENERIC_DATASET = "DataSet"             # fallback for placeholder entities


@dataclass(frozen=True)
class AssetRef:
    """A reference to a Purview asset.

    `qualified_name` is the canonical identity that Purview uses to
    deduplicate. If two collectors emit the same qualified_name, they will
    resolve to the same asset (the whole point of the FQN normalizer).
    """

    qualified_name: str
    type_name: str
    name: str | None = None  # display name; optional, falls back to last path segment

    def display_name(self) -> str:
        if self.name:
            return self.name
        # last segment of path or table name
        return self.qualified_name.rstrip("/").rsplit("/", 1)[-1]


@dataclass
class LineageEdge:
    """A single lineage relationship: inputs -> [process] -> outputs.

    A copy activity, a UC notebook, or a SQL stored procedure each becomes
    one of these. Collectors should populate `source_system` and
    `source_run_id` so we can build a deterministic, idempotent
    `process_qualified_name`.
    """

    inputs: list[AssetRef]
    outputs: list[AssetRef]
    process_name: str
    source_system: str        # "adf" | "unity_catalog" | "sql" | ...
    source_run_id: str        # pipeline_run_id, query_id, etc. - used for idempotency
    process_type: str = "Process"  # use a custom type to attach more attributes
    attributes: dict[str, Any] = field(default_factory=dict)
    column_mapping: list[dict] | None = None
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def process_qualified_name(self) -> str:
        """Deterministic qualified name for the process entity.

        Critical: if two runs of the stitcher see the *same* logical
        relationship, they MUST produce the same qualified_name, otherwise
        we will create duplicates and (worse, per the MS article) overwrite
        each other's lineage.

        Strategy: hash inputs + outputs + source_system + source_run_id.
        Including source_run_id means each ADF run produces its own
        process. If you want a single "logical process" that aggregates
        many runs, drop source_run_id from the hash.
        """
        material = "|".join(
            [self.source_system, self.source_run_id]
            + sorted(a.qualified_name for a in self.inputs)
            + sorted(a.qualified_name for a in self.outputs)
        )
        digest = hashlib.sha1(material.encode("utf-8")).hexdigest()[:16]
        return f"process://{self.source_system}/{self.process_name}/{digest}"
