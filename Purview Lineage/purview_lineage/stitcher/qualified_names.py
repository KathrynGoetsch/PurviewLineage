"""
Qualified-name (FQN) normalization.

This is the single most important module in the package. Lineage
"stitching" works only because two collectors that point at the same
physical asset emit the same `qualified_name`. Get this wrong and you
get duplicate orphaned assets in Purview - get it right and ADF, UC,
and SQL collapse onto one graph.

The canonical FQN format we target:

    ADLS Gen2 path        : https://{account}.dfs.core.windows.net/{container}/{path}
    ADLS Gen2 resource set: https://{account}.dfs.core.windows.net/{container}/{path}/{partitioned_glob}
    Unity Catalog table   : {workspace_id}/{catalog}.{schema}.{table}
    Azure SQL table       : mssql://{server}.database.windows.net/{database}/{schema}/{table}
    Power BI dataset      : https://app.powerbi.com/groups/{workspace_id}/datasets/{dataset_id}

These match what the Purview built-in scanners produce. If your tenant
canonicalizes differently (eg older `abfss://` style for ADLS), override
in `Settings.fqn_overrides`.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Optional
from urllib.parse import urlparse

from ..models import AssetKind, AssetRef

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# ADLS Gen2
# ---------------------------------------------------------------------------

_ABFSS_RE = re.compile(
    r"^abfss?://(?P<container>[^@]+)@(?P<account>[^.]+)\.dfs\.core\.windows\.net/(?P<path>.*)$"
)
_HTTPS_DFS_RE = re.compile(
    r"^https://(?P<account>[^.]+)\.dfs\.core\.windows\.net/(?P<container>[^/]+)/?(?P<path>.*)$"
)
_HTTPS_BLOB_RE = re.compile(
    r"^https://(?P<account>[^.]+)\.blob\.core\.windows\.net/(?P<container>[^/]+)/?(?P<path>.*)$"
)


@dataclass
class AdlsParts:
    account: str
    container: str
    path: str  # no leading slash, no trailing slash

    def to_canonical(self) -> str:
        path = self.path.strip("/")
        if path:
            return f"https://{self.account}.dfs.core.windows.net/{self.container}/{path}"
        return f"https://{self.account}.dfs.core.windows.net/{self.container}"


def parse_adls_uri(uri: str) -> AdlsParts | None:
    """Accept any ADLS Gen2 URI form and return its canonical parts.

    Handles:
    - abfss://container@account.dfs.core.windows.net/path
    - abfs://...
    - https://account.dfs.core.windows.net/container/path
    - https://account.blob.core.windows.net/container/path  (legacy blob endpoint
      for accounts with HNS - same physical store)

    Returns None if the URI doesn't look like ADLS Gen2.
    """
    uri = uri.strip()
    for pattern in (_ABFSS_RE, _HTTPS_DFS_RE, _HTTPS_BLOB_RE):
        m = pattern.match(uri)
        if m:
            return AdlsParts(
                account=m.group("account"),
                container=m.group("container"),
                path=m.group("path").strip("/"),
            )
    return None


def adls_to_fqn(uri: str) -> str:
    """Normalize any ADLS form to the canonical https:// dfs.core.windows.net form.

    Purview's ADF lineage scanner records ADLS paths in this form, so this
    is what we MUST match.
    """
    parts = parse_adls_uri(uri)
    if not parts:
        raise ValueError(f"Not a recognizable ADLS Gen2 URI: {uri!r}")
    return parts.to_canonical()


# ---------------------------------------------------------------------------
# Unity Catalog
# ---------------------------------------------------------------------------


def uc_table_to_fqn(catalog: str, schema: str, table: str, workspace_url: str) -> str:
    """Build the canonical UC table FQN.

    The Databricks-Unity-Catalog Purview connector uses the workspace URL
    as the prefix. We strip the protocol and trailing slash for stability.
    """
    ws = workspace_url.replace("https://", "").replace("http://", "").rstrip("/")
    return f"https://{ws}/catalogs/{catalog}/schemas/{schema}/tables/{table}"


def uc_table_from_three_part_name(three_part: str, workspace_url: str) -> str:
    """`catalog.schema.table` -> canonical UC FQN."""
    parts = three_part.split(".")
    if len(parts) != 3:
        raise ValueError(f"Expected catalog.schema.table, got {three_part!r}")
    return uc_table_to_fqn(parts[0], parts[1], parts[2], workspace_url)


# ---------------------------------------------------------------------------
# UC external location  ->  ADLS path
# ---------------------------------------------------------------------------
#
# Critical join point: Unity Catalog stores the external table's underlying
# storage location as an ADLS URI. We can use that to bridge the UC table
# asset to the ADLS path asset that the ADF scanner produced.


def uc_external_location_to_adls_fqn(storage_location: str) -> str:
    """Map a UC external table's storage_location to its Purview ADLS FQN."""
    return adls_to_fqn(storage_location)


# ---------------------------------------------------------------------------
# Azure SQL
# ---------------------------------------------------------------------------


def sql_table_to_fqn(server: str, database: str, schema: str, table: str) -> str:
    """Canonical FQN for an Azure SQL DB / Synapse dedicated SQL table.

    Matches what the Purview Azure SQL scanner produces.
    """
    server = server.lower()
    if not server.endswith(".database.windows.net"):
        server = f"{server}.database.windows.net"
    return f"mssql://{server}/{database}/{schema}/{table}"


def sql_table_from_four_part_name(four_part: str, server: str) -> str:
    """`database.schema.table` (3-part) or `server.database.schema.table` (4-part)."""
    parts = four_part.split(".")
    if len(parts) == 3:
        db, sch, tbl = parts
    elif len(parts) == 4:
        _, db, sch, tbl = parts
    else:
        raise ValueError(f"Expected 3- or 4-part SQL name, got {four_part!r}")
    return sql_table_to_fqn(server, db, sch, tbl)


# ---------------------------------------------------------------------------
# Power BI
# ---------------------------------------------------------------------------


def powerbi_dataset_to_fqn(workspace_id: str, dataset_id: str) -> str:
    return f"https://app.powerbi.com/groups/{workspace_id}/datasets/{dataset_id}"


# ---------------------------------------------------------------------------
# AssetRef builders (sugar for collectors)
# ---------------------------------------------------------------------------


def adls_asset(uri: str) -> AssetRef:
    parts = parse_adls_uri(uri)
    if not parts:
        raise ValueError(f"Not ADLS: {uri!r}")
    fqn = parts.to_canonical()
    name = parts.path.rsplit("/", 1)[-1] if parts.path else parts.container
    # Use resource_set if path looks partitioned (eg .../year=2024/month=01/...).
    looks_partitioned = bool(re.search(r"=[^/]+", parts.path or ""))
    type_name = (
        AssetKind.ADLS_GEN2_RESOURCE_SET.value
        if looks_partitioned
        else AssetKind.ADLS_GEN2_PATH.value
    )
    return AssetRef(qualified_name=fqn, type_name=type_name, name=name)


def uc_asset(catalog: str, schema: str, table: str, workspace_url: str) -> AssetRef:
    return AssetRef(
        qualified_name=uc_table_to_fqn(catalog, schema, table, workspace_url),
        type_name=AssetKind.UC_TABLE.value,
        name=f"{catalog}.{schema}.{table}",
    )


def sql_asset(server: str, database: str, schema: str, table: str) -> AssetRef:
    return AssetRef(
        qualified_name=sql_table_to_fqn(server, database, schema, table),
        type_name=AssetKind.SQL_DB_TABLE.value,
        name=f"{database}.{schema}.{table}",
    )


def powerbi_asset(workspace_id: str, dataset_id: str, name: Optional[str] = None) -> AssetRef:
    return AssetRef(
        qualified_name=powerbi_dataset_to_fqn(workspace_id, dataset_id),
        type_name=AssetKind.POWER_BI_DATASET.value,
        name=name,
    )
