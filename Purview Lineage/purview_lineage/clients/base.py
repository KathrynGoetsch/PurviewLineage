"""
Abstract Purview client.

Two implementations conform to this:

- AtlasPurviewClient   : the classic /catalog/api/atlas/v2 surface
- DataMapPurviewClient : the new /datamap/api surface (2023-09-01+)

Both can do everything we need. We pick at runtime via Settings.api_flavor.

Why an abstraction instead of just using PyApacheAtlas:
- Lets us swap to the new Data Map API without rewriting the package.
- Lets us mock cleanly in unit tests without standing up a Purview tenant.
- Keeps payload shaping in one place; collectors stay simple.

Method names mirror Atlas so existing PyApacheAtlas-shaped code is easy to
port. The DataMap implementation translates internally.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from ..models import AssetRef, LineageEdge


class PurviewClient(ABC):
    @abstractmethod
    def get_entity(self, qualified_name: str, type_name: str) -> dict | None:
        """Look up an entity by FQN. Returns None if not found.

        Used to skip placeholder creation when an asset is already known
        (eg already scanned by Purview's ADF or Azure SQL connector).
        """

    @abstractmethod
    def upsert_entities(self, entities: list[dict]) -> dict:
        """Bulk upsert raw Atlas-shaped entities. Returns Atlas-style result.

        Callers who already have Atlas-shaped payloads (eg from
        PyApacheAtlas) can use this directly. For the typical case prefer
        `upsert_lineage_edge`.
        """

    @abstractmethod
    def upsert_lineage_edge(self, edge: LineageEdge) -> dict:
        """High-level: take a `LineageEdge` and create / update it in Purview.

        Will create placeholder entities for any input/output that does not
        already exist. Idempotent on `edge.process_qualified_name()` (per
        the warning in the MS article: re-using a process_qn overwrites).
        """

    @abstractmethod
    def upload_typedef(self, typedef: dict) -> dict:
        """Register or update a custom type definition (process / classification).

        Used by the one-time bootstrap notebook to register our custom
        process types (eg `adf_copy_process`, `databricks_uc_process`,
        `sql_proc_process`).
        """

    @abstractmethod
    def find_by_qualified_name(self, qualified_name: str) -> AssetRef | None:
        """Convenience search across types. Returns the first hit.

        Used by collectors that have a path/string but don't know the
        type yet (eg "what is this ADLS path in Purview?").
        """
