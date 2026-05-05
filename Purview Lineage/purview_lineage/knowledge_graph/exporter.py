"""
Pull entities + relationships from Purview into Delta nodes/edges tables.

Uses the existing `PurviewClient` so authentication / API-flavor
selection is consistent with the rest of the package. We page through
all entities of the types we care about, project them into the KG
schema, then resolve their lineage edges.

Refresh strategy: full overwrite of the `kg.nodes` / `kg.edges` tables.
The Delta MERGE-style incremental approach is not worth the complexity
here - a full Purview catalog of 100k entities exports in a few minutes,
and full-overwrite eliminates the "stale node never gets removed" bug.

Run from a Databricks notebook so `spark` is available.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Iterable

from ..clients.base import PurviewClient
from .graph_model import EDGE_SCHEMA, NODE_SCHEMA, EdgeType

log = logging.getLogger(__name__)


# Atlas types that map to actual data assets vs the process entities
# we created via the stitcher. Both become KG nodes but with different
# `type_name`s.
DATA_ASSET_TYPES = (
    "azure_datalake_gen2_path",
    "azure_datalake_gen2_resource_set",
    "azure_sql_table",
    "azure_sql_db_table",
    "databricks_table",
    "powerbi_dataset",
    "powerbi_report",
    "DataSet",
)

PROCESS_TYPES = (
    "Process",
    "adf_copy_process",
    "databricks_uc_process",
    "uc_external_table_binding",
    "sql_proc_process",
    "powerbi_sql_binding",
)


def build_graph(
    spark,
    client: PurviewClient,
    target_database: str = "kg",
    page_size: int = 1000,
) -> dict:
    """Full rebuild of `{target_database}.nodes` and `{target_database}.edges`.

    Returns a summary dict with counts.
    """
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {target_database}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target_database}.nodes ({NODE_SCHEMA}) USING DELTA")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target_database}.edges ({EDGE_SCHEMA}) USING DELTA")

    # 1) Stream all entities of the types we care about into a staging view.
    log.info("Exporting entities from Purview...")
    nodes = list(_iter_entities(client, page_size))
    log.info("Got %d entities", len(nodes))

    nodes_df = spark.createDataFrame(nodes)
    nodes_df.createOrReplaceTempView("kg_nodes_staging")
    spark.sql(
        f"""INSERT OVERWRITE {target_database}.nodes
            SELECT id, purview_guid, type_name, display_name, domain,
                   classifications, glossary_terms, attributes, source_system,
                   last_seen_at
            FROM kg_nodes_staging"""
    )

    # 2) For each Process node, expand its inputs[] / outputs[] into edges.
    log.info("Resolving lineage edges...")
    process_guids = [n["purview_guid"] for n in nodes
                     if n["type_name"] in PROCESS_TYPES and n["purview_guid"]]
    edges = list(_iter_lineage_edges(client, process_guids))
    log.info("Got %d lineage edges", len(edges))

    if edges:
        edges_df = spark.createDataFrame(edges)
        edges_df.createOrReplaceTempView("kg_edges_staging")
        spark.sql(
            f"""INSERT OVERWRITE {target_database}.edges
                SELECT src_id, dst_id, edge_type, process_id, properties,
                       inferred, confidence, last_seen_at
                FROM kg_edges_staging"""
        )

    return {
        "nodes": len(nodes),
        "edges": len(edges),
        "database": target_database,
        "rebuilt_at": datetime.now(timezone.utc).isoformat(),
    }


# ---------------------------------------------------------------------------
# Iterators - paginated against Purview
# ---------------------------------------------------------------------------

def _iter_entities(client: PurviewClient, page_size: int) -> Iterable[dict]:
    """Paginate Purview's advanced search across all known type names.

    We do one search per type rather than one big OR query because the
    Atlas search facet limit is low and per-type pagination is more
    predictable.
    """
    now = datetime.now(timezone.utc)
    for type_name in (*DATA_ASSET_TYPES, *PROCESS_TYPES):
        offset = 0
        while True:
            body = {
                "keywords": None,
                "limit": page_size,
                "offset": offset,
                "filter": {"entityType": type_name},
            }
            resp = client._request("POST", "/search/advanced", json=body)  # type: ignore[attr-defined]
            if resp.status_code == 404:
                break
            resp.raise_for_status()
            payload = resp.json()
            hits = payload.get("value", [])
            if not hits:
                break
            for h in hits:
                yield {
                    "id": h.get("qualifiedName") or h.get("id"),
                    "purview_guid": h.get("id"),
                    "type_name": h.get("entityType", type_name),
                    "display_name": h.get("name"),
                    "domain": (h.get("attributes") or {}).get("domain"),
                    "classifications": [c.get("typeName") for c in (h.get("classification") or [])],
                    "glossary_terms": [t.get("name") for t in (h.get("term") or [])],
                    "attributes": _stringify(h.get("attributes") or {}),
                    "source_system": "purview",
                    "last_seen_at": now,
                }
            if len(hits) < page_size:
                break
            offset += page_size


def _iter_lineage_edges(client: PurviewClient, process_guids: list[str]) -> Iterable[dict]:
    """For each Process GUID, fetch the entity and emit one edge per
    (input -> Process) and one per (Process -> output).

    Two edges per process so a graph traversal can stop at the process
    node if we want to (eg "what assets does this ADF activity touch")
    or skip past it (eg "transitive downstream"). The `process_id`
    column on the edge lets you collapse them when needed.
    """
    now = datetime.now(timezone.utc)
    for guid in process_guids:
        resp = client._request("GET", f"/entity/guid/{guid}")  # type: ignore[attr-defined]
        if resp.status_code == 404:
            continue
        resp.raise_for_status()
        ent = resp.json().get("entity", {})
        attrs = ent.get("attributes", {})
        proc_qn = attrs.get("qualifiedName")
        proc_name = attrs.get("name")
        proc_props = {"name": proc_name or "", "type": ent.get("typeName", "")}

        for inp in attrs.get("inputs", []) or []:
            yield _edge(
                src_id=_resolve_qn(client, inp),
                dst_id=proc_qn,
                edge_type=EdgeType.LINEAGE_IN,
                process_id=proc_qn,
                properties=proc_props,
                last_seen_at=now,
            )
        for outp in attrs.get("outputs", []) or []:
            yield _edge(
                src_id=proc_qn,
                dst_id=_resolve_qn(client, outp),
                edge_type=EdgeType.LINEAGE,
                process_id=proc_qn,
                properties=proc_props,
                last_seen_at=now,
            )


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _edge(**kwargs) -> dict:
    return {
        "src_id": kwargs["src_id"],
        "dst_id": kwargs["dst_id"],
        "edge_type": kwargs["edge_type"],
        "process_id": kwargs.get("process_id"),
        "properties": kwargs.get("properties") or {},
        "inferred": False,
        "confidence": 1.0,
        "last_seen_at": kwargs["last_seen_at"],
    }


def _resolve_qn(client: PurviewClient, ref: dict) -> str:
    """A reference in Atlas can be by GUID or qualifiedName. Normalize to QN.

    If only a GUID is present, fetch the entity to get its qualifiedName.
    Cached at the client layer would be nicer; for now relies on Atlas's
    own server-side caching.
    """
    qn = ref.get("uniqueAttributes", {}).get("qualifiedName") or ref.get("qualifiedName")
    if qn:
        return qn
    # Fall back: GUID -> entity lookup
    guid = ref.get("guid")
    if not guid:
        return ""
    resp = client._request("GET", f"/entity/guid/{guid}")  # type: ignore[attr-defined]
    if resp.status_code != 200:
        return guid  # last resort
    return resp.json().get("entity", {}).get("attributes", {}).get("qualifiedName", guid)


def _stringify(d: dict) -> dict:
    """Coerce non-string attribute values to strings so MAP<STRING,STRING>
    accepts them without complaint."""
    return {k: (str(v) if v is not None else "") for k, v in d.items()
            if not isinstance(v, (list, dict))}
