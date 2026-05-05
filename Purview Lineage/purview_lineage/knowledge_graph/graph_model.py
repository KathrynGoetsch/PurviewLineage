"""
Graph schema.

Two Delta tables: nodes and edges. Wide enough to carry semantic
metadata, narrow enough to query fast. Indexed on `id` (node) and
`(src_id, dst_id, edge_type)` (edge).

Why two tables instead of one: GraphFrames wants a vertex DataFrame
and an edge DataFrame separately, and so does almost every downstream
tool (Neo4j bulk loader, RDF triple flattener, Mosaic AI Vector Search
index). Splitting now avoids a pivot later.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


# ---------------------------------------------------------------------------
# Spark StructType strings - importable from notebook without pulling pyspark
# at import time of this module. Use them with spark.sql() or schema=.
# ---------------------------------------------------------------------------

NODE_SCHEMA = """
    id              STRING NOT NULL,        -- canonical FQN, the join key
    purview_guid    STRING,                 -- Atlas GUID; null for unscanned placeholders
    type_name       STRING NOT NULL,        -- adls path, uc_table, sql_table, process, etc
    display_name    STRING,
    domain          STRING,                 -- business domain (Sales/Finance/...)
    classifications ARRAY<STRING>,          -- PII, GDPR_RESTRICTED, ...
    glossary_terms  ARRAY<STRING>,          -- canonical term names (no GUIDs)
    attributes      MAP<STRING, STRING>,    -- free-form, eg owner, steward, slo
    source_system   STRING,                 -- adf | unity_catalog | sql | powerbi | external
    last_seen_at    TIMESTAMP NOT NULL
"""

EDGE_SCHEMA = """
    src_id      STRING NOT NULL,
    dst_id      STRING NOT NULL,
    edge_type   STRING NOT NULL,            -- lineage | hasTerm | classifiedAs | derivedFrom | ownedBy | references
    process_id  STRING,                     -- for lineage edges, the Process node id
    properties  MAP<STRING, STRING>,
    inferred    BOOLEAN NOT NULL,           -- true if added by a reasoning pass, not Purview
    confidence  DOUBLE,                     -- 1.0 for direct, <1.0 for inferred
    last_seen_at TIMESTAMP NOT NULL
"""


# ---------------------------------------------------------------------------
# Edge type constants - match what the queries module expects
# ---------------------------------------------------------------------------

class EdgeType:
    LINEAGE     = "lineage"          # data flows from src to dst (Process -> output)
    LINEAGE_IN  = "lineage_in"       # input -> Process (kept separate so we don't double-count)
    HAS_TERM    = "hasTerm"          # asset -> glossary term node
    CLASSIFIED  = "classifiedAs"     # asset -> classification node
    DERIVED     = "derivedFrom"      # transitive lineage shortcut (inferred)
    OWNED_BY    = "ownedBy"          # asset -> person/team (federated from JIRA/HR)
    REFERENCES  = "references"       # asset -> JIRA ticket / Confluence page (federated)
    BROADER     = "skos:broader"     # term -> term (taxonomy)


@dataclass
class KGNode:
    """In-memory representation. Spark Rows are produced from these."""
    id: str
    type_name: str
    display_name: str | None = None
    purview_guid: str | None = None
    domain: str | None = None
    classifications: list[str] = field(default_factory=list)
    glossary_terms: list[str] = field(default_factory=list)
    attributes: dict[str, str] = field(default_factory=dict)
    source_system: str = "purview"


@dataclass
class KGEdge:
    src_id: str
    dst_id: str
    edge_type: str
    process_id: str | None = None
    properties: dict[str, str] = field(default_factory=dict)
    inferred: bool = False
    confidence: float = 1.0
