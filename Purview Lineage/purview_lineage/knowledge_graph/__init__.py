"""
Knowledge graph projection layer.

Materializes the Purview catalog (entities + relationships) as Delta
tables in Databricks so it can be queried with GraphFrames / Spark SQL,
exported as RDF, or fed into a vector index for RAG.

Purview is the source of truth - this module produces a derivative the
Lakehouse can reason over. Rebuilds are idempotent and full-refresh.

Public API:

    from purview_lineage.knowledge_graph import (
        build_graph,                 # Purview -> Delta nodes/edges
        enrich_with_ontology,        # apply glossary terms, classifications
        infer_pii_propagation,       # transitive PII reasoning
        downstream_of,               # graph traversal helper
        upstream_of,
        export_rdf,                  # optional Turtle/RDF emission
    )
"""
from .exporter import build_graph
from .enricher import enrich_with_ontology, infer_pii_propagation
from .queries import downstream_of, upstream_of, blast_radius, find_paths
from .graph_model import KGNode, KGEdge, NODE_SCHEMA, EDGE_SCHEMA

__all__ = [
    "build_graph",
    "enrich_with_ontology",
    "infer_pii_propagation",
    "downstream_of",
    "upstream_of",
    "blast_radius",
    "find_paths",
    "KGNode",
    "KGEdge",
    "NODE_SCHEMA",
    "EDGE_SCHEMA",
]
