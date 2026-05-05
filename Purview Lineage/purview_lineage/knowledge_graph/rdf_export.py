"""
Optional: emit the graph as RDF (Turtle) for SPARQL-capable triple stores.

Skip this module entirely if your only consumer is GraphFrames /
Spark SQL. Useful if you want to plug into:

- A SPARQL endpoint (GraphDB, Stardog, Apache Jena Fuseki)
- An OWL reasoner that operates on triples
- A downstream consumer that already speaks RDF

Mapping:

    KG node          ->  rdf:type kg:<TypeName>
    Lineage edge     ->  prov:wasDerivedFrom (matches W3C PROV-O)
    hasTerm edge     ->  skos:related
    classifiedAs     ->  kg:hasClassification
    skos:broader     ->  skos:broader (passthrough)

Aligning with PROV-O for lineage is deliberate - it's the W3C standard
for provenance and most tooling already understands it.
"""
from __future__ import annotations

import logging
from typing import Optional

log = logging.getLogger(__name__)


KG_NS = "https://example.org/kg/"
PROV = "http://www.w3.org/ns/prov#"
SKOS = "http://www.w3.org/2004/02/skos/core#"


def export_rdf(spark, output_path: str, db: str = "kg", format: str = "turtle") -> str:
    """Write the graph as a single Turtle / N-Triples file.

    For graphs > a few million triples consider streaming directly into
    the triple store loader instead of writing to disk.
    """
    try:
        from rdflib import Graph, Literal, Namespace, URIRef
        from rdflib.namespace import RDF, RDFS, SKOS as SKOS_NS
    except ImportError as e:
        raise RuntimeError("rdflib not installed - `%pip install rdflib` first") from e

    g = Graph()
    KG = Namespace(KG_NS)
    g.bind("kg", KG)
    g.bind("prov", PROV)
    g.bind("skos", SKOS)

    # Nodes
    nodes = spark.table(f"{db}.nodes").collect()
    for n in nodes:
        subj = URIRef(_iri(n["id"]))
        g.add((subj, RDF.type, URIRef(f"{KG_NS}{n['type_name']}")))
        if n["display_name"]:
            g.add((subj, RDFS.label, Literal(n["display_name"])))
        if n["domain"]:
            g.add((subj, URIRef(f"{KG_NS}domain"), Literal(n["domain"])))
        for cls in (n["classifications"] or []):
            g.add((subj, URIRef(f"{KG_NS}hasClassification"), Literal(cls)))

    # Edges
    edges = spark.table(f"{db}.edges").collect()
    for e in edges:
        s = URIRef(_iri(e["src_id"]))
        o = URIRef(_iri(e["dst_id"]))
        pred = _predicate_for(e["edge_type"])
        g.add((s, pred, o))

    g.serialize(destination=output_path, format=format)
    log.info("Wrote %d triples to %s", len(g), output_path)
    return output_path


def _iri(local_id: str) -> str:
    """Best-effort IRI construction. Already-URI ids pass through;
    anything else gets the kg: prefix and is percent-encoded."""
    from urllib.parse import quote

    if local_id.startswith(("http://", "https://", "urn:")):
        return local_id
    return f"{KG_NS}{quote(local_id, safe='')}"


def _predicate_for(edge_type: str) -> str:
    """Map our edge types to standard predicates where possible."""
    from rdflib import URIRef

    return {
        "lineage":      URIRef(f"{PROV}wasDerivedFrom"),  # note: inverse direction
        "lineage_in":   URIRef(f"{PROV}used"),
        "hasTerm":      URIRef(f"{SKOS}related"),
        "classifiedAs": URIRef(f"{KG_NS}hasClassification"),
        "derivedFrom":  URIRef(f"{PROV}wasDerivedFrom"),
        "ownedBy":      URIRef(f"{KG_NS}ownedBy"),
        "references":   URIRef(f"{KG_NS}references"),
        "skos:broader": URIRef(f"{SKOS}broader"),
    }.get(edge_type, URIRef(f"{KG_NS}{edge_type}"))
