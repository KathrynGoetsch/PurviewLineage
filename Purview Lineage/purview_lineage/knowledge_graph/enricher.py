"""
Semantic enrichment + reasoning.

Two distinct concerns:

1. enrich_with_ontology() - apply glossary terms / classifications /
   domains as additional edges and node properties. This gives the
   graph its business meaning.

2. infer_pii_propagation() (and its cousins) - run reasoning rules
   that derive new edges from existing ones. The classic example: PII
   should propagate transitively along lineage. Purview does not do
   this natively, but it is exactly the kind of rule that demands a
   knowledge graph.

Reasoning is implemented as iterative Spark SQL UNION-with-fixpoint.
This handles cycles and is composable with other rules. For OWL DL
reasoning beyond what these patterns cover, use a dedicated reasoner
(GraphDB, Stardog) on the RDF export.
"""
from __future__ import annotations

import logging
import re
from datetime import datetime, timezone

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Ontology enrichment
# ---------------------------------------------------------------------------

def enrich_with_ontology(
    spark,
    ontology_yaml_path: str,
    db: str = "kg",
) -> dict:
    """Apply rule-based glossary tagging.

    Reads a YAML file shaped like:

        terms:
          - name: "Customer"
            definition: "Anyone who has placed an order"
            domain: "Sales"
            broader: null
          - name: "Retail Customer"
            broader: "Customer"

        assignment_rules:
          - term: "Customer"
            match_any:
              - type_name: ["azure_sql_db_table", "databricks_table"]
                name_regex: "(?i).*customer.*"
              - id_regex: ".*/customers?/.*"

        classification_rules:
          - classification: "PII"
            match_any:
              - column_name_regex: "(?i)email|ssn|phone"

    Adds:
      - kg.terms (Delta) - one row per glossary term
      - hasTerm edges (asset -> term node) into kg.edges
      - classifiedAs edges (asset -> classification) into kg.edges
      - skos:broader edges (term -> term) for hierarchy
    """
    import yaml

    with open(ontology_yaml_path) as f:
        ont = yaml.safe_load(f)

    now = datetime.now(timezone.utc)
    spark.sql(f"USE {db}")

    # 1) Materialize term nodes alongside data assets in kg.nodes
    term_rows = []
    broader_edges = []
    for t in ont.get("terms", []):
        term_id = f"term://{t['name']}"
        term_rows.append({
            "id": term_id,
            "purview_guid": None,
            "type_name": "GlossaryTerm",
            "display_name": t["name"],
            "domain": t.get("domain"),
            "classifications": [],
            "glossary_terms": [],
            "attributes": {"definition": t.get("definition", "")},
            "source_system": "ontology",
            "last_seen_at": now,
        })
        if t.get("broader"):
            broader_edges.append({
                "src_id": term_id,
                "dst_id": f"term://{t['broader']}",
                "edge_type": "skos:broader",
                "process_id": None,
                "properties": {},
                "inferred": False,
                "confidence": 1.0,
                "last_seen_at": now,
            })

    if term_rows:
        spark.createDataFrame(term_rows).createOrReplaceTempView("ont_terms")
        spark.sql(f"""
            MERGE INTO {db}.nodes t
            USING ont_terms s ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
    if broader_edges:
        spark.createDataFrame(broader_edges).createOrReplaceTempView("ont_broader")
        spark.sql(f"""
            MERGE INTO {db}.edges t
            USING ont_broader s
              ON t.src_id = s.src_id AND t.dst_id = s.dst_id AND t.edge_type = s.edge_type
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)

    # 2) Apply assignment rules - emit hasTerm edges
    new_edges = _apply_assignment_rules(spark, ont.get("assignment_rules", []), db, now)

    # 3) Apply classification rules - emit classifiedAs edges
    new_class_edges = _apply_classification_rules(spark, ont.get("classification_rules", []), db, now)

    return {
        "terms": len(term_rows),
        "broader_edges": len(broader_edges),
        "hasTerm_edges": new_edges,
        "classifiedAs_edges": new_class_edges,
    }


def _apply_assignment_rules(spark, rules, db, now) -> int:
    """For each rule, find matching nodes and emit hasTerm edges."""
    if not rules:
        return 0
    total = 0
    for rule in rules:
        term_id = f"term://{rule['term']}"
        for matcher in rule.get("match_any", []):
            where = _build_where(matcher)
            if not where:
                continue
            spark.sql(f"""
                INSERT INTO {db}.edges
                SELECT n.id              AS src_id,
                       '{term_id}'       AS dst_id,
                       'hasTerm'         AS edge_type,
                       NULL              AS process_id,
                       map('rule', '{rule['term']}') AS properties,
                       false             AS inferred,
                       1.0               AS confidence,
                       TIMESTAMP'{now.isoformat(sep=' ', timespec='seconds')}' AS last_seen_at
                FROM {db}.nodes n
                WHERE {where}
                  AND NOT EXISTS (
                      SELECT 1 FROM {db}.edges e
                      WHERE e.src_id = n.id AND e.dst_id = '{term_id}' AND e.edge_type = 'hasTerm'
                  )
            """)
            total += spark.sql(
                f"SELECT COUNT(*) AS c FROM {db}.edges WHERE dst_id = '{term_id}' AND edge_type = 'hasTerm'"
            ).collect()[0]["c"]
    return total


def _apply_classification_rules(spark, rules, db, now) -> int:
    """Classification rules typically need column-level info; we approximate
    with node attribute matching here. Full column-level rules require
    pulling schemas from UC information_schema - left as an extension."""
    if not rules:
        return 0
    total = 0
    for rule in rules:
        cls_id = f"classification://{rule['classification']}"
        # Ensure classification node exists
        spark.sql(f"""
            INSERT INTO {db}.nodes
            SELECT '{cls_id}', NULL, 'Classification', '{rule['classification']}',
                   NULL, ARRAY(), ARRAY(), MAP(), 'ontology',
                   TIMESTAMP'{now.isoformat(sep=' ', timespec='seconds')}'
            WHERE NOT EXISTS (SELECT 1 FROM {db}.nodes WHERE id = '{cls_id}')
        """)
        for matcher in rule.get("match_any", []):
            where = _build_where(matcher)
            if not where:
                continue
            spark.sql(f"""
                INSERT INTO {db}.edges
                SELECT n.id, '{cls_id}', 'classifiedAs', NULL, MAP(), false, 1.0,
                       TIMESTAMP'{now.isoformat(sep=' ', timespec='seconds')}'
                FROM {db}.nodes n
                WHERE {where}
                  AND NOT EXISTS (
                      SELECT 1 FROM {db}.edges e
                      WHERE e.src_id = n.id AND e.dst_id = '{cls_id}' AND e.edge_type = 'classifiedAs'
                  )
            """)
            total += 1
    return total


def _build_where(matcher: dict) -> str:
    """Translate a single matcher dict into a SQL WHERE fragment."""
    parts = []
    if "type_name" in matcher:
        types = ",".join(f"'{t}'" for t in matcher["type_name"])
        parts.append(f"n.type_name IN ({types})")
    if "name_regex" in matcher:
        parts.append(f"n.display_name RLIKE '{matcher['name_regex']}'")
    if "id_regex" in matcher:
        parts.append(f"n.id RLIKE '{matcher['id_regex']}'")
    return " AND ".join(parts)


# ---------------------------------------------------------------------------
# Reasoning: transitive PII propagation
# ---------------------------------------------------------------------------

def infer_pii_propagation(spark, db: str = "kg", max_iterations: int = 10) -> int:
    """If asset X is classified PII and Y derives from X via lineage,
    then Y is classified PII (with inferred=true).

    Iterates until fixed point or max_iterations. Returns the number of
    inferred edges added.
    """
    now = datetime.now(timezone.utc)
    pii_id = "classification://PII"

    added = 0
    for i in range(max_iterations):
        before = spark.sql(
            f"SELECT COUNT(*) AS c FROM {db}.edges WHERE dst_id = '{pii_id}'"
        ).collect()[0]["c"]

        # New PII = anything downstream of an existing PII asset that
        # isn't already tagged.
        spark.sql(f"""
            INSERT INTO {db}.edges
            SELECT DISTINCT e.dst_id, '{pii_id}', 'classifiedAs', NULL,
                   map('reason', 'inherited via lineage'), true, 0.9,
                   TIMESTAMP'{now.isoformat(sep=' ', timespec='seconds')}'
            FROM {db}.edges e
            JOIN {db}.edges pii
              ON pii.src_id = e.src_id AND pii.dst_id = '{pii_id}'
            WHERE e.edge_type IN ('lineage', 'lineage_in')
              AND NOT EXISTS (
                  SELECT 1 FROM {db}.edges x
                  WHERE x.src_id = e.dst_id AND x.dst_id = '{pii_id}'
              )
        """)

        after = spark.sql(
            f"SELECT COUNT(*) AS c FROM {db}.edges WHERE dst_id = '{pii_id}'"
        ).collect()[0]["c"]
        delta = after - before
        log.info("PII propagation iteration %d: +%d edges", i + 1, delta)
        added += delta
        if delta == 0:
            break

    return added
