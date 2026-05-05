# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Build the Lineage Knowledge Graph
# MAGIC
# MAGIC Materializes the Purview catalog (entities + lineage) as Delta
# MAGIC tables `kg.nodes` and `kg.edges`, applies an ontology layer
# MAGIC (glossary terms + classifications), runs reasoning rules
# MAGIC (transitive PII), and optionally exports the result as RDF and
# MAGIC builds a vector index for RAG.
# MAGIC
# MAGIC Run order:
# MAGIC   1. Notebook 02 (or 03) must have populated lineage in Purview.
# MAGIC   2. This notebook reads that lineage out and builds the KG.
# MAGIC   3. Re-run nightly after the lineage stitcher finishes.
# MAGIC
# MAGIC Output schema:
# MAGIC   - `kg.nodes`         every Purview asset + every glossary term + classification
# MAGIC   - `kg.edges`         lineage + hasTerm + classifiedAs + skos:broader
# MAGIC   - `kg.node_summaries` (optional) one row per node, ready for embedding

# COMMAND ----------

# MAGIC %pip install azure-identity requests pyyaml graphframes-py rdflib

# COMMAND ----------

import os
dbutils.widgets.text("purview_account", "your-purview-account")
dbutils.widgets.dropdown("api_flavor", "atlas", ["atlas", "datamap"])
dbutils.widgets.text("kg_database", "kg")
dbutils.widgets.text("ontology_path", "/Workspace/Repos/<you>/Purview Lineage/config/ontology.example.yaml")
dbutils.widgets.dropdown("export_rdf", "false", ["true", "false"])
dbutils.widgets.text("rdf_output_path", "/Volumes/main/kg/exports/lineage.ttl")

for w in ("purview_account", "api_flavor"):
    os.environ[f"PURVIEW_LINEAGE_{w.upper()}"] = dbutils.widgets.get(w)

KG_DB = dbutils.widgets.get("kg_database")
ONTOLOGY = dbutils.widgets.get("ontology_path")
EXPORT_RDF = dbutils.widgets.get("export_rdf") == "true"
RDF_OUT = dbutils.widgets.get("rdf_output_path")

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

from purview_lineage.settings import Settings
from purview_lineage.clients import build_client
from purview_lineage.knowledge_graph import (
    build_graph,
    enrich_with_ontology,
    infer_pii_propagation,
    downstream_of,
    upstream_of,
)

settings = Settings.from_env()
settings.validate()
client = build_client(settings)

# COMMAND ----------

# MAGIC %md ## 1. Pull Purview -> Delta

# COMMAND ----------

result = build_graph(spark, client, target_database=KG_DB)
print(result)

# COMMAND ----------

# MAGIC %md ## 2. Apply ontology (glossary terms + classifications)

# COMMAND ----------

ont_result = enrich_with_ontology(spark, ONTOLOGY, db=KG_DB)
print(ont_result)

# COMMAND ----------

# MAGIC %md ## 3. Run reasoning rules
# MAGIC
# MAGIC Currently just transitive PII. Add more rules as `infer_*` functions
# MAGIC in `knowledge_graph/enricher.py`.

# COMMAND ----------

inferred = infer_pii_propagation(spark, db=KG_DB)
print(f"Added {inferred} inferred PII edges")

# COMMAND ----------

# MAGIC %md ## 4. Sample queries
# MAGIC
# MAGIC Replace the qualified names with real ones from your tenant.

# COMMAND ----------

# What's downstream of a specific raw landing path?
display(
    downstream_of(
        spark,
        "https://mystorage.dfs.core.windows.net/raw/sales/orders",
        max_hops=10,
        db=KG_DB,
    )
)

# COMMAND ----------

# Everything tagged PII (including inferred)
display(spark.sql(f"""
    SELECT n.display_name, n.type_name, e.inferred, e.confidence
    FROM {KG_DB}.edges e
    JOIN {KG_DB}.nodes n ON n.id = e.src_id
    WHERE e.dst_id = 'classification://PII'
    ORDER BY e.inferred, n.display_name
"""))

# COMMAND ----------

# Everything in domain "Sales" with its lineage depth
display(spark.sql(f"""
    SELECT type_name, COUNT(*) AS n
    FROM {KG_DB}.nodes
    WHERE domain = 'Sales' OR id IN (
        SELECT src_id FROM {KG_DB}.edges WHERE dst_id IN (
            SELECT id FROM {KG_DB}.nodes WHERE type_name = 'GlossaryTerm' AND domain = 'Sales'
        )
    )
    GROUP BY type_name
"""))

# COMMAND ----------

# MAGIC %md ## 5. Optional: RDF export for SPARQL / OWL reasoners

# COMMAND ----------

if EXPORT_RDF:
    from purview_lineage.knowledge_graph.rdf_export import export_rdf
    path = export_rdf(spark, RDF_OUT, db=KG_DB, format="turtle")
    print(f"Wrote Turtle to {path}")

# COMMAND ----------

# MAGIC %md ## 6. Optional: build node summaries for vector search

# COMMAND ----------

from purview_lineage.knowledge_graph.embeddings import build_node_summaries

summaries = build_node_summaries(spark, db=KG_DB)
summaries.write.mode("overwrite").saveAsTable(f"{KG_DB}.node_summaries")
print(f"Wrote {summaries.count()} node summaries to {KG_DB}.node_summaries")
print("To build the vector index, point Mosaic AI Vector Search at "
      f"{KG_DB}.node_summaries with primary_key='id' and embedding column 'summary'")
