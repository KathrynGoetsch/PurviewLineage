"""
Optional: build a vector index over KG nodes for hybrid graph + vector
retrieval (RAG over your lineage).

The use case: an agent that can answer "what's the lineage of customer
email data?" by first running a vector search to find candidate nodes,
then traversing the graph to find connected assets.

Two pieces:
    1. Build a "node summary" string per node (name + definition + domain
       + classifications + 1-hop neighborhood). This is what gets embedded.
    2. Push to Mosaic AI Vector Search (or any other vector store).

This module is intentionally thin - swap in your preferred vector store.
"""
from __future__ import annotations

import logging

log = logging.getLogger(__name__)


def build_node_summaries(spark, db: str = "kg"):
    """Materialize a one-row-per-node 'summary' DataFrame ready for embedding.

    Joins terms + classifications + 1-hop lineage neighbors into a single
    natural-language blurb. The blurb is what the embedding model sees,
    so investing in good blurb construction pays off in retrieval quality.
    """
    return spark.sql(f"""
        WITH terms AS (
            SELECT n.id,
                   COLLECT_SET(t.display_name) AS term_names
            FROM {db}.nodes n
            LEFT JOIN {db}.edges e ON e.src_id = n.id AND e.edge_type = 'hasTerm'
            LEFT JOIN {db}.nodes t ON t.id = e.dst_id
            GROUP BY n.id
        ),
        classes AS (
            SELECT n.id,
                   COLLECT_SET(c.display_name) AS classification_names
            FROM {db}.nodes n
            LEFT JOIN {db}.edges e ON e.src_id = n.id AND e.edge_type = 'classifiedAs'
            LEFT JOIN {db}.nodes c ON c.id = e.dst_id
            GROUP BY n.id
        ),
        neighbors AS (
            SELECT e.src_id AS id,
                   COLLECT_SET(n2.display_name) AS upstream_names
            FROM {db}.edges e
            JOIN {db}.nodes n2 ON n2.id = e.dst_id
            WHERE e.edge_type IN ('lineage', 'lineage_in')
            GROUP BY e.src_id
        )
        SELECT
            n.id,
            n.display_name,
            n.type_name,
            n.domain,
            CONCAT(
                'Asset: ', COALESCE(n.display_name, n.id), '. ',
                'Type: ', n.type_name, '. ',
                CASE WHEN n.domain IS NOT NULL THEN CONCAT('Domain: ', n.domain, '. ') ELSE '' END,
                CASE WHEN size(t.term_names) > 0
                     THEN CONCAT('Business terms: ', concat_ws(', ', t.term_names), '. ')
                     ELSE '' END,
                CASE WHEN size(c.classification_names) > 0
                     THEN CONCAT('Classifications: ', concat_ws(', ', c.classification_names), '. ')
                     ELSE '' END,
                CASE WHEN size(nb.upstream_names) > 0
                     THEN CONCAT('Connected to: ', concat_ws(', ', slice(nb.upstream_names, 1, 10)), '. ')
                     ELSE '' END
            ) AS summary
        FROM {db}.nodes n
        LEFT JOIN terms t USING (id)
        LEFT JOIN classes c USING (id)
        LEFT JOIN neighbors nb USING (id)
    """)


def push_to_vector_search(spark, summaries_df, index_name: str, endpoint: str):
    """Push summaries to Mosaic AI Vector Search.

    Requires `databricks-vectorsearch` SDK. Skipped here if not installed.
    Implementation sketch:

        from databricks.vector_search.client import VectorSearchClient
        client = VectorSearchClient()
        client.create_delta_sync_index(
            endpoint_name=endpoint,
            index_name=index_name,
            primary_key="id",
            source_table_name="kg.node_summaries",
            embedding_source_columns=[{"name": "summary", "embedding_model_endpoint_name": "databricks-bge-large-en"}],
            pipeline_type="TRIGGERED",
        )

    Build node_summaries first as a Delta table and let the index sync
    handle embedding/freshness.
    """
    summaries_df.write.mode("overwrite").saveAsTable("kg.node_summaries")
    log.info("Wrote %d node summaries to kg.node_summaries", summaries_df.count())
    log.info("Configure Mosaic AI Vector Search index '%s' on endpoint '%s' "
             "with kg.node_summaries as the sync source", index_name, endpoint)
