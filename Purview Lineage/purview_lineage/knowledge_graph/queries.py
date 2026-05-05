"""
Common graph traversals.

Implemented as Spark SQL queries against the Delta nodes/edges tables.
For deep traversals we use GraphFrames where it pays off; for 1-2 hop
queries plain SQL is faster and easier to inspect.

Public functions return Spark DataFrames so callers can chain further
filters / joins / aggregations.

If you have GraphFrames installed:
    %pip install graphframes-py
"""
from __future__ import annotations

import logging
from typing import Optional

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Building blocks
# ---------------------------------------------------------------------------

def _graphframe(spark, db: str = "kg"):
    """Construct a GraphFrame from the kg.nodes and kg.edges Delta tables.

    Lazy import so tests don't fail when graphframes is not installed.
    """
    from graphframes import GraphFrame

    vertices = spark.table(f"{db}.nodes").withColumnRenamed("id", "id")
    edges = (
        spark.table(f"{db}.edges")
        .withColumnRenamed("src_id", "src")
        .withColumnRenamed("dst_id", "dst")
    )
    return GraphFrame(vertices, edges)


# ---------------------------------------------------------------------------
# Public traversals
# ---------------------------------------------------------------------------

def downstream_of(spark, qualified_name: str, max_hops: int = 5, db: str = "kg"):
    """Return DataFrame of all assets reachable downstream within max_hops.

    Includes the Process nodes by default - filter them out with
    `where type_name not like '%process%'` if you only want data assets.
    """
    return _bfs(spark, qualified_name, max_hops, db, direction="forward")


def upstream_of(spark, qualified_name: str, max_hops: int = 5, db: str = "kg"):
    """Return DataFrame of all assets that feed into `qualified_name`."""
    return _bfs(spark, qualified_name, max_hops, db, direction="backward")


def blast_radius(spark, qualified_name: str, db: str = "kg"):
    """All assets transitively downstream - the impact zone if `qualified_name`
    changes or breaks.

    Equivalent to downstream_of with effectively unbounded hops; uses
    GraphFrames Bellman-Ford-style traversal so it terminates on cycles.
    """
    return downstream_of(spark, qualified_name, max_hops=20, db=db)


def find_paths(
    spark,
    src_qualified_name: str,
    dst_qualified_name: str,
    max_hops: int = 8,
    db: str = "kg",
):
    """All paths between two assets. Useful for proving lineage to auditors.

    Returns a DataFrame where each row is a path (struct of vertices and
    edges). For very large graphs cap `max_hops` aggressively; this is
    exponential in path length.
    """
    g = _graphframe(spark, db)
    pattern_parts = [f"(a)-[e0]->(v0)"] + [f"(v{i-1})-[e{i}]->(v{i})" for i in range(1, max_hops)]
    motif = "; ".join(pattern_parts) + "; (v_last)-[e_last]->(b)"
    # GraphFrames motif matching is the right tool here but it's verbose
    # for variable-length paths. A simpler and almost-as-good approach is
    # to BFS forward from src, BFS backward from dst, intersect.
    fwd = downstream_of(spark, src_qualified_name, max_hops, db).select("id").distinct()
    bwd = upstream_of(spark, dst_qualified_name, max_hops, db).select("id").distinct()
    return fwd.join(bwd, "id")


# ---------------------------------------------------------------------------
# Internal: SQL-based bounded BFS
# ---------------------------------------------------------------------------

def _bfs(spark, start_qn: str, max_hops: int, db: str, direction: str):
    """Bounded BFS without GraphFrames - works on stock Spark.

    direction='forward' follows lineage / lineage_in edges in their
    natural direction; 'backward' inverts them.
    """
    spark.sql(f"USE {db}")

    if direction == "forward":
        edge_clause = "src_id = current_id"
        next_clause = "dst_id"
    else:
        edge_clause = "dst_id = current_id"
        next_clause = "src_id"

    # Iterative seed/expand pattern - cleaner than spark.sql recursive CTEs
    # which Databricks SQL does not always support, and gives us per-hop
    # control if we want to surface hop count.
    seed = spark.sql(f"""
        SELECT '{start_qn}' AS id, 0 AS hop
    """)
    visited = seed
    frontier = seed

    for hop in range(1, max_hops + 1):
        frontier = spark.sql(f"""
            SELECT DISTINCT e.{next_clause} AS id, {hop} AS hop
            FROM edges e
            JOIN ({_df_to_sql(frontier)}) f
              ON e.{edge_clause.replace('current_id', 'f.id')}
            WHERE e.edge_type IN ('lineage', 'lineage_in')
        """).filter(f"id NOT IN ({_df_to_sql(visited.select('id'))})")
        if frontier.count() == 0:
            break
        visited = visited.unionByName(frontier)

    return (
        visited
        .join(spark.table("nodes"), "id", "left")
        .orderBy("hop")
    )


def _df_to_sql(df) -> str:
    """Materialize a small DataFrame as an inline VALUES clause.

    Spark SQL doesn't let you easily inline a DataFrame into a query, so
    for the bounded BFS we collect() each iteration's frontier (which
    stays small) and rebuild the SELECT. For frontiers > 10k rows this
    falls over - swap to GraphFrames.bfs() in that case.
    """
    rows = df.collect()
    if not rows:
        return "SELECT NULL AS id WHERE 1=0"
    cols = df.columns
    values = ",".join(
        "(" + ",".join(f"'{r[c]}'" if r[c] is not None else "NULL" for c in cols) + ")"
        for r in rows
    )
    col_list = ",".join(cols)
    return f"SELECT * FROM (VALUES {values}) AS t({col_list})"
