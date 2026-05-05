"""
Top-level orchestration.

Two entry points:

    run_full_sync(spark, settings, since=..., until=...)
        Full sweep across ADF + UC + SQL for a time window. Used by the
        nightly Databricks Job.

    run_event_sync(spark, settings, event)
        Process a single ADF pipeline-run-completed event. Used by the
        Event Grid -> Databricks webhook trigger for low-latency updates.

Both go through the same stitcher pipeline:
        collect -> dedupe -> upsert in Purview.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Iterable

from .clients import build_client
from .clients.base import PurviewClient
from .collectors import ADFCollector, SqlCollector, UnityCatalogCollector
from .models import LineageEdge
from .settings import Settings

log = logging.getLogger(__name__)


def _dedupe_edges(edges: Iterable[LineageEdge]) -> list[LineageEdge]:
    """Collapse edges with the same process_qualified_name.

    Different collectors can occasionally see the same logical event
    (eg ADF copy activity + UC's record of the resulting table write).
    Last write wins; we sort by edge.timestamp so the freshest version
    survives.
    """
    by_qn: dict[str, LineageEdge] = {}
    for edge in edges:
        qn = edge.process_qualified_name()
        existing = by_qn.get(qn)
        if existing is None or edge.timestamp > existing.timestamp:
            by_qn[qn] = edge
    return list(by_qn.values())


def _push(client: PurviewClient, edges: list[LineageEdge], dry_run: bool) -> dict:
    """Upsert edges, return summary."""
    summary = {"total": len(edges), "succeeded": 0, "failed": 0, "errors": []}
    for edge in edges:
        if dry_run:
            log.info("[dry-run] would upsert %s", edge.process_qualified_name())
            summary["succeeded"] += 1
            continue
        try:
            client.upsert_lineage_edge(edge)
            summary["succeeded"] += 1
        except Exception as exc:  # pragma: no cover - depends on Purview state
            log.exception("Failed to upsert %s", edge.process_qualified_name())
            summary["failed"] += 1
            summary["errors"].append({"qn": edge.process_qualified_name(), "error": str(exc)})
    return summary


# ============================================================================
# Public entry points
# ============================================================================

def run_full_sync(
    spark,
    settings: Settings,
    since: datetime | None = None,
    until: datetime | None = None,
) -> dict:
    """Nightly sweep. Defaults to the last 25 hours (with overlap).

    The 1-hour overlap is intentional: lineage events in the last few
    minutes of a window can sometimes lag, and re-stitching is idempotent
    (same process_qn => upsert) so overlap is cheap insurance.
    """
    settings.validate()
    until = until or datetime.now(timezone.utc)
    since = since or (until - timedelta(hours=25))

    client = build_client(settings)

    edges: list[LineageEdge] = []

    # ADF
    if settings.adf_factory_name:
        log.info("Collecting from ADF (%s) %s -> %s", settings.adf_factory_name, since, until)
        adf = ADFCollector(settings)
        edges.extend(adf.scan_window(since, until))

    # Unity Catalog
    if settings.databricks_workspace_url:
        log.info("Collecting from Unity Catalog %s -> %s", since, until)
        uc = UnityCatalogCollector(settings, spark)
        edges.extend(uc.scan_window(since, until))

    # SQL
    if settings.sql_lineage_config_table or settings.powerbi_dataset_to_sql_table:
        log.info("Collecting from SQL")
        sql = SqlCollector(settings)
        edges.extend(sql.collect())

    deduped = _dedupe_edges(edges)
    log.info("Collected %d edges (%d after dedupe)", len(edges), len(deduped))
    return _push(client, deduped, dry_run=settings.dry_run)


def run_event_sync(spark, settings: Settings, event: dict) -> dict:
    """Process one ADF pipeline-run-completed event.

    Expected event shape (subset of Event Grid `Microsoft.DataFactory.PipelineRunFinished`):

        {"data": {"pipelineRunId": "...",
                  "factoryName":   "...",
                  "status":        "Succeeded"}}

    For UC/SQL deltas we still rely on the scheduled run - those don't
    have first-class events. If Event Grid lights up something in your
    tenant for those, swap in a UC-specific or SQL-specific collector
    here.
    """
    settings.validate()
    client = build_client(settings)

    data = event.get("data", {})
    if data.get("status") != "Succeeded":
        log.info("Skipping event - status=%s", data.get("status"))
        return {"total": 0, "succeeded": 0, "failed": 0, "skipped": "non-success"}

    run_id = data["pipelineRunId"]
    log.info("Processing ADF run %s", run_id)

    adf = ADFCollector(settings)
    edges = list(adf.collect_for_run(run_id))

    deduped = _dedupe_edges(edges)
    return _push(client, deduped, dry_run=settings.dry_run)
