"""
Unity Catalog collector.

This collector solves your specific pain point: UC tracks lineage
internally even for external tables, but Purview's UC scanner doesn't
surface the table-to-ADLS-path edge or the upstream/downstream
relationships. We bridge two gaps:

    1. UC table  <->  ADLS path  (via external location storage_location)
    2. UC table  <->  UC table   (via system.access.table_lineage)

Both are read directly from Databricks - we run inside a Databricks
notebook so `spark` is available.

System tables required (must be enabled on the metastore):
    system.access.table_lineage
    system.access.column_lineage   (optional, for column mapping)
    system.information_schema.tables  (for storage_location of externals)
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable

from ..models import AssetKind, AssetRef, LineageEdge
from ..settings import Settings
from ..stitcher.qualified_names import (
    adls_asset,
    parse_adls_uri,
    sql_asset,
    sql_table_to_fqn,
    uc_asset,
    uc_external_location_to_adls_fqn,
)

log = logging.getLogger(__name__)


class UnityCatalogCollector:
    """Reads UC system tables and emits LineageEdges.

    Construct from inside a Databricks notebook:

        from pyspark.sql import SparkSession
        spark = SparkSession.getActiveSession()
        coll = UnityCatalogCollector(settings, spark)
        for edge in coll.scan_window(since, until):
            ...
    """

    def __init__(self, settings: Settings, spark):
        self.s = settings
        self.spark = spark

    # ------------------------------------------------------------------ public

    def scan_window(self, since: datetime, until: datetime) -> Iterable[LineageEdge]:
        """Yield UC -> UC and UC -> ADLS edges that occurred in [since, until)."""
        yield from self._table_to_table_edges(since, until)
        yield from self._table_to_storage_edges()

    # ------------------------------------------------------------------ table -> table

    def _table_to_table_edges(self, since: datetime, until: datetime) -> Iterable[LineageEdge]:
        """Read system.access.table_lineage for the window.

        The table looks like (abridged):
            source_table_full_name STRING,
            target_table_full_name STRING,
            entity_type            STRING, -- 'NOTEBOOK', 'JOB', 'PIPELINE', ...
            entity_id              STRING,
            event_time             TIMESTAMP,
            ...

        We group rows by (target, entity_id) so that one notebook reading
        from N tables and writing to M tables becomes a single
        LineageEdge with N inputs and M outputs.
        """
        catalogs_filter = ""
        if self.s.uc_catalogs_to_scan:
            quoted = ",".join(f"'{c}'" for c in self.s.uc_catalogs_to_scan)
            catalogs_filter = (
                f" AND (SPLIT(target_table_full_name, '\\\\.')[0] IN ({quoted})"
                f"   OR SPLIT(source_table_full_name, '\\\\.')[0] IN ({quoted}))"
            )

        sql = f"""
            SELECT source_table_full_name, target_table_full_name,
                   entity_type, entity_id, event_time
            FROM system.access.table_lineage
            WHERE event_time >= '{since.isoformat()}'
              AND event_time <  '{until.isoformat()}'
              AND target_table_full_name IS NOT NULL
              AND source_table_full_name IS NOT NULL
              {catalogs_filter}
        """
        rows = self.spark.sql(sql).collect()

        # Group by (target, entity_id) so all sources for one transform fold together.
        groups: dict[tuple[str, str], dict] = {}
        for r in rows:
            key = (r["target_table_full_name"], r["entity_id"] or "")
            g = groups.setdefault(
                key,
                {
                    "target": r["target_table_full_name"],
                    "entity_id": r["entity_id"] or "",
                    "entity_type": r["entity_type"] or "UNKNOWN",
                    "event_time": r["event_time"],
                    "sources": set(),
                },
            )
            g["sources"].add(r["source_table_full_name"])

        for g in groups.values():
            yield self._edge_from_uc_group(g)

    def _edge_from_uc_group(self, g: dict) -> LineageEdge:
        ws = self.s.databricks_workspace_url
        target = self._uc_or_adls(g["target"], ws)
        sources = [self._uc_or_adls(s, ws) for s in g["sources"]]

        return LineageEdge(
            inputs=sources,
            outputs=[target],
            process_name=f"uc::{g['entity_type'].lower()}::{g['entity_id'][:32]}",
            source_system="unity_catalog",
            source_run_id=f"{g['entity_id']}::{g['event_time'].isoformat() if g['event_time'] else ''}",
            process_type="databricks_uc_process",
            attributes={
                "ucEntityType": g["entity_type"],
                "ucEntityId": g["entity_id"],
                "eventTime": g["event_time"].isoformat() if g["event_time"] else None,
                "workspaceUrl": ws,
            },
        )

    def _uc_or_adls(self, qualified: str, workspace_url: str) -> AssetRef:
        """A `target_table_full_name` in UC lineage is sometimes a path.

        When a UC external table is queried by path (eg
        `abfss://container@account.dfs...`), UC records the path as the
        full name. We detect that and emit an ADLS AssetRef so it stitches
        to the ADF-side ADLS asset rather than creating a phantom UC table.
        """
        if qualified.startswith(("abfss://", "abfs://", "https://")):
            return adls_asset(qualified)
        # 3-part name
        parts = qualified.split(".")
        if len(parts) == 3:
            return uc_asset(parts[0], parts[1], parts[2], workspace_url)
        # Unexpected shape - fall back to a generic dataset
        return AssetRef(
            qualified_name=qualified,
            type_name=AssetKind.GENERIC_DATASET.value,
            name=qualified,
        )

    # ------------------------------------------------------------------ table -> ADLS

    def _table_to_storage_edges(self) -> Iterable[LineageEdge]:
        """Emit "external table is backed by this ADLS path" lineage.

        For external tables this is the bridge that lets ADF lineage
        (which writes to the ADLS path) connect to UC lineage (which
        reads from the table). Without it, ADF's chain ends at the path
        and UC's chain starts at the table, with a gap in between.

        We use information_schema.tables which exposes storage_location
        for every table the caller has SELECT on.
        """
        catalogs = self.s.uc_catalogs_to_scan or self._list_all_catalogs()
        for cat in catalogs:
            try:
                rows = self.spark.sql(
                    f"""
                    SELECT table_catalog, table_schema, table_name,
                           data_source_format, storage_path
                    FROM `{cat}`.information_schema.tables
                    WHERE table_type = 'EXTERNAL'
                      AND storage_path IS NOT NULL
                    """
                ).collect()
            except Exception as exc:  # pragma: no cover - depends on UC permissions
                log.warning("Could not query information_schema.tables for %s: %s", cat, exc)
                continue

            for r in rows:
                try:
                    storage = r["storage_path"]
                    if not parse_adls_uri(storage):
                        continue  # not ADLS - skip
                    adls = adls_asset(storage)
                    table = uc_asset(
                        r["table_catalog"], r["table_schema"], r["table_name"],
                        self.s.databricks_workspace_url,
                    )
                except Exception as exc:
                    log.warning("Skipping %s.%s.%s: %s", cat, r["table_schema"], r["table_name"], exc)
                    continue

                # The "process" here is the external-table binding itself,
                # which is a static relationship (not a runtime event).
                # Use a deterministic source_run_id so it's idempotent.
                yield LineageEdge(
                    inputs=[adls],
                    outputs=[table],
                    process_name=f"uc_external::{r['table_catalog']}.{r['table_schema']}.{r['table_name']}",
                    source_system="unity_catalog_external_binding",
                    source_run_id=f"{r['table_catalog']}.{r['table_schema']}.{r['table_name']}",
                    process_type="uc_external_table_binding",
                    attributes={
                        "dataSourceFormat": r["data_source_format"],
                        "storageLocation": storage,
                    },
                )

    def _list_all_catalogs(self) -> list[str]:
        try:
            rows = self.spark.sql("SHOW CATALOGS").collect()
            return [r[0] for r in rows if r[0] not in ("system", "samples", "__databricks_internal")]
        except Exception as exc:  # pragma: no cover
            log.warning("Could not list catalogs: %s", exc)
            return []
