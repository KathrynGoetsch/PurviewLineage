"""
Azure SQL collector.

The ADF/Databricks side of your pipeline ends at SQL staging tables.
SQL itself then promotes staging -> final via stored procs / merges /
views. Purview's Azure SQL scanner captures the *tables* but cannot
infer the staging->final relationships unless they are expressed as
views (which Purview can lineage automatically).

Two strategies, pick whichever fits:

A) Metadata config table (recommended):
       Maintain a small table in your ops schema mapping
       (source_table -> target_table -> proc_name). The collector reads
       it and emits one LineageEdge per row.

B) Query Store / sys.dm_exec_query_stats parsing:
       Read recent INSERT/MERGE statements out of Query Store, parse
       the SQL, infer source/target tables. More automatic but brittle.
       Only worth it if you can't get devs to maintain the config table.

This implementation does (A). (B) is left as a follow-up - it's where
an LLM agent earns its keep (parsing arbitrary T-SQL into source/target
edges is exactly what Phase 2 would handle).

Auth: connects via pyodbc with AAD Managed Identity authentication.
"""
from __future__ import annotations

import logging
from typing import Iterable

from ..models import AssetRef, LineageEdge
from ..settings import Settings
from ..stitcher.qualified_names import powerbi_asset, sql_asset

log = logging.getLogger(__name__)


class SqlCollector:
    def __init__(self, settings: Settings):
        self.s = settings

    # ------------------------------------------------------------------ public

    def collect(self) -> Iterable[LineageEdge]:
        """Yield SQL-internal edges and SQL -> Power BI edges."""
        if self.s.sql_lineage_config_table:
            yield from self._from_config_table()
        yield from self._sql_to_powerbi_edges()

    # ------------------------------------------------------------------ config-table mode

    def _from_config_table(self) -> Iterable[LineageEdge]:
        """Read the user-maintained lineage config table.

        Expected schema:
            source_schema   varchar
            source_table    varchar
            target_schema   varchar
            target_table    varchar
            proc_name       varchar  -- the stored proc/job that does the load
            updated_at      datetime

        One row = one edge. If a proc reads from N tables and writes to M,
        write N*M rows OR group via shared `proc_name` (we group below).
        """
        rows = self._fetchall(
            f"SELECT source_schema, source_table, target_schema, target_table, proc_name, "
            f"       CAST(updated_at AS varchar(33)) AS updated_at "
            f"FROM {self.s.sql_lineage_config_table}"
        )

        # Group by proc_name so a multi-source proc becomes one edge.
        groups: dict[str, dict] = {}
        for r in rows:
            g = groups.setdefault(
                r["proc_name"],
                {"sources": set(), "targets": set(), "updated_at": r["updated_at"]},
            )
            g["sources"].add((r["source_schema"], r["source_table"]))
            g["targets"].add((r["target_schema"], r["target_table"]))

        for proc, g in groups.items():
            inputs = [
                sql_asset(self.s.sql_server, self.s.sql_database, sch, tbl)
                for sch, tbl in g["sources"]
            ]
            outputs = [
                sql_asset(self.s.sql_server, self.s.sql_database, sch, tbl)
                for sch, tbl in g["targets"]
            ]
            yield LineageEdge(
                inputs=inputs,
                outputs=outputs,
                process_name=f"sql::{proc}",
                source_system="sql",
                # Proc + updated_at gives idempotency and lets us refresh when
                # the config row changes.
                source_run_id=f"{proc}::{g['updated_at']}",
                process_type="sql_proc_process",
                attributes={"procName": proc, "updatedAt": g["updated_at"]},
            )

    # ------------------------------------------------------------------ SQL -> Power BI

    def _sql_to_powerbi_edges(self) -> Iterable[LineageEdge]:
        """Bridge SQL final tables to Power BI datasets.

        Purview's Power BI scanner captures the dataset but the link from
        dataset back to its SQL source is often missing for direct query
        / import scenarios where the connection isn't traceable to a
        named SQL table. The user-supplied `powerbi_dataset_to_sql_table`
        map fills that gap.
        """
        if not self.s.powerbi_workspace_id or not self.s.powerbi_dataset_to_sql_table:
            return
        for ds_id, sql_fqns in self.s.powerbi_dataset_to_sql_table.items():
            inputs: list[AssetRef] = []
            for fqn in sql_fqns:
                # fqn here is expected as a precomputed canonical mssql:// FQN.
                inputs.append(AssetRef(qualified_name=fqn, type_name="azure_sql_db_table"))
            yield LineageEdge(
                inputs=inputs,
                outputs=[powerbi_asset(self.s.powerbi_workspace_id, ds_id)],
                process_name=f"pbi_load::{ds_id}",
                source_system="powerbi_binding",
                source_run_id=f"{ds_id}",
                process_type="powerbi_sql_binding",
                attributes={"powerBiWorkspaceId": self.s.powerbi_workspace_id},
            )

    # ------------------------------------------------------------------ infra

    def _fetchall(self, query: str) -> list[dict]:
        """Run `query` against Azure SQL and return list-of-dicts.

        Uses pyodbc with AAD MSI auth. Driver 18 is required.
        """
        import pyodbc  # lazy import - pyodbc is heavy

        conn_str = (
            "Driver={ODBC Driver 18 for SQL Server};"
            f"Server={self.s.sql_server}.database.windows.net;"
            f"Database={self.s.sql_database};"
            "Authentication=ActiveDirectoryMsi;"
        )
        with pyodbc.connect(conn_str) as conn:
            cur = conn.cursor()
            cur.execute(query)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
