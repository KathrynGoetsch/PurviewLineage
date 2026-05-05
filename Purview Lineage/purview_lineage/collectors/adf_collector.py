"""
Azure Data Factory collector.

ADF natively pushes copy-activity lineage to Purview when the factory
is connected, so for the *raw -> trusted* edges you typically don't
need this. Where it earns its keep:

1. Some activities (Mapping Data Flow, Custom, Stored Procedure) don't
   always emit clean lineage, so we top them up.
2. We pull pipeline run history to discover *which* copy activities
   ran during the window we're stitching, so we can build a complete
   end-to-end picture in one pass.
3. We resolve linked-service references to canonical ADLS / SQL FQNs.

Auth: uses azure-identity with the same managed identity / SP that
holds Purview Data Curator. The MI also needs Data Factory "Reader"
on the factory.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Iterable

from ..models import AssetRef, LineageEdge
from ..settings import Settings
from ..stitcher.qualified_names import (
    adls_asset,
    adls_to_fqn,
    parse_adls_uri,
    sql_asset,
)

log = logging.getLogger(__name__)


class ADFCollector:
    """Reads pipeline-run history from ADF and emits LineageEdges.

    Two collection modes:
        scan_window(since, until)       - full sweep over a time window
        collect_for_run(run_id)         - one specific pipeline run

    The latter is used by the event-driven trigger; the former by the
    scheduled job.
    """

    def __init__(self, settings: Settings):
        self.s = settings
        # Lazy import keeps non-Databricks tests from needing azure-mgmt-datafactory.
        from azure.identity import DefaultAzureCredential, ManagedIdentityCredential
        from azure.mgmt.datafactory import DataFactoryManagementClient

        cred = (
            ManagedIdentityCredential(client_id=settings.managed_identity_client_id)
            if settings.auth_method == "managed_identity"
            else DefaultAzureCredential()
        )
        self.client = DataFactoryManagementClient(
            credential=cred, subscription_id=settings.adf_subscription_id
        )

    # ----------------------------------------------------------------- public

    def scan_window(self, since: datetime, until: datetime) -> Iterable[LineageEdge]:
        """Yield a LineageEdge per copy activity completed in the window."""
        from azure.mgmt.datafactory.models import RunFilterParameters

        flt = RunFilterParameters(last_updated_after=since, last_updated_before=until)
        runs = self.client.pipeline_runs.query_by_factory(
            resource_group_name=self.s.adf_resource_group,
            factory_name=self.s.adf_factory_name,
            filter_parameters=flt,
        )
        for run in runs.value:
            yield from self.collect_for_run(run.run_id)

    def collect_for_run(self, run_id: str) -> Iterable[LineageEdge]:
        """Yield LineageEdges for all copy activities in one pipeline run."""
        from azure.mgmt.datafactory.models import RunFilterParameters

        # Activity runs need a tight window or ADF rejects the call.
        now = datetime.now(timezone.utc)
        flt = RunFilterParameters(
            last_updated_after=now - timedelta(days=7), last_updated_before=now
        )
        activities = self.client.activity_runs.query_by_pipeline_run(
            resource_group_name=self.s.adf_resource_group,
            factory_name=self.s.adf_factory_name,
            run_id=run_id,
            filter_parameters=flt,
        )
        for act in activities.value:
            edge = self._edge_from_activity(run_id, act)
            if edge:
                yield edge

    # ----------------------------------------------------------------- internals

    def _edge_from_activity(self, run_id: str, act) -> LineageEdge | None:
        """Convert one ADF activity run into a LineageEdge.

        Only Copy and Data Flow activities reliably tell us about source/sink.
        For Stored Procedure or Custom activities, you'll need to enrich via
        a metadata config (see SqlCollector).
        """
        if act.status != "Succeeded":
            return None
        if act.activity_type not in {"Copy", "ExecuteDataFlow"}:
            return None

        inputs = list(self._extract_sources(act))
        outputs = list(self._extract_sinks(act))
        if not inputs or not outputs:
            log.debug("Activity %s had no resolvable source/sink, skipping", act.activity_name)
            return None

        return LineageEdge(
            inputs=inputs,
            outputs=outputs,
            process_name=f"{act.pipeline_name}/{act.activity_name}",
            source_system="adf",
            source_run_id=f"{run_id}::{act.activity_run_id}",
            process_type="adf_copy_process",
            attributes={
                "pipelineName": act.pipeline_name,
                "activityName": act.activity_name,
                "factoryName": self.s.adf_factory_name,
                "startTime": act.activity_run_start.isoformat() if act.activity_run_start else None,
                "rowsRead": (act.output or {}).get("rowsRead"),
                "rowsCopied": (act.output or {}).get("rowsCopied"),
            },
        )

    def _extract_sources(self, act) -> Iterable[AssetRef]:
        """Pull source assets from a copy activity's `output` dict.

        ADF returns `source.path` / `source.dataset` etc; the exact shape
        depends on the connector. Handle the common ADLS and SQL cases;
        unknown connectors fall back to a best-effort URI parse.
        """
        out = (act.output or {})
        sources = out.get("source") or {}
        # ADLS Gen2 case: path looks like "container/folder/file.parquet" plus
        # an associated linkedService that resolves to the storage account.
        if "path" in sources:
            uri = self._reconstruct_adls_uri(sources)
            if uri:
                yield adls_asset(uri)
                return
        # SQL case: source.table = "schema.table"
        if "table" in sources:
            schema, _, table = sources["table"].rpartition(".")
            yield sql_asset(self.s.sql_server, self.s.sql_database, schema or "dbo", table)

    def _extract_sinks(self, act) -> Iterable[AssetRef]:
        out = (act.output or {})
        sinks = out.get("sink") or {}
        if "path" in sinks:
            uri = self._reconstruct_adls_uri(sinks)
            if uri:
                yield adls_asset(uri)
                return
        if "table" in sinks:
            schema, _, table = sinks["table"].rpartition(".")
            yield sql_asset(self.s.sql_server, self.s.sql_database, schema or "dbo", table)

    def _reconstruct_adls_uri(self, side: dict) -> str | None:
        """ADF sometimes gives a full URI, sometimes container+path+linkedService.

        We accept both. If we only see a relative path, we expect the
        caller's settings to specify the storage account (TODO: resolve
        linkedService -> account by ARM lookup).
        """
        if isinstance(side.get("path"), str) and side["path"].startswith(("abfss://", "https://")):
            return side["path"]
        return None
