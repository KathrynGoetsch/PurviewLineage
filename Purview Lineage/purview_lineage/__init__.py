"""
purview_lineage
===============

End-to-end lineage stitching for Microsoft Purview, designed to run on
Azure Databricks.

Bridges three lineage sources into a single Purview lineage graph:

    ADF copy activities  ──► ADLS Gen2 (raw)  ──► ADLS Gen2 (trusted)
                                                       │
                                                       ▼
                                  Unity Catalog external tables
                                                       │
                                                       ▼
                                          SQL staging  ──► SQL final
                                                                 │
                                                                 ▼
                                                            Power BI

Top-level entry points:

    from purview_lineage.orchestrator import run_full_sync, run_event_sync
    from purview_lineage.clients.factory import build_client

References
----------
- Microsoft TechNet UK: "Injecting lineage and attributes into Microsoft
  Purview – Part 1 / Part 2" (Nicholas Hurt, August 2022)
- Apache Atlas v2 REST API
- Microsoft Purview Data Map (2023-09-01) API
"""

__version__ = "0.1.0"
