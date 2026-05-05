"""
Custom Atlas type definitions used by this package.

Each LineageEdge becomes a process entity in Purview. The MS article
notes that you can use the built-in "Process" type, but a custom type
gives us per-source attributes (pipelineName for ADF, ucEntityId for
Databricks, etc) that show up as searchable facets in the Purview UI.

Run `notebooks/01_setup_typedefs.py` once per Purview tenant to
register these. Re-running is safe (force_update=true).
"""
from __future__ import annotations

from typing import Any


def _attr(name: str, type_name: str = "string", optional: bool = True) -> dict:
    return {
        "name": name,
        "typeName": type_name,
        "isOptional": optional,
        "cardinality": "SINGLE",
        "valuesMinCount": 0 if optional else 1,
        "valuesMaxCount": 1,
        "isUnique": False,
        "isIndexable": False,
    }


def adf_copy_process_typedef() -> dict:
    return {
        "entityDefs": [
            {
                "category": "ENTITY",
                "name": "adf_copy_process",
                "superTypes": ["Process"],
                "description": "ADF Copy / Data Flow activity bridging source to sink.",
                "attributeDefs": [
                    _attr("pipelineName"),
                    _attr("activityName"),
                    _attr("factoryName"),
                    _attr("startTime"),
                    _attr("rowsRead", type_name="long"),
                    _attr("rowsCopied", type_name="long"),
                ],
            }
        ]
    }


def databricks_uc_process_typedef() -> dict:
    return {
        "entityDefs": [
            {
                "category": "ENTITY",
                "name": "databricks_uc_process",
                "superTypes": ["Process"],
                "description": "Unity Catalog runtime lineage event (notebook / job / DLT pipeline).",
                "attributeDefs": [
                    _attr("ucEntityType"),
                    _attr("ucEntityId"),
                    _attr("eventTime"),
                    _attr("workspaceUrl"),
                ],
            }
        ]
    }


def uc_external_table_binding_typedef() -> dict:
    return {
        "entityDefs": [
            {
                "category": "ENTITY",
                "name": "uc_external_table_binding",
                "superTypes": ["Process"],
                "description": "Static binding between a UC external table and its ADLS storage path.",
                "attributeDefs": [
                    _attr("dataSourceFormat"),
                    _attr("storageLocation"),
                ],
            }
        ]
    }


def sql_proc_process_typedef() -> dict:
    return {
        "entityDefs": [
            {
                "category": "ENTITY",
                "name": "sql_proc_process",
                "superTypes": ["Process"],
                "description": "SQL stored procedure / job that loads staging -> final.",
                "attributeDefs": [
                    _attr("procName"),
                    _attr("updatedAt"),
                ],
            }
        ]
    }


def powerbi_sql_binding_typedef() -> dict:
    return {
        "entityDefs": [
            {
                "category": "ENTITY",
                "name": "powerbi_sql_binding",
                "superTypes": ["Process"],
                "description": "Binds Power BI dataset to its underlying Azure SQL tables.",
                "attributeDefs": [
                    _attr("powerBiWorkspaceId"),
                ],
            }
        ]
    }


ALL_TYPEDEFS = [
    adf_copy_process_typedef,
    databricks_uc_process_typedef,
    uc_external_table_binding_typedef,
    sql_proc_process_typedef,
    powerbi_sql_binding_typedef,
]
