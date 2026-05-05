"""
Centralized configuration.

Reads from (in order of precedence):
1. Constructor kwargs
2. Environment variables (uppercase, prefixed PURVIEW_LINEAGE_)
3. config/settings.yaml in the repo root (if present)

Designed to be Databricks-friendly: secrets sourced via dbutils.secrets
should be assigned to env vars in the notebook before importing the
package.
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from typing import Literal, Optional

log = logging.getLogger(__name__)


@dataclass
class Settings:
    # ----- Purview ----------------------------------------------------------
    purview_account: str = ""
    api_flavor: Literal["atlas", "datamap"] = "atlas"

    # ----- Auth -------------------------------------------------------------
    auth_method: Literal["managed_identity", "service_principal"] = "managed_identity"
    managed_identity_client_id: Optional[str] = None  # only for user-assigned MI
    sp_client_id: Optional[str] = None
    sp_client_secret: Optional[str] = None
    sp_tenant_id: Optional[str] = None

    # ----- ADF --------------------------------------------------------------
    adf_subscription_id: str = ""
    adf_resource_group: str = ""
    adf_factory_name: str = ""

    # ----- Unity Catalog ----------------------------------------------------
    databricks_workspace_url: str = ""   # https://adb-xxx.azuredatabricks.net
    uc_catalogs_to_scan: list[str] = field(default_factory=list)

    # ----- Azure SQL --------------------------------------------------------
    sql_server: str = ""                 # myserver (no .database.windows.net)
    sql_database: str = ""
    # Lineage between SQL tables can be inferred from a metadata config table
    # if you don't want to parse query plans:
    sql_lineage_config_table: Optional[str] = None  # eg "ops.lineage_map"

    # ----- Power BI ---------------------------------------------------------
    powerbi_workspace_id: Optional[str] = None
    powerbi_dataset_to_sql_table: dict = field(default_factory=dict)
    # ^ map of {powerbi_dataset_id: [sql_qualified_name, ...]}; bridges the
    # PBI scanner output to your SQL final tables.

    # ----- Behavior ---------------------------------------------------------
    dry_run: bool = False
    log_level: str = "INFO"

    # ------------------------------------------------------------------ class methods

    @classmethod
    def from_env(cls, **overrides) -> "Settings":
        """Build a Settings from PURVIEW_LINEAGE_* env vars + overrides."""
        kwargs: dict = {}
        # Map known fields to env var names
        for fname in cls.__dataclass_fields__:
            env_key = f"PURVIEW_LINEAGE_{fname.upper()}"
            if env_key in os.environ:
                raw = os.environ[env_key]
                # crude type coerce: bool / list / dict for the few fields that need it
                if fname == "dry_run":
                    kwargs[fname] = raw.lower() in {"1", "true", "yes"}
                elif fname == "uc_catalogs_to_scan":
                    kwargs[fname] = [c.strip() for c in raw.split(",") if c.strip()]
                else:
                    kwargs[fname] = raw
        kwargs.update(overrides)
        return cls(**kwargs)

    def validate(self) -> None:
        """Raise ValueError if minimum required settings aren't present."""
        missing = [n for n in ["purview_account"] if not getattr(self, n)]
        if missing:
            raise ValueError(f"Missing required Settings: {missing}")
