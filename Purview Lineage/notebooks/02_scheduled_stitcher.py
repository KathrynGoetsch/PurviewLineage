# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Scheduled lineage stitcher (nightly)
# MAGIC
# MAGIC Sweeps ADF + Unity Catalog + SQL for the last 25 hours and upserts
# MAGIC every lineage edge into Purview. Idempotent — safe to re-run.
# MAGIC
# MAGIC Wire this up as a Databricks Job on a daily schedule. Recommend
# MAGIC running it on a Job cluster (not a personal cluster) with the
# MAGIC managed identity that holds Purview Data Curator.

# COMMAND ----------

# MAGIC %pip install azure-identity azure-mgmt-datafactory pyodbc requests

# COMMAND ----------

import os
from datetime import datetime, timedelta, timezone

# ---- widgets / parameters (override per environment) -----------------------
dbutils.widgets.text("purview_account", "your-purview-account")
dbutils.widgets.dropdown("api_flavor", "atlas", ["atlas", "datamap"])
dbutils.widgets.text("adf_subscription_id", "")
dbutils.widgets.text("adf_resource_group", "")
dbutils.widgets.text("adf_factory_name", "")
dbutils.widgets.text("databricks_workspace_url", "")
dbutils.widgets.text("uc_catalogs_to_scan", "raw,trusted,curated")
dbutils.widgets.text("sql_server", "")
dbutils.widgets.text("sql_database", "")
dbutils.widgets.text("sql_lineage_config_table", "ops.lineage_map")
dbutils.widgets.dropdown("dry_run", "false", ["true", "false"])

# Promote widgets -> env so Settings.from_env() picks them up.
for w in [
    "purview_account", "api_flavor", "adf_subscription_id", "adf_resource_group",
    "adf_factory_name", "databricks_workspace_url", "uc_catalogs_to_scan",
    "sql_server", "sql_database", "sql_lineage_config_table", "dry_run",
]:
    os.environ[f"PURVIEW_LINEAGE_{w.upper()}"] = dbutils.widgets.get(w)

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

from purview_lineage.settings import Settings
from purview_lineage.orchestrator import run_full_sync

settings = Settings.from_env()
settings.validate()

# COMMAND ----------

# Run the sweep. By default this looks back 25 hours (1-hour overlap with
# yesterday's run for safety). Override `since` / `until` if you want a
# bigger backfill.
result = run_full_sync(spark, settings)
print(result)

# COMMAND ----------

# Surface results to the Databricks job UI so you can alert on `failed > 0`.
dbutils.notebook.exit(str(result))
