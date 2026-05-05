# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bootstrap Purview custom typedefs
# MAGIC
# MAGIC Run this **once per Purview tenant** (re-running is idempotent —
# MAGIC `force_update=true` is set under the hood).
# MAGIC
# MAGIC Registers the custom Process types that the stitcher uses:
# MAGIC
# MAGIC - `adf_copy_process`
# MAGIC - `databricks_uc_process`
# MAGIC - `uc_external_table_binding`
# MAGIC - `sql_proc_process`
# MAGIC - `powerbi_sql_binding`
# MAGIC
# MAGIC Prerequisites:
# MAGIC
# MAGIC - Cluster has Managed Identity attached and that identity has Purview
# MAGIC   **Data Source Administrator** (needed for typedef writes — Data
# MAGIC   Curator is not enough).
# MAGIC - The `purview_lineage` package is on the cluster (use a workspace
# MAGIC   library or `%pip install`).

# COMMAND ----------

# MAGIC %pip install azure-identity requests

# COMMAND ----------

import os

# Databricks job parameters - set these via job config or widgets
dbutils.widgets.text("purview_account", "your-purview-account")
dbutils.widgets.dropdown("api_flavor", "atlas", ["atlas", "datamap"])
dbutils.widgets.text("managed_identity_client_id", "")  # blank for system MI

os.environ["PURVIEW_LINEAGE_PURVIEW_ACCOUNT"] = dbutils.widgets.get("purview_account")
os.environ["PURVIEW_LINEAGE_API_FLAVOR"] = dbutils.widgets.get("api_flavor")
mi_id = dbutils.widgets.get("managed_identity_client_id")
if mi_id:
    os.environ["PURVIEW_LINEAGE_MANAGED_IDENTITY_CLIENT_ID"] = mi_id

# COMMAND ----------

from purview_lineage.settings import Settings
from purview_lineage.clients import build_client
from purview_lineage.typedefs import ALL_TYPEDEFS

settings = Settings.from_env()
settings.validate()
client = build_client(settings)

# COMMAND ----------

for tdf in ALL_TYPEDEFS:
    payload = tdf()
    name = payload["entityDefs"][0]["name"]
    print(f"Registering {name} ...")
    try:
        client.upload_typedef(payload)
        print(f"  OK")
    except Exception as exc:
        # 409 / ALREADY_EXISTS is fine - the client retries with PUT
        print(f"  {exc!r}")

print("Done.")
