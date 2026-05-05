# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Event-triggered lineage stitcher
# MAGIC
# MAGIC Triggered by Event Grid via a Databricks Webhook Job when an ADF
# MAGIC pipeline finishes. Processes only that one run, so the lineage
# MAGIC shows up in Purview within a minute or two of the pipeline
# MAGIC succeeding.
# MAGIC
# MAGIC ## Wiring (one-time setup)
# MAGIC
# MAGIC 1. Event Grid system topic on the ADF resource, subscription
# MAGIC    filtering on `Microsoft.DataFactory.PipelineRunFinished`.
# MAGIC 2. Webhook handler: a Databricks Job with this notebook, run via
# MAGIC    the Jobs REST API. The webhook posts the event JSON as a job
# MAGIC    parameter named `event_payload`.
# MAGIC
# MAGIC The scheduled job (notebook 02) still runs nightly to backstop
# MAGIC anything that the event-driven path missed (eg if the webhook
# MAGIC was down for an hour).

# COMMAND ----------

# MAGIC %pip install azure-identity azure-mgmt-datafactory requests

# COMMAND ----------

import json
import os

dbutils.widgets.text("event_payload", "{}")
dbutils.widgets.text("purview_account", "your-purview-account")
dbutils.widgets.dropdown("api_flavor", "atlas", ["atlas", "datamap"])
dbutils.widgets.text("adf_subscription_id", "")
dbutils.widgets.text("adf_resource_group", "")
dbutils.widgets.text("adf_factory_name", "")

for w in ["purview_account", "api_flavor", "adf_subscription_id", "adf_resource_group", "adf_factory_name"]:
    os.environ[f"PURVIEW_LINEAGE_{w.upper()}"] = dbutils.widgets.get(w)

event = json.loads(dbutils.widgets.get("event_payload"))

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

from purview_lineage.settings import Settings
from purview_lineage.orchestrator import run_event_sync

settings = Settings.from_env()
settings.validate()

result = run_event_sync(spark, settings, event)
print(result)
dbutils.notebook.exit(str(result))
