# Purview Lineage Stitcher

End-to-end lineage stitching for Microsoft Purview, designed to run on Azure Databricks.

The package bridges three lineage sources that Purview's built-in scanners do not connect on their own:

```
ADF copy activities ──► ADLS Gen2 (raw) ──► ADLS Gen2 (trusted)
                                                  │
                                                  ▼
                              Unity Catalog external tables (lineage hidden from Purview today)
                                                  │
                                                  ▼
                                    SQL staging ──► SQL final
                                                          │
                                                          ▼
                                                     Power BI
```

The result is a single connected lineage graph in Purview that follows a row of data from the ADF copy that landed it in raw, through the Databricks transformations, into the SQL final table, and out to the Power BI dataset that consumes it.

## Why this is needed

Microsoft's [TechNet UK series](https://www.microsoft.com/en-gb/industry/blog/technetuk/2022/08/12/injecting-lineage-and-attributes-into-microsoft-purview-part-1/) walks through how to inject custom lineage into Purview using the Atlas REST API. That gives you the *mechanism*. What it does not give you is the *integration* — the part where you go and read what ADF did, what Unity Catalog tracked, and what SQL is doing, normalize it, and push it in idempotently. That is what this package does.

The specific pain point this solves for your environment is Unity Catalog with external tables. Purview's UC scanner sees the tables, but because they are external the lineage edges that UC tracks internally (in `system.access.table_lineage`) are not surfaced. We read those system tables directly and emit the missing edges, including the bridge from each external table to the underlying ADLS path that ADF wrote — which is what closes the gap between the ADF chain and the UC chain.

## Architecture

```
purview_lineage/
├── auth/                       Managed Identity / SP credential providers
├── clients/
│   ├── base.py                 Abstract PurviewClient interface
│   ├── atlas_client.py         Classic /catalog/api/atlas/v2 implementation
│   ├── datamap_client.py       New /datamap/api implementation (api-version 2023-09-01)
│   └── factory.py              build_client(settings) — picks one
├── collectors/
│   ├── adf_collector.py        Pulls copy activity history via azure-mgmt-datafactory
│   ├── unity_catalog_collector.py   Reads system.access.table_lineage + information_schema
│   └── sql_collector.py        Reads ops.lineage_map config table + Power BI binding
├── stitcher/
│   └── qualified_names.py      THE critical module — FQN canonicalization
├── models.py                   AssetRef, LineageEdge, deterministic process_qn hashing
├── settings.py                 Centralized config, env-driven
├── orchestrator.py             run_full_sync() and run_event_sync() entry points
└── typedefs.py                 Custom Atlas process types

notebooks/
├── 01_setup_typedefs.py        One-time: register custom process types in Purview
├── 02_scheduled_stitcher.py    Daily Databricks Job: full ADF + UC + SQL sweep
└── 03_event_handler.py         Event-Grid-triggered: per-pipeline-run latency

config/
├── settings.example.yaml       What every Settings field means
└── sql_lineage_config_DDL.sql  DDL for ops.lineage_map (the SQL-side config table)

tests/
├── test_qualified_names.py     Most important tests in the repo
└── test_models.py              process_qn idempotency / collision tests
```

### The two design choices that matter

**1. FQN normalization is the linchpin.** Two collectors that point at the same physical asset *must* produce the same `qualified_name`. If they do not, you get duplicate orphaned assets in Purview and lineage stops at each disconnect. The `qualified_names.py` module canonicalizes ADLS paths regardless of whether they came in as `abfss://`, `https://...dfs.`, or `https://...blob.`, and it canonicalizes UC table names by stripping the workspace URL's protocol. This is why I wrote a unit test specifically for "ADF view of a path and UC view of the same path normalize to the same FQN" — it is the property the whole package depends on.

**2. Idempotency comes from the process_qualified_name.** Per the MS article's loud warning: re-using a process qualified name *overwrites* the existing process and you lose lineage. So `LineageEdge.process_qualified_name()` is a deterministic hash of `(source_system, source_run_id, sorted inputs, sorted outputs)`. Same logical event ⇒ same QN ⇒ idempotent upsert. Different runs of the same pipeline ⇒ different QNs ⇒ no overwrite.

### How an asset becomes a Purview entity

A `LineageEdge` carries a list of input `AssetRef`s and a list of output `AssetRef`s. `AtlasPurviewClient.upsert_lineage_edge()` builds an Atlas bulk-entity payload with negative GUIDs (which Atlas treats as "create-or-resolve by qualifiedName") and posts it. If the input/output already exists in Purview from a real scan, the negative-GUID entity resolves to it; if not, Atlas creates a placeholder that real scanning will later fill in. Either way the lineage edge exists.

## Authentication

The factory builds either a `ManagedIdentityPurviewCredential` (Databricks cluster MI) or a `ServicePrincipalPurviewCredential`. Both use `azure-identity` for token caching/refresh, both target the `https://purview.azure.net/.default` scope. You picked Managed Identity, so the cluster needs:

- A system-assigned or user-assigned managed identity attached to it.
- That identity granted **Data Curator** on the Purview collection(s) you write to (Data Source Administrator if you also want to register custom typedefs).
- That identity granted **Reader** on the ADF resource (so we can list pipeline runs).
- That identity granted permissions to read `system.access.table_lineage` and the `information_schema` of any catalog you scan.
- That identity allowed to AAD-authenticate to Azure SQL with at least `db_datareader` on the lineage config table.

## Triggering

You picked both — scheduled baseline plus event-driven top-up. The setup:

| Trigger | Notebook | Cadence | Scope |
|---|---|---|---|
| Daily Databricks Job | `02_scheduled_stitcher.py` | Once a day, ~02:00 UTC | Last 25 hours of ADF + UC + SQL — overlap with previous run is intentional |
| Event Grid → Webhook Job | `03_event_handler.py` | On every `Microsoft.DataFactory.PipelineRunFinished` | One pipeline run only |

The scheduled job exists to backstop the event-driven path. If Event Grid drops events or the webhook job is down, the daily sweep catches up. Idempotency makes this safe — re-stitching the same edges is a no-op.

## Where the agentic / AI piece fits (Phase 2)

You picked Phase 1 for now. Capturing the Phase 2 design here so it is ready when you want it — and because it sharpens the case for the Phase 1 design choices.

There are four places where an LLM-backed agent buys you something a deterministic stitcher cannot:

1. **Fuzzy asset matching.** When the FQN normalizer fails (because a new collector hits a path shape we did not anticipate, or because someone renames a SQL schema), the deterministic code creates a duplicate. An agent that sees the candidate FQN and the existing Purview catalog can usually identify the correct asset and either remap or flag it as a new asset for human review. Build this with the Databricks Foundation Model APIs (Llama / Claude / DBRX) and a small tool surface that calls `client.find_by_qualified_name`, `client.search`, and a write-only `quarantine_for_review`. The agent's job is *not* to push to Purview directly — it is to reduce the human-review queue.

2. **T-SQL parsing for automatic SQL lineage.** The `SqlCollector` today reads a config table because parsing arbitrary T-SQL into source/target table edges is brittle when done with regex. An LLM that takes a stored procedure body and is asked "list the source tables and target tables this proc reads from and writes to, as JSON" is reliable at this and removes the need for the config table. Cache the result keyed on `OBJECT_DEFINITION` hash so you only re-prompt when the proc changes.

3. **Schema drift annotations on lineage edges.** When the column count or column types on an output table differ between this run and the previous run, that is interesting metadata to attach to the lineage edge as a Purview attribute (using the technique from Part 2 of the MS article). An agent makes the call about what is significant ("`varchar(50)` → `varchar(100)` is a benign widening, ignore"; "`decimal(18,2)` → `decimal(10,2)` lost precision, attach a warning attribute").

4. **Natural-language lineage queries.** A chat surface in Databricks ("show me everything downstream of `raw.sales.orders` that ends up in a Power BI report") that translates to Atlas DSL search queries. Use the Mosaic AI Agent Framework — it gives you a managed retrieval and tool-calling stack, and it can register the Purview client itself as a tool so the agent can do read-only graph queries.

The reason these are Phase 2 and not Phase 1: each one becomes much easier *because* Phase 1 normalized everything into deterministic FQNs and a clean `LineageEdge` model. Building the agent first would mean it had to handle three different shapes of source data instead of one shape of stitcher output.

## Knowledge graph layer (optional)

Purview is already a graph under the hood, so adding a separate KG layer is only worthwhile when you need one of: federation with non-Purview systems (JIRA, ServiceNow, GitHub), Cypher/SPARQL-style traversals, transitive reasoning that Purview does not do (eg PII propagation along lineage), or a structured retrieval layer for an LLM agent. If none of those apply, stay in Purview and skip this.

When they do apply, the package ships a Databricks-native KG layer that materializes the catalog as Delta tables and queries them with GraphFrames + Spark SQL. Keeps everything in your existing security boundary, no Neo4j or triple store required.

```
purview_lineage/knowledge_graph/
├── graph_model.py         Node / edge schemas (NODE_SCHEMA, EDGE_SCHEMA)
├── exporter.py            Pulls Purview entities + relationships into kg.nodes / kg.edges
├── enricher.py            Applies ontology rules + transitive PII propagation
├── queries.py             downstream_of(), upstream_of(), blast_radius(), find_paths()
├── rdf_export.py          Optional Turtle/RDF emission, PROV-O aligned
└── embeddings.py          Builds node summaries for Mosaic AI Vector Search

config/ontology.example.yaml    Glossary terms + assignment rules + classification rules
notebooks/04_build_knowledge_graph.py   Driver: builds, enriches, queries, exports
```

The graph is a derivative, not a primary store. Purview remains the source of truth; full-overwrite refresh eliminates the stale-node bug. Edge types are extensible — bring in JIRA tickets as additional `references` edges in the same `kg.edges` table without touching Purview. Reasoning runs as iterative Spark SQL with a fixed-point loop; `infer_pii_propagation()` is the canonical example, copy that pattern for other rules.

The RDF export aligns lineage edges with W3C PROV-O (`prov:wasDerivedFrom`, `prov:used`) and glossary edges with SKOS, so downstream SPARQL tooling treats it as standard provenance data.

## Mapping to the Microsoft TechNet articles

| MS article concept | Where in this package |
|---|---|
| `AtlasEntity` placeholder | `AtlasPurviewClient.upsert_lineage_edge` builds them with negative GUIDs |
| `AtlasProcess` linking inputs to outputs | Same method — builds the process entity |
| Unique `process_qn` warning | `LineageEdge.process_qualified_name()` deterministic hash |
| Custom process typedef via `EntityTypeDef` | `purview_lineage/typedefs.py` + `01_setup_typedefs.py` |
| Managed attributes (Part 2) | Hung off `LineageEdge.attributes` and pushed via `upsert_lineage_edge` |
| Acronym auto-tagging (Part 2 use case) | Phase 2 — fits cleanly into the agent layer |

## Running the tests

The FQN tests are the most valuable and run with no Azure dependencies:

```bash
pip install pytest
pytest -q tests/
```

These specifically guard against the regression where two collector views of the same physical asset start producing different FQNs — the failure mode that breaks lineage stitching most often in practice.

## Open questions / next steps

- **`linkedService` resolution.** The ADF collector currently expects copy activities to expose full ADLS URIs. Some activities only give `path` + `linkedServiceName`. Resolving the linkedService → storage account requires an extra ARM call. Add when we hit it.
- **Column-level lineage.** Atlas supports `columnMapping` on the process entity, and the model has a slot for it. The UC collector could fill it from `system.access.column_lineage`. Wire up after the table-level path is verified end-to-end.
- **Backfill.** For the first run, set `since` to one or two months back rather than 25 hours. Watch for ADF API rate limits on the activity history endpoint — paginate if you hit them.

## References

- [Injecting lineage and attributes into Microsoft Purview – Part 1](https://www.microsoft.com/en-gb/industry/blog/technetuk/2022/08/12/injecting-lineage-and-attributes-into-microsoft-purview-part-1/) (Nicholas Hurt, TechNet UK, August 2022)
- [Injecting lineage and attributes into Microsoft Purview – Part 2](https://www.microsoft.com/en-gb/industry/blog/technetuk/2022/08/24/injecting-lineage-and-attributes-into-microsoft-purview-part-2/)
- [PyApacheAtlas](https://github.com/wjohnson/pyapacheatlas) — useful reference for Atlas payload shapes (we re-implement rather than depend on it)
- [Microsoft Purview Data Map REST API](https://learn.microsoft.com/en-us/rest/api/purview/datamapdataplane)
- Apache Atlas v2 REST API documentation
