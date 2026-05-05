"""Tests for the knowledge graph model and helpers that don't require Spark."""
from __future__ import annotations

import pytest

from purview_lineage.knowledge_graph.graph_model import KGEdge, KGNode, EdgeType
from purview_lineage.knowledge_graph.enricher import _build_where
from purview_lineage.knowledge_graph.rdf_export import _iri, _predicate_for


class TestEdgeWhereClause:
    def test_type_name_only(self):
        sql = _build_where({"type_name": ["azure_sql_db_table", "databricks_table"]})
        assert "n.type_name IN ('azure_sql_db_table','databricks_table')" in sql

    def test_name_regex_only(self):
        sql = _build_where({"name_regex": "(?i).*customer.*"})
        assert sql == "n.display_name RLIKE '(?i).*customer.*'"

    def test_combined(self):
        sql = _build_where({
            "type_name": ["azure_sql_db_table"],
            "name_regex": "(?i)fact_.*",
        })
        assert "n.type_name IN" in sql
        assert "RLIKE '(?i)fact_.*'" in sql
        assert " AND " in sql

    def test_id_regex(self):
        sql = _build_where({"id_regex": ".*/customers?/.*"})
        assert sql == "n.id RLIKE '.*/customers?/.*'"

    def test_empty_matcher(self):
        assert _build_where({}) == ""


class TestRdfHelpers:
    def test_iri_passthrough_for_urls(self):
        assert _iri("https://acct.dfs.core.windows.net/raw/sales") == \
               "https://acct.dfs.core.windows.net/raw/sales"

    def test_iri_encodes_arbitrary_id(self):
        iri = _iri("term://Customer Lifetime Value")
        assert " " not in iri
        assert iri.startswith("https://example.org/kg/")

    def test_predicate_mapping(self):
        pytest.importorskip("rdflib")
        pred = _predicate_for("lineage")
        assert "prov" in str(pred)
        assert "wasDerivedFrom" in str(pred)

    def test_unknown_predicate_falls_back(self):
        pytest.importorskip("rdflib")
        pred = _predicate_for("custom_thing")
        assert "custom_thing" in str(pred)


class TestEdgeTypeConstants:
    def test_lineage_split(self):
        assert EdgeType.LINEAGE != EdgeType.LINEAGE_IN

    def test_skos_broader_uses_namespaced_form(self):
        assert EdgeType.BROADER == "skos:broader"


class TestKGNode:
    def test_defaults(self):
        n = KGNode(id="x", type_name="DataSet")
        assert n.classifications == []
        assert n.glossary_terms == []
        assert n.attributes == {}
        assert n.source_system == "purview"

    def test_kg_edge_defaults(self):
        e = KGEdge(src_id="a", dst_id="b", edge_type="lineage")
        assert e.inferred is False
        assert e.confidence == 1.0
        assert e.process_id is None
