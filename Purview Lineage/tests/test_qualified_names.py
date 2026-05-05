"""
Tests for the FQN normalizer.

Run with `pytest -q tests/test_qualified_names.py`. No Azure deps needed -
this module is pure-python by design so it can be tested locally without
a Purview tenant.
"""
from __future__ import annotations

import pytest

from purview_lineage.stitcher.qualified_names import (
    adls_to_fqn,
    parse_adls_uri,
    powerbi_dataset_to_fqn,
    sql_table_from_four_part_name,
    sql_table_to_fqn,
    uc_external_location_to_adls_fqn,
    uc_table_from_three_part_name,
    uc_table_to_fqn,
)


class TestAdls:
    @pytest.mark.parametrize(
        "uri,expected",
        [
            (
                "abfss://raw@mystorage.dfs.core.windows.net/sales/year=2024/month=01/file.parquet",
                "https://mystorage.dfs.core.windows.net/raw/sales/year=2024/month=01/file.parquet",
            ),
            (
                "abfs://raw@mystorage.dfs.core.windows.net/sales/file.parquet",
                "https://mystorage.dfs.core.windows.net/raw/sales/file.parquet",
            ),
            (
                "https://mystorage.dfs.core.windows.net/raw/sales/file.parquet",
                "https://mystorage.dfs.core.windows.net/raw/sales/file.parquet",
            ),
            (
                "https://mystorage.blob.core.windows.net/raw/sales/file.parquet",
                "https://mystorage.dfs.core.windows.net/raw/sales/file.parquet",
            ),
            (
                "https://mystorage.dfs.core.windows.net/raw",
                "https://mystorage.dfs.core.windows.net/raw",
            ),
        ],
    )
    def test_canonicalization(self, uri, expected):
        assert adls_to_fqn(uri) == expected

    def test_round_trip(self):
        """Two distinct collector outputs for the SAME physical asset must
        normalize to the same FQN. This is the property that makes
        stitching work."""
        adf_view = "abfss://trusted@acct.dfs.core.windows.net/sales/curated/v1/"
        uc_view  = "https://acct.dfs.core.windows.net/trusted/sales/curated/v1"
        assert adls_to_fqn(adf_view) == adls_to_fqn(uc_view)

    def test_unrecognized_returns_none(self):
        assert parse_adls_uri("file:///tmp/x.parquet") is None

    def test_uc_external_location_bridges_adls(self):
        # The whole point: a UC external table's storage_location must
        # produce the SAME FQN as the ADLS path the ADF scanner sees.
        adf_seen = adls_to_fqn(
            "abfss://trusted@acct.dfs.core.windows.net/sales/curated/v1"
        )
        uc_storage_loc = "abfss://trusted@acct.dfs.core.windows.net/sales/curated/v1"
        assert uc_external_location_to_adls_fqn(uc_storage_loc) == adf_seen


class TestUnityCatalog:
    def test_canonical(self):
        fqn = uc_table_to_fqn(
            "trusted", "sales", "fact_orders",
            "https://adb-1234.12.azuredatabricks.net",
        )
        assert fqn == (
            "https://adb-1234.12.azuredatabricks.net/catalogs/trusted/schemas/sales/tables/fact_orders"
        )

    def test_strips_protocol_and_trailing_slash(self):
        fqn1 = uc_table_to_fqn("c", "s", "t", "https://ws.azuredatabricks.net/")
        fqn2 = uc_table_to_fqn("c", "s", "t", "ws.azuredatabricks.net")
        assert fqn1 == fqn2

    def test_three_part_name(self):
        fqn = uc_table_from_three_part_name("trusted.sales.fact_orders", "https://ws.net")
        assert "/catalogs/trusted/schemas/sales/tables/fact_orders" in fqn

    def test_three_part_name_validation(self):
        with pytest.raises(ValueError):
            uc_table_from_three_part_name("not_three_parts", "ws")


class TestSql:
    def test_canonical(self):
        fqn = sql_table_to_fqn("myserver", "analytics", "dbo", "fact_sales")
        assert fqn == "mssql://myserver.database.windows.net/analytics/dbo/fact_sales"

    def test_idempotent_full_server(self):
        # Caller might pass either short or full server name.
        a = sql_table_to_fqn("myserver", "db", "dbo", "t")
        b = sql_table_to_fqn("myserver.database.windows.net", "db", "dbo", "t")
        assert a == b

    def test_four_part_name(self):
        fqn = sql_table_from_four_part_name("analytics.dbo.fact_sales", "myserver")
        assert fqn == "mssql://myserver.database.windows.net/analytics/dbo/fact_sales"


class TestPowerBI:
    def test_canonical(self):
        assert (
            powerbi_dataset_to_fqn("ws-uuid", "ds-uuid")
            == "https://app.powerbi.com/groups/ws-uuid/datasets/ds-uuid"
        )
