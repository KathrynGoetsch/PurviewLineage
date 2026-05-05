"""Idempotency tests for LineageEdge.process_qualified_name()."""
from __future__ import annotations

from purview_lineage.models import AssetRef, LineageEdge


def _ref(qn: str) -> AssetRef:
    return AssetRef(qualified_name=qn, type_name="DataSet", name=qn.split("/")[-1])


def test_same_inputs_produce_same_qn():
    a = LineageEdge(
        inputs=[_ref("a"), _ref("b")],
        outputs=[_ref("c")],
        process_name="p", source_system="adf", source_run_id="run-1",
    )
    b = LineageEdge(
        inputs=[_ref("b"), _ref("a")],  # order swapped
        outputs=[_ref("c")],
        process_name="p", source_system="adf", source_run_id="run-1",
    )
    assert a.process_qualified_name() == b.process_qualified_name()


def test_different_runs_produce_different_qn():
    """Critical: different runs MUST get different process_qns or we
    overwrite per the MS article warning."""
    a = LineageEdge(
        inputs=[_ref("a")], outputs=[_ref("c")],
        process_name="p", source_system="adf", source_run_id="run-1",
    )
    b = LineageEdge(
        inputs=[_ref("a")], outputs=[_ref("c")],
        process_name="p", source_system="adf", source_run_id="run-2",
    )
    assert a.process_qualified_name() != b.process_qualified_name()


def test_different_sources_produce_different_qn():
    """ADF and UC seeing the same logical write should NOT collide -
    they're different processes (ADF wrote the file, UC bound it to
    a table)."""
    a = LineageEdge(
        inputs=[_ref("a")], outputs=[_ref("c")],
        process_name="p", source_system="adf", source_run_id="x",
    )
    b = LineageEdge(
        inputs=[_ref("a")], outputs=[_ref("c")],
        process_name="p", source_system="unity_catalog", source_run_id="x",
    )
    assert a.process_qualified_name() != b.process_qualified_name()
