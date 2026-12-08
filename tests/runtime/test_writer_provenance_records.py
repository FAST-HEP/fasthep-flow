from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from tests.builders import execution_node

from hepflow.build_layout import ensure_build_layout
from hepflow.model.io import OutputResult
from hepflow.model.plan import (
    ExecutionPartition,
    ExecutionPlan,
    PlanInputRef,
)
from hepflow.runtime.provenance import (
    format_provenance_artifact,
    format_provenance_graph,
    format_provenance_summary,
    write_artifact_provenance_records,
)
from hepflow.runtime.writer_manifests import write_writer_manifests

ROOT_FILE = Path("artifacts") / "files" / "selected" / "data" / "0_0.root"


@pytest.fixture
def written_selected_events(tmp_path: Path) -> OutputResult:
    """One writer sink's output, written through ``write_writer_manifests`` below ``tmp_path``."""
    ensure_build_layout(tmp_path)
    plan = ExecutionPlan(provenance={"run_id": "run-123"})
    plan.add_node(
        execution_node(
            "write.SelectedEvents.0",
            role="sink",
            impl="root_tree",
            inputs=[
                PlanInputRef(
                    node_id="stage.SelectedEvents",
                    output_name="stream",
                    input_name="target",
                )
            ],
            outputs={"artifact": "artifact"},
        )
    )
    output = OutputResult(
        kind="artifact",
        path=str(tmp_path / ROOT_FILE),
        metadata={
            "writer_manifest": {
                "kind": "root_tree",
                "name": "selected",
                "node_id": "write.SelectedEvents.0",
                "input_node": "stage.SelectedEvents",
                "tree": "events",
                "format": "rntuple",
                "root_classname": "ROOT::RNTuple",
                "path": "artifacts/files/selected/data/0_0.root",
                "path_type": "relative_to_outdir",
                "dataset": "data",
                "partition": 0,
                "attempt": 0,
                "entries": 12,
                "size_bytes": 345,
            }
        },
    )
    partition = ExecutionPartition(
        id="events__data__0",
        dataset="data",
        source="events",
        file="data/CMS/Zmumu/data.root",
        part="0_0",
    )
    write_writer_manifests(
        plan,
        stores=[{("write.SelectedEvents.0", "artifact"): output}],
        partitions=[partition],
        outdir=tmp_path,
    )
    return output


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _writer_file(tmp_path: Path) -> dict[str, Any]:
    manifest = _read_json(tmp_path / "artifacts/files/selected/manifest.json")
    return manifest["datasets"]["data"]["files"][0]


def test_writer_manifest_records_format_and_entries(
    tmp_path: Path, written_selected_events: OutputResult
) -> None:
    writer_manifest = _read_json(tmp_path / "artifacts/files/selected/manifest.json")
    assert writer_manifest["total_entries"] == 12
    assert writer_manifest["format"] == "rntuple"
    assert writer_manifest["root_classname"] == "ROOT::RNTuple"
    writer_file = _writer_file(tmp_path)
    assert writer_file["path_type"] == "relative_to_outdir"
    assert writer_file["format"] == "rntuple"
    assert writer_file["root_classname"] == "ROOT::RNTuple"


def test_provenance_manifest_indexes_the_record_and_links_the_writer_file(
    tmp_path: Path, written_selected_events: OutputResult
) -> None:
    output = written_selected_events
    manifest = _read_json(tmp_path / "artifacts/provenance/manifest.json")
    [entry] = manifest["records"]
    assert manifest["version"] == "3.0"
    assert manifest["run_id"] == "run-123"
    assert manifest["execution"] == "artifacts/provenance/execution.json"
    assert entry == {
        "artifact": "artifacts/files/selected/data/0_0.root",
        "kind": "root_tree",
        "node_id": "write.SelectedEvents.0",
        "record": entry["record"],
        "record_hash": entry["record_hash"],
    }
    assert entry["record_hash"].startswith("sha256:")
    linked = {"record": entry["record"], "record_hash": entry["record_hash"]}
    assert _writer_file(tmp_path)["provenance"] == linked
    assert output.provenance == linked
    assert output.metadata["provenance"] == linked
    assert output.metadata["writer_manifest"]["provenance"] == linked


def test_execution_record_lists_workflow_partitions_and_node_executions(
    tmp_path: Path, written_selected_events: OutputResult
) -> None:
    execution = _read_json(tmp_path / "artifacts/provenance/execution.json")
    assert execution["version"] == "3.0"
    assert execution["run_id"] == "run-123"
    assert execution["workflow"] == {
        "normalized": "compile/normalized.yaml",
        "graph": "graph/graph.json",
        "plan": "compile/plan.yaml",
    }
    assert "python_version" in execution["execution"]
    assert execution["partitions"] == [
        {
            "id": "events__data__0",
            "dataset": "data",
            "file": "data/CMS/Zmumu/data.root",
            "source": "events",
            "part": "0_0",
            "start": None,
            "stop": None,
        }
    ]
    assert execution["node_executions"] == [
        {
            "id": "write.SelectedEvents.0::events__data__0",
            "node_id": "write.SelectedEvents.0",
            "partition_id": "events__data__0",
        }
    ]


def test_artifact_record_names_producer_and_inputs_only(
    tmp_path: Path, written_selected_events: OutputResult
) -> None:
    manifest = _read_json(tmp_path / "artifacts/provenance/manifest.json")
    record = _read_json(tmp_path / manifest["records"][0]["record"])
    assert record["artifact"] == {
        "path": "artifacts/files/selected/data/0_0.root",
        "path_type": "relative_to_outdir",
        "kind": "root_tree",
    }
    for run_level in ("workflow", "software", "execution", "data"):
        assert run_level not in record
    assert record["producer"] == {
        "node_id": "write.SelectedEvents.0",
        "partition_id": "events__data__0",
        "execution_id": "write.SelectedEvents.0::events__data__0",
    }
    assert record["inputs"] == [{"partition_id": "events__data__0"}]


def test_provenance_summary_and_artifact_text(
    tmp_path: Path, written_selected_events: OutputResult
) -> None:
    summary_text = format_provenance_summary(tmp_path)
    assert "Run ID: run-123" in summary_text
    assert "Records: 1" in summary_text
    assert "Artifact kinds: root_tree=1" in summary_text
    assert "Datasets: data" in summary_text

    artifact_text = format_provenance_artifact(tmp_path / ROOT_FILE)
    assert "Artifact: artifacts/files/selected/data/0_0.root" in artifact_text
    assert "node: write.SelectedEvents.0" in artifact_text
    assert "events__data__0 dataset=data source=events" in artifact_text
    assert "file=data/CMS/Zmumu/data.root" in artifact_text
    assert "graph: graph/graph.json" in artifact_text


def _write_selected_events_graph(tmp_path: Path) -> None:
    def node(node_id: str, role: str, impl: str, extra: str = "") -> dict[str, str]:
        payload = f"GraphNode(id='{node_id}', role='{role}', impl='{impl}'{extra})"
        return {"id": node_id, "payload": payload}

    graph = {
        "nodes": [
            node(
                "read.events",
                "source",
                "root_tree",
                ", meta={'source_name': 'events'}",
            ),
            node("stage.SelectedEvents", "transform", "hep.selection"),
            node("write.SelectedEvents.0", "sink", "root_tree"),
            node("observe.schema.0", "observer", "hep.schema_snapshot"),
        ],
        "edges": [
            {"source": "read.events", "target": "stage.SelectedEvents"},
            {"source": "stage.SelectedEvents", "target": "write.SelectedEvents.0"},
            {"source": "stage.SelectedEvents", "target": "observe.schema.0"},
        ],
    }
    (tmp_path / "graph").mkdir(parents=True, exist_ok=True)
    (tmp_path / "graph" / "graph.json").write_text(json.dumps(graph), encoding="utf-8")


def test_provenance_graph_renders_as_mermaid_and_json_without_observers(
    tmp_path: Path, written_selected_events: OutputResult
) -> None:
    _write_selected_events_graph(tmp_path)

    mermaid = format_provenance_graph(tmp_path / ROOT_FILE)
    assert "flowchart TD" in mermaid
    assert "read_events" in mermaid
    assert "stage_SelectedEvents" in mermaid
    assert "write_SelectedEvents_0" in mermaid
    assert "producer" in mermaid
    assert "produces: root_tree" in mermaid
    assert "inputs: data" in mermaid
    assert "observe_schema_0" not in mermaid

    graph_json = json.loads(
        format_provenance_graph(tmp_path / ROOT_FILE, output_format="json")
    )
    assert [node["id"] for node in graph_json["nodes"]] == [
        "read.events",
        "stage.SelectedEvents",
        "write.SelectedEvents.0",
    ]
    assert graph_json["producer"]["node_id"] == "write.SelectedEvents.0"
    assert graph_json["inputs"] == [{"partition_id": "events__data__0"}]
    assert graph_json["related_records"][0]["artifact"] == (
        "artifacts/files/selected/data/0_0.root"
    )


def test_generic_output_result_gets_provenance_record(tmp_path: Path) -> None:
    ensure_build_layout(tmp_path)
    plan = ExecutionPlan(provenance={"run_id": "run-456"})
    plan.add_node(
        execution_node(
            "render.SelectedEvents.0",
            role="sink",
            impl="hep.render.hist1d",
            inputs=[
                PlanInputRef(
                    node_id="stage.SelectedEvents",
                    output_name="hist",
                    input_name="target",
                )
            ],
            outputs={"artifact": "artifact"},
        )
    )
    output = OutputResult(
        kind="artifact",
        path="artifacts/plots/selected.png",
    )
    store = {("render.SelectedEvents.0", "artifact"): output}

    write_writer_manifests(plan, stores=[store], outdir=tmp_path)

    provenance_manifest = json.loads(
        (tmp_path / "artifacts" / "provenance" / "manifest.json").read_text(
            encoding="utf-8"
        )
    )
    assert provenance_manifest["records"] == [
        {
            "artifact": "artifacts/plots/selected.png",
            "kind": "artifact",
            "node_id": "render.SelectedEvents.0",
            "record": provenance_manifest["records"][0]["record"],
            "record_hash": provenance_manifest["records"][0]["record_hash"],
        }
    ]
    assert output.provenance == {
        "record": provenance_manifest["records"][0]["record"],
        "record_hash": provenance_manifest["records"][0]["record_hash"],
    }
    execution = json.loads((tmp_path / provenance_manifest["execution"]).read_text())
    assert execution["node_executions"] == [
        {
            "id": "render.SelectedEvents.0",
            "node_id": "render.SelectedEvents.0",
        }
    ]
    record = json.loads(
        (tmp_path / provenance_manifest["records"][0]["record"]).read_text(
            encoding="utf-8"
        )
    )
    assert record["artifact"] == {
        "path": "artifacts/plots/selected.png",
        "path_type": "relative_to_outdir",
        "kind": "artifact",
    }
    assert "workflow" not in record
    assert "software" not in record
    assert "execution" not in record
    assert "data" not in record
    assert record["producer"] == {
        "node_id": "render.SelectedEvents.0",
        "execution_id": "render.SelectedEvents.0",
    }
    assert record["inputs"] == []


def test_provenance_record_supports_multiple_input_partitions(tmp_path: Path) -> None:
    ensure_build_layout(tmp_path)
    plan = ExecutionPlan(provenance={"run_id": "run-merged"})
    inputs = [
        {
            "id": "events__data__0",
            "dataset": "data",
            "source": "events",
            "file": "data/a.root",
            "part": "0_0",
            "start": 0,
            "stop": 10,
        },
        {
            "id": "events__data__1",
            "dataset": "data",
            "source": "events",
            "file": "data/b.root",
            "part": "1_0",
            "start": 10,
            "stop": 20,
        },
    ]

    write_artifact_provenance_records(
        plan=plan,
        writer_records=[
            {
                "kind": "root_tree",
                "node_id": "merge.SelectedEvents.0",
                "input_node": "write.SelectedEvents.0",
                "path": "artifacts/files/merged/data.root",
                "path_type": "relative_to_outdir",
                "dataset": "data",
                "partition": 0,
                "attempt": 0,
                "inputs": inputs,
            }
        ],
        outdir=tmp_path,
    )

    manifest = json.loads(
        (tmp_path / "artifacts" / "provenance" / "manifest.json").read_text(
            encoding="utf-8"
        )
    )
    record = json.loads(
        (tmp_path / manifest["records"][0]["record"]).read_text(encoding="utf-8")
    )
    assert record["producer"] == {
        "node_id": "merge.SelectedEvents.0",
        "partition_id": "events__data__0",
        "execution_id": "merge.SelectedEvents.0::events__data__0",
    }
    assert record["inputs"] == [
        {"partition_id": "events__data__0"},
        {"partition_id": "events__data__1"},
    ]
