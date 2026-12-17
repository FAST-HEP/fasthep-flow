from __future__ import annotations

from typing import Any

import pytest
from tests.builders import plan_from, scale_doc, source_workflow, stage_doc

from hepflow.compiler.field_sets import (
    Finding,
    SourceFields,
    StageFields,
    UnmatchedHandoffError,
    WriterFields,
    compare_stage_fields,
    describe_stage_fields,
)

WRITE_PATH = "artifacts/files/skims/x/{dataset}/{part}.root"
READ_PATH = "build/run/artifacts/files/skims/x/dy/0_0.root"


def producer(
    produced: set[str],
    *,
    read: set[str] = frozenset(),  # type: ignore[assignment]
    unknown: set[str] = frozenset(),  # type: ignore[assignment]
    table: str | None = "events",
    generated: tuple[str, ...] = (),
) -> StageFields:
    return StageFields(
        "skim.yaml",
        (
            SourceFields(
                "events", "Events", ("nano.root",), frozenset(read), frozenset()
            ),
        ),
        (
            WriterFields(
                "write.Skim.0",
                WRITE_PATH,
                table,
                frozenset(produced),
                frozenset(unknown),
                generated,
            ),
        ),
    )


def consumer(
    name: str,
    required: set[str],
    *,
    wildcards: set[str] = frozenset(),  # type: ignore[assignment]
    table: str | None = "events",
    files: tuple[str, ...] = (READ_PATH,),
) -> StageFields:
    source = SourceFields(
        "events", table, files, frozenset(required), frozenset(wildcards)
    )
    return StageFields(name, (source,), ())


def kinds(findings: tuple[Finding, ...], kind: str) -> set[str]:
    return {f.field for f in findings if f.kind == kind}


def test_missing_names_producer_consumer_source() -> None:
    report = compare_stage_fields(
        producer({"pt"}), [consumer("analysis.yaml", {"pt", "eta"})]
    )

    (finding,) = [f for f in report.findings if f.kind == "missing"]
    assert (finding.field, finding.producer_output) == ("eta", "write.Skim.0")
    assert (finding.consumer, finding.source) == ("analysis.yaml", "events")


def test_unused_only_when_no_consumer_reads() -> None:
    report = compare_stage_fields(
        producer({"pt", "eta", "phi"}), [consumer("analysis.yaml", {"pt"})]
    )

    assert kinds(report.findings, "unused") == {"eta", "phi"}


def test_field_used_by_one_consumer_is_not_unused() -> None:
    report = compare_stage_fields(
        producer({"pt", "label"}),
        [consumer("analysis.yaml", {"pt"}), consumer("training.yaml", {"pt", "label"})],
    )

    assert kinds(report.findings, "unused") == set()


def test_each_missing_finding_names_its_consumer() -> None:
    report = compare_stage_fields(
        producer({"pt"}),
        [
            consumer("analysis.yaml", {"pt", "eta"}),
            consumer("training.yaml", {"label"}),
        ],
    )

    missing = {(f.consumer, f.field) for f in report.findings if f.kind == "missing"}
    assert missing == {("analysis.yaml", "eta"), ("training.yaml", "label")}


def test_passed_through_vs_derived() -> None:
    report = compare_stage_fields(
        producer({"pt", "pt2"}, read={"pt"}), [consumer("a.yaml", {"pt", "pt2"})]
    )

    assert kinds(report.findings, "passed_through") == {"pt"}
    derived = [f for f in report.findings if f.kind == "derived"]
    assert [(f.field, f.detail) for f in derived] == [("pt2", "inputs unknown")]


def test_wildcard_read_is_unknown_and_keeps_matches_used() -> None:
    report = compare_stage_fields(
        producer({"Muon_pt", "Jet_pt"}),
        [consumer("a.yaml", set(), wildcards={"Muon_*"})],
    )

    assert kinds(report.findings, "unknown") == {"Muon_*"}
    assert kinds(report.findings, "unused") == {"Jet_pt"}


def test_writer_patterns_make_missing_unknown() -> None:
    report = compare_stage_fields(
        producer({"pt"}, unknown={"Muon_*"}), [consumer("a.yaml", {"Muon_pt"})]
    )

    assert kinds(report.findings, "missing") == set()
    assert "Muon_pt" in kinds(report.findings, "unknown")


def test_writer_pattern_only_covers_the_names_it_matches() -> None:
    report = compare_stage_fields(
        producer({"pt"}, unknown={"Muon_*"}),
        [consumer("a.yaml", {"Muon_pt", "Jet_pt"})],
    )

    assert kinds(report.findings, "unknown") >= {"Muon_pt"}
    assert kinds(report.findings, "missing") == {"Jet_pt"}


def test_names_the_writer_declares_it_generates_are_unknown_not_missing() -> None:
    report = compare_stage_fields(
        producer({"Muon_pt", "Muon_eta"}, generated=("n{collection}",)),
        [consumer("a.yaml", {"nMuon", "Muon_pt"})],
    )

    assert kinds(report.findings, "missing") == set()
    assert kinds(report.findings, "unknown") == {"nMuon"}


def test_a_template_over_fields_and_a_lowercase_collection() -> None:
    report = compare_stage_fields(
        producer({"cleaned_loose_Muon_pt"}, generated=("n{field}", "n{collection}")),
        [
            consumer(
                "a.yaml",
                {"ncleaned_loose_Muon", "ncleaned_loose_Muon_pt", "nothing_here"},
            )
        ],
    )

    assert kinds(report.findings, "unknown") == {
        "ncleaned_loose_Muon",
        "ncleaned_loose_Muon_pt",
    }
    assert kinds(report.findings, "missing") == {"nothing_here"}


def test_a_counter_the_writer_does_not_declare_is_missing() -> None:
    report = compare_stage_fields(
        producer({"Muon_pt"}), [consumer("a.yaml", {"nMuon"})]
    )

    assert kinds(report.findings, "missing") == {"nMuon"}


def test_consumer_without_outputs_is_fine() -> None:
    report = compare_stage_fields(producer({"pt"}), [consumer("final.yaml", {"pt"})])

    assert report.consumers[0].writers == ()
    assert kinds(report.findings, "missing") == set()


@pytest.mark.parametrize(
    ("table", "files"),
    [
        ("other", (READ_PATH,)),
        ("events", ("build/run/artifacts/files/skims/y/dy/0_0.root",)),
    ],
)
def test_unmatched_handoff_raises_naming_both(
    table: str, files: tuple[str, ...]
) -> None:
    with pytest.raises(
        UnmatchedHandoffError,
        match=r"skim\.yaml.*analysis\.yaml|analysis\.yaml.*skim\.yaml",
    ):
        compare_stage_fields(
            producer({"pt"}),
            [consumer("analysis.yaml", {"pt"}, table=table, files=files)],
        )


@pytest.mark.parametrize(
    "read",
    [
        "build/run/artifacts/files/skims/x/*/*.root",
        "artifacts/files/skims/*/*/*.root",
        "skims/x/dy/0_0.root",
    ],
)
def test_glob_and_relative_reads_match_the_writer(read: str) -> None:
    report = compare_stage_fields(
        producer({"pt"}), [consumer("analysis.yaml", {"pt"}, files=(read,))]
    )
    assert report.findings == () or kinds(report.findings, "missing") == set()


def test_glob_over_another_directory_does_not_match() -> None:
    with pytest.raises(UnmatchedHandoffError):
        compare_stage_fields(
            producer({"pt"}),
            [consumer("analysis.yaml", {"pt"}, files=("skims/y/*/*.root",))],
        )


def test_absolute_writer_path_matches_absolute_reads() -> None:
    producer = StageFields(
        "skim.yaml",
        (),
        (
            WriterFields(
                "write.Skim.0",
                "/data/skims/x/{dataset}/{part}.root",
                "events",
                frozenset({"pt"}),
                frozenset(),
            ),
        ),
    )
    for read in ("/data/skims/x/dy/0_0.root", "/data/skims/x/*/*.root"):
        compare_stage_fields(
            producer, [consumer("analysis.yaml", {"pt"}, files=(read,))]
        )
    with pytest.raises(UnmatchedHandoffError):
        compare_stage_fields(
            producer,
            [consumer("analysis.yaml", {"pt"}, files=("/other/skims/x/dy/0.root",))],
        )


def _templated_producer() -> StageFields:
    return StageFields(
        "skim.yaml",
        (),
        (
            WriterFields(
                "write.Skim.0",
                "artifacts/files/{dataset}/{part}.root",
                "events",
                frozenset({"pt"}),
                frozenset(),
            ),
        ),
    )


@pytest.mark.parametrize(
    "read",
    [
        "build/run/artifacts/files/dy/0_0.root",
        "dy/0_0.root",
        "artifacts/files/dy/*.root",
    ],
)
def test_writer_path_starting_with_a_field_claims_files_family_reads(read: str) -> None:
    compare_stage_fields(
        _templated_producer(), [consumer("analysis.yaml", {"pt"}, files=(read,))]
    )


def test_writer_path_starting_with_a_field_does_not_claim_a_bare_absolute_path() -> (
    None
):
    with pytest.raises(UnmatchedHandoffError, match="and 1 more"):
        compare_stage_fields(
            _templated_producer(),
            [
                consumer(
                    "analysis.yaml",
                    {"pt"},
                    files=(
                        "/dice/skims/a/file000.root",
                        "/dice/skims/a/file001.root",
                        "/dice/x.root",
                    ),
                )
            ],
        )


def test_plan_to_plan_handoff(toy_registry: dict[str, Any]) -> None:
    producer_wf = source_workflow(
        toy_registry,
        [{"name": "dy", "files": ["nano.root"], "eventtype": "mc"}],
        branches=["pt"],
        analysis={
            "stages": [
                stage_doc(
                    "Scale",
                    "toy.scale",
                    {"source": "pt", "output": "pt2"},
                    write=[
                        {
                            "kind": "toy.write",
                            "path": "skims/x.json",
                            "keep": ["pt", "pt2"],
                            "when": "partition_end",
                        }
                    ],
                )
            ]
        },
    )
    consumer_wf = source_workflow(
        toy_registry,
        [
            {
                "name": "dy",
                "files": ["artifacts/files/skims/x/dy/0_0.json"],
                "eventtype": "mc",
            }
        ],
        branches=["pt2", "eta"],
        analysis={
            "stages": [
                scale_doc("Use", source="pt2", output="o"),
                scale_doc("Use2", source="eta", output="o2"),
            ]
        },
    )

    report = compare_stage_fields(
        describe_stage_fields(plan_from(producer_wf), workflow="skim.yaml"),
        [describe_stage_fields(plan_from(consumer_wf), workflow="analysis.yaml")],
    )

    assert kinds(report.findings, "missing") == {"eta"}
    assert kinds(report.findings, "unused") == {"pt"}
    assert kinds(report.findings, "passed_through") == {"pt"}
    assert kinds(report.findings, "derived") == {"pt2"}
