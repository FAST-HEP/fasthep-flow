# Field sets per stage

A producer workflow writes fields (columns of a table) that consumer workflows read, for example a skim read by an analysis and a training workflow. `hepflow.workflow_fields.compare_workflow_fields`
compares them from the compiled plans, before anything runs: nothing is executed and no file is opened.

```python
from hepflow.workflow_fields import compare_workflow_fields

report = compare_workflow_fields("producer.yaml", ["analysis.yaml", "training.yaml"])
for finding in report.findings:
    print(finding.kind, finding.field, finding.consumer)
```

`describe_workflow_fields(path)` gives one workflow: per source the fields it requires (the data-flow
result, not the configured read list) and per writer the fields it produces. A writer is a sink with a
`path`; it produces its `keep` list, or every field of its input stream.

## Findings

| Kind | Meaning |
|---|---|
| `missing` | a consumer requires it and the writer certainly does not produce it |
| `unused` | the writer produces it and no supplied consumer can read it (patterns included) |
| `passed_through` | written under the name the producer reads from its input |
| `derived` | written but not read by the producer; the inputs are traced only where the plan records them |
| `unknown` | a pattern (`Muon_*`), a writer that lists patterns, or a name the writer's spec declares it generates (`nMuon` for `Muon_pt`) |

`unknown` is never counted as `missing` or `unused`. Each finding names the producer output, the consumer
workflow and the source.

## Where the sets come from

Both sets are plan data, nothing is inferred when comparing: the required fields of a source are
`data_flow.required_sources` (per dataset where nodes apply to some datasets only), and a writer is a
record of `data_flow.writers` (see {doc}`plan`). Without `dataset=` the sets are the union over the
datasets of the workflow; `compare_workflow_fields(producer, consumers, dataset="ttbar")` restricts every
workflow to that dataset, which is the question to ask when one simulated and one data dataset differ.

Names a writer generates itself, such as the counters of a jagged branch, are declared by its component
spec (`provides.generated_fields`, see {doc}`../extending/operations-and-specs`). A required field that
matches such a template of the writer's written fields is `unknown`, not `missing`.

## Matching

The first workflow is the producer and the others are its consumers. A consumer source is matched to a
writer by its files and table (the tree of a ROOT file, the table of other formats): a file belongs to the
writer when it is one of the files in the writer's `claim`, the path pattern the run itself writes
(`out/x.root` at `partition_end` claims `artifacts/files/out/x/<dataset>/<part>.root`, see
{doc}`artifacts`). A relative claim is matched by paths that contain `artifacts/files/` or are relative to it,
never by a bare absolute path. A path is compared as the workflow wrote it, before `file_access` adds a URL
prefix. A pattern in the file name (`out/x/*/*.root`) matches when its literal directories lie on the claim. A
source that no writer claims raises `UnmatchedHandoffError`; Flow does not guess.
