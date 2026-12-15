# Product Persistence Schema

Flow can carry a product in memory and write a sink's files
([artifact locations](artifacts.md)). Persistence is the next step: save a product,
restore it in another process, and keep its provenance and execution evidence intact.
This page is the schema for that. It decides what is stored and how it is restored.
Where a file lives is the [artifact location contract](artifacts.md),
taken as given here: a location is one string, one `ArtifactReference` per file,
`ArtifactManifest.root` for a group.

The implementation is tracked in
[fasthep-flow#115](https://github.com/FAST-HEP/fasthep-flow/issues/115). The
decision is [fasthep-flow#152](https://github.com/FAST-HEP/fasthep-flow/issues/152).

## Turning it on

Persistence is off unless asked. `execution.persistence` is the run-level switch:

```yaml
execution:
  persistence:
    mode: selected        # off (default) | all | selected
    root: artifacts/products   # default; a local path or file:// URI
    reuse: false          # true: a restarted run reuses published sets of the same plan
    products:             # explicit choices, keyed "<node id>:<output name>"
      "stage.RecoilHist:hist": true     # true, false, or a capability name
```

| Mode | Persisted |
|---|---|
| `off` | nothing; plans and runs are unchanged |
| `all` | every boundary product whose kind has a registered capability |
| `selected` | products named in `products`, and kinds whose registry boundary representation is `persist` |

An entry in `products` overrides the mode (`false` never persists). Global side products (a transform with global input and output scope, run once and seeded
into every partition) have no partition identity and are listed as `not persisted: global
side product`. A kind without a
capability is listed as `not persisted: no capability` in the backend summary
(`summary["persistence"]`), never skipped silently; asking for it explicitly is an error.
A kind with several capabilities needs a name in `products`.

Publishing a set again over an existing one removes its `manifest.json` first, so a crash
leaves it unpublished. Each persisted partition product is published as one product set below
`<root>/<node>/<output>/<dataset>/<partition>/`: the payloads, then `evidence.json`,
then `manifest.json`. The value also stays in memory, so the run continues as before.
Remote roots (`root://`, `https://`) are a backend's job and are refused here.

`reuse: true` is restart, not a cache. Before running a partition, Flow takes its
boundary products from the published sets when every boundary product is persisted, the
manifest's `plan_hash` equals the current plan's, the set validates (payload sizes and
`sha256`) and the plan has no sink whose side effects a skipped partition
would lose, and the plan has no `augment` or `modify` run hook (a skipped partition skips them; an
`observe` hook does not block, see "Hook results" below). The
restored products, their evidence and a consumption record reach the run only when every
product of the partition can be reused (`summary["persistence"]["consumed"]` lists them).
Anything else, including a corrupt set, runs the producers.

### Hook results

The evidence of a product also holds `hook_results`: the share of each hook's `results()` that the
partition added (`{index, kind, results}` per hook binding; lists grow at the end, dicts gain keys,
other values are replaced). A reused partition merges its stored share into the `hooks` section of the
run summary, so a restart reports what an uninterrupted run reports; list entries of reused partitions
come after those of partitions that ran. Files a hook wrote (for example schema reports) are not copied:
the results keep their paths, which stay valid while the output directory does. The evidence
`schema_version` is `"2"` for this field.

With `reuse: true`, `summary["persistence"]["reuse"]` (so `run_summary.yaml`) says what happened
for every partition: `{"attempted": 9, "reused": 0, "skipped": [{"partition", "reason", "detail"}]}`.
The reasons:

| Reason | Meaning |
|---|---|
| `reuse_off` | `reuse` is not enabled |
| `no_boundary_products` | the partition has no boundary products |
| `hooks` | the plan has an `augment` or `modify` run hook (detail: their names) |
| `sink` | the plan has sinks (detail: their node ids) |
| `products_not_all_persisted` | a boundary product is not persisted |
| `not_published` | no manifest was published for a product |
| `plan_hash_differs` | the manifest was written for another plan |
| `identity_differs` | the manifest names another node, output, dataset or kind |
| `validation_failed` | the set is corrupt or unreadable (detail: the error) |

Hooks and sinks block reuse today because a skipped partition would skip their
effects, and every workflow that loads a required hook (for example a package's dataset-context
hook) reuses nothing. Treating those effects as products, so reuse and caching share one
contract, is a separate design, not decided here. Until the semantic plan hash of
[fasthep-flow#105](https://github.com/FAST-HEP/fasthep-flow/issues/105) exists, the
`plan_hash` is a hash of the plan's nodes, partitions (file and event range), dataset
metadata, the registry's product handlers, the execution `partitioning` and `file_access`
and the execution hooks. The backend, strategy, pools, resources and environment are not
in it, so a run that died on a cluster can restart with other worker settings. The hash is taken once, before any partition runs. A plan does not change after it is compiled: if an
operation, hook or sink changes it while the run executes, the run fails with `PlanChangedDuringRun`, and
what an operation needs to complete (an axis, a default) is completed at compile time through its spec. Code behind an unchanged `impl` name is not covered.

`hepflow.api.restore_products(manifest, registry=None, ledger=None, store=None)` restores
a published set in another process (see "Restoring").

## Three levels

| Level | Where | What it holds |
|---|---|---|
| Registered capability | `product_handlers.<kind>.persistence.formats.<name>` | what can be saved and loaded, and by which implementation |
| Resolved plan binding | the execution plan | which capability a product uses, with its parameters resolved |
| Published storage binding | the product's `ArtifactReference` | what was actually written, recorded at publication |

Restore uses the published storage binding and nothing else: it supplies the capability, the
version and the load parameters, and the registry only supplies the code. A changed registry
default or a newer capability never changes how an old product is read.

Parameters are resolved in this order: an explicit persistence choice, then
explicitly bound writer or plan values, then the capability's registered defaults.
Flow does not search unrelated node parameters.

Products of a kind without persistence keep working in memory. They fail only when a
durable transfer is needed.

## Registered capability

A capability is a validated storage descriptor plus a save and load pair. It is its
own type, not a runtime component spec. The pair is either registered components
with a package-owned adapter, or callbacks.

| Field | Required | Meaning |
|---|---|---|
| `name` | yes | stable capability name, for example `histogram.data` |
| `version` | yes | capability version, changed when the stored layout changes |
| `kind` | yes | the product kind it stores |
| `container` | yes | the physical container, for example `json` or `root` |
| `variants` | no | named representations the reader can verify, for example `ttree`, `rntuple` |
| `params` | no | parameter schema and defaults for save and load |

The first histogram capability is data-only: axes, categories, storage type,
weighted values, variances and metadata. It does not use pickle. A projected or
selected ROOT result is a legitimate derived product; it is never claimed to
reconstruct its pre-projection input. ROOT histogram storage is not part of this
schema. It will use the same mechanism later. ROOT streams are exercised only through mocks in
the first implementation.

(payload-contract)=

### Plain-data payloads

A capability whose product is plain data (a dict or list of numbers, strings and nested
containers) does not write its own file. Its `save` callable returns
`save_json_payload(value, root=root, identity=identity, name="product.json", role="data")`
and its `load` callable returns `load_json_payload(payloads)`; both are in
`hepflow.model.persistence`.

```json
{
  "format_version": "2",
  "identity": {"producer_node": "stage.Fill", "output_name": "cuts",
               "product_kind": "cutflow", "dataset_name": "Zmumu"},
  "value": {"...": "..."}
}
```

- JSON must store the value unchanged. A tuple, a non-string key, NaN or infinity, a set or
  an object is refused with a `ValueError` that names the product (kind, producer, output,
  dataset), and an existing payload file is left alone. The text is compact and keeps key
  order.
- The file is written atomically (the toolbench `fasthep_toolbench.jsonio` writer, a
  temporary file and a rename).
- `identity` is evidence for a reader of the file: `load_json_payload` receives no identity
  and does not compare it. `partition_id` is not recorded.
- `load_json_payload` refuses a file that is not JSON, is not a payload document (a
  `value` key) or has another `format_version`, naming the file.

`format_version` here is the payload document's, not the manifest's `schema_version`.

(storage-binding)=

## Storage binding

`ArtifactReference.storage` is a typed `StorageBinding`. There is no
`metadata["storage"]` fallback.

| Field | Required | Meaning |
|---|---|---|
| `capability` | yes | capability name |
| `capability_version` | yes | capability version |
| `container` | yes | physical container |
| `variant` | no | the variant actually written |
| `locator` | no | the object inside the container, for example a histogram name; distinct from the file location |
| `save` | yes | `{implementation, version, params}` that wrote it |
| `load` | yes | `{implementation, version, params}` that will read it |

The recorded `save` and `load` implementations and versions are evidence. They do not
select the reader.

## Result manifest

One result manifest describes one published product set. It extends
`ArtifactManifest`, so it has `root` and the references below it.

| Field | Required | Meaning |
|---|---|---|
| `schema_version` | yes | version of this manifest format (`"2"`); a manifest of another version is refused before its content is read |
| `plan_hash` | yes | the semantic plan hash ([fasthep-flow#105](https://github.com/FAST-HEP/fasthep-flow/issues/105)) |
| `root` | yes | the location of the product set, by the location rule |
| `products` | yes | one entry per product instance: identity, `storage` and its payload references |
| `evidence` | yes | one location of the shared evidence file |
| `evidence_sha256` | yes | checksum of the evidence file, verified on load |

Each entry of `products`:

| Field | Required | Meaning |
|---|---|---|
| `producer_node`, `output_name`, `product_kind` | yes | identity (see below) |
| `dataset_name` | no | dataset, when the product belongs to one |
| `scope` | yes | partition or aggregation scope (`partition`, `dataset`, ...) |
| `storage` | yes | the [storage binding](#storage-binding) |
| `payloads` | yes | the payload files, below |

Each payload reference:

| Field | Required | Meaning |
|---|---|---|
| `uri` | yes | a location by the location rule, relative to the manifest's `root` when below it |
| `role` | no | a label the `save` callable gave the payload, to tell several payloads apart |
| `size_bytes` | yes | verified on load |
| `sha256` | yes | verified on load |

The manifest has its own `schema_version` (`"2"` since `schema_version` moved last and
types are no longer coerced), independent of the writer manifest's. Its
format is meant to be extended later to artifacts that are not persisted products;
`products` entries do not assume a storage binding for that reason.

The manifest is written last and atomically: a temporary file in the same directory,
then a rename. Its presence is the commit marker. A payload without a manifest, or a
payload that is missing or has the wrong size, is never reusable. Flow validates a
manifest. `fasthep-distributed` owns attempts and completion, and trusts only a manifest
Flow has validated.

Illustrative manifest for a histogram (not a locked layout):

```json
{
  "plan_hash": "sha256:…",
  "root": "artifacts/products/pt_hist",
  "products": [
    {
      "producer_node": "stage.Fill",
      "output_name": "pt",
      "product_kind": "histogram",
      "dataset_name": "Zmumu",
      "scope": "dataset",
      "storage": {
        "capability": "histogram.data",
        "capability_version": "1",
        "container": "json",
        "save": {"implementation": "fasthep_carpenter.products:save_hist", "version": "0.1", "params": {}},
        "load": {"implementation": "fasthep_carpenter.products:load_hist", "version": "0.1", "params": {}}
      },
      "payloads": [
        {"uri": "pt.json", "size_bytes": 2048, "sha256": "…"}
      ]
    }
  ],
  "evidence": "evidence.json",
  "schema_version": "2"
}
```

Optional fields that are not set (`variant`, `locator`, `dataset_name`, `role`) are left out
of the file. Values are read as written: a `size_bytes` that is a string is refused, and the
error names the field. The manifest of schema version `"1"` is not read; a persisted
product set written by an earlier alpha has to be written again.

## Identity

A product instance is identified by these fields. Anything not listed is outside
identity.

| Field | In identity |
|---|---|
| producer node | yes |
| output name | yes |
| product kind | yes |
| dataset | yes |
| partition or aggregation scope | yes |
| semantic plan hash | yes (carried once, as the manifest's `plan_hash`) |
| location, container | no |
| lossless re-encoding (same content, another container) | no |
| scientific projection or selection | yes: a different one is a different product, reflected in the producer node, output name and plan hash |

Flow owns this vocabulary. The later run artifact index extends it.

## Restoring

1. Read the manifest. A missing manifest means nothing was published.
2. For each product, find the reader in the trusted registry by the recorded
   `capability` and `capability_version`. The match is exact.
3. Check the payloads: present, `size_bytes` and `sha256` equal. Read the evidence file.
4. Load. Restore is a consumption event, not a new scientific producer invocation.
   Hooks are not replayed.

There is no migration and no fallback to another reader or another version.

The trusted registry comes from the plan that wrote the set, so a restore in another process
builds it the same way:

```python
from hepflow.api import load_plan_file, restore_products
from hepflow.registry.loaders import runtime_registry_from_config

plan = load_plan_file("build/compile/plan.yaml")
registry = runtime_registry_from_config(plan.registry)
restored = restore_products("<root>/stage.DiMuonMass/hist/data/events__data__0/manifest.json", registry=registry)
```

Without `registry=`, Flow uses its default registry, which does not know a package's
capabilities, and the restore fails with `unknown_capability`.

A capability's `params` are `{"save": {...}, "load": {...}}` defaults; they are copied
into the published binding when the product is saved, and the recorded `load` params are
the ones used on restore.

## Errors

Each error carries the producer node, the output name and the product kind.

| Error | Raised when |
|---|---|
| `unknown_capability` | the recorded capability is not registered |
| `unsupported_version` | the capability is registered, but not at the recorded version |
| `missing_reader` | the capability has no load implementation available |
| `invalid_binding` | the storage binding fails validation, for example a required field is missing |
| `kind_mismatch` | the registered capability's `kind` differs from the product's kind |
| `variant_mismatch` | the recorded variant is not one the reader supports |
| `missing_payload` | a payload named in the manifest does not exist |
| `size_or_hash_mismatch` | a payload's `size_bytes` or `sha256` differs from the manifest |
| `missing_evidence` | the manifest names evidence that cannot be read |
| `conflicting_provenance` | an imported record has the same identity as an existing one but different content |

## Evidence import

- Importing an identical record again changes nothing.
- The same identity with different content fails with `conflicting_provenance`.
- Retries stay distinct records.
- A failed attempt never appears as a successful producer.
- A restore adds a consumption record and replays no hook.
- Manifests, parameters and evidence never contain credentials. Flow refuses credential-like
  keys (`token`, `secret`, `password`, `x509`, `proxy`, `authorization`, `cookie`, `private_key`,
  ...) and values (URL user info, `authz=`/`token=` query parameters) on save and on import.
  This is a heuristic that makes common mistakes loud; it does not prove absence.

## Breaking change

This is an alpha change with no shim.

- `ArtifactReference.format` is removed, and with it `ArtifactManifest.format` (a manifest's
  format was derived from its parts). The storage binding's `capability`, `container` and
  `variant` replace them. `OutputResult.format`, the field a sink sets, goes with it.
- The versions changed once, in the implementation of
  [fasthep-flow#115](https://github.com/FAST-HEP/fasthep-flow/issues/115), after the
  bump of the [location contract](artifacts.md): provenance documents are `3.0`, writer
  manifests `"3"`, the result manifest starts at `"1"` (and is `"2"` since the records moved to msgspec).
- A generic artifact's provenance record `kind` is the product kind (it used to fall back
  to `format`); a sink that wants another kind sets `metadata["artifact_kind"]`. A report
  output record takes its `format` from `metadata["format"]` or the file suffix, so a
  report sink that set `OutputResult.format` (render's template sink) sets
  `metadata["format"]` instead.

Code that sets or reads the artifact `format` changes in the same stack:

- fasthep-flow: `model/io.py`, `runtime/artifacts.py`, `runtime/engine.py` and
  `runtime/writer_manifests.py` (the record `kind` falls back to `format`). A report
  output's own `format` (`png`, `html`) is a report setting and stays;
- fasthep-render: `OutputResult(format=...)` in `api.py`, `reports/template.py` and
  `reports/schema_validation.py` (`graph/d2.py` has its own render `format` parameter and
  is unaffected);
- fasthep-carpenter: `sinks/root_tree.py`;
- fasthep-curator: the hooks `branches.py` and `schema_snapshot.py`.

fasthep-toolbench does not use it (its `format` is a DAS client argument).

Carpenter and Curator also gain persistence specs for their products; those are new, not
changed. Any reader of a writer manifest's `kind` or `format` (for example a provenance
viewer) must use the storage binding instead. `fasthep-distributed` and `fasthep-cli` do
not use the artifact `format`; they only read the manifest.

## Not covered

- the per-node resource index, render inputs and the run artifact index (later, the
  run artifact index; it will define lineage completeness);
- ROOT histogram storage and shared ROOT containers;
- migration of stored products between capability versions;
- cache lookup.

"Publication completeness" is the commit state: the manifest is present and validated.
"Lineage completeness" is a different property and the name is reserved for the later run
artifact index, which defines it.
