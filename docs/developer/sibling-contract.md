# The sibling contract

Other FAST-HEP packages (`fasthep-distributed`, `fasthep-carpenter`, `fasthep-curator`, `fasthep-render`,
`fasthep-cli`, `fasthep-workshop`) build on Flow. This page lists what they may import, so a change to Flow
can be checked against its consumers.

## Two tiers

- **`hepflow.api`** is the small facade for users, the CLI and tools: compile, run, diff, inspect and restore.
  It keeps parse, delegate and return public objects; the types a public function returns or raises are public
  even when no sibling imports them (for example `InvalidPlan` and `RestoredProducts`).
- **The backend and component contract** is the set of names below in `hepflow.runtime.*`, `hepflow.backends.*`,
  `hepflow.model.*`, `hepflow.compiler.*` and `hepflow.registry.*` that packages compose or implement against.
  `fasthep-distributed` uses most of it (the engine's per-partition functions and persistence).

## Rules

- A package imports no `_private` name of another package. A sibling that needs one gets a public name, listed here.
- A name listed here changes only with its consumers in the same stack, with a changelog entry (a breaking change
  is marked `!` in the commit) and a note in these docs.
- `pixi run api-surface-check` in the dev workspace fails on a private import; `api-surface --used` regenerates the table.

## The string contract

Names reached through strings are part of the contract too and are not seen by the import check:

- the registry sections Flow reads, `hepflow.registry.defaults.REGISTRY_SECTIONS`:
  `functions`, `constants`, `sinks`, `sources`, `observers`, `transforms`, `backends`, `hooks`, `compile_hooks`,
  `render`, `progress_sinks`, `report_templates`, `execution_modifiers`, `product_handlers`, `resource_kinds`;
- the `module:attr` entries of those sections in profiles and registries (`spec` and `impl`), see
  [](../extending/registries-and-profiles.md);
- the keys of a component spec (`RuntimeComponentSpec`), see [](../extending/operations-and-specs.md).

## Imported names

Generated with `api-surface --used` over the packages at their default branches plus this change (consumers in
brackets; `tests` means only the consumer's tests import it).

| Module | Names |
|---|---|
| `hepflow.api` | `DiffKind` (cli), `DiffSection` (cli), `PlanDiffEntry` (cli), `PlanDiffError` (cli), `PlanDiffReport` (cli), `PublishConflict` (cli), `compile_workflow_file` (cli, carpenter (tests), curator (tests), workshop (tests)), `diff_plan_files` (cli), `init_project` (cli), `list_workflow_partitions` (cli), `make_plan_file` (cli), `normalise_workflow_file` (cli, carpenter (tests)), `provenance_artifact_text` (cli), `provenance_graph_text` (cli), `provenance_summary_text` (cli), `resolve_plan_input` (cli), `restore_products` (carpenter (tests), curator (tests)), `run_plan_file` (cli), `run_workflow_file` (cli, workshop (tests)) |
| `hepflow.backends.local` | `store_outputs_summary` (distributed) |
| `hepflow.backends.model` | `BackendResult` (distributed), `BackendSpec` (distributed) |
| `hepflow.build_layout` | `BuildPaths` (carpenter, curator, distributed, render), `compile_dir` (cli), `graph_dir` (cli), `normalized_path` (cli), `partition_output_roots` (distributed), `plan_path` (cli) |
| `hepflow.compiler.compile_hooks` | `CompileHookContext` (curator (tests)) |
| `hepflow.compiler.context` | `CompileContext` (distributed) |
| `hepflow.compiler.data_flow` | `DependencyContext` (carpenter), `context_symbols_from_plan` (curator (tests)), `parse_component_data_dependencies` (carpenter) |
| `hepflow.compiler.expr_symbols` | `data_symbols_in_expr` (carpenter) |
| `hepflow.compiler.hooks.runner` | `run_phase_hooks` (curator (tests)) |
| `hepflow.compiler.input_paths` | `is_uri` (distributed) |
| `hepflow.compiler.normalize` | `normalize_workflow` (carpenter (tests)) |
| `hepflow.compiler.plan` | `build_plan_from_normalized` (carpenter (tests)) |
| `hepflow.compiler.profiles` | `load_profile_config` (curator (tests), distributed (tests), render (tests), workshop (tests)) |
| `hepflow.compiler.workflow_config` | `resolve_workflow_config` (distributed) |
| `hepflow.model.data_flow` | `DataDependencyResult` (carpenter) |
| `hepflow.model.hooks` | `ExecutionHook` (curator) |
| `hepflow.model.io` | `ArtifactManifest` (distributed), `ArtifactReference` (distributed), `OutputResult` (carpenter, curator, render, workshop, distributed (tests)) |
| `hepflow.model.issues` | `FlowIssue` (render), `IssueLevel` (render) |
| `hepflow.model.persistence` | `PersistenceSettings` (distributed, carpenter (tests), curator (tests)), `SaveOutcome` (carpenter, curator, distributed (tests)), `SavedPayload` (carpenter, curator, distributed (tests)) |
| `hepflow.model.plan` | `ExecutionNode` (distributed, carpenter (tests), curator (tests), render (tests)), `ExecutionPartition` (distributed, curator (tests)), `ExecutionPlan` (distributed, carpenter (tests), curator (tests), render (tests)), `PlanInputRef` (render (tests)) |
| `hepflow.model.products` | `BoundaryProduct` (carpenter (tests), curator (tests)) |
| `hepflow.model.worker_environment` | `worker_environment_plan_from_execution` (distributed) |
| `hepflow.progress` | `ProgressEvent` (cli (tests)), `ProgressReporter` (distributed), `ProgressUpdate` (cli, distributed (tests)) |
| `hepflow.registry.defaults` | `default_expr_registry` (carpenter) |
| `hepflow.registry.loaders` | `load_object` (carpenter (tests), curator (tests), render (tests)), `load_runtime_entry` (carpenter (tests)), `resolve_runtime_registry` (carpenter (tests), curator (tests)), `runtime_registry_from_config` (distributed) |
| `hepflow.runtime` | `ComponentContext` (carpenter) |
| `hepflow.runtime.artifacts` | `apply_delivery_status` (distributed) |
| `hepflow.runtime.boundary` | `boundary_products_to_value_store` (distributed), `extract_boundary_products` (distributed), `plan_partition_boundary` (distributed) |
| `hepflow.runtime.config` | `runtime_execution_with_overrides` (distributed (tests)) |
| `hepflow.runtime.engine` | `build_dataset_context` (distributed), `build_partition_context` (distributed), `eval_expr` (carpenter, workshop), `execute_dataset_sinks` (distributed), `execute_final_nodes` (distributed), `execute_global_side_product_nodes` (distributed), `execute_plan_partition` (distributed, render (tests)), `group_partition_results_by_dataset` (distributed), `merge_partition_value_stores` (distributed), `merge_partition_value_stores_for_dataset` (distributed) |
| `hepflow.runtime.hooks.manager` | `HookManager` (distributed, curator (tests)) |
| `hepflow.runtime.materialize` | `materialize_final_products` (distributed), `product_id` (carpenter, curator) |
| `hepflow.runtime.persistence.evidence` | `EvidenceLedger` (distributed) |
| `hepflow.runtime.persistence.reuse` | `ReuseReport` (distributed), `reuse_partition_products` (distributed) |
| `hepflow.runtime.persistence.save` | `persist_boundary_products` (distributed, carpenter (tests), curator (tests)), `persistence_root` (distributed), `provisional_plan_hash` (distributed) |
| `hepflow.runtime.persistence.select` | `PersistenceSelection` (distributed, carpenter (tests), curator (tests)), `global_side_product_nodes` (distributed), `resolve_persistence` (distributed) |
| `hepflow.runtime.products` | `register_product_bindings` (distributed) |
| `hepflow.runtime.provenance` | `ProvenanceRecorder` (distributed), `ensure_runtime_provenance` (distributed) |
| `hepflow.runtime.records` | `branch_to_segments` (carpenter), `get_field_by_branch` (carpenter) |
| `hepflow.runtime.writer_manifests` | `WRITER_MANIFEST_SCHEMA_VERSION` (carpenter (tests)), `write_writer_manifests` (distributed) |
| `hepflow.utils` | `now_iso` (render), `read_json` (render), `read_pickle` (render, carpenter (tests)), `read_yaml` (render, carpenter (tests)), `to_dict` (render), `write_json` (carpenter, curator, distributed), `write_pickle` (carpenter, render (tests)) |
