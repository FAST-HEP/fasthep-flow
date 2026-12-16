# Changelog

All notable changes to this project are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). This project uses
calendar versioning (`YYYY.MM.N`) rather than semantic versioning.

Release sections are generated from the commit messages (`git-cliff`, rules in
[FAST-HEP/.github](https://github.com/FAST-HEP/.github/blob/main/docs/commit-convention.md)) when a
release is prepared. Do not edit them by hand, and do not add entries under `## [Unreleased]`: it
stays empty.

## [Unreleased]

## [2026.12.3] - 2026-12-16

### Changed

- **Breaking**: **compiler**: Rename the packed-pixi environment type to packed-env (2026-12-16)

## [2026.12.2] - 2026-12-16

### Added

- **Breaking**: **compiler**: Bind hooks under hooks: with validated params and namespaced events (2026-12-14)
- **Breaking**: **compiler**: Run compile hooks as hooks bound under hooks: (2026-12-15)
- **hooks**: Add HookParams as the base of a hook's Params (2026-12-14)
- **hooks**: Add default_node_output for hooks bound to a node (2026-12-15)
- **model**: Add the Hook base class and the on decorator (2026-12-14)
- **model**: A Hook builds its default Params when none are given (2026-12-14)
- **model**: Add the compile.* hook events (2026-12-15)
- **Breaking**: **persistence**: Store hook results with the partition evidence and let observe hooks reuse (2026-12-15)
- **runtime**: Describe a hook from its class, with Params validation (2026-12-14)
- **Breaking**: **runtime**: Run hooks from the plan with modes, ordering and an error policy (2026-12-14)

### Changed

- **Breaking**: **compiler**: Run compile.node hooks at lowering and drop the hep.hist special cases (2026-12-15)
- **Breaking**: **hooks**: Replace observers and execution modifiers with hooks bound by at (2026-12-15)
- **runtime**: Remove the ProvenanceRecorder serialise and validate forwarders (2026-12-14)

### Fixed

- **api**: Reject a plan with non-empty execution_hooks, test the message (2026-12-14)
- **hooks**: Resolve hook params to plain data so a plan with them can be written (2026-12-15)

## [2026.12.1] - 2026-12-11

### Added

- **api**: Export PublishConflict so callers can report a binding or plan conflict (2026-11-23)
- **api**: Restore persisted products by their published binding (2026-11-26)
- **compiler**: Add the plan diff report model (2026-11-05)
- **compiler**: Classify plan fields into diff sections (2026-11-05)
- **compiler**: Register plan list identities (2026-11-05)
- **compiler**: Validate plan structure before diffing (2026-11-05)
- **compiler**: Compare plans by registered identity and section (2026-11-05)
- **Breaking**: **compiler**: Return a structured PlanDiffReport from diff_plan_files (2026-11-05)
- **compiler**: Resolve a plan file or build directory to one plan path (2026-11-05)
- **compiler**: Display plan paths relative to each plan's project root (2026-11-05)
- **compiler**: Report a relocated input as a provenance move (2026-11-05)
- **compiler**: Export plan resolution and input errors (2026-11-05)
- **compiler**: Restrict a stage by dataset group with applies_to.dataset_groups (2026-11-16)
- **compiler**: Add opt-in per-dataset mode with --dataset selection (2026-11-18)
- **compiler**: Add dataset manifests and create-if-absent publication (2026-11-18)
- **compiler**: Split a per-dataset compile into shared files and dataset units (2026-11-18)
- **compiler**: Publish the systematics summary of a per-dataset compile once (2026-11-18)
- **compiler**: Fill the event counts of a dataset unit from a compile hook (2026-11-23)
- **Breaking**: **compiler**: Declare the execution scope of a transform in its op spec (2026-11-24)
- **Breaking**: **compiler**: Accept workflows without sources and name the stage that needs a stream (2026-11-24)
- **compiler**: Record which datasets read a source's metadata only (2026-12-02)
- **model**: Add size, checksum, delivery status and root to artifact records (2026-11-25)
- **partitioning**: Resolve dataset chunk-size precedence (2026-11-17)
- **partitioning**: List derived dataset partitions (2026-11-17)
- **persistence**: Report why a partition's reuse was skipped (2026-11-27)
- **persistence**: Save and load plain-data payloads through one call each (2026-12-09)
- **provenance**: Record the Flow version in plan provenance (2026-11-05)
- **Breaking**: **provenance**: Bump the provenance version and record artifact roots (2026-11-25)
- **provenance**: Import persisted evidence idempotently (2026-11-26)
- **registry**: Register persistence capabilities per product kind (2026-11-26)
- **runtime**: Add run roots, bindings and per-partition record paths for the per-dataset mode (2026-11-23)
- **runtime**: Run each partition of a per-dataset plan with its own records (2026-11-23)
- **runtime**: Write partition files under a temporary name and rename them on success (2026-11-23)
- **runtime**: Validate the partitions of a run root before a merge (2026-11-23)
- **runtime**: Record file sizes and fail a node whose reported file is missing (2026-11-25)
- **runtime**: One record per file and a node-tagged manifest for multi-file sinks (2026-11-25)
- **runtime**: Record per-file delivery status (2026-11-25)
- **runtime**: Publish product sets with a commit-marker manifest (2026-11-26)
- **runtime**: Persist boundary products by kind, product or run setting (2026-11-26)
- **Breaking**: **runtime**: Restart from published product sets and bump the bundle versions (2026-11-26)

### Changed

- **Breaking**: **api**: Remove load_workflow_yaml and the normalize_workflow_file alias (2026-11-27)
- **Breaking**: **backends**: Make the names fasthep-distributed imports public (2026-11-27)
- **Breaking**: **backends**: Read a backend's compile-time contract below the backends layer (2026-12-03)
- **build-layout**: Remove the unused path wrappers (2026-11-27)
- **Breaking**: **compiler**: Resolve registry, execution and hooks from one profile expansion (2026-11-23)
- **Breaking**: **compiler**: Resolve op specs once and fail on an unusable registered spec (2026-11-23)
- **compiler**: Read the normalized workflow through a typed view (2026-11-23)
- **compiler**: Drop the write-only stream entry nodes and the one-use result class (2026-11-27)
- **compiler**: Remove unused inline-variation options and share the stream-edge test (2026-11-27)
- **compiler**: One table-driven registry validator and one builtin_registry() (2026-11-30)
- **compiler**: Share the shape validators and keep normalize.py's helpers private (2026-11-30)
- **compiler**: Make normalize_systematics private (2026-11-30)
- **compiler**: One layered() helper and a table-driven merge for execution layers (2026-11-30)
- **compiler**: Share one stage walk and one rewrite record across the systematics rewrites (2026-11-30)
- **compiler**: One matrix template walk for variations and the expand_mapping_matrix hook (2026-11-30)
- **compiler**: Resolve stream inputs and merge origins once in the data-flow analysis (2026-11-30)
- **compiler**: Split lower_workflow_to_graph and share the node meta and port picking (2026-11-30)
- **compiler**: Write the compile files of both modes through shared writers (2026-11-30)
- **compiler**: Share the Mermaid and Graphviz text of the two graph renderers (2026-12-01)
- **compiler**: Look up the registered spec of sources and observers too (2026-12-02)
- **compiler**: Move systematics and registry normalisation out of normalize.py (2026-12-02)
- **compiler**: Move the node factories and hist parameter helpers out of lower_graph.py (2026-12-03)
- **compiler**: Look up the spec of a node in the registry layer (2026-12-03)
- **Breaking**: **compiler**: Move the data dependency rules out of data_flow.py (2026-12-04)
- **compiler**: Give each requires.symbols rule kind its own handler (2026-12-04)
- **Breaking**: **compiler**: Rename data_flow.py to stream_flow.py (2026-12-04)
- **compiler**: Move the branch alias and leaf-source routing out of stream_flow.py (2026-12-04)
- **Breaking**: **model**: Replace artifact format with a typed storage binding (2026-11-26)
- **model**: Remove the unused report models (2026-11-27)
- **model**: Keep only the defaults that are read (2026-11-27)
- **model**: One ExecutionNode.sink_when for the three sink timing copies (2026-12-01)
- **model**: Define is_uri in model.io, which uses it (2026-12-03)
- **Breaking**: **model**: Write and read the persistence records with msgspec (2026-12-09)
- **Breaking**: **model**: Bump the product manifest schema_version to 2 (2026-12-09)
- **partitioning**: Delegate listing assembly to compiler (2026-11-18)
- **persistence**: Split the reuse preconditions out of _reuse (2026-11-27)
- **registry**: Use is_object_ref at the hook loader sites too (2026-11-30)
- **Breaking**: **registry**: Drop the payload_roles, fidelity and bindings fields of a persistence capability (2026-12-09)
- **runtime**: Bind materialized products with a typed ProductBinding (2026-11-24)
- **Breaking**: **runtime**: Allocate one artifact root per sink output (2026-11-25)
- **runtime**: Run every node of the engine through one helper (2026-12-01)
- **runtime**: Remove modules and aliases nothing imports (2026-12-01)
- **runtime**: Drop the provenance resource API nothing calls (2026-12-01)
- **runtime**: Drop test-only boundary helpers and accumulator state (2026-12-01)
- **Breaking**: **runtime**: Drop skip_roles and registry_cfg, merge through ProductAccumulator (2026-12-01)
- **runtime**: Type the hook manager's bindings and share its error wrapping (2026-12-01)
- **runtime**: Keep one copy of drop_none, writer_record_id and execution_id (2026-12-01)
- **runtime**: Write files atomically through one helper (2026-12-01)
- **runtime**: Use one adler32, one JSON-object reader, drop test-only delivery_counts (2026-12-01)
- **runtime**: Probe a callee's keywords in one place (2026-12-01)
- **runtime**: One run_sink, and run_sink_impl for a sink already loaded (2026-12-01)
- **runtime**: Walk artifact references once and read the writer manifest once (2026-12-01)
- **runtime**: Inline resolve_report_source (2026-12-01)
- **Breaking**: **runtime**: Read the compiled list of metadata-only datasets (2026-12-02)
- **runtime**: Move the artifact provenance writer out of store.py (2026-12-02)
- **runtime**: Read the dataset and partition of a context in one place (2026-12-03)
- **runtime**: Move the recording of node outputs out of engine.py (2026-12-03)
- **runtime**: Move the running of one node out of engine.py (2026-12-03)
- **Breaking**: **runtime**: Log a failed node through logging instead of printing it (2026-12-03)
- **Breaking**: **runtime**: Move the expression evaluator out of runtime.engine (2026-12-04)
- **Breaking**: **runtime**: Remove runtime/records.py, the record-field helpers move to carpenter (2026-12-04)
- **runtime**: Read and hash each reused payload once, drop dead persistence names (2026-12-09)
- **runtime**: Add materialize_product, the one recipe for family products (2026-12-10)
- **runtime**: Run per-partition persistence through one PartitionPersistence (2026-12-10)
- **utils**: Write files atomically through fasthep_toolbench (2026-12-09)

### Fixed

- **compiler**: A plan with duplicate list identities equals itself (2026-11-05)
- **compiler**: Resolve plans from a relative compile directory and map unreadable files to invalid_plan (2026-11-05)
- **compiler**: Reject a bad dataset selection before writing compile output (2026-11-18)
- **compiler**: Publish shared files with umask mode and load only the requested unit (2026-11-19)
- **compiler**: Keep the compile location out of the shared per-dataset plan (2026-11-19)
- **compiler**: Publish dataset units atomically and read the bundle id from the unit (2026-11-20)
- **compiler**: Say which Flow versions conflict when a shared plan is already published (2026-11-20)
- **compiler**: Claim a dataset unit with mkdir so EOS cannot replace a published one (2026-11-23)
- **compiler**: Wait for a concurrent compile of the same dataset instead of failing (2026-11-23)
- **compiler**: Number the partitions of a dataset across its sources (2026-11-23)
- **compiler**: Handle partial hook counts and return the partitions a job loads (2026-11-23)
- **compiler**: Clearer errors for unusable inputs, and never open a FIFO (2026-11-23)
- **compiler**: A profile's execution backend, strategy, staging and profiles are no longer reset by later layers (2026-11-30)
- **compiler**: Claim the path a writer with {node_id} actually writes (2026-12-01)
- **partitioning**: Apply dataset chunk size to plans (2026-11-17)
- **runtime**: Record artifact paths relative to the outdir so a relative --outdir no longer breaks provenance (2026-11-06)
- **runtime**: A partition_end sink no longer keeps its input stream until the merge (2026-11-09)
- **runtime**: Accept a sink that wrote no file and root render sinks at their output folder (2026-11-25)
- **runtime**: Keep a writer file's size, checksum and delivery status when partitions merge (2026-11-25)
- **runtime**: Make persistence reuse and publication safe (2026-11-26)
- **runtime**: Hash what decides a product and do not persist global side products (2026-11-26)
- **runtime**: Take the persistence plan hash before any partition runs (2026-11-27)
- **runtime**: Fail a run whose operations changed the plan (2026-11-27)
- **runtime**: Report a failing global side-product node to the error hooks (2026-12-01)
- **runtime**: Let the materialize_product writer return anything (2026-12-10)
- **runtime**: Tag a dataset's product with its name when it ran one partition (2026-12-10)

## [2026.11.1] - 2026-11-02

### Added

- `execution.file_access` maps dataset file names to the URLs a site reads them from: a list of
  `{match, prefix}` rules, the first matching rule puts its prefix in front of the name (for
  example `/store/` with `root://cms-xrd-global.cern.ch/`). Dataset files keep logical names and
  no redirector; the plan lists the URLs in `context.datasets.<name>.files` and the partitions,
  and the declared names in `logical_files`. The normalized `execution` block now always has
  `file_access` (empty by default).
- Compile hook registry entries accept `enabled: false` to skip the hook. A workflow's `registry:`
  section can switch off a hook that a profile registers (for example the D2 graph render, which
  takes minutes on large graphs) without repeating its `spec` and `impl`.
- Datasets accept `file_nevents`, one event count per file in the order of `files`. Event chunking
  (`chunk_size`) uses each file's own count.

### Fixed

- Chunking a multi-file dataset no longer applies the dataset-level `nevents` total to every file,
  which planned hundreds of out-of-range chunks per file. Compiling with `chunk_size` now fails
  with a message asking for `file_nevents` when only the total is known.

## [2026.10.1] - 2026-10-26

### Added

- Opt-in reproducible "compile bundle" workflow: `compile(..., snapshot=True)` snapshots the
  compile sources, `compile_from_bundle` recompiles from a saved snapshot, and compile reports now
  include a `BundleReport`.
- The compile manifest is now version 2 and records a `plan_hash` and `bundle_id` for every
  compile, every compile hook run with artifact hashes, and the invocation, workflow, include and
  profile sources that were used.
- A new `flow.software` compile hook records the installed environment and package versions at
  compile time.
- Compile-time path resolution: the project root is now explicit and recorded; path-typed
  parameters and `load_mapping`-style file parameters resolve against it, and a new
  `compile/inputs.manifest.yaml` lists every input path and how it resolved.
- A new `resource_kinds` registry (with a builtin `file` kind) lets profiles declare resource paths
  that resolve against the project root at compile time.
- Runtime hook results are now returned alongside the run's usage summary.
- Output delivery: writers can report `output_files_root` and record an `output_destination`;
  delivered files get an adler32 checksum; `hepflow.build_layout.partition_output_roots` lists the
  top-level output directories a partition writer will create.
- Backends can now accept a shared-prefix worker environment for execution.

### Changed

- Flow now depends on `fasthep-toolbench` and uses its file-fingerprinting helper instead of its
  own (new hard dependency).
- Internal compile-time plumbing now threads one compile context through profile resolvers,
  parameter hooks and the plan, and input collection is consolidated into one place — supports the
  path-resolution and compile-bundle features above; no public API change on its own.
- The `flow.software` environment scan is now memoised, improving compile performance for large
  environments.

### Deprecated

- Resolving a relative input path against the entry file's directory (instead of the project root)
  is deprecated and now emits a `FutureWarning`. Workflows relying on paths outside the project
  root should migrate to root-relative paths before this fallback is removed.

### Fixed

- Inline variations are no longer silently skipped at nodes the variation doesn't apply to.
- Systematics now emit graphs correctly for independent variations.
- Writers named only by a path token (for example `{dataset}/{part}.root`) now get a readable name
  derived from their node id instead of the token itself.
- Compiling with a symlinked project root now keeps stable source rows and `plan_hash` across
  repeated compiles.
- `bundle_id` and `plan_hash` stay stable and the recorded invocation is sanitised, so otherwise
  identical compiles no longer drift.
- The `flow.software` hook's cost is now bounded so it doesn't scale badly with large environments.
- The entry-directory path-fallback warning is now actually visible, and each input gets exactly
  one manifest row.

## [2026.08.4] - 2026-08-28

### Added

- Progress reporting now covers distributed worker-environment preparation.
- Dask/HTCondor backends can plan and deploy portable, Pixi-packed worker environments.
- Sink nodes can declare a `node::role`, with proper scope handling.
- Dependency discovery for data-flow analysis is now more thorough.

### Changed

- Backend policy now lives in backend specifications rather than being hardcoded.
- Dask support is no longer mandatory: registry items can be declared optional, so Dask-free
  registries are possible.
- HTCondor submission is more robust: wheel builds are replaced with environment snapshots.

### Fixed

- HTCondor jobs now get an explicit walltime setting (previously unset).
- Mixed-scope inputs and empty streams are now preserved correctly instead of being dropped.
- The compiler now rejects conflicting output paths between writers instead of allowing a silent
  collision.
