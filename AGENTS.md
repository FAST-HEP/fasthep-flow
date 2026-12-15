# fasthep-flow Agent Instructions

These instructions apply when working in the standalone `fasthep-flow` repository.
The Python package is `hepflow`.

## Ownership

`fasthep-flow` owns the domain-light FAST-HEP workflow core:

- workflow YAML loading, includes, normalisation and lowering;
- logical graph and data-flow analysis;
- execution plan models and compiler artifacts;
- runtime orchestration and artifact lifecycle;
- registry/profile loading and extension contracts;
- backend interfaces plus the baseline local backend.

It does not own domain implementations:

- Dask, HTCondor and other production infrastructure backends belong in
  `fasthep-distributed`; Flow owns only the core backend contract and
  orchestration boundary.
- HEP analysis operations, ROOT/awkward IO, histogram filling and cutflows
  belong in `fasthep-carpenter`.
- Metadata inspection, diagnostics, schema snapshots and provenance tooling
  beyond Flow's runtime records belong in `fasthep-curator`.
- Plots, reports and visual rendering outputs belong in `fasthep-render`.
- CLI commands belong in `fasthep-cli`; Flow should expose public APIs for them
  to call.

## Core Contracts

- `src/hepflow/api.py` is the public facade. Keep it small: parse/delegate/return
  public objects rather than implementing compiler or runtime internals there.
  The names sibling packages import beyond it (the backend and component contract) and the string
  contract are listed in `docs/developer/sibling-contract.md`.
- `src/hepflow/model/` contains typed workflow, graph, plan, data-flow,
  lifecycle, resource and extension-contract models.
- `src/hepflow/compiler/` turns author workflow input into explicit,
  backend-independent artifacts and plans. Key areas include normalisation,
  includes, graph lowering, dependency analysis, output claims, systematics,
  compile hooks, registry resolution and plan generation. `compiler/workflow_config.py`
  (`resolve_workflow_config`) resolves registry, execution and execution hooks in one pass over the
  `use.profiles` expansion, with each profile file read once per compile. `compiler/spec_resolver.py` (`SpecResolver`) gives
  `lower_graph` the validated `{port: kind}` outputs of registered ops, loading each spec once and saying whether a transform reads an event stream (`input: None` means it does not), which lets a workflow omit sources. `compiler/normalized_view.py` (`NormalizedView`) is the typed read view of a
  normalized workflow for steps that only read it; `normalized.yaml` and the dict stay the persisted form.
- `src/hepflow/runtime/` consumes compiled plans and orchestrates execution,
  materialisation, partitions, hooks, provenance records and writer manifests. `runtime/products.py` (`ProductBinding`) is the typed
  binding of a materialized product to its output port; sinks read the bindings of their inputs as the
  `ctx["input_products"]` mappings.
- `src/hepflow/backends/model.py` defines backend contracts; keep concrete
  infrastructure-specific implementations outside Flow unless they are the
  minimal local baseline in `src/hepflow/backends/local.py`.
- `src/hepflow/registry/` and `src/hepflow/profiles/` load built-in and
  extension-provided capabilities. Preserve the registry/profile extension
  mechanism rather than hard-coding companion packages.

## Important Locations

- Public package: `src/hepflow/`
- Built-in profiles/registries: `src/hepflow/profiles/*.yaml`
- Compiler tests: `tests/compiler/`
- Runtime tests: `tests/runtime/`
- Backend contract/loading tests: `tests/backends/`
- API tests: `tests/api/`
- Model/public API tests: `tests/model/`
- Toy extension components used by tests: `tests/toy_components/`
- Test fixtures: `tests/fixtures/`
- Documentation source: `docs/`
- Runtime hooks (`Hook`, `@on`, `hooks:` bindings, `HookManager`): contract in
  `src/hepflow/model/hooks.py` and `src/hepflow/runtime/hooks/`; human docs in
  `docs/extending/hooks.md`. Observers and execution modifiers are hooks bound to nodes with
  `scope: node` and `at:` (no `observers:`, `inspect:` or `execution.modifiers` keys).

## Development Commands

Use Pixi from the repository root.

- Install/update the development environment: `pixi install`
- Format: `pixi run format`; check without changing: `pixi run format-check` (part of `check` and so of `ci`)
- Lint: `pixi run lint`
- Autofix lint: `pixi run lint-fix`
- Type-check: `pixi run typecheck`
- Test: `pixi run test`
- Coverage of `src` (line and branch): `pixi run coverage` runs the tests and writes
  `build/coverage.json`; `pixi run coverage-check` fails when coverage fell below
  `scripts/quality/coverage-baseline.json`; `pixi run coverage-update` rewrites the baseline (a fall
  needs `python scripts/quality/coverage_check.py --update --allow-drop` and a reason in the PR)
- Opt-in performance tests:
  `pixi run test-perf`
- Package build: `pixi run build`
- Build docs:
  `pixi run --environment docs docs`
- Clean built docs:
  `pixi run --environment docs docs-clean`
- Serve docs locally:
  `pixi run --environment docs docs-serve`
- Release-style check:
  `pixi run ci`
- Distribution check after building:
  `pixi run check-dist`
- Maintainability ratchet: `pixi run quality` (the parts are `layers`, `dead-code`,
  `repeated-helpers`, `budgets`, `test-imports`). It is advisory until it is added to `ci`.

Current CI runs:

- Matrix CI: `pixi run --environment py311 ci`,
  `pixi run --environment py313 ci` and
  `pixi run --environment py314 ci`.
  `ruff format --check src tests`, `ruff check src tests`, `mypy src tests` and the tests under
  coverage (`coverage-check`). Each job adds a coverage table to its run summary.
- CD on release tags: `pixi run build` followed by `pixi run check-dist`.

## Keeping The Code Small

`pixi run quality` fails on new findings only. Today's findings are the baseline in
`scripts/quality/baseline.json` and the `ignore_imports` list in `pyproject.toml`. Fix findings
and shrink the baseline with `pixi run quality-update`; growth is refused and needs
`--allow-growth` plus a reason in the PR.

- **No orphans.** New code has a caller in `src` or a named consumer in a sibling package. Code
  only a test calls belongs in the tests. `dead-code` lists what vulture cannot see used.
- **Search before writing a helper.** Grep for the name and the idea first. A private helper that
  exists in three files (`repeated-helpers`) moves to the owning module; do not add a fourth copy.
  In tests the shared builders and fixtures live in `tests/conftest.py`: do not add another
  `_write_workflow`, `_compile` or `_run`.
- **No private names across packages.** A sibling that needs `_name` gets a public one, and the
  public name is listed in `docs/developer/sibling-contract.md`.
- **Layers point down.** api, backends, runtime, compiler, registry, model (`layers`). Do not add
  an import that the contract rejects, and do not add an `ignore_imports` entry.
- **Budgets.** A file over 600 lines, a function over 80 lines or complexity over 15 is not
  extended; split it first (`budgets`). The same limits hold for test files and test functions;
  a test module does not import a private `_name` from another one (`test-imports`): give a
  shared helper a public name in `tests/builders.py` or another shared module.
- **Tests.** Round-trips, idempotence and invariants use `hypothesis` instead of lists of
  examples. Keep example tests for named regressions.
- **Coverage.** A change does not lower the coverage of `src` (`coverage-check`). A test cleanup
  shows coverage before and after in the PR Evidence section.
- **Evidence.** The PR Evidence section states the net line change per package and, when it
  is positive, why.

## Validation

Use the smallest relevant test while developing. Before handing off a broad
change, run `pixi run check` (it runs the tests under coverage).

CI additionally validates the supported Python environments and package
distributions; keep `pixi.toml` and workflow matrices aligned when changing
Python support.

## Public API and Compatibility

- Preserve `hepflow` import compatibility and the typed package marker
  `src/hepflow/py.typed`.
- Prefer adding public orchestration functions in `hepflow.api` that delegate
  to focused compiler, registry, backend or runtime modules.
- Do not expose runtime-only implementation details in author-facing workflow
  YAML when they can be derived from existing specs, defaults, `requires`,
  `provides` or registry metadata.
- Keep compiler outputs explicit and inspectable even when author YAML is
  concise.
- Treat extension contracts as public surface area. Update tests and docs when
  changing models, registry schema, hook signatures, backend APIs or generated
  plan shape.

## Generated Files and Special Care

- Do not edit `src/hepflow/_version.py` by hand; it is generated by
  `hatch-vcs`. Keep `src/hepflow/_version.pyi` aligned if the public typing
  surface changes.
- Do not commit caches or build products such as `__pycache__/`,
  `.pytest_cache/`, `.mypy_cache/`, `.ruff_cache/`, `.pixi/`, `build/`,
  `dist/` or `docs/_build/`.
- Docs archives under `docs/archive/` are historical reference material. Prefer
  updating active docs under `docs/authoring/`, `docs/execution/`,
  `docs/extending/`, `docs/getting-started/`, `docs/developer/` and
  `docs/reference/`.
- Runtime/compiler artifact paths such as `compile/`, plan YAML, dependency
  YAML, reports, manifests and benchmark output are products of workflows or
  tests; avoid checking them in unless a test fixture intentionally needs them.

## Output Artifact Layout

Writer sinks (`write:` blocks, for example `root_tree`) are sink-agnostic about
where files go; `hepflow.build_layout.BuildPaths` and the writer path rules own
the layout. Workflow authors set only a `path`:

- A relative `path` is placed under `<outdir>/artifacts/files/`.
- With `when: partition_end` (the default for non-render sinks) and no path
  tokens, `skims/x.<suffix>` becomes
  `artifacts/files/skims/x/<dataset>/<part>.<suffix>`: the path stem names a folder,
  each dataset gets its own subfolder, and each partition one file.
- `<part>` is `<file_index>_<chunk_index>` (`0_0`, `0_1`, `1_0`, ...); without
  event chunking it is `<file_index>_0`. `<file_index>` is the position in the
  dataset's `files` list.
- Explicit tokens `{dataset}`, `{part}`, `{partition_id}` and `{node_id}` in
  `path` replace the default and are used as written. An absolute `path` is kept
  as is, outside the build directory.
- In per-dataset mode (`execution.partitioning.per_dataset`) `<part>` is the 1-based partition number
  `<N>` inside the dataset (`artifacts/files/skims/x/<dataset>/<N>.<suffix>`), numbered across the
  sources of the dataset, and each partition keeps its provenance, writer manifests and run summary
  below `runs/[<variation>/]<dataset>/<N>/` (`docs/execution/compilation.md`, "Run roots, bindings and
  partition records"). The writer writes `<N>.tmp-<attempt>.<suffix>` and Flow renames it on success.
  Each summary lists its `outputs`; `hepflow.api.read_partition_runs` validates a run root (one binding,
  exactly `1..K`, files against summaries) for merge steps.
- Each writer gets `artifacts/files/<writer name>/manifest.json` listing every
  file per dataset (path, partition, attempt, entries, size, provenance record).
  `name` is the writer name or the path stem; when the stem is only a token
  (`{dataset}/{part}.root`) the writer is named after its node id
  (`write.FilterChannel.0` becomes `FilterChannel_0`).
- A backend that delivers writer outputs itself (for example HTCondor sending
  job-directory files to EOS) sets the run-level context entry `artifact_root`. Then
  the `files` family resolves below that directory instead of
  `<outdir>/artifacts/files`; a relative root is resolved against the working
  directory of the process that writes (`.` is a job directory). Only `files`
  moves; cutflows, histograms, provenance and the manifests stay below `outdir`.
  A sink sees its own, narrower `ctx["artifact_root"]` (`runtime/handlers.py`,
  `allocate_artifact_root`: a writer's first folder below the files family, a render
  sink's folder holding its output file), works only there or below it
  (`ctx.artifact_path(name)`), and reports every file it wrote; a relative path it
  returns is read against that root. With the optional context entry
  `output_destination`, a file below the base is recorded as the destination URI
  plus its path relative to the base, with `size_bytes` and `adler32`. Delivery
  itself, and the per-file delivery status Flow records
  (`artifacts.apply_delivery_status`), are the backend's job.
  `hepflow.build_layout.partition_output_roots(plan)` lists the top-level entries
  below the root that partition writers create (the first path component, with
  `{dataset}` expanded), so a backend knows what to deliver before the run.
- Two writers may not claim the same path; the compiler rejects collisions
  (`compiler/output_claims.py`). Resolution happens in
  `runtime/handlers.py`, manifests are written by
  `runtime/writer_manifests.py`.

What a sink returns and what Flow stores (outdir-relative, absolute or URI; one record per file,
an `ArtifactManifest` with `root` for several) is in `docs/execution/artifacts.md`, section
"Artifact Locations".

Example (workshop `04-save-data/01-skims`, `path: dimuon_candidates.root`):

```text
artifacts/files/dimuon_candidates/
├── data/0_0.root
├── dy/0_0.root
└── manifest.json
```

## Product Persistence

`docs/execution/persistence.md` is the schema. `model/persistence.py` holds the typed
records (`StorageBinding`, `PersistenceCapability`, `PersistenceSettings`),
`model/product_manifest.py` the result manifest, `runtime/persistence/` the work:
`select.py` (which products), `save.py` (write and publish), `manifest.py` (commit-marker
manifest, checksums), `evidence.py`, `restore.py` and `reuse.py` (restart). Persistence is
off unless `execution.persistence.mode` is `all` or `selected`; the engine hooks are in
`execute_plan_locally` (reuse, then save, per partition). Capabilities are registered under
`product_handlers.<kind>.persistence.formats.<name>` with dotted `save`/`load` callables.
Flow ships no domain codec: the histogram and diagnostic codecs live in carpenter and
curator, and tests use `tests/toy_components/persistence.py`. A plain-data capability saves and
loads through `save_json_payload` and `load_json_payload` (`model/persistence.py`, strict and atomic
through `fasthep_toolbench.jsonio`). Restore failures are the ten
named errors in `runtime/persistence/errors.py`, each carrying producer, output and kind.

## Testing Expectations

- Compiler changes usually need focused tests in `tests/compiler/` covering
  normalisation, graph lowering, dependency/data-flow reasoning, output claims,
  systematics, hooks or plan generation as appropriate.
- Runtime changes usually need focused tests in `tests/runtime/` covering plan
  execution, partition handling, materialisation, hooks, provenance or artifact
  records.
- Backend contract changes should include `tests/backends/` coverage and should
  avoid importing `fasthep-distributed` implementation details.
- Public API changes should include `tests/api/` or `tests/model/` coverage and
  preserve existing import paths where practical.
- For broad contract changes, run at least `pixi run check`; for narrow changes,
  run the smallest relevant tests plus `pixi run lint` when Python files change.

## Documentation and Changelog

Do not edit `CHANGELOG.md` by hand. Release sections are generated from commit messages
(`git-cliff`) when a release is prepared, and `## [Unreleased]` stays empty. The commit subject is
the changelog bullet, so write it for a user of the package: `<type>(<scope>): <description>`, for
example `fix(compiler): chunk each file by its own event count`. `feat` is listed under Added, `fix`
under Fixed, `refactor` and `perf` under Changed; `docs`, `chore`, `ci`, `build`, `test` and `style`
stay out. A trailer `Changelog: deprecated`, `removed`, `security` or `skip` overrides the category.
The full rules are in `docs/commit-convention.md` of
[FAST-HEP/.github](https://github.com/FAST-HEP/.github); the `commit-msg` hook in
`.pre-commit-config.yaml` checks them (`pre-commit install` installs it) and CI checks every commit
of a pull request.
Changes that affect public APIs, CLI behaviour, or user-facing workflows should
also update the relevant page under `docs/`.
