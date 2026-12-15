# Hooks

A hook is a sidecar that reacts to lifecycle events: timing, memory, warnings and errors of a run, or dataset metadata and diagnostics while the workflow is compiled. It is not part of the workflow graph. Hooks are the one extension point for lifecycle behaviour; they are being extended to replace observers and execution modifiers (see {doc}`observers` and {doc}`execution-modifiers`, which still work as described there).

```{note}
Hooks have two phases today: `compile.<event>` (while Flow builds the plan) and `run.<event>` (while it runs). The name `post.*` (after the run, on persisted products) is reserved and is rejected with a "not implemented yet" message.
```

---

## Writing a hook

A hook is a class derived from `hepflow.model.hooks.Hook`. Methods are bound to events with `@on`; one class can bundle several events (for example a memory hook needs `run.before_node` and `run.after_node`).

```python
from hepflow.model.hooks import Hook, HookParams, on


class UsageParams(HookParams):
    label: str = "usage"
    limit: int = 3


class UsageHook(Hook):
    name = "my.usage"
    mode = "observe"
    Params = UsageParams

    @on("run.partition_start")
    def start(self, *, partition, ctx):
        ...

    @on("run.partition_end")
    def end(self, *, partition, ctx, value_store):
        ...

    def results(self):
        return {"label": self.params.label}
```

A hook that needs only one event can be a plain function:

```python
from hepflow.model.hooks import hook, on

@hook(name="my.tick", mode="observe")
@on("run.partition_start")
def tick(*, partition, ctx):
    ...
```

### Events

| Event | Called | Receives |
| --- | --- | --- |
| `run.partition_start` | before the first node of a partition | `partition`, `ctx` |
| `run.before_node` | before every node | `node`, `inputs`, `ctx` |
| `run.around_node` | around every node (context manager) | `node`, `inputs`, `ctx` |
| `run.after_node` | after every node | `node`, `inputs`, `outputs`, `ctx` |
| `run.on_node_error` | when a node raises | `node`, `inputs`, `ctx`, `exc` |
| `run.partition_end` | after the last node of a partition | `partition`, `ctx`, `value_store` |
| `run.dataset_end` | after the last partition of a dataset | `dataset_name`, `ctx`, `value_store` |
| `run.end` | once, when the run finishes | `plan`, `ctx`, `summary` |

### Mode

`mode` says what a hook may do:

- **`observe`** (the default) only reads: streams, the context and process resources. It may write artifacts such as a usage report. It receives `ctx` as a read-only mapping; `inputs` and `outputs` are passed as they are, and treating them as read-only is up to the hook.
- **`augment`** may change the context (for example add dataset names).
- **`modify`** may change node inputs, outputs or the plan.

### Parameters

`Params` is an optional subclass of `HookParams` (a `msgspec.Struct`) that declares the parameters, their types and their defaults. A field without a default is a required parameter; a field with a default is optional. Unknown keys are an error. A hook that accepts free-form input says so with an explicit field, for example `extra: dict[str, Any] = {}`; a hook with a required parameter cannot be built without `params:`. Flow validates a binding's `params:` at compile time and writes the resolved values (defaults filled in) to the plan. An unknown or mistyped parameter is an error that names the hook and the parameter. A hook without `Params` takes no parameters. The hook receives the validated object as `self.params`.

### Context symbols

A hook that adds names to the context lists them in `provides_context`, so the data-flow analysis knows they exist.

---

## Registering and binding a hook

A registry entry needs only the implementation; the events, mode, scopes and context symbols come from the class. A `spec:` reference is still accepted and overrides the derived events, context symbols and parameter schema.

```yaml
registry:
  hooks:
    my.usage:
      impl: my_package.hooks:UsageHook
```

A profile or a workflow binds it under `hooks:`:

```yaml
hooks:
  - kind: my.usage
    params: {label: run-1}
  - kind: my.node_probe
    scope: node
    at: ["stage.*"]
    events: [run.before_node]
    on_error: fail
```

| Key | Meaning |
| --- | --- |
| `kind` | the registered hook |
| `params` | parameters (everything else must be a named key; parameters are not top-level) |
| `events` | a subset of the hook's events (default: every event valid for the scope) |
| `scope` | `run` (default), `dataset`, `partition` or `node`; the hook must declare the scope in `scopes`. `node` needs `at:` (node ids, shell patterns allowed) and limits node events to the matching nodes; the other scopes are recorded and validated but do not filter yet |
| `on_error` | `warn` (the default for `observe`) or `fail` (the default for `augment` and `modify`) |
| `enabled` | `false` removes the earlier bindings of that kind, scope and `at` |

Hooks are layered like other configuration: profiles first, then the workflow. A binding with the same `kind`, `scope`, `at` and `params` as an earlier one replaces it. The resolved bindings are in the plan under `hooks`.

```{note}
The old key `execution_hooks:` was removed. A workflow or profile that still uses it, and a compiled `plan.yaml` that has it, is rejected with a message naming `hooks`.
```

### Order and failure

At one event the hooks run `modify` first, then `augment`, then `observe`; within a mode they run in declaration order (`run.after_node` and `run.on_node_error` run in reverse). A failing `observe` hook does not stop the run: the error is logged and listed under `errors` in the hook's usage item. A failing `augment` or `modify` hook raises `HookDispatchError`.

---

## Compile-phase hooks

A compile hook acts while Flow turns an authored workflow into an execution plan; it is not an operation in the data-flow graph.

```{mermaid}
flowchart LR
    Workflow["<b>workflow.yaml</b>"]:::input
    Compile["<b>Compilation</b>"]:::flow
    Plan["<b>Execution plan</b>"]:::plan
    Runtime["<b>Runtime</b>"]:::runtime
    Hook["<b>Compile hooks</b>"]:::capability

    Workflow --> Compile --> Plan --> Runtime
    Hook -.-> Compile
```

Compile hooks are the same `Hook` classes as run hooks, with these events:

| Event | Called | Receives | Bound by |
| --- | --- | --- | --- |
| `compile.after_datasets` | once the datasets are known, before the compile report | `ctx` (a `CompileHookContext`) | `hooks:` |
| `compile.after_compile` | after the plan and the graph artifacts are written | `ctx` | `hooks:` |
| `compile.param` | for a component parameter that lists the hook | `value`, `context`, `param_name`, `spec_name` | the component spec |
| `compile.node` | for each node of a component whose spec lists the hook, once the workflow is lowered to a graph, before its parameter hooks | `node`, `spec`, `context` | the component spec |

A phase hook (`after_datasets`, `after_compile`) returns a mapping of artifact names to data (or `None`); Flow writes each artifact as `compile/<name>.json` and lists it, with its hash, in the compile records. `ctx.artifacts` holds the artifacts of earlier hooks and of Flow. A hook that produces `dataset_metadata` declares it with `provides_artifacts = ("dataset_metadata",)`, so a per-dataset compile knows that a hook may supply event counts the dataset record lacks (see "Compile hooks and event counts in a unit" in the compilation guide).

```python
from hepflow.model.hooks import Hook, HookParams, on


class RootTreeParams(HookParams):
    add_per_file: bool = False


class RootTreeMetadata(Hook):
    name = "dataset_metadata.root_tree"
    mode = "augment"
    scopes = ("dataset", "run")
    provides_artifacts = ("dataset_metadata",)
    Params = RootTreeParams

    @on("compile.after_datasets")
    def inspect(self, *, ctx):
        return {"dataset_metadata": ...}
```

### Binding and the builtin hooks

Registering a compile hook does not enable it. A profile or the workflow binds it under `hooks:`, exactly as a run hook:

```yaml
registry:
  hooks:
    fasthep.render.graph_d2:
      impl: fasthep_render.graph.compile_hooks:GraphD2
hooks:
  - kind: fasthep.render.graph_d2
    params: {format: svg}
```

Flow binds `flow.software` (it writes `compile/software.json`) in its builtin layer. `enabled: false` removes an earlier binding of that kind, scope and `at`, so a workflow switches a profile's hook off with `- {kind: fasthep.render.graph_d2, enabled: false}`. To change the parameters of a builtin or profile binding, remove it and bind it again:

```yaml
hooks:
  - {kind: flow.software, enabled: false}
  - {kind: flow.software, params: {git: false}}
```

### Scope, mode and failure

- **Scope.** A phase hook binds with scope `dataset` (the default) or `run`. In per-dataset mode (`execution.partitioning.per_dataset`) a compile writes one unit per dataset, a `dataset`-scope hook runs once per unit and sees only that dataset, and a `run`-scope compile hook is rejected.
- **Mode.** `modify` hooks run before `augment` before `observe` at one event. An `observe` hook gets read-only `normalized`, `plan_context` and `artifacts`; it may still write files (a rendered graph, `software.json`). The in-tree modes: `flow.software` and `fasthep.render.graph_d2` observe, `dataset_metadata.root_tree` augments, the parameter hooks modify.
- **Failure.** A failing `observe` hook is recorded under `error` in its compile record and does not stop the compile; set `on_error: fail` to make it stop. A failing `augment` or `modify` hook raises `RuntimeError: Compile hook '<kind>' failed during '<phase>' using '<impl>': ...`.

### Parameter hooks and node hooks

Parameter hooks transform one component parameter and are bound by the component spec, not by the workflow. The spec lists them under the parameter's `hooks:`; the other keys of an entry are the hook's parameters (`HookParams`, validated at compile time, an unknown key is an error naming the spec and parameter):

```yaml
params:
  fields:
    type: list[string]
    hooks:
      - {name: flow.expand_field_glob, against: input.stream}
```

A parameter hook (event `compile.param`, mode `modify`) returns a `CompileHookResult(value, provenance)`; Flow records the provenance under `nodes[].meta.param_hooks.<parameter>`. The built-in ones are `flow.expand_field_glob`, `flow.load_mapping` and `flow.expand_mapping_matrix`. Parameter hooks should be pure: they transform the value they are given and read only the provided context.

A node hook (event `compile.node`) acts on a whole node. A component spec lists them under a top-level `hooks:`; each runs once, when the workflow has been lowered to a graph and before the parameter hooks, so later steps see the params it sets. Nodes are visited producers first, and `context.graph_nodes` maps every node id to its node, so a hook can read (never change) its producers, whose own node hooks have finished. A hook may change `node.params` of its own node; its returned mapping (or `None`) is recorded under `nodes[].meta.node_hooks`. This is the entry point for node-level canonicalisation, defaults and workflow-language rewrites; see {doc}`../developer/splitting-domain-logic`.

Parameter compile hooks receive a `ParamCompileHookContext` with `workflow_dir` (the directory of the entry workflow) and `project_root` (the root that relative input paths resolve against, see {doc}`../authoring/paths`). A hook that reads a file named in a parameter resolves it with `hepflow.compiler.input_paths.resolve_input_path`, as `flow.load_mapping` does: it applies the root rules, hashes the file, and returns the declared text, resolved path, sha256 and size to record in the provenance.

```{note}
The old `compile_hooks:` registry section is gone. A registry or profile that still has it fails with a message pointing at `registry.hooks` and `hooks:`.
```

Compile hooks can inspect external state, so they affect the information a plan is built from. Make planner-relevant results explicit in the artifacts and the plan rather than leaving decisions inside side effects. A compile hook fits behaviour that works on the workflow *while it is being compiled*; if it inspects products during execution, use an {doc}`observer <observers>`; if it consumes a runtime product to produce an output, use a {doc}`sink <sinks>`; if it changes how the compiled workflow executes, use an {doc}`execution modifier <execution-modifiers>`.

---

## Getting results out of a hook

There are three channels:

- **`results()`** (optional method returning a dict): included in the hook's entry of the usage summary (`hooks.enabled[].results` in `run_summary.yaml`). This is the channel for per-partition records. Backends return the usage summary from where the hook ran, so results survive partition tasks on remote workers; the Dask backend concatenates list results across partitions.
- **`summary()`** (optional method returning a dict): merged into the run summary by the process that calls `run.end`. Lists are appended, dicts are updated. Use it for records that exist where `run.end` runs.
- **`ctx`**: a hook may append records to a list in the context. The warning-capture hook uses `ctx["_warnings"]`, which backends return as `warnings`.

```{note}
`results()` carries data, so keep it small and serialisable (numbers, strings, lists and dicts of those). Do not put secrets or large arrays in it.
```

---

## Example

`fasthep-curator` provides `hep.dataset_context`, `hep.error_report`, `hep.warning_capture` and `hep.resource_usage` (wall time, CPU time and peak memory per partition, enabled with the `fasthep_curator:resource_usage` profile). Their sources are in `fasthep_curator/hooks/`.

---

## Where next?

- {doc}`observers`: inspecting products at workflow points (to be folded into hooks)
- {doc}`execution-modifiers`: changing how a plan is executed
- {doc}`../execution/compilation`: the compilation pipeline and the plan it produces
- {doc}`registries-and-profiles`: making hooks available to workflows
