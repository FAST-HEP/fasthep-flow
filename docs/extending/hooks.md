# Hooks

A hook is a sidecar that reacts to lifecycle events of a run: timing, memory, warnings, errors, dataset context. It is not part of the workflow graph. Hooks are the one extension point for lifecycle behaviour; they are being extended to replace compile hooks, observers and execution modifiers (see {doc}`observers`, {doc}`compile-hooks` and {doc}`execution-modifiers`, which still work as described there).

```{note}
This page describes the run-phase hooks that Flow runs today. Their events are named `run.<event>`. The names `compile.*` and `post.*` (after the run, on persisted products) are reserved and are rejected with a "not implemented yet" message.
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
- {doc}`registries-and-profiles`: making hooks available to workflows
