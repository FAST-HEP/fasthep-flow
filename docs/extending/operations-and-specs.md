# Operations and specifications

Operations are the executable building blocks of a Flow workflow.

Sources, transforms, and sinks have different roles in the workflow graph, but share a common principle:

```{mermaid}
flowchart LR
    Capability["<b>Registered capability</b>"]:::capability
    Spec["<b>Specification</b><br/>compile-time contract"]:::flow
    Impl["<b>Implementation</b><br/>runtime behaviour"]:::runtime

    Capability --> Spec
    Capability --> Impl
```

The **specification**, or **spec**, exposes the contract Flow needs to understand an operation before it runs.

The **implementation**, or **impl**, provides the code that performs the actual work.

Together they separate planning semantics from runtime behaviour, allowing Flow to reason about a workflow without executing arbitrary operation code.

---

## The operation contract

An operation has two audiences:

```text
compiler
    needs to understand the operation

runtime
    needs to execute the operation
```

For example, an operation may:

- consume an event stream
- require particular fields
- produce new fields
- return a different product type
- require a particular execution scope

Flow needs this information while compiling the workflow.

The implementation, meanwhile, needs to know how to perform the actual computation.

A registry therefore connects an operation name to both parts:

```yaml
transforms:
  hep.define:
    spec: fasthep_carpenter.operations.define:DEFINE_SPEC
    impl: fasthep_carpenter.operations.define:run_define_transform
```

When the workflow contains:

```yaml
- id: BasicVars
  op: hep.define
  params:
    variables:
      - name: Muon_Pt
        expr: "sqrt(Muon_Px ** 2 + Muon_Py ** 2)"
```

the registry gives Flow the corresponding contract and implementation:

```{mermaid}
flowchart LR
    Operation["<b>hep.define</b><br/>requested capability"]:::input
    Registry["<b>Registry</b><br/>resolution"]:::capability

    Spec["<b>DEFINE_SPEC</b><br/>compile-time contract"]:::flow
    Compiler["<b>Compiler</b>"]:::flow

    Impl["<b>run_define_transform</b><br/>runtime behaviour"]:::runtime
    Runtime["<b>Runtime</b>"]:::runtime

    Operation --> Registry
    Registry --> Spec --> Compiler
    Registry --> Impl --> Runtime
```

The compiler uses the spec while constructing the workflow. The runtime later invokes the implementation described by the resulting plan.

---

## Specs expose planner-visible semantics

A spec describes behaviour that matters to Flow, not the algorithm used to implement it.

For example, the `hep.define` specification is:

```python
DEFINE_SPEC = {
    "name": "hep.define",
    "kind": "transform",
    "version": "1.0",
    "input": {"name": "stream", "kind": "event_stream", "required": True},
    "params": {"variables": {"type": "list[mapping]", "required": True}},
    "result": {
        "kind": "event_stream",
        "description": "Event stream with newly defined fields.",
    },
    "requires": {
        "symbols": [
            {"from": "params.variables.*.expr", "kind": "expr"},
            {"from": "params.variables.*.reduce.over", "kind": "expr_or_field"},
        ]
    },
    "provides": {
        "symbols": [
            {"from": "params.variables.*.name", "kind": "field_list"},
        ]
    },
}
```

This exposes several aspects of the operation that matter during compilation:

| Spec entry | Meaning to Flow |
|---|---|
| `kind` | this capability is a transform |
| `input` | it consumes an `event_stream` |
| `params` | `variables` is a required list of mappings |
| `result` | it produces an `event_stream` |
| `requires.symbols` | configured expressions and fields introduce dependencies |
| `provides.symbols` | configured variable names introduce new fields |

A registered op's `result` is validated when the stage is lowered (once per op): it must be a
non-empty mapping of output ports to a kind string or to a mapping with a `kind`, or a single
`kind` with a `port` (`event_stream` and `artifact` need none). A spec without a `result` gives
the role default (a transform produces a `stream`, a sink an `artifact`), and an op with no
registry entry keeps that default too. Anything else, including a registry entry without a string
`spec`, fails the compile with the op, the spec path and the reason; there is no fallback.

### Execution scope of a transform

A transform runs either once per partition (`partition`) or once for the whole run (`global`).
The spec decides; Flow does not guess it from the output kinds.

- A transform that produces an `event_stream` is partition scoped. It needs no declaration, and
  `execution: {scope: global}` on it is an error.
- A transform without an event stream output (a histogram, a schema snapshot, any other product)
  must declare `"execution": {"scope": "partition"}` or `"execution": {"scope": "global"}`.
  `hep.hist` declares `partition`: it fills a histogram per partition and the partial results are
  merged. `curator.root_tree_schema` declares `global`.
- A missing or invalid declaration fails the compile with the op, the spec path and the reason.

This is a break for third-party specs of transforms without a stream output: add the declaration.
Persisted plans keep their shape; `input_scope` and `output_scope` are unchanged.

Importantly, the spec also describes **where Flow should look inside operation-specific parameters** for planner-visible information.

Consider:

```yaml
params:
  variables:
    - name: Muon_Pt
      expr: "sqrt(Muon_Px ** 2 + Muon_Py ** 2)"
```

The spec maps:

```text
params.variables.*.expr
    ↓
expression
    ↓
Muon_Px
Muon_Py
    ↓
required fields
```

while:

```text
params.variables.*.name
    ↓
Muon_Pt
    ↓
provided field
```

Flow can therefore derive:

```text
requires
    Muon_Px
    Muon_Py

provides
    Muon_Pt
```

without knowing how `hep.define` evaluates the expression at runtime.

The implementation remains free to choose the appropriate array library, expression evaluator, or other computational machinery.

```{note}
Operation-specific syntax can remain inside `params`.

The spec tells Flow which values represent expressions, fields, products, or other planner-visible information.
An operation-specific concept does not need to become part of the core workflow language merely so that the compiler can reason about it.
```

## File-backed parameters

Some operation parameters are large structured mappings that are useful to keep
in a separate YAML or JSON file. Operation specs can opt in to compile-time file
loading with the `flow.load_mapping` parameter compile hook:

```python
ALIGN_SCHEMA_SPEC = {
    "name": "hep.align_schema",
    "kind": "transform",
    "input": {"name": "stream", "kind": "event_stream", "required": True},
    "params": {
        "schema": {
            "type": "mapping",
            "required": True,
            "hooks": [
                {
                    "name": "flow.load_mapping",
                    "formats": ["yaml", "yml", "json"],
                }
            ],
        },
    },
    "result": {"stream": "event_stream"},
}
```

With that contract, workflow authors can either provide the mapping inline:

```yaml
params:
  schema:
    fields:
      Muon_pt:
        dtype: float32
```

or refer to an external file:

```yaml
params:
  schema: schemas/reference.yaml
```

Flow resolves relative paths against the project root (see
{doc}`../authoring/paths`; a path that is only found next to the entry workflow
still works for one release, with a deprecation warning), loads YAML or JSON
according to the declared formats, validates that `type: mapping` parameters
produce mappings after hooks run, and writes the loaded value into the compiled
execution plan. The operation implementation should therefore accept the
resolved mapping directly; it should not reopen the original file at runtime.

Loading is explicit. A string parameter is not treated as a file path unless its
own parameter spec declares the `flow.load_mapping` hook, and the hook changes
only parameter materialization. Dependencies inferred from operation inputs,
`requires`, and `provides` still come from the rest of the operation spec.

### Input paths that are not loaded by Flow

A parameter that names a file the operation opens itself can be marked as an input path
with `kind: path` (a string or a list of strings):

```python
"params": {
    "payload": {"type": "string", "kind": "path", "required": True},
    "output": {"type": "string", "required": False},  # not marked: left as written
}
```

The compiler resolves marked parameters against the project root, checks that the file
exists, hashes it, writes the absolute path into the plan and records it in
`compile/inputs.manifest.yaml`. Only mark inputs: output paths are never resolved.

## Parameter compile hooks

Operation specs can also request ordered compile-time transformations for
individual parameters. Hooks run while the execution plan is compiled, before
runtime receives the parameter value.

For example, a parameter containing shell-style field globs can ask Flow to
expand those globs against the incoming event stream:

```python
"drop": {
    "type": "list[string]",
    "required": False,
    "default": [],
    "hooks": [
        {
            "name": "flow.expand_field_glob",
            "against": "input.stream",
        }
    ],
}
```

The author-facing value:

```yaml
params:
  drop:
    - Electron_*
    - Muon_*
```

is compiled into an explicit runtime parameter:

```yaml
params:
  drop:
    - Electron_charge
    - Electron_eta
    - Muon_charge
    - Muon_eta
```

Hook entries are applied left-to-right. Each hook receives the current parameter
value and returns the value to pass to the next hook. Flow resolves hook names
through the `hooks` registry section, validates the other keys of an entry as the
hook's `HookParams`, records each transformation under `nodes[].meta.param_hooks`,
and writes only the final canonical value into the execution plan. A spec can
also list `compile.node` hooks under a top-level `hooks:`; see {doc}`hooks`.

Parameter compile hooks should be pure: they should transform only the provided
value using the read-only compile context they are given. They should not mutate
the plan, the registry, graph edges, or provenance structures. Additional hooks,
such as external mapping loaders, can be added later without changing operation
runtime code.

Architecturally, `hepflow.compiler.compile_hooks` is the compiler phase entry
point. It decides when compile hooks run during plan construction and artifact
generation. The reusable framework and Flow-owned implementations live under
`hepflow.compiler.hooks`: `model` contains hook context/result objects,
`runner` dispatches the phase hooks and executes ordered parameter hook chains, and
individual pure hooks such as `expand_field_glob` live in their own modules.
The registry entry `kind` distinguishes compile-hook use cases within this
single compile-hook system.

## Parameter-derived requirements and outputs

Specs can often express parameter-derived dependencies declaratively, without requiring operation-specific compiler logic.

Many operations use compact workflow parameters but still need explicit compiled
dependencies. Flow provides reusable `requires.symbols` and `provides.symbols`
rules for common parameter-derived patterns, so operation modules do not need
custom dependency parsers for ordinary field expansion.

Useful requirement rules include:

| Rule | Use |
|---|---|
| `field_list` | A parameter already names one or more complete fields. |
| `field_prefix` with `suffixes` | One or more collection prefixes require fixed field suffixes, such as `eta` and `phi`. |
| `field_prefix` with `suffixes_from` | A collection prefix requires fields listed in another parameter, such as `params.keep`. |
| `relative_expr` | Expressions are written relative to one collection and their symbols should be prefixed with `params.collection`. |
| `scoped_expr` | Expressions use an operation-defined namespace, such as `object_1_pt` and `object_2_pt`, with the spec declaring how symbols map to source fields. |

Useful output rules include:

| Rule | Use |
|---|---|
| `field_list` | A parameter names complete output fields. |
| `field_prefix` with `suffixes_from` | An output collection prefix provides fields from another parameter. |
| `count` | A collection prefix provides the deterministic count field `n<prefix>`. |
| `template` | A deterministic output name is composed from parameters. |

A `field_list` output rule can carry `when_input_has: params.<name>`: its names are provided only when
the field named by that parameter is in the input stream. A cleaning operation uses it to provide a
collection's bare name (`cleaned_Muon`) only when its input already holds one (`selected_Muon`), and
flat `<name>_<field>` columns otherwise, so the plan does not list a bare name no file contains.

A writer can also generate names that are not among the fields it is given, for example the
counters of a jagged branch. It declares them under `provides.generated_fields`, so that tools
reading the plan can tell a generated name from a missing field:

```python
"provides": {
    "generated_fields": [
        {"template": "n{field}"},
        {"template": "n{collection}", "when": {"params.shared_counters": True}},
    ]
}
```

`{field}` stands for any written field and `{collection}` for a field name up to its last `_`
(`Muon` for `Muon_pt`). A rule with `when: {params.<name>: <value>}` applies only when every listed parameter has
that value. Compile records the applicable templates in `data_flow["writers"]` (see
{doc}`../execution/plan`).

For example, an object-selection operation can expose compact workflow params:

```yaml
params:
  collection: Muon
  output: selected_tight_Muon
  selection:
    - pt >= 20
  keep:
    - pt
    - eta
```

with a declarative spec contract:

```python
"requires": {
    "symbols": [
        {
            "from": "params.collection",
            "kind": "field_prefix",
            "suffixes_from": "params.keep",
        },
        {
            "from": "params.selection",
            "kind": "relative_expr",
            "prefix_from": "params.collection",
        },
    ]
},
"provides": {
    "symbols": [
        {
            "from": "params.output",
            "kind": "field_prefix",
            "suffixes_from": "params.keep",
        },
        {"from": "params.output", "kind": "count"},
    ]
},
```

Flow then derives `Muon_pt`, `Muon_eta`, `selected_tight_Muon_pt`,
`selected_tight_Muon_eta`, and `nselected_tight_Muon`.

For pair builders or similar operations with multiple expression contexts,
the spec can declare scoped symbols:

```python
{
    "from": "params.selection.pair",
    "kind": "scoped_expr",
    "symbol_prefixes": ["object_1_", "object_2_"],
    "prefixes_from": "params.collections",
}
```

This keeps the runtime focused on array operations while Flow handles
expression inspection, symbol validation, and graph-visible dependencies.
Use a custom `dependency_parser` only when the contract cannot be expressed
with these reusable rules.

---

## Specs drive dependency inference

Planner-visible requirements can be propagated through the workflow.

Suppose one operation produces:

```text
Muon_Pt
```

from:

```text
Muon_Px
Muon_Py
```

and a downstream operation consumes `Muon_Pt`.

Flow can reason backwards:

```{mermaid}
flowchart LR
    Source["<b>Source</b><br/>Muon_Px, Muon_Py"]:::source
    Define["<b>Define</b><br/>Muon_Pt"]:::transform
    Consumer["<b>Consumer</b><br/>Muon_Pt"]:::transform

    Source --> Define --> Consumer
```

and determine that the source ultimately needs to provide:

```text
Muon_Px
Muon_Py
```

This is what allows Flow to request only the source fields required by the compiled workflow.

Field aliases declared through `fields` participate in the same dependency reasoning.

The same mechanism also applies when an operation-specific parameter contains references that are not part of Flow's core syntax. The operation spec exposes those references to the compiler and turns them into graph or field dependencies as appropriate.

---

## Operations communicate through products

Dependencies are not limited to fields.

Operations communicate through named **products**.

For example:

```text
event_stream
     ↓
 transform
     ↓
event_stream
```

or:

```text
event_stream
     ↓
 histogram operation
     ↓
 histogram
     ↓
   sink
```

The operation contract describes these interfaces so that Flow can construct explicit graph connections between compatible nodes.

The resulting execution plan records those connections as named inputs and outputs.

---

## Scope is part of the contract

Products may exist at different execution scopes.

An event-processing transform may operate independently on partitions:

```text
partition
    ↓
transform
    ↓
partition
```

while another operation may require a dataset-level or global product.

Flow uses operation and product contracts to plan the required scope transitions so that implementations receive products at the scope they expect.

The implementation can therefore remain focused on its local computation rather than orchestrating the surrounding workflow.

See {doc}`../execution/plan` and {doc}`../execution/runtime` for the execution model.

---

## Implementations receive planned work

By the time an implementation runs, Flow has already resolved much of the surrounding structure:

```text
workflow.yaml
     ↓
operation names + parameters
     ↓
registry resolution
     ↓
operation contracts
     ↓
dependency and scope reasoning
     ↓
execution plan
     ↓
implementation
```

The implementation generally does not need to rediscover the workflow around it.

Its responsibility is local: perform the work represented by the planned node according to its contract.

This boundary makes implementations easier to replace and allows the compiler to inspect workflows without executing them.

```{note}
An alternative implementation may use a different library, algorithm, or execution technology.

As long as it satisfies the contract Flow relies upon, those implementation choices do not need to become part of the workflow language.
```

---

## Operation roles

The common operation model is specialised by the role an operation plays in the graph:

| Role | Contract in the graph |
|---|---|
| {doc}`sources` | external data → product |
| {doc}`transforms` | product → product |
| {doc}`sinks` | product → external output or artifact |

The role-specific pages focus on what is distinctive about each operation rather than repeating the common spec/implementation model described here.

---

## Specs outside data-flow operations

The same architectural idea can also apply outside ordinary runtime nodes.

For example, hooks are registered with an implementation only; the class declares its events, mode and parameters:

```yaml
hooks:
  fasthep.render.graph_d2:
    impl: fasthep_render.graph.compile_hooks:GraphD2
```

The contract is different because the capability participates during compilation rather than in the runtime data-flow graph, but the same separation remains useful:

```text
declarative contract
    tells Flow what it needs to know

implementation
    provides the specialised behaviour
```

Other extension points are still evolving.

Hooks are registered by implementation (the class declares its events, mode and parameters):

```yaml
hooks:
  gpu.preload:
    impl: fasthep_carpenter.hooks.gpu_preload:GPUPreload
```

and backends similarly expose their implementations:

```yaml
backends:
  local.default:
    impl: hepflow.backends:Local

  dask:
    impl: fasthep_distributed._dask._common:DaskBackend
```

Their contracts may gain richer planner-visible specifications as those interfaces stabilise.

In particular, backend specifications are expected to provide a structured way to describe supported execution strategies and their configuration.

```{note}
The mature operation-spec model described on this page applies primarily to executable workflow operations.

Flow's other extension points use the same registry/profile architecture, but their declarative contracts are still being developed where needed.

The goal is the same: make behaviour that Flow must reason about explicit rather than hiding it inside implementation code.
```

See {doc}`hooks` and {doc}`backends` for their respective lifecycle roles.

---

## Specs make compilation inspectable

Because Flow has a machine-readable description of operation behaviour, it can inspect a workflow before processing the full dataset.

Compilation can determine information such as:

- which implementation was resolved
- which fields operations require and produce
- how nodes are connected
- which source fields are required
- which products cross execution scopes

These decisions can be recorded in compilation outputs such as the dependency description and execution plan.

The spec is therefore not merely input validation. It is part of the information from which Flow constructs its interpretation of the workflow description.
A spec is therefore more than input validation: it is part of the compiler-visible semantics of an operation.

---

## The exact spec API

This page describes the role of operation specifications rather than every field of the current spec objects.

The spec API is still evolving as Flow's contracts become more expressive.

Reference documentation should ultimately be generated from the implementation itself so that:

- available spec fields
- accepted values
- defaults
- validation rules

remain synchronised with the installed version of Flow.

These conceptual pages can then remain focused on what the contract means and why it exists.

---

## Where next?

See {doc}`registries-and-profiles` for how specs and implementations are made available to workflows.

Every key a spec can carry, who reads it and who uses it is in {doc}`../reference/spec-keys`.

For role-specific contracts:

- {doc}`sources`
- {doc}`transforms`
- {doc}`sinks`

Other extension points are described in:

- {doc}`hooks`
- {doc}`backends`

For step-by-step examples of implementing custom capabilities, see the FAST-HEP workshop.
