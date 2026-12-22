# Component spec keys

Every key a component spec can carry, who reads it, and who sets it. This is the reference; the
explanation of what a spec is for is in {doc}`../extending/operations-and-specs`.

A *component spec* is a mapping (or a `RuntimeComponentSpec`) that a registry entry names with
`spec:`. Flow's compiler and runtime read it. A key that nothing reads is listed as such, so that
nobody relies on it by accident.

Facts below come from `fasthep-flow` `160f083` and the specs registered by the profiles of
`fasthep-carpenter`, `fasthep-render`, `fasthep-workshop` and `fasthep-curator` at their
`origin/main` on 2026-12-22: 36 specs (carpenter 20, render 8, workshop 6, curator 2). Flow and
`fasthep-distributed` register no component spec. Counts under "Used by" are specs, not nodes.

Status column: **typed** (a field of `RuntimeComponentSpec`, shape checked by name only), **dict only**
(read from the raw mapping; a `RuntimeComponentSpec` argument is ignored or rejected there),
**one site** (a single reader), **unused** (no reader in Flow).

## Kinds of spec

| Registry section | Spec `kind` seen | Keys it uses |
|---|---|---|
| `sources` | `source` | `input` (`None` for all but one), `params`, `result`, `requires`/`provides` |
| `transforms` | `transform` | all keys below |
| `sinks` | `sink`, `writer` | `params`, `result`, `provides.generated_fields`, `hooks` |
| `hooks` (override spec) | `hook` | `lifecycle.events`, `result.context`, `params` only (`runtime/hooks/loaders.py:58`) |
| `backends` | not a mapping | `BackendSpec` dataclass (`model/backend.py`); not a component spec |

`kind` is not checked against the registry section: a sink may say `writer`.
`registry/node_specs.py:9` still lists an `observer` category, although observers were replaced by
hooks (`compiler/removed_keys.py:12`): dead entry.

## Top-level keys

| Key | Meaning and accepted values | Read at | Used by | Status |
|---|---|---|---|---|
| `name` | Non-empty string; the registry name. Only used in messages. | `model/component_spec.py` (`from_obj`) | 36 | typed |
| `kind` | Non-empty string; value not interpreted (the `spec.kind` hits in `runtime/` are product specs). | `from_obj` | 36 | typed, value unused |
| `version` | String or `None`. | `from_obj` | 32 of 36 | typed, unused |
| `input` | What the component reads; see below. `None` means "reads no event stream". | `compiler/spec_resolver.py:114` (raw `is not None`), `inactive_inputs.py:23`, `metadata_only.py:108`, `runtime/handlers.py:317` | 28 | dict only |
| `params` | Mapping of parameter name to a parameter entry; see below. | `compile_hooks.py:135`, `component_defaults.py:54`, `param_refs.py:38`, `hooks/runner.py:150`, `handlers.py:300` | 36 | typed |
| `result` | What the component produces; see below. | `spec_resolver.py:109` (outputs), `stream_flow.py:709` (lineage, propagation), `runtime/hooks/loaders.py:61` (hook `context`) | 36 | typed, raw at `spec_resolver.py` |
| `requires` | `{symbols: [rule, ...]}`: fields the component needs; rule kinds below. | `dependency_rules.py:197` | 19 | typed |
| `provides` | `{symbols: [rule, ...], generated_fields: [...]}`: fields it makes available. | `provided_symbols.py:30`, `writer_records.py:71` | 17 | typed |
| `dependency_parser` | Importable callable (or the callable) returning a `DataDependencyResult`; merged after the rules. | `dependency_rules.py:66` | 2 (`align_schema`, `choose`) | typed |
| `lifecycle` | `{events: [...]}`, hook specs only. | `runtime/hooks/loaders.py:58` | 0 component specs | typed, hooks only |
| `normalize_params` | `{defaults, param_templates, stage_id_defaults}`; see below. | `component_defaults.py:57,62,131,159,204` | 3 | typed |
| `hooks` | List of `{name: <hook>, ...options}`: node compile hooks (`compile.node`), for example `hep.hist_canonical`. | `compile_hooks.py:160`, `hooks/runner.py:271` | 6 (carpenter 1, render 5) | typed |
| `execution` | `{scope: partition \| global}`; required for a transform that does not produce an event stream. | `spec_resolver.py:116` | 3 (curator 2, carpenter 1) | dict only (not a field) |

Extra keys are not rejected: `from_obj` ignores a key it does not know, and a raw-mapping reader
never sees it.

## `input`

| Key | Meaning | Read at | Used by | Status |
|---|---|---|---|---|
| `input: None` | The transform or source reads no event stream. `from_obj` turns `None` into `{}`, so the typed form cannot say it. | `spec_resolver.py:114` (raw) | 5 specs | dict only |
| `name` | Name of the primary input, default `stream`. | `runtime/handlers.py:318` | 21 | one site, dict only |
| `kind` | `event_stream`. | none | 17 | unused |
| `required` | Fail the call when the input is missing. | `runtime/handlers.py:319` | 21 | one site, dict only |
| `inactive_inputs` | `error` (default) or `omit`: omit inputs whose producer is inactive in a dataset instead of failing. | `compiler/inactive_inputs.py:23` | 2 (`merge_fields`, render comparison) | one site |
| `reads_data` | `False` marks a component that never reads event data (a metadata-only chain). | `compiler/metadata_only.py:108` | 0 specs (hooks use their own attribute) | one site |

The key is `reads_data`; the S4d notes call it `reads_events`. Any other name is silently ignored.

## `params.<name>`

| Key | Meaning | Read at | Used by | Status |
|---|---|---|---|---|
| `type` | Declared type string; see below. | `compile_hooks.py:210` | 36 | checked for four values only |
| `required` | `True` fails compile when absent. | `compile_hooks.py:203`, `runtime/handlers.py:300` | 36 | two sites |
| `default` | Used when the param is absent: materialised if `normalize_params.defaults`, and read by `param_refs.py:53`. | `component_defaults.py`, `param_refs.py` | 54 params | typed |
| `allowed` | List; a value outside it fails compile. | `compile_hooks.py:220` | 7 | one site |
| `hooks` | List of param compile hooks that rewrite the value (`field_glob`, `flow.expand_mapping_matrix`, ...). | `hooks/runner.py:150`, `param_refs.py:42` | 5 | one site |
| `description` | Free text. | none | 10 (workshop) | unused |

Parameter types in use: `string` 60, `mapping` 30, `list[string]` 14, `list[mapping]` 5, `boolean` 6,
`integer` 5, `number` 4, `list` 2, `array` 1. `_validate_param_type` (`compile_hooks.py:228`)
checks `string`, `mapping`, `list[string]` and `list[mapping]` only; any other string, including
`boolean`, `integer`, `number`, `list` and `array` and a made-up one, passes whatever the value.

## `result`

| Key | Meaning | Read at | Used by | Status |
|---|---|---|---|---|
| `kind` | One output of that kind; `event_stream` names the output `stream`, `artifact` names it `artifact`, any other kind needs `port`. | `spec_resolver.py:140` | 27 | dict only |
| `port` | Output name for a single-output component. | `spec_resolver.py:142` | 0 (no registered spec) | dict only |
| `<name>: <kind>` or `<name>: {kind: ...}` | Named outputs (`hist`, `cutflow`, `comparison`, `schema`, ...). | `spec_resolver.py:155` | 4 | dict only |
| `stream: {...}` | Wrapper for event-stream metadata next to named outputs. | `stream_flow.py:709` | 5 | read by one site |
| `lineage` | `preserve` (default), `require_equal`, `new`, `source`. | `stream_flow.py:682` | 1 (`merge_fields` sets `require_equal`) | one site |
| `field_propagation` | `ordinary` (default), `projection`, `merge`. | `stream_flow.py:693` | 1 (`merge_fields` sets `merge`) | one site |
| `description`, `format`, `formats`, `schema` | Documentation or sink-specific text. | none | 19, 6, 1, 1 | unused |
| `context` | Names a hook puts into the run context, hook specs only. | `runtime/hooks/loaders.py:61` | 1 (`hep.dataset_context`) | hooks only |

## `requires.symbols` and `provides.symbols` rules

A rule is a mapping with `kind`, `from: params.<path>` (a `params.*` reference, `*` walks a list or
mapping) and options. `requires` kinds, with the handler table at `dependency_rules.py:181`:

| `requires` kind | Meaning | Used by |
|---|---|---|
| `expr` | Event fields named in an expression. | 5 |
| `expr_or_field` | An expression or a bare field name. | 8 |
| `field_list` | A list of field names. | 7 |
| `field_prefix` | `<prefix>_<suffix>` for each prefix and each suffix (options `suffixes`, `suffixes_from`). | 14 |
| `relative_expr` | An expression relative to a prefix (`prefix_from`). | 3 |
| `scoped_expr` | An expression whose symbols resolve under `symbol_prefixes`/`prefixes_from` (`dependency: prefixes`). | 5 |
| `cutflow` | Fields used by the cutflow's cut expressions. | 1 |

`provides` kinds (`provided_symbols.py:62`): `field_list` (13), `field_prefix` (8), `count` (6),
`template` (2). Anything else raises.

Rule options, with the one place each is read: `optional` (`param_refs.py:79`), `suffixes`
(`param_refs.py:65`), `suffixes_from` (`:66`), `exclude_suffixes_from` (`:89`), `skip_if_false`
(`:128`), `prefix_from` (`dependency_rules.py:128`), `prefixes_from` (`:291`), `symbol_prefixes`
(`:259`), `dependency` (`:260`), `allowed` (`:257`), `runtime_symbols` (`:258`, set by no spec),
`prefix_suffix` (`provided_symbols.py:105`), `when_true` (`:119`), `unless_false` (`:129`),
`template` (`:154`), `when_input_has` (`:40`; `field_list` rules only, else an error).
`generated_fields` rules take `template` (`{field}`, `{collection}`) and `when`
(`writer_records.py:71`); one spec uses them (carpenter `root_tree` sink).

## `normalize_params`

| Key | Meaning | Read at | Used by |
|---|---|---|---|
| `defaults: true` | Write each param's `default` into the node's params before compile. | `component_defaults.py:131` | 2 |
| `param_templates` | Fill params from templates. | `component_defaults.py:159` | 1 (`hep.clean`) |
| `stage_id_defaults` | Default params from the stage id. | `component_defaults.py:204` | 1 (`hep.selection.flag`) |

## `impl`-name and parameter-name special cases in Flow `src`

These are rules that live in Flow code instead of in a spec. Stage 3 of the epic removes them
and stage 4 needs the rule each one encodes.

| Where | Special case | Rule it encodes |
|---|---|---|
| `stream_flow.py:937` | `hep.align_schema` | output fields = schema fields plus input fields kept by `keep`, `drop`, `extra`; the `missing` param is not consulted |
| `stream_flow.py:257,645,762,926`, `source_routing.py:25`, `inline_variations.py:222`, `lower_graph.py:534` | `hep.project_fields` | the output keeps only the listed fields and re-aliases the stream |
| `source_routing.py:78`, `lower_graph.py:127` | `hep.zip_join` | joins sources by a prefix per input |
| `inline_variations.py:261` | `hep.merge_fields` (generated node) | merges the branches of a variation |
| `lower_graph.py:171,561`, `plan.py:75`, `build_layout.py:116` | `hep.render.*` prefix, `hep.render.cutflow_csv` | renders run at `run_end`, in the `tables` or `plots` family |
| `metadata_only.py:64` | parameter named `metadata_only` | a source supporting it can be skipped when no node reads data |

## Findings

From the two architecture reviews and the stage-0 design. Each is `confirmed`, `changed` (right in
spirit, different in detail) or `struck`. Probes ran on toy objects and on carpenter's real
`hep.define` spec; nothing was fixed.

| # | Finding | Result | Evidence |
|---|---|---|---|
| 1 | `RuntimeComponentSpec` is mostly untyped dicts | confirmed | every field is `dict[str, Any]`; the key tables above are the only schema |
| 2 | `SpecResolver` needs a dict and ignores the typed form | confirmed | a registry `spec:` that loads a `RuntimeComponentSpec` raises `InvalidRegisteredSpec: must be a mapping` |
| 3 | `from_obj` loses `input: None` against `{}` | changed | confirmed (`from_obj` gives `{}` for both). Harmless today: the one reader of `None` is `SpecResolver`, on the raw dict. It becomes a defect once the typed form is canonical (stage 2) |
| 4 | `execution` is read from the raw dict, not a field | confirmed | `spec_resolver.py:116`; carried by 3 specs |
| 5 | `_validate_param_type` checks a subset | confirmed | four types checked; `boolean`, `integer`, `number`, `list`, `array` and unknown strings accept any value (18 declared params are unchecked) |
| 6 | A missing event field becomes a source requirement | confirmed | `hep.define` with `Nonexistent_pt` consumes it; the stream pass decides whether a source supplies it |
| 7 | Hook context symbols form one set | confirmed | `stream_flow.py:63`; `dataset_context` also sets `partition` in the context, which its `result.context` does not list |
| 8 | Runtime validation handles dict specs only | confirmed | a `RuntimeComponentSpec` with a missing required input and param passes `_validate_transform_call` without error, the same spec as a dict fails |
| 9 | `_align_schema_output_fields` ignores `missing` | confirmed (bug, not fixed) | with `missing: ignore` and input `["a"]`, the schema fields `a`, `b` give `["a", "b"]`: the planner claims a field that carpenter will not produce |
| 10 | `DatasetContextHook`: globals do not overwrite dataset keys | confirmed (bug, not fixed) | with globals `dataset_xs: 99` and a dataset `xs: 5` the context holds `5.0`; the code comment says globals should win, but `ctx.update(globals)` runs before the `dataset_*` assignments |

Answers to the questions stage 0 handed over:

- A `define` variable can use an earlier one: compile accepts it (the names of all variables in
  the node are subtracted from its requirements). It cannot tell order: a variable that uses a
  *later* one also compiles, with no requirement and no error.
- A context symbol such as `dataset_xs` in a `define` expression is not a requirement.
- A GPU preload hook exists: `gpu.preload` (`fasthep_carpenter.hooks.gpu_preload`), a `modify` hook
  bound with `at:` that moves named fields to CuPy before a node runs. It has no spec: neither
  capability nor representation is declared. Carpenter's operations call `numpy` on the stream
  (`np.`, `to_numpy`, `tolist` in `define`, `choose`, `cutflow`, `align_schema`, `build_recoil`,
  `di_object_mass`, `lookup_csv`, `persistence`): they are likely host-only. This is a static
  reading, not a run on a GPU.

## Chip

`hinv/chip` was read only, never imported or changed: 13 of its specs use `requires`/`provides`,
one `normalize_params`, one `dependency_parser` (`jet_id`). Those were counted by text search
during stage 0 and are not repeated here.
