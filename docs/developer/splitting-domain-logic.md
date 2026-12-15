# Splitting domain logic out of the compiler

The compiler should not know the name of an operation a package owns. When it does, every
change to that operation needs a Flow release. A node hook (`compile.node`, see
{doc}`../extending/hooks`) moves such logic to the package. This page uses one move as the
worked example: the `hep.hist` histogram.

## The case

Until this move the compiler had two special cases for `hep.hist`:

- `make_stage_node` expanded `dataset_axis`, added the variation axis and chose the `storage`
  of the histogram;
- `make_render_node` filled the missing `axes` of a render style from the histogram it renders.

Both read or wrote the params of one node, and the second read the params the first had
produced. Nothing in them needs the compiler.

## What Flow keeps, what the package owns

| | Owner |
| --- | --- |
| Running `compile.node` hooks, in producer-first order, with `context.graph_nodes` | Flow |
| The `hooks:` list of a spec, validation of the options as `HookParams`, the provenance record | Flow |
| What a histogram's canonical params are | the package that owns `hep.hist` |
| What a render style needs from a histogram | the package that owns the render sink |

Flow keeps no operation name. The package lists its hook in the spec of the operation:

```python
HIST_SPEC = {
    "name": "hep.hist",
    ...
    "hooks": [{"name": "hep.hist_canonical"}],
}
```

## The ordering rule

A hook may rely on what the hooks of its producers did, because nodes are visited producers
first. The render hook therefore reads the already canonical params of the histogram through
`context.graph_nodes`. If two hooks of one node must run in a given order, list them in that
order in the spec.

The hooks run once, right after the workflow is lowered to a graph and before nodes are copied
(inline variation branches) or turned into plan nodes, so every later step sees the finished params.
A hook that needs facts only the plan has (the input fields of a stream) is a parameter hook
(`compile.param`) instead.

## Proving that nothing changed

Compile the same workflows with the old and the new code and compare the plans:

```bash
fasthep compile workflow.yaml --outdir before   # old Flow and packages
fasthep compile workflow.yaml --outdir after    # new stack
fasthep diff before/compile/plan.yaml after/compile/plan.yaml
```

The graph, data and node `params` sections must report no change. Two kinds of difference are
expected: the new hooks appear under `registry.hooks` (the execution section, because the registry
is part of the plan), and the nodes gain `meta.node_hooks` records (provenance). Anything else, in
particular a changed `params`, means the hook does not reproduce what the compiler did.

## Checklist for the next move

1. Name the logic and what reads its result (grep the compiler and the dependency rules).
2. Write the hook in the owning package, with its options as `HookParams`.
3. List the hook in the spec; delete the compiler code and the compiler's knowledge of the name.
4. Port the unit tests to the package; keep a toy hook test in Flow for the mechanism.
5. Compare plans before and after as above.
