# Compilation

`engine.compile(spec)` does the spec-shaped work once: parsing text syntax, expanding shorthands, and choosing the handler for every step, recursively for nested bodies. It returns a `CompiledSpec` you can run many times. Values are still evaluated on every run, so a compiled spec behaves exactly like the original spec. It is only faster.

- [Basic use](#basic-use)
- [What compilation does and does not cache](#what-compilation-does-and-does-not-cache)
- [When it pays off](#when-it-pays-off)
- [CompiledSpec API](#compiledspec-api)
- [Pickling](#pickling)
- [Named-pipeline compilation (plugins)](#named-pipeline-compilation-plugins)
- [When `compile` returns `None`](#when-compile-returns-none)

## Basic use

```python
from j_perm import build_default_engine

engine = build_default_engine()
spec = """
/total = 0
foreach o in /orders {
    if $(&:/o/paid) { /total = $(@:/total) + $(&:/o/amount) }
}
"""
compiled = engine.compile(spec)            # CompiledSpec(2 steps)

compiled.apply(source={"orders": [{"paid": True, "amount": 5}, {"paid": False, "amount": 7}]},
               dest={})
# {'total': 5}
compiled.apply(source={"orders": [{"paid": True, "amount": 1}]}, dest={"note": "kept"})
# {'note': 'kept', 'total': 1}
```

`compiled.apply` takes the same arguments as `engine.apply`, `namespaces=`, `policy=` and `timeout=` included. Every run is independent:

```python
from j_perm import EngineBuilder

engine = EngineBuilder().add_namespace("secrets").build()
c = engine.compile({"/k": "${secrets:/key}"})
c.apply(source={}, dest={}, namespaces={"secrets": {"key": "K"}})
# {'k': 'K'}
c.apply(source={}, dest={}, namespaces={"secrets": {"key": "K"}},
        policy={"read": {"deny": ["secrets:"]}})
# AccessDeniedError: sandbox: read secrets:/key is not allowed here
```

On an async engine use `await compiled.apply_async(...)` (same arguments).

## What compilation does and does not cache

| Done once, at compile time | Still done on every run |
|---|---|
| Parsing text-syntax steps (the main saving for text specs) | Evaluating values: templates, `$`-constructs, `${= …}` expressions |
| Shorthand expansion (`{"/a": 1}` → `op: set`) and every other stage | Reading and writing data, namespaces, sandbox checks |
| Choosing the handler for each step (matcher resolution) | Operation counting and every other limit |
| Checking the keys of core operations: an unknown key (`{"op": "set", …, "bogus": 2}`) raises `ValueError` already in `engine.compile` | |
| The same, recursively, for nested bodies of `foreach`, `while`, `if`, `try`, `$def`, `$literal`, `$sandbox` and plugin operations that declare them (see [below](#named-pipeline-compilation-plugins)) | Bodies that only exist at run time: `exec` with `from` (a script read from data), `$eval` bodies, functions defined from data |

```python
c = engine.compile({"/x": "${/v}", "/y": {"$add": ["${/v}", 1]}})
c.apply(source={"v": 1}, dest={}), c.apply(source={"v": 10}, dest={})
# ({'x': 1, 'y': 2}, {'x': 10, 'y': 11})

ce = engine.compile([{"op": "exec", "from": "/script"}])
ce.steps[0].nested                       # {} — the body is loaded and run at run time
ce.apply(source={"script": ["/z = 1"]}, dest={})
# {'z': 1}
```

The structure is open for inspection: `compiled.steps` is a list of `CompiledStep(step, handlers, nested)`, where `step` is the normalized step dict, `handlers` are the resolved handler objects, and `nested` maps a key (`"do"`, `"then"`, …) to a compiled sub-spec:

```python
st = compiled.steps[1]
st.step["op"], sorted(st.nested), st.nested["do"]
# ('foreach', ['do'], CompiledSpec(1 steps))
```

The text expression parser (`${= …}` and `parse_expr`) has its own LRU cache of 1024 entries, so expressions are parsed once even without compilation. Whole text specs are cached too (256 entries): `engine.apply(text, …)` with the same text parses it once and reuses a copy of the result.

## When it pays off

Compile when the **same spec runs many times**: a request handler, a batch over many documents, a scheduled job. One measurement of the spec above with 20 orders (best of 5 × 200 runs, on one machine):

| Run | Time per run |
|---|---|
| `engine.apply(text_spec, …)` (parse cached after the first call) | 0.39 ms |
| `engine.apply(json_spec, …)` (same spec, pre-parsed to JSON) | 0.38 ms |
| `compiled.apply(…)` (text or JSON) | 0.33 ms |

- Compiling saves shorthand expansion, handler lookup and, for text, copying the cached parse — here about 15–20%. Most of the time goes into evaluating values, which compilation never skips.
- The first `apply` of a text spec pays for parsing (here 1.2 ms); later calls with the same text hit the cache.
- A spec that runs **once** gains nothing. Compiling costs one parse plus a cheap walk: here 1.2 ms for the text spec and 0.01 ms for the JSON one.

For more numbers see [Benchmarks](Benchmarks).

## CompiledSpec API

| Member | Meaning |
|---|---|
| `apply(*, source, dest, engine=None, namespaces=None, policy=None, timeout=None)` | Runs like `engine.apply`. `engine=` overrides the attached engine. |
| `apply_async(...)` | Async version, for an async engine. |
| `attach_engine(engine)` | Sets the engine and returns `self`. Needed after unpickling. |
| `run(ctx)` / `run_async(ctx)` | Runs inside an existing context (`ctx.engine` is used) and returns a deep copy of `ctx.dest`. |
| `run_body(ctx)` / `run_body_async(ctx)` | Same, but returns `ctx.dest` itself. Compound handlers use it for nested bodies. |
| `steps` | The `CompiledStep` list. |

Engine-side counterparts: `engine.apply_compiled(compiled, source=, dest=, …)`, `engine.run_compiled_in_context(compiled, ctx)` (`$exit` is a clean finish) and `engine.apply_compiled_to_context(compiled, ctx)` (propagates `$exit`). See [Engine-and-Builder](Engine-and-Builder#driving-a-context-yourself).

A `CompiledSpec` keeps no per-run state (each run gets a fresh context), so one instance can be applied concurrently, for example from several async tasks. Keep the engine that compiled it alive: the spec holds a reference to it and runs through its pipelines.

## Pickling

A `CompiledSpec` can be pickled, for example to cache it on disk or ship it to worker processes. The engine reference is not pickled. Re-attach one after loading, or pass `engine=`:

```python
import pickle

blob = pickle.dumps(compiled)
restored = pickle.loads(blob)
restored.apply(source={"orders": []}, dest={})
# RuntimeError: CompiledSpec has no engine attached. Call attach_engine() or pass engine= to apply().

restored.attach_engine(engine).apply(source={"orders": [{"paid": True, "amount": 3}]}, dest={})
# {'total': 3}
pickle.loads(blob).apply(source={"orders": []}, dest={}, engine=engine)
# {'total': 0}
```

Caveats:

- **Handlers are pickled with the steps.** Every handler object a step resolved to must be picklable, including whatever it holds. A plugin handler that holds a lambda or a database connection cannot be pickled (`PicklingError`).
- **The restored spec keeps its own copies of those handlers.** `attach_engine` does not re-resolve them against the new engine. Configuration baked into a handler, such as the limits of `foreach`, `while` or the codecs, comes from the engine that **compiled** the spec, not from the one you attach:

  ```python
  a = EngineBuilder(limits=Limits(ops={'max_foreach_items': 2})).build()
  b = EngineBuilder(limits=Limits(ops={'max_foreach_items': 100})).build()
  blob = pickle.dumps(a.compile({"op": "foreach", "in": "/xs", "do": [{"/n[]": "${&:/item}"}]}))
  pickle.loads(blob).attach_engine(b).apply(source={"xs": [1, 2, 3]}, dest={})
  # LimitValueError: Foreach array size (3) exceeds maximum (2)
  ```

  Engine-level limits (`max_operations`, `max_function_recursion_depth`, `value_max_depth`) and the construct handlers do come from the attached engine. Attach a spec only to an engine built with the same configuration as the one that compiled it, or recompile instead.
- Nested sub-specs lose their pipeline reference when pickled. That is harmless for the built-in operations; see [Extending](Extending#compilation-support) for plugin handlers.

## Named-pipeline compilation (plugins)

A plugin operation whose nested spec is written in its own dialect, and resolved by its own named pipeline, can still be compiled. Its handler implements `Compound` and returns the pipeline name from `nested_spec_pipeline(step, key)`. The compiler then compiles `step[key]` against that pipeline instead of the main one. The engine knows nothing about the plugin; it only looks the name up among its named pipelines.

[Plugin-SQL](Plugin-SQL) does this: the `query` of `op: sql` is compiled against the isolated `sql` pipeline, and nested query nodes are compiled lazily on the first run and memoized on the compiled spec. Values (`$val`) are still evaluated per run:

```python
from j_perm import EngineBuilder
from j_perm_sql import SqlPlugin

seen = []
engine = EngineBuilder().use(SqlPlugin(lambda sql, params: seen.append((sql, params)) or [])).build()
spec = {"op": "sql", "to": "/rows", "query": {"$select": {
    "columns": [{"$col": {"name": "id"}}], "from": {"table": "users"},
    "where": {"$gte": [{"$col": {"name": "age"}}, {"$val": "${/min_age}"}]}}}}

compiled = engine.compile(spec)
q = compiled.steps[0].nested["query"]
q, q._pipeline is engine.get_pipeline("sql")      # (CompiledSpec(1 steps), True)
for age in (18, 21):
    compiled.apply(source={"min_age": age}, dest={})
seen
# [('SELECT "id" FROM "users" WHERE "age" >= ?', [18]),
#  ('SELECT "id" FROM "users" WHERE "age" >= ?', [21])]
```

How to implement this in your own plugin is covered in [Extending](Extending#compilation-support).

## When `compile` returns `None`

Compilation runs the stages once, with a dummy context. A stage whose matcher or processor declares `context_aware = True` (it reads `ctx` at stage time) cannot be pre-computed, so `engine.compile` returns `None` for **any** spec on such an engine:

```python
from j_perm import StageProcessor

class Inject(StageProcessor):
    context_aware = True          # reads ctx at stage time
    def apply(self, steps, ctx):
        return steps + [{"/run_by": ctx.metadata.get("user", "?")}]

EngineBuilder().add_stage("inject", Inject()).build().compile({"/a": 1})
# None
```

All built-in stages (text syntax, shorthands, the SQL text blocks) are context-free, so the default engine always compiles. Check for `None` if you install third-party stages.

Middlewares that change the dispatch key of a step (`op`, `$def`, …) are incompatible with compiled specs, because the handlers were chosen before the middleware ran.
