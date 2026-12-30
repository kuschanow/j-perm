# Extending

Everything in j-perm, including the core language, is registered through `EngineBuilder`: operations, `$`-constructs, casters, template prefixes, stages, named pipelines, namespaces and sandbox restriction kinds. The core language is itself a plugin, `CorePlugin`: it defines the kinds `construct`, `caster`, `template_prefix` and `text_function`, so plugins that add those need the core installed (the default). This page shows how to write each piece, how to make operations with nested bodies compile, and how to package them as a plugin. The builder API itself is described on [Engine-and-Builder](Engine-and-Builder).

- [The model in one paragraph](#the-model-in-one-paragraph)
- [Operations](#operations)
- [Compilation support](#compilation-support)
- [Constructs](#constructs)
- [Casters and template prefixes](#casters-and-template-prefixes)
- [Stages](#stages)
- [Named pipelines](#named-pipelines)
- [Namespaces](#namespaces)
- [Restriction kinds](#restriction-kinds)
- [Writing a plugin package](#writing-a-plugin-package)
- [Rules for plugin authors](#rules-for-plugin-authors)

## The model in one paragraph

A spec is run by the **main pipeline**: its *stages* rewrite the step list (text parsing, shorthands), then each step is dispatched to the first matching *operation* handler, which returns the new `dest`. Handlers read their arguments through `ctx.engine.process_value(…)`, which runs the **value pipeline**: `$`-constructs, `${…}` templates (with casters and template prefixes), containers and scalars. A pipeline declares what it builds: operations build `ctx.dest` (the document), value-style pipelines build `ctx.value`. Plugins may add their own **named pipelines** for sub-languages (the SQL plugin's query dialect). Every dispatch reports what it is about to do with `engine.guard(ctx, kind, subject)`, which is how [sandboxes](Sandboxes) work.

## Operations

An operation handler implements `execute(step, ctx)` and **returns the new `dest`**. Usually it returns `ctx.dest` after writing through the pointer processor:

```python
from j_perm import ActionHandler, EngineBuilder

class Stamp(ActionHandler):
    """{"op": "stamp", "path": "/p"}"""
    step_keys = frozenset({"path"})     # optional: reject unknown keys ("op" is always allowed)

    def execute(self, step, ctx):
        path = ctx.engine.process_value(step["path"], ctx)    # arguments are spec: evaluate them
        ctx.engine.processor.set(path, ctx, "stamped")         # writes go through the processor
        return ctx.dest

engine = EngineBuilder().add_op("stamp", Stamp()).build()
```

- **Evaluate every argument** with `process_value` (or `process_value_async`). There is no automatic pre-pass, so a handler sees the raw spec.
- **Read and write through `ctx.engine.processor`** (`get`, `set`, `delete`, `exists`). It resolves namespace prefixes (`dest:/x`, `secrets:/k`), refuses writes to read-only namespaces and applies sandbox rules.
- **Matchers.** The default matcher is `OpMatcher(name)` (`{"op": name}`). For key-based dispatch use `j_perm.matchers.KeyMatcher("$key")` or your own `ActionMatcher` (`matches(step) -> bool`). Plain dicts without `op` and without `$`-keys are rewritten into `set` steps by the shorthand stage before matching, so dispatch on `op` or a `$`-key. `priority` (default 10) orders matchers; the first match wins.
- **Async twin.** Subclass `AsyncActionHandler` (`async def execute`) and register both through a factory: `add_op("stamp", factory=lambda bctx: AsyncStamp() if bctx.is_async else Stamp())`.
- **Sandboxes and counting** are automatic: the main pipeline reports each step under `ops` with the registered name and counts it against `max_operations`.
- **Key checking is opt-in.** If the handler has a `step_keys` attribute (a set of allowed keys; `op` is always allowed), the pipeline rejects any other key with `ValueError: stamp: unknown key 'pth' (allowed: path)`, at run time and in `engine.compile`. The core operations all declare theirs (`j_perm.core_plugin.CORE_OP_KEYS`); handlers without `step_keys` are not checked.

## Compilation support

An operation with **nested bodies** (like `foreach`'s `do`) should implement `Compound`. Its nested specs are then compiled together with the step, and run pre-compiled:

| Method | Purpose |
|---|---|
| `nested_spec_keys(step) -> list[str]` | The keys of `step` that hold nested specs. |
| `nested_spec_pipeline(step, key) -> str \| None` | Compile `step[key]` against a named pipeline instead of the owning one (default `None`). See [Named pipelines](#named-pipelines). |
| `execute_compiled(step, ctx, nested)` | Run with `nested = {key: CompiledSpec}`. Default: falls back to `execute`. |
| `execute_compiled_async(step, ctx, nested)` | Async version. Default: awaits `execute_compiled` if it returns an awaitable. |

A complete example, a bounded `repeat` loop, sync and async, compilable, with a sandbox group and a limit:

```python
from j_perm import ActionHandler, AsyncActionHandler, Compound, EngineBuilder
from j_perm.errors import LimitRuntimeError

class Repeat(ActionHandler, Compound):
    """{"op": "repeat", "times": N, "as": "i", "do": [...]}"""

    def __init__(self, max_times):
        self.max_times = max_times

    def nested_spec_keys(self, step):
        return ["do"]

    def execute(self, step, ctx):
        return self._run(step, ctx, None)

    def execute_compiled(self, step, ctx, nested):
        return self._run(step, ctx, nested.get("do"))

    def _run(self, step, ctx, compiled_body):
        times = int(ctx.engine.process_value(step["times"], ctx))
        if times > self.max_times:
            raise LimitRuntimeError(f"repeat: {times} > {self.max_times}")
        var = step.get("as", "i")
        for i in range(times):
            body_ctx = ctx.copy(new_temp_read_only={**ctx.temp_read_only, var: i})
            if compiled_body is not None:
                ctx.dest = compiled_body.run_body(body_ctx)
            else:
                ctx.dest = ctx.engine.run_body(step["do"], body_ctx)
        return ctx.dest

class AsyncRepeat(Repeat, AsyncActionHandler):
    async def execute(self, step, ctx):
        return await self._arun(step, ctx, None)

    async def execute_compiled_async(self, step, ctx, nested):
        return await self._arun(step, ctx, nested.get("do"))

    async def _arun(self, step, ctx, compiled_body):
        times = int(await ctx.engine.process_value_async(step["times"], ctx))
        if times > self.max_times:
            raise LimitRuntimeError(f"repeat: {times} > {self.max_times}")
        var = step.get("as", "i")
        for i in range(times):
            body_ctx = ctx.copy(new_temp_read_only={**ctx.temp_read_only, var: i})
            if compiled_body is not None:
                ctx.dest = await compiled_body.run_body_async(body_ctx)
            else:
                ctx.dest = await ctx.engine.run_body_async(step["do"], body_ctx)
        return ctx.dest

class RepeatPlugin:
    def install(self, b):
        b.add_op("repeat", factory=lambda bctx: (AsyncRepeat if bctx.is_async else Repeat)(
            max_times=bctx.limits.ops.max_loop_iterations))
        if b.has_restriction("ops"):
            b.add_restriction_group("ops", "loops", ["repeat"])   # ops: deny("loops") covers it
```

```python
builder = EngineBuilder().use(RepeatPlugin())
engine = builder.build()
spec = {"op": "repeat", "times": "${/n}", "as": "i", "do": ["/squares[] = $(&:/i) * $(&:/i)"]}

engine.apply(spec, source={"n": 4}, dest={})          # {'squares': [0, 1, 4, 9]}
compiled = engine.compile(spec)
compiled.steps[0].nested                               # {'do': CompiledSpec(1 steps)}
compiled.apply(source={"n": 3}, dest={})               # {'squares': [0, 1, 4]}
await builder.build_async().apply_async(spec, source={"n": 2}, dest={})   # {'squares': [0, 1]}
engine.apply(spec, source={"n": 2}, dest={}, policy={"ops": {"deny": ["loops"]}})
# AccessDeniedError: sandbox: ops 'repeat' is not allowed here
```

Points to copy:

- Run bodies with `ctx.engine.run_body(spec, body_ctx)` or `compiled.run_body(body_ctx)`. Both return `ctx.dest` itself (no copy), which is what the loop keeps building.
- Pass loop variables in a **copy** of the context: `ctx.copy(new_temp_read_only={…})`. They are then readable as `&:/i` / `args:/i`.
- Let control-flow signals (`$break`, `$continue`, `$return`, `$exit`, which derive from `ControlFlowSignal`) propagate unless your operation gives them a meaning, as loops do with break and continue.
- Handlers that only learn their body at run time (`exec` with `from`) should **not** implement `Compound`.
- A `CompiledSpec` remembers the pipeline it was compiled against, but that reference is not pickled. After unpickling, `compiled.run_body(ctx)` falls back to the **main** pipeline. If your nested spec belongs to a named pipeline, run it explicitly: `ctx.engine.get_pipeline(name).run_compiled(nested[key], sub_ctx)`. That is what the SQL plugin does.

## Constructs

A construct is `fn(node, ctx) -> value`, where `node` is the whole dict (`{"$first_of": […], "default": 0}`), so it can read auxiliary keys. Its return value is the result. It is final in *literal* mode and re-evaluated in *expand* mode like any other value (see [Evaluation-Modes](Evaluation-Modes)).

```python
from j_perm import EngineBuilder, FATAL_ERRORS

def first_of(node, ctx):
    """{"$first_of": ["/a", "/b"], "default": x} — the first pointer that resolves."""
    for ptr in ctx.engine.process_value(node["$first_of"], ctx):
        try:
            return ctx.engine.processor.get(ptr, ctx)   # sandboxes apply
        except FATAL_ERRORS:
            raise                                       # denials / limits are never "missing"
        except Exception:
            continue
    return ctx.engine.process_value(node.get("default"), ctx)

engine = EngineBuilder().add_namespace("secrets").add_construct("$first_of", first_of, keys=["default"]).build()
engine.apply({"/v": {"$first_of": ["/x", "/y"], "default": 0}}, source={"y": 2}, dest={})
# {'v': 2}
engine.apply({"$sandbox": {"read": {"deny": ["secrets:"]}},
              "do": [{"/v": {"$first_of": ["secrets:/k", "/y"]}}]},
             source={"y": 2}, dest={}, namespaces={"secrets": {"k": 1}})
# AccessDeniedError: sandbox: read secrets:/k is not allowed here   (not skipped as "missing")
```

- The key must start with `$`. Construct dispatch reports it under the `constructs` sandbox kind, and it does not count against `max_operations`.
- `keys=[…]` declares the auxiliary keys the construct accepts. With it, a misspelled one (`{"$first_of": […], "defualt": 0}`) raises `ValueError`; without it, the keys are not checked.
- If an argument evaluated with `process_value` is a [final value](Evaluation-Modes#final-values) (`$raw`, `$literal`), the result of the construct is final too. Nothing has to be done for that.
- For an async engine, register an `async def` twin via `factory=lambda bctx: …`. The async dispatcher awaits a result only if it is awaitable, so a plain sync function works on both engines when it never evaluates anything that needs awaiting.
- Inside a construct, `ctx.dest` is the real document and `ctx.value` is the value being evaluated. Do not write to either; return the result.
- A construct that turns *spec text* into spec (as `${= …}` does) returns `DeferredValue(spec, finish=None)`. The engine evaluates `spec` right away (even in literal mode) and applies `finish(result)`.

### Text functions

A construct is reachable from the [text syntax](Text-Syntax#built-in-calls) once it has a text function. The core registers its own the same way (`len`, `sort`, `split`, …), so a plugin's function is just as built-in:

```python
from j_perm import EngineBuilder

def first_of(node, ctx):
    for v in ctx.engine.process_value(node["$first_of"], ctx):
        if v is not None:
            return v
    return None

engine = (EngineBuilder()
          .add_construct("$first_of", first_of)
          .add_text_function("first_of", construct="$first_of", varargs=True, min_args=1)
          .build())
engine.apply('/v = first_of($(/a), $(/b), "none")', source={"a": None, "b": 2}, dest={})
# {'v': 2}
```

`add_text_function(name, **fields)` takes the fields of `TextFunction` (or a ready `TextFunction`):

| Field | Meaning |
|---|---|
| `construct` | The construct the call becomes. |
| `params` | Names of the positional arguments: `split(s, ",")` with `params=("string", "delimiter")` gives `{"$str_split": {"string": s, "delimiter": ","}}`. |
| `options` | Allowed named arguments, copied as keys (`sort(xs, key: "/k")`). `None` accepts any. |
| `short` | With one positional argument and no options, the short form `{construct: arg}` (`len(x)` → `{"$len": x}`). |
| `varargs` | All positional arguments as a list (`concat(a, b)` → `{"$concat": [a, b]}`). |
| `build` | Instead of `construct`: `build(pos, named) -> spec` for anything else. |
| `min_args`, `max_args` | Arity; defaults follow from `params`, `short` and `varargs`. |

- Arguments are checked when the text is parsed: a wrong count or an unknown option is a located `TextSyntaxError`.
- Every caster is a text function too (`int(x)`, and a plugin's `cents(x)` → `$cast`), unless a text function of that name is registered.
- A registered name wins over a user function of the same name; `remove_text_function("len")` hands the name back to user functions.
- `j_perm.core_plugin.text_functions(builder)` shows the table an engine will have. It applies to text steps, `${= …}` and `engine.compile`.

## Casters and template prefixes

<!-- no-verify -->
```python
b.add_caster("cents", lambda v: round(float(v) * 100))       # ${cents:/price}, $cast type "cents", cents(x)
b.add_template_prefix("~", lambda body, ctx: body[::-1])      # ${~abc} → "cba"
b.add_template_prefix("%", my_resolver, quotes="|")          # braces inside |…| do not end ${% …}
```

A caster is a plain function of the value. Raise `ValueError` for input it cannot convert. A template prefix resolver receives the body after `${<prefix>` with nested `${…}` already expanded, plus the context. The body may contain `{…}`; braces inside the language's quoted literals are skipped, and `quotes=` names those quote characters (default `"`, `'` and backtick; `""` for none). A prefix must not start a namespace or caster name, or it would capture them (`sr` would take `${src:/x}`): that is a `ValueError` at `build()`. It is reported under the `templates` sandbox kind. If it reads data, it must do so through `ctx.engine.processor` (see the [rules](#rules-for-plugin-authors)). The JMESPath plugin is exactly one template prefix (see [below](#writing-a-plugin-package)).

## Stages

A stage rewrites the whole step list before execution, which suits macros and new step syntaxes. It runs on every `apply`, and once at `compile` time.

```python
from j_perm import StageProcessor, StageMatcher

class Defaults(StageProcessor):
    """Expand {"$defaults": {...}} into one set step per key (only where missing)."""
    def apply(self, steps, ctx):
        out = []
        for s in steps:
            if isinstance(s, dict) and "$defaults" in s:
                out += [{"op": "set", "path": f"/{k}", "value": {"$ref": f"@:/{k}", "$default": v}}
                        for k, v in s["$defaults"].items()]
            else:
                out.append(s)
        return out

class HasDefaults(StageMatcher):
    def matches(self, steps, ctx):
        return any(isinstance(s, dict) and "$defaults" in s for s in steps)

engine = EngineBuilder().add_stage("defaults", Defaults(), matcher=HasDefaults(), priority=500).build()
engine.apply([{"$defaults": {"lang": "en", "page": 1}}], source={}, dest={"page": 3})
# {'page': 3, 'lang': 'en'}
engine.compile([{"$defaults": {"a": 1}}]).steps[0].step
# {'op': 'set', 'path': '/a', 'value': {'$ref': '@:/a', '$default': 1}}
```

- Stages run in descending `priority`. The text-syntax stage is 1000 and the SQL text blocks are 1500, so a stage that should see parsed text needs a priority below 1000.
- Stages see the top-level list and each nested body as it is run or compiled.
- A stage whose matcher or processor reads `ctx` must set `context_aware = True`. The engine then refuses to compile (`compile` returns `None`), because the result would depend on the run.
- Async: `AsyncStageProcessor` (`async def apply`) is awaited by the async engine.

## Named pipelines

A named pipeline is an isolated `Pipeline` (its own registry and stages) for a sub-language that should mean nothing outside its operation. The SQL plugin's `$select`, `$col` and the rest exist only in the `sql` pipeline.

```python
Pipeline(registry=…, stages=None, middlewares=None, track_execution=False,
         builds="dest", guard_kind=None, count_operations=True)
```

| Option | Meaning |
|---|---|
| `builds="dest"` / `"value"` | What the steps build. Each handler's return value is stored in `ctx.dest` (operations) or `ctx.value` (value-style: rendering, evaluation). After `engine.run_pipeline(name, spec, ctx)`, read `.dest` or `.value` accordingly. |
| `guard_kind` | Sandbox kind each step is reported under, with the name of its `ActionNode`. `None` means not reported. |
| `count_operations` | Count each step against `max_operations`. |
| `track_execution` | Push steps on the language call stack, so they appear in `exc.j_perm_stack` and traces. |

The spec given to `run_pipeline` is a list of **steps**. To process one value, wrap it: `[value]`.

A complete example, a tiny markup dialect (`{"$b": x}` → `**x**`) used by `op: render`, compilable through `nested_spec_pipeline`:

```python
from j_perm import (ActionHandler, Compound, EngineBuilder, Pipeline, ActionTypeRegistry,
                    ActionNode, AlwaysMatcher, SpecialMatcher, SpecialResolveHandler,
                    IdentityHandler)

def bold(node, ctx):
    inner = ctx.engine.run_pipeline("markup", [node["$b"]], ctx.copy()).value
    return f"**{inner}**"

def text(node, ctx):                          # {"$text": expr} — an engine value inside the dialect
    return str(ctx.engine.process_value(node["$text"], ctx))

def markup_pipeline():
    specials = {"$b": bold, "$text": text}
    reg = ActionTypeRegistry()
    reg.register(ActionNode(name="markup", priority=10, matcher=SpecialMatcher(set(specials)),
                            handler=SpecialResolveHandler(specials, guard_kind=None)))
    reg.register(ActionNode(name="literal", priority=-999, matcher=AlwaysMatcher(),
                            handler=IdentityHandler()))
    return Pipeline(registry=reg, builds="value", guard_kind=None, count_operations=False)

class Render(ActionHandler, Compound):
    """{"op": "render", "markup": <tree>, "to": "/path"}"""
    def nested_spec_keys(self, step):
        return ["markup"]
    def nested_spec_pipeline(self, step, key):
        return "markup"                       # compile step["markup"] against this pipeline
    def execute(self, step, ctx):
        out = ctx.engine.run_pipeline("markup", [step["markup"]], ctx.copy()).value
        return self._write(step, ctx, out)
    def execute_compiled(self, step, ctx, nested):
        sub = ctx.copy()
        nested["markup"].run_body(sub)
        return self._write(step, ctx, sub.value)
    def _write(self, step, ctx, out):
        ctx.engine.processor.set(ctx.engine.process_value(step["to"], ctx), ctx, out)
        return ctx.dest

class MarkupPlugin:
    def install(self, b):
        b.add_pipeline("markup", factory=lambda bctx: markup_pipeline())
        b.add_op("render", Render())
```

```python
engine = EngineBuilder().use(MarkupPlugin()).build()
spec = {"op": "render", "to": "/html", "markup": {"$b": {"$text": "${/name}"}}}
engine.apply(spec, source={"name": "Ada"}, dest={})          # {'html': '**Ada**'}
c = engine.compile(spec)
c.steps[0].nested["markup"]._pipeline is engine.get_pipeline("markup")   # True
c.apply(source={"name": "Bob"}, dest={})                     # {'html': '**Bob**'}
engine.apply({"/x": {"$b": "not a construct here"}}, source={}, dest={})
# UnknownConstructError: unknown construct '$b' …            ← isolated: unknown elsewhere
engine.apply(spec, source={"name": "Ada"}, dest={}, policy={"read": {"deny": ["/name"]}})
# AccessDeniedError: sandbox: read source:/name is not allowed here
```

Note how the grammar nodes are not reported to sandboxes (`guard_kind=None` on the pipeline and on `SpecialResolveHandler`) and not counted. The engine values embedded in the dialect (`$text` → `process_value`) still pass every `read` rule.

## Namespaces

A plugin can expose host data as a namespace, computed per run with a `read` hook:

```python
class EnvPlugin:
    def __init__(self, environ):
        self.environ = environ
    def install(self, b):
        b.add_namespace("env", read=lambda ctx: dict(self.environ))

engine = EngineBuilder().use(EnvPlugin({"HOME": "/home/ada", "TOKEN": "x"})).build()
engine.apply({"/home": "${env:/HOME}"}, source={}, dest={})        # {'home': '/home/ada'}
engine.apply({"/t": "${env:/TOKEN}"}, source={}, dest={}, policy={"read": {"deny": ["env:/TOKEN"]}})
# AccessDeniedError: sandbox: read env:/TOKEN is not allowed here
```

Sandbox `read` / `write` rules apply to plugin namespaces automatically. All `add_namespace` options are listed on [Engine-and-Builder](Engine-and-Builder#namespaces) and [Pointers-and-Namespaces](Pointers-and-Namespaces).

## Restriction kinds

If your plugin adds an *ability* that hosts may want to forbid (network access, a host name, a table, a size), give it a sandbox kind:

1. `b.add_restriction(NameRestriction("hosts"))` for name subjects, `PathRestriction(kind)` for `(namespace, path)` subjects, or a subclass of `Restriction` with your own rule format.
2. Report each use with `ctx.engine.guard(ctx, "hosts", subject)` before doing the work.
3. Optionally add groups with `b.add_restriction_group(kind, group, members)`, and join core groups when the core is installed: `if b.has_restriction("ops"): b.add_restriction_group("ops", "io", [my_op])`.

Full examples are on [Sandboxes](Sandboxes#extensibility-how-restrictions-work).

## Limits of a plugin

Everything a spec can make big or slow should be capped. A plugin declares its caps as a limit group; users then set them next to the core ones, and `Limits.strict()` picks the plugin's strict values:

```python
from j_perm import EngineBuilder, LimitField, LimitGroup, Limits, LimitExceededError

class RepeatLimitError(LimitExceededError):
    pass

REPEAT_LIMITS = LimitGroup("repeat", {
    "max_times": LimitField(1_000, strict=10, doc="repetitions of one $repeat"),
})

def make_repeat(max_times):
    def repeat(node, ctx):
        n = ctx.engine.process_value(node["$repeat"], ctx)
        if n > max_times:
            raise RepeatLimitError(f"$repeat: {n} > {max_times} (Limits(repeat={{'max_times': ...}}))")
        return ["x"] * n
    return repeat

class RepeatPlugin:
    def install(self, b):
        b.add_limit_group(REPEAT_LIMITS)
        b.add_construct("$repeat", factory=lambda bctx: make_repeat(bctx.limits.repeat.max_times))

engine = EngineBuilder(limits=Limits.strict()).use(RepeatPlugin()).build()
engine.apply({"/a": {"$repeat": 3}}, source={}, dest={})
# {'a': ['x', 'x', 'x']}
engine.apply({"/a": {"$repeat": 11}}, source={}, dest={})
# RepeatLimitError: $repeat: 11 > 10 (Limits(repeat={'max_times': ...}))

EngineBuilder(limits=Limits(repeat={"max_times": 2})).use(RepeatPlugin()).build()   # override
```

- The values are read in the **factory**, when the engine is built, and kept by the handler; nothing reads `Limits` at run time.
- `LimitField(default, strict=…)`: `strict` defaults to `default`. Group and field names are identifiers; `run` and `preset` are reserved, and a group already declared differently (such as the core's `ops`) cannot be replaced by accident.
- To make the group known without `.use()` — so `Limits(repeat=…)` can be checked, and `Limits.strict().repeat` read, as soon as the package is installed — declare it as an entry point:

  ```toml
  [project.entry-points."j_perm.limit_groups"]
  my_plugin = "my_plugin:REPEAT_LIMITS"      # a LimitGroup, a list of them, or a callable returning either
  ```

- Raise a subclass of `LimitExceededError` when a limit is hit, so `try` / `on_failure` and defaults never swallow it.

## Writing a plugin package

A plugin is an object with `install(builder)`. Ship it as a normal Python package that depends on `j-perm`, and let users opt in with `.use()`:

```python
engine = EngineBuilder().use(MyPlugin(option=…)).build()      # or .build_async()
```

**Minimal example: `plugins/j_perm_jmespath`.** One module, one template prefix:

```python
class JmesPathPlugin:
    name = "jmespath"

    def __init__(self, options=None, *, prefix="?"):
        self.options = options
        self.prefix = prefix

    def install(self, builder, /):
        builder.add_template_prefix(self.prefix, make_resolver(self.options))
```

Its resolver reads each namespace the query touches through `ctx.engine.processor.get(f"{name}:/", ctx)`, so sandbox `read` rules apply. A query reads whole namespaces (see [Sandboxes](Sandboxes#read-and-write-path-rules)).

**Full example: `plugins/j_perm_sql`.** It shows every piece working together:

| Piece | How |
|---|---|
| Isolated dialect | `add_pipeline("sql", factory=…)`: a `builds="value"` pipeline with `guard_kind=None`, `count_operations=False`, whose `SpecialResolveHandler(…, guard_kind=None)` holds the SQL constructs. |
| One operation | `add_op("sql", factory=…)`. The handler class (`SqlHandler` / `AsyncSqlHandler`) is chosen by whether the executor is a coroutine function. |
| Compilation | The handler is `Compound`. `nested_spec_pipeline` returns `"sql"`, so the `query` is compiled against the SQL pipeline. Nested query nodes are compiled lazily and memoized on the compiled spec. |
| Sandboxes | `if builder.has_restriction("ops"): builder.add_restriction_group("ops", "io", [op])`, so `ops: deny("io")` removes SQL. |
| Text syntax | `add_stage("sql_text", …, priority=1500)` parses `sql{ … }` blocks before the core text stage. |

**New kinds of registration.** If your plugin has its own extension points (dialects, functions, formatters…), declare them as registry kinds instead of inventing your own `add_*` methods. Every kind gets an `add_<kind>` / `remove_<kind>` pair on the builder, and its `apply(engine, bctx, entries)` receives the final entries at build time. Declare them as an entry point, and the methods are available as soon as your package is installed, without `.use()`:

```toml
[project.entry-points."j_perm.registries"]
my_plugin = "my_plugin:REGISTRIES"
```

```python
# my_plugin/__init__.py
from j_perm import RegistryKind


def _install_dialects(engine, bctx, entries):
    # entries: {name: value} as registered with builder.add_sql_dialect(name, value)
    engine.sql_dialects = dict(entries)


REGISTRIES = [RegistryKind("sql_dialect", apply=_install_dialects, doc="SQL dialects")]
```

Details: [Engine-and-Builder → Registry kinds](Engine-and-Builder#registry-kinds).

Checklist for a plugin package:

- Use factories (`factory=lambda bctx: …`) for anything that differs between `build()` and `build_async()`, or that reads `bctx.limits` / `bctx.entries(kind)`.
- Declare your limits as a `LimitGroup` ([Limits of a plugin](#limits-of-a-plugin)), read them from `bctx.limits.<group>` and raise a subclass of `LimitExceededError` when one is hit.
- Give the plugin a `name` attribute (informational) and keep `install` free of side effects other than registrations.
- Test with both `build()` and `build_async()`, with `engine.compile`, and under a `policy=` that denies what your plugin reads.

## Rules for plugin authors

1. **Read data through `ctx.engine.processor`** (`get` / `set` / `delete` / `exists`), never by indexing `ctx.source` / `ctx.dest` directly. Only the processor resolves namespaces and applies sandbox `read` / `write` rules.
2. **Evaluate arguments through `ctx.engine.process_value`** (`process_value_async` in async code). That applies the evaluation mode (`$literal`, `data="literal"`) and construct sandboxes.
3. **Re-raise `FATAL_ERRORS` before any default or fallback.** `except FATAL_ERRORS: raise` must come before `except Exception:` wherever you substitute a default, skip a missing value or honour `ignore_missing`. A denied access, an exceeded limit or an unknown namespace is never "missing".
4. **Internal grammar pipelines use `guard_kind=None, count_operations=False`** (and `SpecialResolveHandler(…, guard_kind=None)`). Their nodes are syntax, not abilities, and rendering is part of the step that asked for it. The data they read is still checked, by rule 1.
5. **Report abilities with `engine.guard(ctx, kind, subject)`** under a restriction kind you register, and join the core groups (`io`, `loops`, …) where they fit.
6. **Respect the time limit of the run.** Pass `ctx.engine.time_left(ctx)` (seconds, `None` without a limit) as the timeout of a query or request, and call `ctx.engine.check_time(ctx)` in long loops of your own. The engine cannot interrupt a blocking call.
7. **Return the right thing.** An operation returns the new `dest`. A value-style handler or construct returns the value. Do not write the result of a value computation into `ctx.dest`.
8. **Raise j-perm errors.** Use `JPermError` subclasses, or at least `ValueError` / `TypeError` with a message naming your construct, so users can tell a spec error from a bug.
