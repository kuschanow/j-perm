# Engine and Builder

An `Engine` runs j-perm specs. You get one from `build_default_engine()` or, when you need plugins, limits or custom pieces, from an `EngineBuilder`: plugins register operations, constructs, namespaces and so on with the builder, and `.build()` (sync) or `.build_async()` assembles the engine. This page covers the builder API, the core language plugin, the `Engine` entry points and `ExecutionContext`.

The builder itself knows how to assemble an engine, not which language it runs. The j-perm language — its `$`-constructs, `${…}` templates, casters, text syntax and built-in operations — is a plugin, `CorePlugin`, installed by default. Its options are given to it, not to the builder.

- [Quick start](#quick-start)
- [EngineBuilder](#enginebuilder)
- [The core language: `CorePlugin`](#the-core-language-coreplugin)
- [Plugins and `.use()`](#plugins-and-use)
- [Registration methods (`add_*`)](#registration-methods)
- [BuildContext and factories](#buildcontext-and-factories)
- [Choosing the constructs: `CorePlugin(constructs=…)` and `CONSTRUCT_GROUPS`](#choosing-the-constructs)
- [Engine API](#engine-api)
- [Engines without the builder](#engines-without-the-builder)
- [ExecutionContext](#executioncontext)

## Quick start

```python
from j_perm import build_default_engine

engine = build_default_engine()
engine.apply({"/greeting": "Hello, ${/name}!"}, source={"name": "Ada"}, dest={})
# {'greeting': 'Hello, Ada!'}
```

`build_default_engine(**kw)` is `EngineBuilder(**kw).build()`, and `build_default_async_engine(**kw)` is `EngineBuilder(**kw).build_async()`. They take the same keyword arguments as `EngineBuilder` (below): `build_default_engine(core=CorePlugin(text_values={None: "null"}))`.

An engine keeps no per-run state: everything a run changes lives in its `ExecutionContext`. Build it once and reuse it for every run.

## EngineBuilder

```python
from j_perm import EngineBuilder, Limits
from j_perm_jmespath import JmesPathPlugin

engine = (
    EngineBuilder(limits=Limits.strict(), data="literal")
    .use(JmesPathPlugin())
    .build()
)
engine.apply({"/adults": "${?source.users[?age >= `18`].name}"},
             source={"users": [{"name": "Ada", "age": 36}, {"name": "Tim", "age": 9}]},
             dest={})
# {'adults': ['Ada']}
```

| Argument | Default | Meaning |
|---|---|---|
| `limits` | `Limits()` | All resource limits in one immutable value, grouped (`run`, and groups of plugins such as the core's `ops`). See [Security-and-Limits](Security-and-Limits#limits). |
| `core` | `True` | The language plugin installed first: `True` = `CorePlugin()` with its defaults, a plugin object = that one (`CorePlugin(…)` with options, or a language of your own), `False` / `None` = nothing, a bare engine. See [below](#the-core-language-coreplugin). |
| `data` | `"expand"` | `"expand"`: data that looks like spec is evaluated too. `"literal"`: one pass, data is never interpreted. See [Evaluation-Modes](Evaluation-Modes). |
| `trace_logging` | `False` | Log every main-pipeline step at `DEBUG` on the `j_perm` logger. See [Errors-and-Debugging](Errors-and-Debugging). |
| `trace_repr_max` | `200` | Max characters per step in traces and in `exc.j_perm_stack`. `None` means no truncation. |

An option of the language passed to the builder (`EngineBuilder(casters=…)`) raises `TypeError` that names the right place: `EngineBuilder(core=CorePlugin(casters=...))`.

`.build()` returns a synchronous engine, and `.build_async()` returns its async twin from the **same** registrations (see [Async](Async)). One builder can produce both.

Introspection: `builder.registered("op")` (any kind) or `builder.registered()` (all kinds) give the registered keys, `builder.entries("op")` the registrations themselves, and `builder.plugins` lists the installed plugins in order. The core plugin is always first unless `core=False`.

`builder.copy()` returns an independent builder with the same registrations, settings, plugins and hooks. Keep a base builder and derive variants from it without touching the base:

```python
base = EngineBuilder().add_namespace("secrets")
no_loops = base.copy().remove_op("foreach").remove_op("while")
"foreach" in base.registered("op"), "foreach" in no_loops.registered("op")
# (True, False)
```

## The core language: `CorePlugin`

```python
from j_perm import CorePlugin, EngineBuilder

engine = EngineBuilder(core=CorePlugin(
    constructs=["refs", "strings"],       # only these $-constructs
    text_values={None: "null"},           # how None is written into strings
)).build()
engine.apply({"/a": "n=${/n}", "/b": {"$str_upper": "x"}}, source={"n": None}, dest={})
# {'a': 'n=null', 'b': 'X'}
```

| Argument | Default | Meaning |
|---|---|---|
| `constructs` | `None` | Which `$`-constructs to install: `None` = all built-ins, a list of group / construct names / patterns = those built-ins, a `{"$name": fn}` mapping = exactly these handlers. See [below](#choosing-the-constructs). |
| `casters` | built-ins (`int`, `float`, `bool`, `str`) | Caster map for `${type:…}` and `$cast`. Plugins add more with `add_caster`. |
| `text_syntax` | `True` | Register the text-syntax stage, so string steps are parsed. See [Text-Syntax](Text-Syntax). |
| `text_values` | `None` | Text of `None` / `True` / `False` when they become part of a string (splicing, `$concat`, `$str_join`, the `str` cast), e.g. `{None: "null", True: "yes"}`. Keys left out keep `"None"` / `"True"` / `"False"`. See [Templates](Templates#text-of-none-true-false-lists-and-dicts). |
| `text_containers` | `"values"` | How lists and dicts are written there: `"values"` (Python-style, with `text_values` inside), `"json"`, `"python"` (`repr`). |
| `missing_paths` | `"null"` | `"error"`: reading a path that does not exist raises `PathNotFoundError` everywhere, unless the spec allows it. See [Strict missing paths](Pointers-and-Namespaces#strict-missing-paths). |

What the core plugin installs, all through the same `add_*` methods a plugin uses:

- the **registry kinds of the language**: `construct`, `caster`, `template_prefix`, `text_function` (so `add_construct` and the others exist only when it is installed);
- the **value handlers** that evaluate `$`-constructs, `${…}` templates and containers, and the limit group **`ops`**;
- every built-in **operation**, the JSON shorthand and text-syntax **stages**, `$literal`, `$sandbox`, the `namespace` operation, the sandbox **restriction kinds** and their groups;
- a pointer **resolver** that follows `Limits(ops={"list_max_items": …})`.

Without it (`EngineBuilder(core=False)`) the engine has the builder's own pieces only: the namespaces `source`, `dest`, `args`, `temp`, the `run` limits, and a value handler that returns every value as it is. That is the starting point for a language of your own.

## Plugins and `.use()`

A plugin is any object with an `install(builder)` method, or a plain callable that takes the builder. `.use()` calls it right away and returns the builder, so calls chain:

```python
class Shout:
    """A plugin: anything with install(builder)."""
    def install(self, b):
        b.add_construct("$shout", lambda node, ctx:
                        str(ctx.engine.process_value(node["$shout"], ctx)).upper() + "!")

def money(b):                       # a plain callable works too
    b.add_caster("cents", lambda v: round(float(v) * 100))

engine = EngineBuilder().use(Shout()).use(money).build()
engine.apply({"/a": {"$shout": "${/w}"}, "/b": "${cents:/price}"},
             source={"w": "hi", "price": "12.5"}, dest={})
# {'a': 'HI!', 'b': 1250}
```

The shipped plugins are [`JmesPathPlugin`](Plugin-JMESPath) (`j-perm-jmespath`) and [`SqlPlugin` / `SqlWritePlugin`](Plugin-SQL) (`j-perm-sql`). To write your own plugin package, see [Extending](Extending).

**Ordering:** a later registration under the same name replaces an earlier one. So a plugin installed after the core can override a built-in operation or construct, and `remove_*` after `.use()` takes out exactly what that plugin added.

## Registration methods

Everything the builder collects is a **registry kind**, and every kind has a pair of methods: `add_<kind>(…)` and `remove_<kind>(key)`. The builder's own kinds and the kinds of the core language are below; plugins add their own kinds the same way (see [Registry kinds](#registry-kinds)). The generic forms `add(kind, …)` and `remove(kind, key1, key2, …)` work for every kind. Removing a key that is not registered raises `KeyError`, so typos do not go unnoticed.

Every `add_*` / `remove_*` method returns the builder. Methods that take a component accept **either** a ready object **or** `factory=lambda bctx: …` (exactly one, or `TypeError`). The factory runs once per `build()` / `build_async()` call (see [BuildContext](#buildcontext-and-factories)).

The builder's own kinds:

| Method | Registers |
|---|---|
| `add_op(name, handler=None, *, factory=None, matcher=None, priority=10)` | A main-pipeline operation. `handler` is an `ActionHandler` / `AsyncActionHandler`. `matcher` defaults to `OpMatcher(name)`, which matches `{"op": name, …}`. |
| `add_value_handler(name, handler=None, *, factory=None, matcher=None, matcher_factory=None, priority=0)` | A handler of the value pipeline: how a value is evaluated. The highest-priority handler whose matcher accepts a value handles it. Give `matcher`, or `matcher_factory=lambda bctx: …` when the matcher depends on other registrations (exactly one). The builder registers `"identity"` (priority -999, returns the value as it is); the core adds `"special"`, `"template"` and `"container"`. |
| `add_component(name, component=None, *, factory=None)` | Replaces an engine component: `"resolver"` (reads and writes pointers; default `PointerResolver`) or `"processor"` (normalizes pointers; default `PointerProcessor`). |
| `add_stage(name, processor=None, *, factory=None, matcher=None, priority=0)` | A main-pipeline stage: a `StageProcessor` that rewrites the step list before execution. The text-syntax stage has priority 1000. |
| `add_pipeline(name, pipeline=None, *, factory=None)` | A named `Pipeline`, run with `engine.run_pipeline(name, …)`. |
| `add_unescape_rule(name, fn, priority=0)` | A post-evaluation rule applied once to the final value in *expand* mode (the core's `$${` → `${` is one). |
| `add_namespace(name, *aliases, writable=False, scope="run", initial=None, copy_in=False, prepare=None, read=None, write=None, replace=None)` | A namespace (`secrets:/…`). Also accepts a ready `Namespace` object. See [Pointers-and-Namespaces](Pointers-and-Namespaces). |
| `namespace_roles(*, default_read=None, default_write=None, input=None, result=None)` | Which namespace plays which role (names, not aliases). |
| `add_restriction(restriction)` | A sandbox restriction type; its `.kind` is the key used in sandbox rules. See [Sandboxes](Sandboxes). |
| `add_restriction_group(kind, group, members)` | Names a set of subjects of a name-based kind (`ops`: `loops` → `foreach`, `while`). Members may be `fnmatch` patterns. Adding to an existing group extends it. |
| `add_limit_group(group)` | A group of limits of a plugin (`LimitGroup`), set by users as `Limits(<group>={…})` and read in factories from `bctx.limits.<group>`. See [Extending](Extending#limits-of-a-plugin). `limit_groups()` lists every group the engine will have. A group already declared differently raises `ValueError` (remove it first to replace it on purpose). |
| `has_restriction(kind)` | `True` if a restriction type is registered so far. Plugins use it to add groups only when the core is present. |
| `remove_op(name)`, `remove_value_handler(name)`, `remove_component(name)`, `remove_stage(name)`, `remove_pipeline(name)`, `remove_unescape_rule(name)`, `remove_namespace(name)`, `remove_limit_group(name)`, `remove_restriction(kind)`, `remove_restriction_group(kind, group)` | Take out one registration. The text syntax is the stage `"parse_text"`; the JSON shorthands are the stages `"assert_shorthand"`, `"delete_shorthand"` and `"assign_shorthand"`. |
| `on_build(hook)` | Calls `hook(engine, bctx)` after the engine is assembled. Use it for anything the other methods do not cover. |

The kinds of the core language (they exist once `CorePlugin` is installed):

| Method | Registers |
|---|---|
| `add_construct(key, fn=None, *, factory=None, keys=None)` | A `$`-construct `fn(node, ctx) -> value` (`async def` on an async engine). `key` must start with `$`. `keys`: the companion keys it accepts; any other key next to it in a spec is an error (`None`: not checked). |
| `add_caster(name, fn)` | A type caster usable as `${name:/ptr}` and `{"$cast": {"value": …, "type": name}}`. |
| `add_template_prefix(prefix, resolver, quotes=None)` | A `${<prefix>…}` template language: `resolver(body, ctx) -> value`. `quotes` are the characters of its quoted literals, where braces do not end the placeholder (default `"`, `'`, backtick). Prefixes that clash with built-in syntax (empty, starting with `/ = @ & ! _`, a caster name, or the start of a namespace or caster name) raise `ValueError`. |
| `add_text_function(name, **fields)` / `add_text_function(TextFunction)` | A `name(…)` function of the text syntax, compiled to a construct. Casters are text functions automatically. `j_perm.core_plugin.text_functions(builder)` gives the table an engine will have. See [Extending](Extending#text-functions). |
| `remove_construct(key)`, `remove_caster(name)`, `remove_template_prefix(prefix)`, `remove_text_function(name)` | Take out one registration. |

### Operations

```python
from j_perm import ActionHandler, AsyncActionHandler

class Stamp(ActionHandler):
    def execute(self, step, ctx):
        path = ctx.engine.process_value(step["path"], ctx)
        ctx.engine.processor.set(path, ctx, "stamped")
        return ctx.dest                      # an operation returns the new dest

class AsyncStamp(AsyncActionHandler):
    async def execute(self, step, ctx):
        path = await ctx.engine.process_value_async(step["path"], ctx)
        ctx.engine.processor.set(path, ctx, "stamped (async)")
        return ctx.dest

b = EngineBuilder().add_op(
    "stamp", factory=lambda bctx: AsyncStamp() if bctx.is_async else Stamp())
b.build().apply({"op": "stamp", "path": "/s"}, source={}, dest={})
# {'s': 'stamped'}
await b.build_async().apply_async({"op": "stamp", "path": "/s"}, source={}, dest={})
# {'s': 'stamped (async)'}
```

A custom matcher dispatches on something other than `op`. Match on a `$`-key: the shorthand stage rewrites a plain dict without `op` and without `$`-keys into `set` steps before any matcher sees it.

```python
from j_perm.matchers import KeyMatcher

class Todo(ActionHandler):
    def execute(self, step, ctx):
        item = ctx.engine.process_value(step["$todo"], ctx)
        return {**ctx.dest, "todo": [*ctx.dest.get("todo", []), item]}

engine = EngineBuilder().add_op("todo", Todo(), matcher=KeyMatcher("$todo")).build()
engine.apply([{"$todo": "write docs"}, {"$todo": "ship ${/v}"}], source={"v": "2.0"}, dest={})
# {'todo': ['write docs', 'ship 2.0']}
```

More on handlers, matchers, `Compound` and compilation is in [Extending](Extending).

### Template prefixes

```python
engine = EngineBuilder().add_template_prefix("~", lambda body, ctx: body[::-1]).build()
engine.apply({"/r": "${~abc}"}, source={}, dest={})
# {'r': 'cba'}
```

Nested `${…}` inside the body are expanded before the resolver is called. Template prefixes are reported to sandboxes under the `templates` kind.

### Namespaces

```python
engine = (EngineBuilder()
          .add_namespace("secrets", "sec")                # read-only, host data
          .add_namespace("out", writable=True)            # host-visible sink
          .build())
sink = {}
engine.apply([{"/user": "${/name}", "/db": "${sec:/db}"}, {"out:/seen": True}],
             source={"name": "Ada"}, dest={},
             namespaces={"secrets": {"db": "postgres://..."}, "out": sink})
# {'user': 'Ada', 'db': 'postgres://...'}      sink == {'seen': True}
```

Namespace data is passed per run with `apply(namespaces=…)` and by reference, so a writable namespace is modified in place. Roles change the defaults:

```python
engine = (EngineBuilder()
          .add_namespace("doc", writable=True)
          .namespace_roles(default_read="doc", default_write="doc", result="doc")
          .build())
engine.apply([{"/a": 1}, {"/b": "${/a}"}], source={}, dest={})
# {'a': 1, 'b': 1}
```

| Role | Default | Used for |
|---|---|---|
| `default_read` | `source` | Pointers without a prefix, when reading. |
| `default_write` | `dest` | Pointers without a prefix, when writing. Must be writable. |
| `input` | `source` | Receives `apply(source=…)`. |
| `result` | `dest` | Receives `apply(dest=…)`. Its root is what `apply` returns. |

`add_namespace` options (`scope` = `"run"` / `"context"` / `"frame"`, `initial`, `copy_in`, `prepare`, `read` / `write` / `replace` hooks) are described on [Pointers-and-Namespaces](Pointers-and-Namespaces). A namespace name must not clash with a caster or a template prefix (`NamespaceError` at build time).

### `remove_*` and `on_build`

```python
engine = (EngineBuilder()
          .remove_op("while")
          .remove("construct", "$regex_replace", "$regex_findall")
          .remove_namespace("temp")
          .on_build(lambda eng, bctx: print("built, async =", bctx.is_async))
          .build())
# prints: built, async = False
engine.apply({"op": "while", "cond": False, "do": []}, source={}, dest={})
# UnknownStepError: unhandled step: {'op': 'while', 'cond': False, 'do': [0 items]}
```

After a construct is removed, using its key in a spec raises `UnknownConstructError`. A removed name can be registered again later (`add_construct("$regex_replace", my_fn)`).

### Registry kinds

A plugin that needs its own kind of registration defines a `RegistryKind`. The builder then gets `add_<name>` / `remove_<name>`, and the kind's `apply(engine, bctx, entries)` receives what is left after all adds and removes when the engine is built:

```python
from j_perm import RegistryKind

colors = {}
kind = RegistryKind("color", apply=lambda engine, bctx, entries: colors.update(entries))
b = EngineBuilder().define(kind).add_color("red", "#f00").add_color("blue", "#00f")
b.remove_color("blue").build()
colors
# {'red': '#f00'}
```

`RegistryKind(name, add=…, key=…, apply=…, claims=…, doc=…)`: `add(builder, *args, **kwargs) -> (key, entry)` turns the arguments of `add_<name>` into a stored entry (default: `add_<name>(key, value)`); `key(*args)` turns the arguments of `remove_<name>` into the key when keys are composite (as for `restriction_group`); `apply` may be left out when factories read the entries themselves (`bctx.entries(name)`), as the core does for constructs; `claims(entries)` returns the words the kind uses before a `:` (the core's casters and template prefixes), which no namespace may then take.

A package can make its kinds available **just by being installed** — no `.use()` needed to get the methods — by declaring an entry point:

```toml
# pyproject.toml of the package
[project.entry-points."j_perm.registries"]
my_plugin = "my_plugin:REGISTRIES"   # a RegistryKind, a list of them, or a callable returning them
```

Kinds from installed packages are loaded on first use of an unknown `add_<kind>` / `remove_<kind>` and listed by `builder.registry_kinds()`. `builder.define(kind)` does the same for a kind that is not packaged.

## BuildContext and factories

A factory receives a `BuildContext`:

| Attribute | Meaning |
|---|---|
| `is_async` | `True` inside `build_async()`. Return the async twin of your component. |
| `limits` | The final `Limits`. Read your plugin's limits from here. |
| `entries(kind)` | The registrations of a kind at build time, e.g. `bctx.entries("caster")` (built-ins plus `add_caster`). `{}` for a kind nobody defined. |
| `shared` | A scratch dict shared by every factory of one build. |
| `once(key, make)` | Returns `shared[key]`, creating it with `make()` the first time. Use it to share one handler instance between several operations. The core does this for `set`, which `copy`, `serialize`, and similar operations reuse. |

Use a factory whenever a component differs between sync and async engines, or depends on limits or on other registrations. Register a plain object when it is the same in both modes.

## Choosing the constructs

`CorePlugin(constructs=…)` chooses the `$`-constructs the core installs:

| Value | Installs |
|---|---|
| `None` (default) | every built-in construct |
| an iterable of names, e.g. `["refs", "logic", "$str_*", "$len"]` | the built-ins they select: group names (below), construct names and `fnmatch` patterns may be mixed. A name that selects nothing raises `ValueError` (typo guard). |
| a mapping `{"$name": fn}` | exactly these handlers, installed as is |

`$func`, `$literal` and `$sandbox` are always added, because the engine needs them. Using a construct that is not installed raises [`UnknownConstructError`](Errors-and-Debugging#unknownconstructerror-an-unknown-name-in-a-value).

The groups are `j_perm.CONSTRUCT_GROUPS` (also in `j_perm.construct_groups`):

| Group | Members |
|---|---|
| `refs` | `$ref`, `$raw`, `$cast`, `$type` |
| `eval` | `$eval`, `$expand` |
| `logic` | `$and`, `$or`, `$not`, `$if`, `$coalesce`, `$gt`, `$gte`, `$lt`, `$lte`, `$eq`, `$ne`, `$in`, `$exists` |
| `math` | `$add`, `$sub`, `$mul`, `$div`, `$pow`, `$mod`, `$round`, `$abs`, `$floor`, `$ceil`, `$sum`, `$avg`, `$min`, `$max` |
| `strings` | `$str_*`, `$concat` |
| `regex` | `$regex_*` |
| `collections` | `$len`, `$keys`, `$values`, `$items`, `$reverse`, `$slice`, `$flatten`, `$sort`, `$unique`, `$map`, `$filter` |

The same names are the groups of the `constructs` kind in [sandbox](Sandboxes#built-in-groups) rules (`{"constructs": {"deny": ["regex"]}}`).

```python
engine = EngineBuilder(core=CorePlugin(constructs=["refs", "strings"])).build()
engine.apply({"/a": {"$str_upper": "${/n}"}}, source={"n": "hi"}, dest={})
# {'a': 'HI'}
engine.apply({"/b": {"$add": [1, 2]}}, source={}, dest={})
# UnknownConstructError: unknown construct '$add' …       ($add is not installed)

CorePlugin(constructs=["logik"]).install(EngineBuilder(core=False))
# ValueError: constructs: 'logik' matches no built-in construct (groups: refs, eval, logic, math, strings, regex, collections)
```

Selected built-ins are created at build time, so they use the builder's `limits` and get their async twins under `build_async()`. Handlers passed in a mapping are used exactly as given. `j_perm.select_constructs(names, available)` resolves a name list against a list of construct keys, the way the builder does. To remove a few constructs from an otherwise complete engine, `EngineBuilder().remove("construct", "$regex_match", …)` also works.

## Engine API

### Running a spec

```python
engine.apply(spec, *, source, dest, namespaces=None, policy=None, timeout=None)   # -> result
await engine.apply_async(spec, *, source, dest, namespaces=None, policy=None, timeout=None)
```

- `source` is the input document. It is normalized (tuples become lists, which rebuilds its containers) and is read-only for scripts.
- `dest` is the starting document. It is deep-copied, and the return value is another deep copy, so neither of your objects is touched.
- `namespaces` holds data for host namespaces declared with `add_namespace`, passed by reference: `{"secrets": {...}}`. Giving data for `source`/`dest` here, or for an unknown name, raises `NamespaceError`.
- `policy` is an outermost sandbox for the whole run, in `$sandbox` rule format. The script cannot lift it. See [Sandboxes](Sandboxes).
- `timeout` is the number of seconds the run may take (`RunTimeoutError` beyond). It can only tighten `Limits(run={'timeout': …})` of the engine. See [Security and Limits](Security-and-Limits#what-each-limit-protects-against).
- `$exit` ends the run cleanly, and the document built so far is returned.
- A failing run re-raises the original exception with `exc.j_perm_stack` attached. See [Errors-and-Debugging](Errors-and-Debugging).

`engine.compile(spec)` returns a reusable `CompiledSpec`. See [Compilation](Compilation).

### Driving a context yourself

`apply` is `make_context` + run + `result_of`. Use the pieces when you need to prepare side channels (`temp`, `metadata`) or reuse a context:

| Method | What it does |
|---|---|
| `make_context(*, source, dest, namespaces=None, policy=None, timeout=None)` | A fresh run context, exactly what `apply` uses. The time limit counts from this call. |
| `time_left(ctx)` / `check_time(ctx)` | Seconds left of the run (`None` without a limit) / raise `RunTimeoutError` if there are none. |
| `result_of(ctx)` | Deep copy of the `result` namespace root (`dest` by default). |
| `run_script_in_context(spec, ctx)` / `…_async` | Runs a whole script in `ctx`. `$exit` is a clean finish. Returns a deep copy of `ctx.dest`. |
| `apply_to_context(spec, ctx)` / `…_async` | Same, but **propagates** `$exit` as `ExitSignal`. It is the runner for nested bodies. |
| `run_body(spec, ctx)` / `…_async` | Runs a nested body and returns `ctx.dest` **itself**, not a copy. Compound handlers (loops, branches) use it. |
| `run_compiled_in_context(compiled, ctx)`, `apply_compiled_to_context(compiled, ctx)` | The same pair for a `CompiledSpec`. |

```python
engine = build_default_engine()
ctx = engine.make_context(source={"n": 2}, dest={})
ctx.temp["factor"] = 10               # side channel before the run
engine.run_script_in_context(["/x = $(/n) * $(temp:/factor)", "exit", "/never = 1"], ctx)
# {'x': 20}

from j_perm import ExitSignal
ctx = engine.make_context(source={}, dest={})
try:
    engine.apply_to_context(["/a = 1", "exit"], ctx)
except ExitSignal:
    print(ctx.dest)                   # {'a': 1}
```

### Evaluating values

`engine.process_value(value, ctx)` (and `process_value_async`) evaluates a piece of spec (templates, constructs, containers) in the evaluation mode of the engine or region. Every handler and construct uses it to read its arguments:

```python
ctx = engine.make_context(source={"price": 4}, dest={})
engine.process_value({"total": {"$mul": ["${/price}", 3]}}, ctx)
# {'total': 12}
```

`engine.processor` is the pointer processor: `get(ptr, ctx)`, `set(ptr, ctx, value)`, `delete(ptr, ctx)`, `exists(ptr, ctx)`. It resolves namespace prefixes and checks sandboxes. Plugins must read data through it. See [Extending](Extending).

### Named pipelines

`engine.run_pipeline(name, spec, ctx)` (and `run_pipeline_async`) runs a pipeline registered with `add_pipeline` over `ctx` **as-is**. No copy is made, and the same, now mutated, `ctx` is returned. A pipeline declares what it builds:

- `Pipeline(builds="dest")` (the default, operations): read `.dest`.
- `Pipeline(builds="value")` (value-style, such as rendering or evaluation): read `.value`.

```python
from j_perm import Pipeline, ActionTypeRegistry, ActionNode, AlwaysMatcher

class Double(ActionHandler):
    def execute(self, step, ctx):           # value-style: the return value becomes ctx.value
        return step * 2

reg = ActionTypeRegistry()
reg.register(ActionNode(name="double", priority=0, matcher=AlwaysMatcher(), handler=Double()))
engine = (EngineBuilder()
          .add_pipeline("double", Pipeline(registry=reg, builds="value",
                                           guard_kind=None, count_operations=False))
          .build())
ctx = engine.make_context(source={}, dest={})
engine.run_pipeline("double", [21], ctx).value          # 42
engine.run_pipeline("double", [21, "ab"], ctx).value    # 'abab' — a list is a list of steps
```

A list spec is a list of **steps**. To process one list *value*, wrap it: `[[1, 2]]`. To isolate the caller's document, prepare a copy first: `ctx.copy(deepcopy_dest=True)`. `engine.get_pipeline(name)` returns the registered `Pipeline`. The `Pipeline` options (`guard_kind`, `count_operations`) are covered in [Extending](Extending#named-pipelines).

### Other attributes

| Attribute | Meaning |
|---|---|
| `main_pipeline`, `value_pipeline` | The two built-in pipelines. |
| `namespaces` | The `NamespaceTable`. |
| `restrictions` | `kind → Restriction` (sandbox kinds). |
| `literal_data` | `True` for `data="literal"`. `is_literal(ctx)` also reports `$literal` regions. |
| `max_operations`, `max_function_recursion_depth`, `value_max_depth` | Copied from `Limits`. |
| `guard(ctx, kind, subject)` | Raises `AccessDeniedError` if an active sandbox forbids the subject. Free when no sandbox is active. |

## Engines without the builder

A middle ground first: `EngineBuilder(core=False)` gives an engine with no language at all — only the builder's namespaces, `run` limits and a value handler that returns values as they are — to which you `add_op` / `add_value_handler` exactly what you allow, with limits, sandboxes and plugins still working.

`Engine` is a public class, and nothing requires the builder: you can assemble an engine from its parts when you want full control, for example a minimal engine with only the operations you allow. You then wire every piece yourself, and nothing the builder adds is there unless you add it — limits other than the `Engine` keywords, the value pipeline, namespaces, sandbox kinds, plugins.

```python
from j_perm import (Engine, Pipeline, ActionTypeRegistry, ActionNode, StageRegistry, StageNode,
                    OpMatcher, SetHandler, PointerResolver, PointerProcessor,
                    AssignShorthandMatcher, AssignShorthandProcessor)
from j_perm.text import ParseTextStage, TextStageMatcher

ops = ActionTypeRegistry()
ops.register(ActionNode("set", 10, OpMatcher("set"), SetHandler()))
stages = StageRegistry()
stages.register(StageNode("parse_text", 1000, ParseTextStage(), TextStageMatcher()))
stages.register(StageNode("assign_shorthand", 0, AssignShorthandProcessor(), AssignShorthandMatcher()))

engine = Engine(resolver=PointerResolver(), processor=PointerProcessor(),
                main_pipeline=Pipeline(registry=ops, stages=stages))
engine.apply("/a = 1", source={}, dest={})   # → {"a": 1}
engine.apply({"op": "copy", "from": "/x", "path": "/y"}, source={"x": 1}, dest={})
# UnknownStepError: unhandled step: {'op': 'copy', 'from': '/x', 'path': '/y'}
```

For most cases a builder with `remove_*` is shorter: `EngineBuilder().remove_op(...)` keeps limits, namespaces and sandboxes wired.

## ExecutionContext

An `ExecutionContext` is the mutable state of one run. Namespace roots live in two dicts:

- `frame`: roots that follow the evaluation context (`source`, `dest`, `args`, `temp`, and namespaces with scope `"context"` or `"frame"`). Every `copy()` gets its own `frame` dict, so a copy can rebind a root without touching its parent.
- `shared`: roots of `"run"`-scoped namespaces (host and script namespaces). There is one dict per run, shared by every copy.

```python
from j_perm import EngineBuilder, ExecutionContext

engine = EngineBuilder().add_namespace("secrets").build()
ctx = engine.make_context(source={"a": 1}, dest={}, namespaces={"secrets": {"k": "v"}})
sorted(ctx.frame), sorted(ctx.shared)     # (['args', 'dest', 'source', 'temp'], ['secrets'])
ctx.source, ctx.dest, ctx.temp, ctx.temp_read_only, ctx.value
# ({'a': 1}, {}, {}, {}, None)
```

| Member | Meaning |
|---|---|
| `source`, `dest`, `temp` | Roots of the built-in namespaces (properties over `frame`). |
| `temp_read_only` | Root of `args` (function arguments, loop variables). |
| `value` | What a `builds="value"` pipeline is building (the value being evaluated). It is **not** a namespace. `dest` is always the real document. |
| `metadata` | Per-run side channel for handlers: active sandboxes, call stacks, counters. Keys starting with `_` are internal. |
| `engine` | The owning engine. |

`ExecutionContext(source=, dest=, engine=, metadata=, temp_read_only=, temp=)` builds a context by hand. It is not a dataclass: derive contexts with `ctx.copy(...)`. Prefer `engine.make_context(...)`: it fills host namespaces and applies `policy`.

### `copy()`

```python
sub = ctx.copy(new_dest={"scratch": True})
sub.dest, ctx.dest                         # ({'scratch': True}, {})
sub.shared is ctx.shared, sub.metadata is ctx.metadata    # (True, True)

iso = ctx.copy(deepcopy_dest=True, deepcopy_metadata=True)
iso.dest is ctx.dest, iso.metadata is ctx.metadata        # (False, False)

call = ctx.copy(new_call=True, new_temp_read_only={"n": 3})
call.temp_read_only                                        # {'n': 3}
```

| Argument | Effect |
|---|---|
| `new_source`, `new_dest`, `new_temp`, `new_temp_read_only`, `new_metadata`, `new_engine`, `new_value` | Replace that part. `None` means "keep", so a part cannot be reset to `None` this way. |
| `deepcopy_source`, `deepcopy_dest`, `deepcopy_temp`, `deepcopy_temp_read_only`, `deepcopy_metadata` | Deep-copy instead of sharing. |
| `new_call=True` | Start a function call: roots of `"frame"`-scoped namespaces (such as `args`) start fresh. |

`metadata` is shared by reference unless you pass `new_metadata` or `deepcopy_metadata=True`.
