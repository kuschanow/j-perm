# Migration from 1.x

j-perm 2.0 keeps the JSON spec format, and most 1.x specs run unchanged. The breaking changes are concentrated in engine construction (`EngineBuilder` replaces the factory keywords), JMESPath (now a plugin), the text syntax (braces instead of indentation), and a set of semantic fixes where 1.x silently did the wrong thing. This page lists every change found by comparing 1.x (1.17) and 2.0 on the same inputs, with how to migrate.

- [Checklist](#checklist)
- [Finding what to change](#finding-what-to-change)
- [Engine construction](#engine-construction)
- [JMESPath moved to a plugin](#jmespath-moved-to-a-plugin)
- [Text syntax](#text-syntax)
- [Semantics that changed](#semantics-that-changed)
- [Functions, errors and strictness](#functions-errors-and-strictness)
- [Errors and logging](#errors-and-logging)
- [Low-level API (custom handlers)](#low-level-api-custom-handlers)
- [Plugins](#plugins)
- [New in 2.0 (non-breaking)](#new-in-20-non-breaking)

## Checklist

| If your code… | Do this |
|---|---|
| passes limit keywords to `build_default_engine(...)` (`regex_timeout=`, `max_operations=`, `value_max_depth=`, …) | Move them into `limits=Limits(run={…}, ops={…})`: `max_operations`, `max_function_recursion_depth` and `value_max_depth` go to `run`, every other limit to `ops`. See [Security-and-Limits](Security-and-Limits#limits). |
| copies data that holds templates or `$`-constructs (`{"op": "copy"}`, `{"/a": "/b"}`, text `/a <- /b`) and expects them evaluated | `copy` moves data unevaluated now, even in the default *expand* mode. Read with `$ref` instead — `{"/a": {"$ref": "/b"}}`, text `/a = $(/b)` — which is still re-processed in expand mode, or wrap it in `$expand`. See [Semantics that changed](#semantics-that-changed). |
| deserializes text with templates / `$`-constructs and expects them evaluated | Evaluate the result explicitly: `{"/data": {"$expand": {"$ref": "@:/data"}}}` (text `/data = expand($(@:/data))`). |
| has dicts keyed `$concat`, `$expand`, `$literal`, `$sandbox` or `$coalesce` meant as plain data | Wrap them in `{"$raw": …}`: these are constructs now. |
| writes other dicts with a `$name` key into a spec as plain data (`{"$oid": …}`, `{"$schema": …}`) | Wrap them in `{"$raw": …}`: an unknown construct in a spec raises `UnknownConstructError`. Dicts that come from source data need nothing. |
| passes `specials=` / `casters=` / `jmes_options=` | `core=CorePlugin(constructs=...)` / `core=CorePlugin(casters=...)` / `.use(JmesPathPlugin(options=...))`. Options of the language belong to `CorePlugin`; passed to `EngineBuilder` they raise `TypeError` with this hint. |
| imports `j_perm.factory` | Import from `j_perm` (the builder is `j_perm.builder`, the language `j_perm.core_plugin`). |
| uses `${?…}` JMESPath templates | Install the `j-perm-jmespath` plugin, or rewrite as `${= …}` expressions. Without the plugin `${?…}` raises. |
| imports `CORE_HANDLERS`, `STRING_HANDLERS`, `get_all_handlers` … from `j_perm.construct_groups` | Pass group names: `EngineBuilder(core=CorePlugin(constructs=["refs", "strings"]))`. See [Engine construction](#engine-construction). |
| uses `try` / `on_failure` to catch sandbox denials, limits or namespace errors | They are no longer caught (`FATAL_ERRORS`). Handle them in the host. |
| uses `$return` or the error in `on_failure`, or relies on it writing to the caller's dest | `on_failure` now runs like an `except` inside the function. See [below](#functions-errors-and-strictness). |
| calls a function as a step (`f()`, `{"$func": …}`) to get its value | Assign it: `/x = f()`. A step call discards the value. |
| builds a pointer from a nested template, `${/a/${/k}}`, and expects the text | It now reads the pointer. For the text drop the outer `${…}`: `{"op": "set", "path": "/p", "value": "/a/${/k}"}`. (In the shorthand `{"/p": "/a/${/k}"}` a string starting with `/` is a pointer to copy from, so it gives the value there, in 1.x as well.) |
| has extra or misspelled keys in core operations | Remove them: unknown keys raise `ValueError`. |
| uses the text functions `lslice(…)` or `regex_*(pattern, string, …)` | `slice(…)` for lists and strings; `regex_*(string, pattern, …)`. |
| splices a list or dict into a string to get JSON text, `"payload=${/obj}"` | It is written as Python text now (`{'k': None}`), as by `$str_join`. For JSON: `core=CorePlugin(text_containers="json")`, or `{"op": "serialize", …}` for one value. |
| writes text specs with `:` and indentation | Use braces `{ … }`, and `;` or newlines between statements. |
| uses the text statement `op "name"(key: value, …) { … }` | Write the operation as a JSON object statement: `{"op": "name", "key": value, "do": ["…text…"]}`. See [Text syntax](#text-syntax). |
| has `${…}` placeholders with operators, such as `${/age >= 18}`, that silently gave `null` | They raise `ValueError` with a hint now; write `${= $(/age) >= 18}`. |
| relies on `??` treating `0`, `""` or `false` as missing | Use `or` (`$or`) for "first truthy". |
| writes through `_:/…` or `&:/…` | Write to `/…` or `@:/…` (dest). |
| catches `ValueError` / `RuntimeError` / `RecursionError` / `TimeoutError` for limits | Catch `LimitExceededError`: limit errors are no longer built-in exceptions. (`KeyError` for missing paths still works: `PathNotFoundError` is a `KeyError`.) |
| catches `ValueError` for text-syntax parse errors | Catch `TextSyntaxError` (or `SyntaxError`). |
| relies on failures being logged by j-perm at `ERROR` | Log them yourself (2.0 logs at `DEBUG` only). |
| wrote value-pipeline handlers that read or write `ctx.dest` | Use `ctx.value`. |
| uses `install_sql(engine, …)` / `install_sql_write(engine, …)` | `EngineBuilder().use(SqlPlugin(executor, …))` / `.use(SqlWritePlugin(executor, …))`, same arguments. |

## Finding what to change

A migration is mostly mechanical, so it is a good job for a coding agent: point it at this page and let it go through the [Checklist](#checklist) row by row. These searches find the places to look at in a project (run them over the Python code and over wherever specs are stored — JSON, YAML, text files):

```bash
grep -rnE '(build_default_(async_)?engine|EngineBuilder)\([^)]*[a-z_]+=|j_perm\.factory' .  # engine construction
grep -rnE 'jmes_options|specials=|CORE_HANDLERS|STRING_HANDLERS|get_all_handlers' .  # removed keywords / handler maps
grep -rnF '${?' .                                                             # ${? …} JMESPath templates
grep -rnE ':[[:space:]]*$' --include='*.jperm' .                              # indented text blocks (adjust the file pattern)
grep -rnE '\bop "' .                                                          # op "name"(…) text statements
grep -rnE '\blslice\(|\bregex_(match|search|findall|replace|split)\(' .       # renamed / reordered text functions
grep -rnE 'on_failure|"\$func"' .                                             # function semantics
grep -rnE '\$\{[^}]*\$\{' .                                                   # nested templates ${/a/${/k}}
grep -rnE '"[^"]+\$\{[^}]+\}|\$\{[^}]+\}[^"]+"' .                                # values spliced into longer strings (lists/dicts: Python text now)
grep -rnF '??' .                                                              # ?? is null-coalesce now
grep -rnE 'install_sql|except \(?(ValueError|RuntimeError|RecursionError|TimeoutError)' .  # SQL wiring; catching limits
grep -rnE '"op": *"copy"|<-|"/[^"]*": *"/' .                                  # copies (no longer evaluate templates / constructs in the data)
grep -rnE 'deserialize' .                                                     # deserialized values are no longer evaluated
grep -rnE '"\$(concat|expand|literal|sandbox|coalesce)"' .                    # $-names that became constructs
grep -rnE '(_|&):/' .                                                         # writes through source / args pointers
```

Then run the project's tests: the changes that cannot be found by a search (strict keys, `FATAL_ERRORS` no longer caught, a step call discarding its value) fail loudly with a `ValueError` or `TypeError` that names the problem, instead of producing different data.

## Engine construction

1.x configured everything through keywords of `build_default_engine`. 2.0 has an explicit builder. `build_default_engine(**kw)` is now just `EngineBuilder(**kw).build()`, so it accepts only the builder's keywords: `limits`, `core`, `data`, `trace_logging`, `trace_repr_max`. The options of the language — `constructs` (formerly `specials`), `casters`, `text_syntax`, `text_values`, `text_containers` — are given to the core language plugin: `build_default_engine(core=CorePlugin(casters={...}))`. See [Engine-and-Builder](Engine-and-Builder#the-core-language-coreplugin).

<!-- no-verify -->
```python
# 1.x
engine = build_default_engine(regex_timeout=1.0, max_operations=50_000, value_max_depth=20,
                              specials={"$custom": fn},
                              jmes_options=jmespath.Options(custom_functions=MyFunctions()))
```

```python
# 2.0
import jmespath
from j_perm import CorePlugin, EngineBuilder, Limits
from j_perm_jmespath import JmesPathPlugin, BuiltinFunctions

class MyFunctions(BuiltinFunctions):
    @jmespath.functions.signature({"types": ["string"]})
    def _func_shout(self, s):
        return s.upper()

def fn(node, ctx):
    return "custom"

engine = (EngineBuilder(limits=Limits(ops={'regex_timeout': 1.0}, run={'max_operations': 50_000, 'value_max_depth': 20}),
                        core=CorePlugin(constructs={"$custom": fn}))   # replaces the whole construct table, as specials= did
          .use(JmesPathPlugin(options=jmespath.Options(custom_functions=MyFunctions())))
          .build())
engine.apply({"/n": "${?shout(source.name)}"}, source={"name": "ada"}, dest={})   # {'n': 'ADA'}
```

An old keyword fails loudly instead of being ignored:

```python
build_default_engine(regex_timeout=1.0)
# TypeError: EngineBuilder() got an unexpected keyword argument 'regex_timeout'

build_default_engine(casters={"cents": float})
# TypeError: EngineBuilder(casters=...): casters is an option of the core language: EngineBuilder(core=CorePlugin(casters=...))
```

- Every former limit keyword is a field of `Limits` with the same name, in the group `run` or `ops`. Defaults are unchanged except `max_function_recursion_depth`, which is now **50** (was 100). See [Security-and-Limits](Security-and-Limits).
- To add one construct without replacing the table, use `EngineBuilder().add_construct("$custom", fn)`.
- The handler maps of `j_perm.construct_groups` (`CORE_HANDLERS`, `LOGICAL_HANDLERS`, `COMPARISON_HANDLERS`, `MATH_HANDLERS`, `STRING_HANDLERS`, `REGEX_HANDLERS`, `COLLECTION_HANDLERS`, `ALL_HANDLERS_NO_CAST`, `get_all_handlers`, `get_all_handlers_with_limits`) are gone. To install only some built-ins, pass names: `EngineBuilder(core=CorePlugin(constructs=["refs", "logic", "$str_*", "$len"]))` — groups from `j_perm.CONSTRUCT_GROUPS` (`refs`, `eval`, `logic`, `math`, `strings`, `regex`, `collections`), construct names and patterns. Unlike the old maps, these built-ins get the builder's limits and their async twins. A name that matches nothing raises `ValueError`. See [Engine-and-Builder](Engine-and-Builder#choosing-the-constructs).
- `j_perm.factory` no longer exists: `import j_perm.factory` raises `ImportError`. Everything it exported is importable from `j_perm`.
- Engines assembled by hand (`Engine(...)` with your own pipelines) still work. The helpers `j_perm.text.register_text_stage` and `build_default_shorthand_stages` were removed: register `StageNode(..., ParseTextStage(), TextStageMatcher())` and the shorthand stage classes yourself, as shown in [Engine-and-Builder](Engine-and-Builder#engines-without-the-builder). `Engine.__init__` gained the optional keywords `literal_data`, `namespaces` and `restrictions`; the default of `max_function_recursion_depth` is now 50. See [Engine-and-Builder](Engine-and-Builder).

## JMESPath moved to a plugin

The core no longer depends on `jmespath`. Without the plugin, a `${?…}` template raises a `ValueError` that tells you to install it, so a forgotten plugin cannot go unnoticed:

```python
build_default_engine().apply({"/x": "${?source.a}"}, source={"a": 1}, dest={})
# ValueError: '${? …}' templates need the JMESPath plugin: pip install j-perm-jmespath; EngineBuilder().use(JmesPathPlugin())
```

Two ways to migrate:

1. Install `j-perm-jmespath` and `.use(JmesPathPlugin())`. Queries keep the 1.x syntax (`source.`, `dest.`, `args.`, `temp.` roots). See [Plugin-JMESPath](Plugin-JMESPath).
2. Rewrite as core expressions, which the test suite did:

| 1.x | 2.0 core |
|---|---|
| `"${?args.item.age >= `18`}"` | `"${= $(&:/item/age) >= 18}"` |
| `"${?subtract(dest.base, dest.disc)}"` | `"${= $(@:/base) - $(@:/disc)}"` |
| `"${?add(dest.total, args.order.total)}"` | `"${= $(@:/total) + $(&:/order/total)}"` |
| `"${?temp.value}"` | `"${!:/value}"` |
| `"${int:${?subtract(`100`, `30`)}}"` | `"${int:= 100 - 30}"` |

`${= …}` (an expression in the [Text-Syntax](Text-Syntax) language) is new in 2.0. In 1.x it evaluated to `None`.

## Text syntax

Blocks use braces. Indentation blocks with `:` were removed, and statements are separated by newlines or `;`.

```
# 1.x
if $(/x) == 1:
    /a = 1
elif $(/x) == 2:
    /a = 2
else:
    /a = 3

# 2.0
if $(/x) == 1 { /a = 1 } elif $(/x) == 2 { /a = 2 } else { /a = 3 }
```

The generic operation statement `op "name"(args) { … }` was removed. Any operation, including ones from plugins that have no text form, is written as a JSON object statement; strings in its step lists are parsed as text again:

```
# 1.x
op "custom"(x: 1) {
    /a = 2
}

# 2.0
{"op": "custom", "x": 1, "do": ["/a = 2"]}
```

`op` is an ordinary name now, so `op "custom"(…)` fails with `TextSyntaxError: unexpected '"custom"'; expected '('`.

Old indented text fails with `TextSyntaxError` (also a `SyntaxError`) whose message ends with the hint `blocks use braces, not indentation: ...`. `??` in text now maps to `$coalesce` (see below). The full grammar is on [Text-Syntax](Text-Syntax).

## Semantics that changed

Each row was checked by running the same input on 1.17 and 2.0.

| Area | 1.x | 2.0 |
|---|---|---|
| `??` in text, with `/a` = `0` / `""` / `false` | `$or`: `5` | null-coalesce `$coalesce`: `0` / `""` / `false` |
| `??` with `/a` missing | `KeyError` | `5` |
| Dicts keyed `$coalesce`, `$concat`, `$expand`, `$literal`, `$sandbox` in a spec, `{"/r": {"$concat": ["a", "b"]}}` | not constructs: copied as data, `{"$concat": ["a", "b"]}` | constructs: `"ab"` (`$coalesce`: first non-null value). For the literal dict: `{"$raw": {…}}` |
| Unknown `$name` key in a value of the spec, `{"/r": {"$lenn": [1]}}` | copied as data | `UnknownConstructError` with "did you mean '$len'?". For the literal dict: `{"$raw": {…}}`. Data read from the source is not checked |
| Unknown key next to a construct, `{"$ref": "/a", "$defualt": 1}`, `{"$if": true, "then": 1}` | ignored | `ValueError: $ref: unknown key '$defualt' next to it (allowed: $default, $raw)` |
| `$raw` inside a dict, a list or another construct, `{"/r": {"m": {"$raw": "${/n}"}}}` with `/n` = 5 | evaluated with the surrounding value: `{"m": 5}` | kept: `{"m": "${/n}"}` |
| `deserialize` of text that holds templates or `$`-constructs, `'{"a": {"$ref": "/n"}, "t": "${/n}"}'` with `/n` = 5 | the parsed value was processed again: `{"a": 5, "t": 5}` | kept as data: `{"a": {"$ref": "/n"}, "t": "${/n}"}`. To evaluate it: `{"$expand": {"$ref": "@:/data"}}` after the step |
| `$unique`, `distinct` on dicts and lists | unhashable items always kept | compared by value (`[[1],[1],[2]]` → `[[1],[2]]`; key order ignored) |
| `bool` caster (`${bool:/x}`, `$cast`) | `bool(int(x))`: `"false"` → `ValueError`, `"0"` → `False` | strings are parsed: `true`/`yes`/`on`/`1` → `True`, `false`/`no`/`off`/`0`/`""` → `False` (case-insensitive), any other string → `ValueError`; non-strings use `bool(x)` |
| `{"$sort": {"$ref": "/a"}}` (and the other collection constructs) | `[]` | the argument is evaluated: sorted list |
| Unknown key in an options dict, `{"$sort": {"in": […]}}` | silently `[]` | `ValueError: $sort: unknown key 'in' (allowed: array, key, reverse)` |
| Writing or deleting through `_:/x` / `&:/x` | wrote to **dest** | `NamespaceError: namespace 'source' is read-only` |
| `copy` and the pointer shorthand (`{"op": "copy", "from": "/b", "path": "/a"}`, `{"/a": "/b"}`, `{"/a[]": "/list"}`, text `/a <- /b`), source `{"name": "Ann", "b": {"greet": "${/name}", "obj": {"$ref": "/name"}}}` | the copied value was processed again: `{"greet": "Ann", "obj": "Ann"}` | copied as data, in both modes: `{"greet": "${/name}", "obj": {"$ref": "/name"}}`. `$ref` (`{"/a": {"$ref": "/b"}}`, text `$(/b)`) still re-processes in expand mode, as in 1.x. See [Evaluation-Modes](Evaluation-Modes). |
| `${word:/x}` with an unknown namespace | `None` | `NamespaceError: unknown namespace 'word'` |
| Function recursion | Python `RecursionError` at depth 100 | `LimitRecursionError` at depth 50 |
| `$pow` / arithmetic limit violations | `ValueError` | `LimitValueError` |
| Defaults and fallbacks (`$default`, `default`, `ignore_missing`) | could swallow any error | never swallow `FATAL_ERRORS` (sandbox denials, limits, namespace errors) |
| Nested template `"${/user/${/key}}"` | the text `"/user/name"` (a bug: the outer `${…}` did not read) | the value at `/user/name` |
| Text functions | `lslice(list, …)`, `slice(string, …)`; `regex_match(pattern, string)` … | `slice(x, …)` for strings and lists; `regex_match(string, pattern)` … (string first, like `replace`, `split`) |
| A list or dict spliced into a template, `"data: ${/obj}"` | JSON: `data: {"k": null}` (while `$str_join` wrote Python text) | Python text, as every other way of writing a value into a string: `data: {'k': None}`. For the 1.x output: `CorePlugin(text_containers="json")`. `None` / `True` / `False` on their own are `None` / `True` / `False` in both. See [Templates](Templates#text-of-none-true-false-lists-and-dicts). |
| `$pow` limits, `{"$pow": [1000, 3]}` | every result, the last one too, was checked against `pow_max_base` (1e6): `ValueError` | `pow_max_base` caps the bases (a result that becomes the next base included); the final result is capped by the new `pow_max_result` (1e15): `1000000000` |

Namespaces with word prefixes (`dest:/`, `source:/`, …) are new in 2.0. A pointer that **starts** with `word:/` is now parsed as a namespace reference: in 1.x, `{"$ref": "foo:/x"}` read the key `"foo:"` of the source, in 2.0 it raises `NamespaceError: unknown namespace 'foo'`, and `${dest:/q}` reads the dest instead of returning `None`. Colons later in a pointer (`/a:b`) are unaffected. See [Pointers-and-Namespaces](Pointers-and-Namespaces).

The default evaluation mode is still *expand* (values produced at run time are processed again, as in 1.x), with two exceptions: `copy` / the pointer shorthand and `deserialize` no longer evaluate what they produce (see the table above). Everything else — `$ref` and `$(…)`, templates, `$`-constructs (`$add`, `$map`, `$if`, `$default`, …), function arguments and results, loop variables read with `$ref` — still processes the values it reads, as in 1.x. The one-pass *literal* mode is new and opt-in. See [Evaluation-Modes](Evaluation-Modes).

## Functions, errors and strictness

**Fatal errors are not caught.** `AccessDeniedError`, `LimitExceededError` (and its subclasses such as `LimitRecursionError`) and `NamespaceError` — `j_perm.FATAL_ERRORS` — pass through `op: try` and a function's `on_failure`. In 1.x, `try` caught a `RecursionError` like any other error. A `finally` block still runs; `$raise`, `ValueError`, missing paths and other plain errors are caught as before.

```python
build_default_engine(limits=Limits(run={'max_function_recursion_depth': 5})).apply(
    {"op": "try", "do": [{"$def": "l", "params": [], "body": [{"$func": "l"}]}, {"$func": "l"}],
     "except": [{"/c": "${&:/_error_type}"}]}, source={}, dest={})
# LimitRecursionError: Function recursion depth (6) exceeded maximum (5)
```

**`on_failure` is an `except` inside the function.** It runs in a fresh call frame derived from the caller (the caller's sandbox applies) with the same `context` as the body, sees the parameters plus `&:/_error_type` and `&:/_error_message`, and its `$return` (or, without one, its frame's dest) is the function's result. In 1.x it wrote into the caller's dest whatever the `context`, had no error details, and `$return` inside it failed.

**A call used as a step discards the value.** `{"$func": "f"}` as a step (text: `f()`) is a procedure call: with `context: "copy"` (default) the function's changes are applied when it finishes without an error, `"shared"` writes in place, `"new"` changes nothing. In 1.x the call's result replaced the whole dest:

```python
build_default_engine().apply([{"/a": 1}, {"$def": "f", "params": [], "body": [{"$return": 5}]},
                              {"$func": "f"}], source={}, dest={})
# {'a': 1}           (1.x: 5)
```

**Core operations reject unknown keys.** `{"op": "set", "path": "/a", "value": 1, "bogus": 2}` raises `ValueError: set: unknown key 'bogus' (allowed: create, extend, path, value)`, at run and at compile time (1.x ignored the key). The allowed keys are `j_perm.core_plugin.CORE_OP_KEYS`. `if` accepts `do` as an alias of `then`.

```python
build_default_engine().apply({"op": "set", "path": "/a", "value": 1, "bogus": 2}, source={}, dest={})
# ValueError: set: unknown key 'bogus' (allowed: create, extend, path, value)
```

**Nested templates compose a pointer.** `${/user/${/key}}` reads `/user/<value of /key>`; a whole-placeholder inner such as `${int:${&:/x}}` is resolved as a value. `${= …}` cannot be nested inside another placeholder. See [Templates](Templates#nested-placeholders).

**Text functions.** `slice(x, start, end, step)` works on strings and lists (it compiles to `$slice`, which now accepts strings); `lslice` is gone (it is now just an undefined function name). The regex functions take the string first: `regex_match(s, pattern)`, `regex_search(s, pattern)`, `regex_findall(s, pattern)`, `regex_groups(s, pattern, named: true)`, `regex_replace(s, pattern, replacement, count:, flags:)`. The JSON `$regex_*` constructs are unchanged.

## Errors and logging

Most new error classes also derive from the built-in that 1.x raised (`PathNotFoundError` is a `KeyError`, `UnknownStepError` a `ValueError`). Two do not: limit errors are a branch of their own, and text parse errors are a `SyntaxError`:

| Situation | 1.x | 2.0 |
|---|---|---|
| Missing path | `KeyError('nope')` | `PathNotFoundError("path '/nope' not found: no key 'nope'")`, a `KeyError` and an `IndexError` |
| Unknown operation | `ValueError` | `UnknownStepError` (a `ValueError`) with "did you mean 'set'?" |
| Limits | `ValueError` / `RuntimeError` / `RecursionError` / `TimeoutError` | `LimitValueError` / `LimitRuntimeError` / `LimitRecursionError` / `LimitTimeoutError`, subclasses of `LimitExceededError` only — **not** of the built-ins |
| `$raise` | `JPermError` | `JPermError` |
| Text syntax | plain `ValueError` ("Parse failed") | `TextSyntaxError` (a `SyntaxError`, **not** a `ValueError`) with line, column and expected tokens |

```python
try:
    build_default_engine(limits=Limits(ops={'pow_max_exponent': 10})).apply(
        {"/x": {"$pow": [2, 20]}}, source={}, dest={})
except LimitExceededError as e:  # 1.x code caught ValueError here (from j_perm import LimitExceededError)
    print(type(e).__name__)       # LimitValueError
```

**Logging.** 1.x logged every failed run (`j-perm execution failed …`) through `logging`, so failures appeared on stderr even when your code handled them. 2.0 logs failures only at `DEBUG` on the `j_perm` logger and attaches the language call stack to the exception instead (`exc.j_perm_stack`, plus a traceback note). If you relied on that log line, log the exception yourself. See [Errors-and-Debugging](Errors-and-Debugging).

**Operation counting.** The operation counter is now one counter per run, shared by every copy of the context. Steps run inside functions called from expressions (`{"$func": …}` in a value, `$map` bodies) count towards `max_operations`, so specs close to the limit may hit it earlier. Value evaluation itself is not counted (in 1.x, nested constructs could count as operations): `{"/x": {"$add": [1, {"$mul": [2, {"$add": [3, 4]}]}]}}` exceeds `max_operations=3` on 1.x and passes on 2.0.

## Low-level API (custom handlers)

These matter only if you wrote handlers, pipelines or drove contexts yourself.

- **Value-pipeline handlers use `ctx.value`.** In 1.x a handler in the value pipeline (or any value-style pipeline) received the current value in `ctx.dest` and returned the new one. In 2.0 the value is in `ctx.value`, and `ctx.dest` is always the real document. The step argument is still the value being processed.

  ```python
  class Inc(ActionHandler):
      def execute(self, step, ctx):
          return ctx.value + 1          # 1.x: ctx.dest + 1
  ```

- **`Pipeline(builds=…)`.** A pipeline declares what it builds: `"dest"` (operations, the default) or `"value"`. After `engine.run_pipeline(name, spec, ctx)` on a value pipeline, read the result from `.value`, not `.dest`:

  ```python
  eng = EngineBuilder().add_pipeline("inc", Pipeline(registry=reg, builds="value",
                                                     count_operations=False)).build()
  ctx = eng.make_context(source={}, dest={})
  ctx.value = 41
  eng.run_pipeline("inc", [None], ctx).value      # 42
  ```

- **`RawValueSignal.handle(ctx)` sets `ctx.value`** (was `ctx.dest`).
- **Module-level handler instances are gone.** `add_handler`, `sub_handler`, `mul_handler`, `pow_handler`, `concat_handler`, the `str_*` / `regex_*` instances, `map_handler` and `filter_handler` were built with default limits; build a handler with its factory (`make_add_handler(...)`, …) or register constructs through the builder. The alias `Stage` is gone: use `StageProcessor`.
- **`ExecutionContext` is no longer a dataclass.** The constructor keywords are the same (`source`, `dest`, `engine`, `metadata`, `temp_read_only`, `temp`), but `dataclasses.fields()`, `dataclasses.replace()` and `asdict()` no longer work. Use `ctx.copy(...)`. Data is now stored in `ctx.frame` / `ctx.shared`, behind the same properties. See [Engine-and-Builder](Engine-and-Builder#executioncontext).
- **Template matcher.** `TemplMatcher` now also matches strings that contain only escapes (`"$${x}"`). The result is unchanged (`"${x}"`).
- **Fallbacks in your handlers** should re-raise `FATAL_ERRORS` before substituting a default, like the built-ins do. See [Extending](Extending#rules-for-plugin-authors).

## Plugins

- **`j-perm-sql`.** `install_sql(engine, executor, …)` and `install_sql_write(…)` were removed: use `EngineBuilder().use(SqlPlugin(executor, …))` / `.use(SqlWritePlugin(executor, …))` with the same arguments, which also wires the SQL text blocks, compilation and the `io` sandbox group. A coroutine-function executor selects the async handler, which needs `build_async()`. In the SQL text blocks, `in ($(/ids))` with a single data expression expands a list to one placeholder per item (`IN (?, ?, ?)`), as the JSON form does (a scalar gives `IN (?)`); several items, `in (1, $(/x))`, stay a literal list. See [Plugin-SQL](Plugin-SQL).
- **`j-perm-jmespath`** is new: it holds everything `${?…}` did in 1.x. See [Plugin-JMESPath](Plugin-JMESPath).

## New in 2.0 (non-breaking)

For orientation, the main additions. None of them changes existing specs, except that the new construct names (`$coalesce`, `$concat`, `$expand`, `$literal`, `$sandbox`) are evaluated and unknown `$name` keys are errors where 1.x copied such dicts as data (see [Semantics that changed](#semantics-that-changed)):

- `EngineBuilder`, `.use()` plugins, `Limits` / `Limits.strict()`.
- Namespaces (`dest:/`, `source:/`, host namespaces via `apply(namespaces=…)`, `op: namespace`). See [Pointers-and-Namespaces](Pointers-and-Namespaces).
- Sandboxes (`$sandbox`, `apply(policy=…)`). See [Sandboxes](Sandboxes).
- Literal evaluation mode (`data="literal"`, `$literal`). See [Evaluation-Modes](Evaluation-Modes).
- `${= …}` expressions and `$coalesce`.
- JSON objects as statements inside text specs (`{"/a": 1}; /b = 2`).
- Braces inside `${= …}` and plugin placeholders such as `${? {a: x}}` (JMESPath multiselect hashes).
- Exported error hierarchy and language call stacks. See [Errors-and-Debugging](Errors-and-Debugging).
