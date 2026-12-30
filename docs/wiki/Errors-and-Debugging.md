# Errors and Debugging

Everything j-perm raises on purpose derives from `JPermError`, and every concrete error class also derives from the built-in exception you would expect (`ValueError`, `KeyError`, `PermissionError`, …). A failed run re-raises the original exception with the language-level call stack attached as `exc.j_perm_stack`. j-perm logs only at `DEBUG`: what to report is up to you.

- [Error hierarchy](#error-hierarchy)
- [The errors you will meet](#the-errors-you-will-meet)
- [Fatal errors: never a default](#fatal-errors-never-a-default)
- [The language call stack](#the-language-call-stack)
- [Logging and tracing](#logging-and-tracing)
- [Debugging tips](#debugging-tips)

## Error hierarchy

```
Exception
└── JPermError                         (j_perm.JPermError; also what $raise raises)
    ├── UnknownStepError               (+ ValueError)       no handler for a step
    ├── UnknownConstructError          (+ ValueError)       unknown `$name` key in a value of the spec
    ├── TextSyntaxError                (+ SyntaxError)      text syntax does not parse
    ├── PathNotFoundError              (+ KeyError, IndexError)   a pointer does not resolve
    ├── NamespaceError                 (+ ValueError)       unknown / read-only / clashing namespace
    ├── AccessDeniedError              (+ PermissionError)  a sandbox denied the access
    └── LimitExceededError                                  a resource limit (see Security-and-Limits)
        ├── LimitValueError                                 sizes, counts, magnitudes
        ├── LimitRuntimeError                               max_operations, loop iterations
        ├── LimitRecursionError                             function depth, value_max_depth
        └── LimitTimeoutError                               regex timeout
            └── RunTimeoutError                             time limit of the run
```

Limit errors are a branch of their own (no built-in base), so they never pass for bad input in an `except ValueError`.

All of these are importable from `j_perm` (and from `j_perm.errors`). Malformed specs that do not fit a class above, such as a missing required key, a wrong argument type, an unknown option key in `{"$sort": {…}}` or an unknown key in a core operation (`set: unknown key 'bogus' (allowed: create, extend, path, value)`), raise a plain `ValueError` or `TypeError` with a message naming the construct or operation. An async-only handler on a sync engine raises `TypeError` telling you to use `.build_async()` and `apply_async()`.

<!-- no-verify -->
```python
from j_perm import JPermError

try:
    engine.apply(spec, source=data, dest={})
except JPermError as e:          # everything j-perm raised deliberately
    ...
```

`except JPermError` does not catch everything a run can raise: a plain `ValueError` from a malformed spec, or an exception raised by your own handler or plugin, propagates as is. Catch `Exception` at the boundary if you need everything.

## The errors you will meet

### `UnknownStepError`: no handler matches a step

Usually a typo in `op` or in a `$`-key. The message suggests the closest known name:

```python
engine.apply({"op": "foreech", "in": "/xs", "do": []}, source={}, dest={})
# UnknownStepError: unhandled step: {'op': 'foreech', 'in': '/xs', 'do': [0 items]} (did you mean 'foreach'?)
```

`e.step` is the offending step.

### `UnknownConstructError`: an unknown `$name` in a value

The same typo in **value** position. The dict has a `$name` key and no installed construct:

```python
engine.apply({"/x": {"$lenn": [1, 2]}}, source={}, dest={})
# UnknownConstructError: unknown construct '$lenn' (did you mean '$len'?); if it is data, wrap the dict: {"$raw": {"$lenn": …}}
```

`e.key` is the unknown key. The construct may also be one this engine does not install (`CorePlugin(constructs=[…])`, `remove_construct`, a missing plugin).

Only the **spec** is checked. Documents with keys such as `$oid` or `$schema` are read, copied and passed around freely, so a typo inside a template stored in data is not reported. The exception is `$expand`, which evaluates data as spec on purpose: a dict with an unknown `$name` that is left when it does is an error. (In expand mode the data was already evaluated when it was read, so a typo deeper in it may have had its effect by then.) Keys that are not names (`${/key}`, `$${x}`, `$5`) are not affected. To write such a dict in a spec, wrap it in [`$raw`](Constructs#raw): `{"$raw": {"$oid": "abc"}}`.

### `TextSyntaxError`: text does not parse

```python
engine.apply("if $(/a) > 1 { /b = 2", source={"a": 3}, dest={})
# TextSyntaxError: unexpected end of input; expected an operator, ';', '}' (line 1, column 22)
```

It is also a `SyntaxError`: `e.lineno` and `e.offset` are 1-based, `e.text` is the offending line, and `e.expected` is the set of tokens the grammar would have accepted. A Python-style `if cond:` block produces a hint: `-- blocks use braces, not indentation: `if cond { ... }``. See [Text-Syntax](Text-Syntax).

### `PathNotFoundError`: a pointer does not resolve

The message says why, `e.path` is the pointer, and `e.at` is the segment that failed:

<!-- no-verify -->
```python
{"op": "copy", "from": "/user/emial", "path": "/e"}   # source {"user": {"email": …}}
# PathNotFoundError: path '/user/emial' not found: no key 'emial'
{"op": "copy", "from": "/items/5", "path": "/e"}      # source {"items": [1, 2]}
# PathNotFoundError: path '/items/5' not found: index 5 out of range (length 2)
{"op": "copy", "from": "/items/x", "path": "/e"}
# PathNotFoundError: path '/items/x' not found: 'x' is not a list index
{"op": "copy", "from": "/name/first", "path": "/e"}   # source {"name": "Ada"}
# PathNotFoundError: path '/name/first' not found: cannot look up 'first' inside a value of type str
```

It is both a `KeyError` and an `IndexError`. Missing values are the one failure that `$default`, `default` and `ignore_missing` exist for. Note that a `${…}` template with a missing pointer does **not** raise; it gives `null`:

```python
engine.apply({"/x": "${/missing}", "/y": "a-${/missing}"}, source={}, dest={})
# {'x': None, 'y': 'a-null'}
```

Use `{"$ref": "/p"}` (which raises when the path is missing and has no `$default`) or `op: assert` when a value is required.

### `NamespaceError`

```python
engine.apply({"/x": "${nope:/a}"}, source={}, dest={})
# NamespaceError: unknown namespace 'nope' in pointer 'nope:/a'
engine.apply({"_:/x": 1}, source={}, dest={})
# NamespaceError: namespace 'source' is read-only ('_:/x')
```

It is also raised for bad `apply(namespaces=…)` arguments, clashing names at build time, and invalid `op: namespace` declarations. It is a `ValueError`.

### `AccessDeniedError`

`sandbox: <kind> <subject> is not allowed here`. It has `e.kind` and `e.subject` (the subject as shown in the message) and is a `PermissionError`. See [Sandboxes](Sandboxes).

### `JPermError` from `$raise`

```python
engine.apply({"$raise": "invalid order ${/id}"}, source={"id": 7}, dest={})
# JPermError: invalid order 7
```

Inside `op: try`, the caught error is available in the `except` block as `&:/_error_type` (class name) and `&:/_error_message`. A function's `on_failure` block sees the same two values.

## Fatal errors: never a default

```python
from j_perm import FATAL_ERRORS     # (AccessDeniedError, LimitExceededError, NamespaceError)
```

These mean "this run is not allowed or not well-formed", never "the value is missing". `LimitExceededError` covers all its subclasses (`LimitRecursionError`, `LimitValueError`, …). Built-in fallbacks (`$ref`'s `$default`, and `default` and `ignore_missing` on `copy`, `foreach`, `exec`, `deserialize`, …) re-raise them instead of substituting a value, and so do the explicit error handlers: neither `op: try` nor a function's `on_failure` block catches them. A `try`'s `finally` block still runs. Ordinary errors (`$raise`, `ValueError`, `PathNotFoundError` …) are caught as usual.

```python
engine.apply({"op": "try", "do": [{"/x": "${nope:/a}"}], "except": [{"/caught": True}],
              "finally": [{"/cleaned": True}]}, source={}, dest={})
# NamespaceError: unknown namespace 'nope' in pointer 'nope:/a'   (finally ran, except did not)
```

Plugin authors must follow the same rule (see [Extending](Extending#rules-for-plugin-authors)).

## The language call stack

When a run fails, the exception carries the j-perm steps that were executing, outermost first:

```python
spec = """
def total(items) {
    return $(&:/items/0/price) * $(&:/items/0/qty)
}
foreach o in /orders {
    /totals[] = total($(&:/o/items))
}
"""
try:
    engine.apply(spec, source={"orders": [{"items": [{"price": 2, "qty": 3}]},
                                          {"items": [{"price": "x"}]}]}, dest={})
except Exception as e:
    print(e)                # path '/items/0/qty' not found: no key 'qty'
    for frame in e.j_perm_stack:
        print(frame)
# {'op': 'foreach', 'as': 'o', 'in': '/orders', 'do': [1 items]}
# {'op': 'set', 'path': '/totals/-', 'value': {...}}
# {'$return': {...}}
```

- `exc.j_perm_stack` is a list of step representations (strings), truncated to `trace_repr_max` characters each (default 200, `EngineBuilder(trace_repr_max=None)` for full steps). Text steps appear in the op-dict form they were parsed into.
- On Python 3.11+ the same stack is added as a **traceback note**, so an uncaught error prints it below the Python traceback:

  ```
  j_perm.errors.PathNotFoundError: path '/items/0/qty' not found: no key 'qty'
  j-perm language call stack (innermost last):
    #1   {'op': 'foreach', 'as': 'o', 'in': '/orders', 'do': [1 items]}
    #2   {'op': 'set', 'path': '/totals/-', 'value': {...}}
    #3   {'$return': {...}}
  ```

- The exception object is the original one, not a wrapper, so `except PathNotFoundError` still works.
- The stack is attached by `engine.apply` / `apply_async` / `CompiledSpec.apply`. If you drive a context yourself (`run_script_in_context` and similar), the exception does not get `j_perm_stack` or the note; only the private `_j_perm_lang_stack` attribute is set.

## Logging and tracing

j-perm never configures logging and never logs a failed run at `ERROR`. Whether an exception is a failure worth reporting is the caller's decision.

| Logger | Level | What |
|---|---|---|
| `j_perm` | `DEBUG` | Every failed run: `j-perm execution failed: <error>` plus the call stack. With `trace_logging=True`, also every executed step, indented by nesting depth. |
| `j_perm.values` | `DEBUG` | Every value evaluation pass that changed something: `before → after`. |
| `j_perm.pipeline.<name>` | `DEBUG` | Entry into a named pipeline (`→ [pipeline:<name>]`). |
| `j_perm.pipeline.<name>` | `DEBUG` | A named pipeline (for example, the SQL renderer) that fails with a call stack: `pipeline '<name>' failed: …`. |

```python
import logging, sys
logging.basicConfig(level=logging.DEBUG, format="%(name)s %(levelname)s %(message)s",
                    stream=sys.stdout)

engine = EngineBuilder(trace_logging=True, trace_repr_max=60).build()
engine.apply('/n = 2; if $(@:/n) > 1 { /big = "${@:/n}" }', source={}, dest={})
```

```
j_perm DEBUG → {'op': 'set', 'path': '/n', 'value': 2}
j_perm DEBUG → {'op': 'if', 'cond': {'$gt': [{'$ref': '@:/n'}, 1]}, 'the...
j_perm.values DEBUG     {'$ref': '@:/n'} → 2
j_perm.values DEBUG     {'$gt': [2 items]} → True
j_perm DEBUG   → {'op': 'set', 'path': '/big', 'value': '${@:/n}'}
j_perm.values DEBUG       '${@:/n}' → 2
```

Pick what you want through the logger hierarchy:

```python
logging.getLogger("j_perm").setLevel(logging.INFO)              # silence steps and failures …
logging.getLogger("j_perm.values").setLevel(logging.DEBUG)      # … but keep value traces
logging.getLogger("j_perm.pipeline").setLevel(logging.WARNING)  # all named pipelines
```

```
j_perm.values DEBUG     {'$ref': '/a'} → '${/b}'
j_perm.values DEBUG     '${/b}' → 5
```

`trace_logging` costs a formatted log call per step. Value tracing only costs anything when `j_perm.values` is enabled for `DEBUG`. Leave both off in production.

## Debugging tips

- **Read `e.j_perm_stack` first.** The innermost frame is the step that failed. For text specs it shows the op-dict the statement became.
- **See what text turns into:** `from j_perm.text import parse_text; parse_text(src)` returns the op-dicts, and `parse_expr("$(/a) * 2")` parses one expression.
- **Trace one run:** build a second engine with `trace_logging=True` and set the `j_perm` logger to `DEBUG`. Add `j_perm.values` to see how each value was computed.
- **A construct seems ignored?** An unknown or removed `$`-key in a value is data, not an error. Check for leftover `{"$…": …}` in the result, and check `builder.registered("construct")`.
- **A value is `null` unexpectedly?** `${/ptr}` gives `null` for a missing path. Switch to `{"$ref": "/ptr"}`, or build the engine with [`missing_paths="error"`](Pointers-and-Namespaces#strict-missing-paths), to get a `PathNotFoundError` that names the missing segment.
- **A default does not apply?** Defaults never cover `FATAL_ERRORS`. A sandbox denial or a limit is reported as such.
- **Data evaluated unexpectedly** (a user string containing `${…}` changed)? The engine is in *expand* mode. See [Evaluation-Modes](Evaluation-Modes).
- **Inspect a compiled spec:** `compiled.steps[i].step`, `.handlers` and `.nested` (see [Compilation](Compilation)).
