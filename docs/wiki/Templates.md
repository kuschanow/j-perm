# Templates

A string containing `${…}` is a **template**. Each placeholder is replaced by the value at a pointer, optionally cast (`${int:/age}`), or by the result of a text-syntax expression (`${= $(/a) + 1}`). When the whole string is a single placeholder you get the typed value. When the placeholder is part of a larger string you get a string.

Templates are evaluated wherever a spec contains a value: in `set` values, shorthand values, construct arguments, operation paths, and dict keys.

## Pointer placeholders

```python
from j_perm import build_default_engine

engine = build_default_engine()
src = {"user": {"name": "Ann", "age": "42"}, "price": 2.5, "qty": 4,
       "flag": "yes", "tags": ["a", "b"], "none": None, "ok": True, "key": "name"}

engine.apply({"/age": "${/user/age}",
              "/n": "${int:/user/age}",
              "/msg": "Age: ${/user/age}"}, source=src, dest={})
# → {"age": "42", "n": 42, "msg": "Age: 42"}
```

A placeholder accepts any pointer, including [namespaces](Pointers-and-Namespaces): `${@:/x}` (dest), `${&:/item}` (loop variable or argument), `${temp:/t}`, `${secrets:/key}`. The leading `/` may be omitted and surrounding spaces are ignored, so `${user/name}` and `${ /user/name }` both read `/user/name`.

```python
engine.apply([{"/x": 1}, {"/y": "${@:/x}"}, {"temp:/t": 2}, {"/z": "${temp:/t}"}],
             source={}, dest={})
# → {"x": 1, "y": 1, "z": 2}
```

### Whole value vs. splicing

| Template | Result |
|---|---|
| `"${/tags}"` (the whole string) | the value itself, with its type: `["a", "b"]` |
| `"tags=${/tags}"` (part of a string) | a string: the value is written as text. |

When splicing, strings are inserted as-is and numbers use Python's `str()`. `None`, `True` and `False` are written as `None`, `True` and `False`, lists and dicts as Python writes them:

```python
engine.apply({"/tags": "${/tags}", "/line": "tags=${/tags}"}, source=src, dest={})
# → {"tags": ["a", "b"], "line": "tags=['a', 'b']"}

engine.apply({"/s": "${/none} ${/ok} ${/user} ${/price}"}, source=src, dest={})
# → {"s": "None True {'name': 'Ann', 'age': '42'} 2.5"}
```

The same text is used wherever a value becomes part of a string: `$concat`, `$str_join` and the `str` cast (`"${str:/none}"` → `"None"`, `str($(/none))` in text). A whole-string `"${/none}"` keeps the value itself (`None`); use `${str:…}` to get text.

### Text of `None`, `True`, `False`, lists and dicts

Two options of the core language choose that text, for the whole engine:

```python
from j_perm import CorePlugin, EngineBuilder

engine = EngineBuilder(core=CorePlugin(text_values={None: "null", True: "yes", False: "no"})).build()
engine.apply({"/s": "${/none} ${/ok} ${/tags}"}, source=src, dest={})
# → {"s": "null yes ['a', 'b']"}
```

* `text_values` — any string for each of `None`, `True`, `False` (`{None: "_", True: "+"}`, `{None: ""}`, …). Keys left out keep `"None"` / `"True"` / `"False"`; other keys are an error (`1` is not `True` here).
* `text_containers` — how lists and dicts are written:

| `text_containers` | `[1, None, "a"]` with `text_values={None: "_"}` |
|---|---|
| `"values"` (default) | `[1, _, 'a']` — Python-style, with the `text_values` inside too |
| `"json"` | `[1, null, "a"]` — JSON, whatever `text_values` says |
| `"python"` | `[1, None, 'a']` — Python's `repr`, whatever `text_values` says |

A `str` caster passed in `CorePlugin(casters=…)` or added with `add_caster("str", …)` replaces the built-in one, and then `${str:…}` follows that function instead.

### Missing paths

A pointer that does not resolve gives `None`. Spliced into a string it is written as the text of `None` (`"None"` unless `text_values` says otherwise):

```python
engine.apply({"/a": "${/missing}", "/b": "x-${/missing}-y"}, source={}, dest={})
# → {"a": None, "b": "x-None-y"}
```

There is one exception: a missing pointer that contains a spaced operator — `${/age >= 18}`, `${&:/x + 1}`, `${/a and /b}`, `${/v ?? 0}` — was almost certainly meant as an expression, so it raises a `ValueError` that suggests `${= …}` instead of quietly giving `None`. A key that really contains such text (`{"a >= b": 5}`) is still read normally.

```python
engine.apply({"/a": "${/age >= 18}"}, source={"age": 20}, dest={})
# ValueError: '${/age >= 18}' reads the pointer '/age >= 18', which does not exist — it looks like an expression: write ${= ...} with $( ) around pointers, e.g. '${= $(/age) ...}'
```

Use `$ref` when a missing value should be an error, or when you want an explicit default (`{"$ref": "/x", "$default": 0}`, text: `$(/x ?? 0)`).

To make missing paths an error in the whole engine, use [`CorePlugin(missing_paths="error")`](Pointers-and-Namespaces#strict-missing-paths).

Errors that are not "missing" are **never** swallowed. An unknown namespace raises `NamespaceError`, and a sandbox denial raises `AccessDeniedError`:

```python
engine.apply({"/a": "${nope:/x}"}, source={}, dest={})
# NamespaceError: unknown namespace 'nope' in pointer 'nope:/x'
```

## Casts

`${type:pointer}` reads the value and passes it through a caster:

| Caster | Conversion |
|---|---|
| `int` | `int(x)`, so `"42"` → `42` and `2.5` → `2` |
| `float` | `float(x)` |
| `str` | `str(x)` |
| `bool` | strings `true`/`yes`/`on`/`1` → `True` and `false`/`no`/`off`/`0`/`""` → `False` (case and surrounding spaces ignored). Any **other string raises** `ValueError`. Non-strings use Python truthiness. |

```python
engine.apply({"/i": "${int:/user/age}", "/f": "${float:/qty}",
              "/s": "${str:/qty}", "/b": "${bool:/flag}"}, source=src, dest={})
# → {"i": 42, "f": 4.0, "s": "4", "b": True}

engine.apply({"/b": "${bool:/v}"}, source={"v": "maybe"}, dest={})
# ValueError: cannot cast 'maybe' to bool
```

A failing conversion (`${int:/v}` with `"abc"`) raises. A cast inside a larger string is spliced like any other value: `"Next year: ${int:/user/age}"` → `"Next year: 42"`.

The same casters back the `$cast` construct and the text-syntax functions `int(…)`, `float(…)`, `bool(…)` and `str(…)`:

```python
engine.apply("/a = int($(/user/age)) + 1", source=src, dest={})
# → {"a": 43}
```

Add your own caster with `EngineBuilder().add_caster(name, fn)`. It is then available as `${name:…}` and in `$cast`:

```python
from j_perm import EngineBuilder

engine = EngineBuilder().add_caster("upper", lambda v: str(v).upper()).build()
engine.apply({"/a": "${upper:/user/name}"}, source=src, dest={})   # → {"a": "ANN"}
```

Caster names are reserved: a namespace cannot be called `int`, `str`, and so on.

## Expressions: `${= …}`

`${= expr}` embeds an expression in the [text syntax](Text-Syntax). Inside an expression you read values with `$(…)`, not `${…}`:

```python
engine.apply({"/total": "${= $(/price) * $(/qty)}",
              "/line": "Total: ${= $(/price) * $(/qty)} EUR"}, source=src, dest={})
# → {"total": 10.0, "line": "Total: 10.0 EUR"}

engine.apply({"/u": "${= upper($(/user/name))}",
              "/d": "${= $(/missing ?? 0) + 1}",
              "/c": '${= len($(/tags)) > 1 ? "many" : "few"}'}, source=src, dest={})
# → {"u": "ANN", "d": 1, "c": "many"}
```

- As with pointers, a string that is exactly one `${= …}` gives the native result, and inside a larger string the result is spliced.
- A cast can wrap an expression: `"${int:= $(/price) * $(/qty)}"` → `10`.
- Expressions can call your [functions](Functions): `"${= sq(4)}"`.
- The expression is parsed once and cached. Its body may contain `{ }` and `"…"` (for example dict literals and strings). Its errors are not swallowed: `${= $(/missing)}` raises `PathNotFoundError`.
- A `${= …}` cannot be nested inside another placeholder. Put the whole computation in one `${= …}`.

In text-syntax string literals, `${…}` works the same way:

```python
engine.apply('/greeting = "Hi ${/user/name}, total ${= $(/price) * $(/qty)}"',
             source=src, dest={})
# → {"greeting": "Hi Ann, total 10.0"}
```

## Nested placeholders

A placeholder can contain other placeholders. They are expanded first, and the text they produce becomes part of the outer **pointer**, which is then read:

```python
# reads /user/<value of /key>
engine.apply({"/a": "${/user/${/key}}"}, source=src, dest={})
# → {"a": "Ann"}

# reads /foo_bar
engine.apply({"/a": "prefix ${foo${/sep}bar} suffix"},
             source={"sep": "_", "foo_bar": "FB"}, dest={})
# → {"a": "prefix FB suffix"}
```

When the inner placeholder is the **whole** body of the outer one (`${int:${&:/x}}`, `${${/key}}`), it is resolved as a value and used as is, not as a pointer:

```python
engine.apply({"/n": "${int:${/user/age}}", "/k": "${${/key}}"}, source=src, dest={})
# → {"n": 42, "k": "name"}
```

The expanded text is only ever a pointer, never a caster, a prefix or an expression. A `${= …}` cannot be nested inside another placeholder:

```python
engine.apply({"/a": '${/user/${= "na" + "me"}}'}, source=src, dest={})
# → raises ValueError
```

A computed path also works in the pointer of `$ref` (text: `ref("…")`), which raises on a missing path instead of giving `None`:

```python
engine.apply({"/a": {"$ref": "/user/${/key}"}}, source=src, dest={})   # → {"a": "Ann"}
engine.apply('/a = ref("/user/${/key}")', source=src, dest={})         # → {"a": "Ann"}
```

## Escaping

| Write | Get |
|---|---|
| `$${` | a literal `${` |
| `$$` | a literal `$` |

```python
engine.apply({"/a": "cost $$5, literal $${/user/name}"}, source=src, dest={})
# → {"a": "cost $5, literal ${/user/name}"}

engine.apply({"/a": "$${/user/name} is ${/user/name}"}, source=src, dest={})
# → {"a": "${/user/name} is Ann"}
```

A lone `$` and an unclosed `${` need no escaping: `"US$ 5"` and `"price: ${ unclosed"` pass through unchanged. To keep a whole value uninterpreted, wrap it in `{"$raw": …}`: `{"$raw": "${/user/name}"}` → `"${/user/name}"`.

When the escapes are removed, and whether templates found in your *data* are evaluated, depends on the evaluation mode. In the default `expand` mode, a value read from the source that itself contains `${…}` is evaluated too. See [Evaluation-Modes](Evaluation-Modes) before you transform data full of `$` and `${`.

## Paths and keys are templated too

```python
engine.apply({"op": "set", "path": "/m", "value": {"${/key}": "${/user/name}"}},
             source=src, dest={})
# → {"m": {"name": "Ann"}}

engine.apply({"op": "set", "path": "/by/${/key}", "value": 1}, source=src, dest={})
# → {"by": {"name": 1}}
```

## Template plugins: `${? …}` and others

Plugins can register more placeholder languages under a prefix character. The [JMESPath plugin](Plugin-JMESPath) adds `${? <query>}`. Any `${…}` inside the query is expanded first. Without the plugin, `${? …}` raises a `ValueError` with an install hint (it is never read as a source key). To register your own, call `EngineBuilder().add_template_prefix(prefix, resolver)`, where `resolver(body, ctx)` returns the value. Prefixes cannot start with `/ = @ & ! _` or reuse a caster name. Like `${= …}`, the body of a prefix language balances `{`/`}` and skips quoted literals, so it may contain braces (`${? {a: x}}`); the quote characters are the language's own (`quotes=`, default `"`, `'` and backtick). When two prefixes overlap, the longer one wins. A prefix that starts a namespace or caster name (`sr` and `${src:/x}`) is rejected at `build()`. Sandboxes can allow or deny a prefix with the `templates` restriction kind ([Sandboxes](Sandboxes)).

## Limits

The length of a template's string result is capped by `Limits(ops={"template_max_result": …})` (default 10,000,000 characters). Going over raises `LimitValueError`:

```python
from j_perm import EngineBuilder, Limits

engine = EngineBuilder(limits=Limits(ops={'template_max_result': 10})).build()
engine.apply({"/s": "${/a}${/a}"}, source={"a": "xxxxxx"}, dest={})
# LimitValueError: template result of length 12 exceeds limit of 10
```

See [Security-and-Limits](Security-and-Limits) for the other limits.
