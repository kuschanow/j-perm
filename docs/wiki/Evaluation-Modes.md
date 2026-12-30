# Evaluation Modes

j-perm has two ways to treat values that it reads from your *data* (`source`, `dest`, namespaces) and that look like spec, such as `"${/x}"` or `{"$ref": "/y"}`. In **expand** mode, the default, such data is evaluated as well, until the value stops changing. In **literal** mode, values are evaluated in one pass and data is never interpreted.

## The two modes at a glance

```python
from j_perm import build_default_engine, EngineBuilder

expand = build_default_engine()                      # data="expand" (default)
literal = EngineBuilder(data="literal").build()

src = {"tmpl": "Hello ${/who}", "who": "Ann", "obj": {"$ref": "/who"}}
spec = {"/g": {"$ref": "/tmpl"}, "/o": {"$ref": "/obj"}, "/t": "${/tmpl}"}

expand.apply(spec, source=src, dest={})
# → {"g": "Hello Ann", "o": "Ann", "t": "Hello Ann"}

literal.apply(spec, source=src, dest={})
# → {"g": "Hello ${/who}", "o": {"$ref": "/who"}, "t": "Hello ${/who}"}
```

| | `expand` (default) | `literal` |
|---|---|---|
| Spec templates and constructs | evaluated | evaluated |
| Data that looks like spec (read through `$ref`, `${…}`, loop variables, function arguments) | evaluated again, until stable | returned verbatim |
| `$$` / `$${` escapes | removed from the final value, including from data | removed from spec strings only; data is never touched |
| How to opt out / opt in | `$literal`, `$raw` | `$expand` |

## `expand`: evaluate until stable

In expand mode the value pipeline runs repeatedly. When an evaluation returns something that still contains spec (a template, a construct), it is evaluated again, until the result stops changing. Chains of references therefore resolve all the way:

```python
expand.apply({"/x": {"$ref": "/a"}},
             source={"a": "${/b}", "b": {"$ref": "/c"}, "c": 3}, dest={})
# → {"x": 3}
```

The number of rounds is bounded by `Limits(run={"value_max_depth": …})` (default 50). A cycle raises `LimitRecursionError`:

```python
from j_perm import Limits

engine = EngineBuilder(limits=Limits(run={'value_max_depth': 5})).build()
engine.apply({"/x": {"$ref": "/a"}}, source={"a": {"$ref": "/b"}, "b": {"$ref": "/a"}}, dest={})
# LimitRecursionError: value_max_depth exceeded
```

Expand mode is convenient when the data you read *is* configuration: stored templates, documents with references, settings that point at other settings.

> **`copy` is always raw.** The `copy` operation and the pointer shorthand (`{"/a": "/b"}`) move data without evaluating it, in both modes:
>
> ```python
> expand.apply([{"op": "copy", "from": "/obj", "path": "/c"}, {"/s": "/tmpl"}], source=src, dest={})
> # → {"c": {"$ref": "/who"}, "s": "Hello ${/who}"}
> ```

## `literal`: one pass

In literal mode every value is evaluated once. Whatever a pointer, `$ref`, a loop variable or a function argument returns is final, even if it contains `${…}` or `$`-keys.

### When to choose literal mode

Choose literal mode when your **data** naturally contains `$` or `${`, so that escaping every occurrence would be heavy or impossible:

| Data | In expand mode |
|---|---|
| JSON Schema `{"$ref": "#/definitions/User"}` | read as a j-perm `$ref`: `PathNotFoundError` |
| MongoDB queries `{"age": {"$gt": 18}}` | read as the `$gt` construct: `ValueError: $gt requires a list of exactly 2 values` |
| Shell / env strings `"echo ${HOME}"` | read as a template: `"echo null"` |
| Prices `"cost $$5"` | the escape is removed: `"cost $5"` |

```python
schema = {"properties": {"user": {"$ref": "#/definitions/User"}}}

expand.apply({"/s": {"$ref": "/schema"}}, source={"schema": schema}, dest={})
# PathNotFoundError: path '#/definitions/User' not found: no key '#'

literal.apply({"/s": {"$ref": "/schema"}}, source={"schema": schema}, dest={})
# → {"s": {"properties": {"user": {"$ref": "#/definitions/User"}}}}

literal.apply({"/c": {"$ref": "/cmd"}}, source={"cmd": "echo ${HOME}"}, dest={})
# → {"c": "echo ${HOME}"}          (expand mode gives "echo null")
```

Literal mode also makes a spec's behaviour independent of the data's contents, which makes it easier to reason about.

### Turning literal mode on

- **For the whole engine:** `EngineBuilder(data="literal")`. This also works for `build_default_engine(data="literal")` and the async builders. Any other value raises `ValueError`.
- **For a region of steps:** `{"$literal": [steps]}`. Text: `literal { … }`.
- **For one value:** `{"$literal": value}`. Text: `literal(expr)`.

```python
spec = [{"$literal": [{"/a": {"$ref": "/tmpl"}}, {"/s": "$${x}"}]},
        {"/b": {"$ref": "/tmpl"}}]
expand.apply(spec, source=src, dest={})
# → {"a": "Hello ${/who}", "s": "${x}", "b": "Hello Ann"}

expand.apply({"/r": {"$literal": {"$ref": "/tmpl"}}, "/o": {"$literal": {"$ref": "/obj"}}},
             source=src, dest={})
# → {"r": "Hello ${/who}", "o": {"$ref": "/who"}}
```

Text syntax:

```
literal { /a = $(/tmpl) }
/b = $(/tmpl)
/r = literal($(/tmpl))
```

The result of a `$literal` value is [**final**](#final-values). The surrounding expand loop does not evaluate it again, even when it is embedded in a larger value:

```python
expand.apply({"/r": {"msg": {"$literal": {"$ref": "/tmpl"}}, "other": {"$ref": "/tmpl"}}},
             source=src, dest={})
# → {"r": {"msg": "Hello ${/who}", "other": "Hello Ann"}}
```

A `$literal` block restores the previous mode when it ends, including when it ends with an error.

## `$expand`: evaluate data on purpose

`{"$expand": value}` (text: `expand(expr)`) evaluates `value`, then treats the result as spec and evaluates it until it stops changing. It works in both modes and inside `$literal` regions:

```python
literal.apply({"/g": {"$expand": {"$ref": "/tmpl"}}}, source=src, dest={})
# → {"g": "Hello Ann"}

expand.apply("literal { /a = $(/tmpl); /b = expand($(/tmpl)) }", source=src, dest={})
# → {"a": "Hello ${/who}", "b": "Hello Ann"}
```

It is bounded by `value_max_depth` as well: a cycle raises `LimitRecursionError` (`$expand: value_max_depth exceeded …`). Only use `$expand` on data you trust (see below).

## `$raw`: stop evaluation of one value

`$raw` comes in two forms and behaves the same in both modes:

- **Wrapper** `{"$raw": value}` (text: `raw(expr)`): `value` is returned as written, without evaluation.
- **Flag** `"$raw": true` on a construct (text: `$(/p) raw`): the construct is evaluated once and its result is not evaluated further. This is useful in expand mode to read a stored template or reference without following it.

```python
expand.apply({"/x": {"$raw": {"$ref": "/tmpl"}}, "/y": {"$raw": "${/who}"}}, source=src, dest={})
# → {"x": {"$ref": "/tmpl"}, "y": "${/who}"}

expand.apply({"/x": {"$ref": "/obj", "$raw": True}, "/t": {"$ref": "/tmpl", "$raw": True}},
             source=src, dest={})
# → {"x": {"$ref": "/who"}, "t": "Hello ${/who}"}
```

See [`$raw` or `$literal`?](Constructs#raw) for choosing between them.

## Final values

The results of `$raw` (both forms), `$literal` and the value form of `$sandbox` are **final**: expand mode does not evaluate them again, wherever they are used in a value.

- **In a dict or list**, only the final part is kept; the rest is evaluated as usual.
- **As an argument of a construct** (`$if`, `$default`, `$coalesce`, `$add`, `$map` …), the result of the construct is final too. The other arguments are already evaluated by then.
- **In a string** (`$concat`, `"… ${= literal($(/x))} …"`), the final part stays text.

```python
expand.apply({"/r": {"$if": True, "$then": {"$raw": "${/who}"}},
              "/s": {"$concat": [{"$literal": {"$ref": "/tmpl"}}, " / ", {"$ref": "/tmpl"}]}},
             source=src, dest={})
# → {"r": "${/who}", "s": "Hello ${/who} / Hello Ann"}
```

This is a property of the value being computed, not of the data. Once it is written to a document or passed to a function it is data like any other, and reading it with `$ref` evaluates it. A final *pointer* (`{"$ref": {"$raw": "/x"}}`) does not make the data it reads final.

## Escapes and when they are removed

In a spec string, `$${` stands for a literal `${` and `$$` for a literal `$` ([Templates](Templates#escaping)). Both modes produce the same result for spec strings:

```python
engine.apply({"/s": "cost $$5, $${not_a_template}"}, source={}, dest={})
# → {"s": "cost $5, ${not_a_template}"}     (either mode)
```

The difference is in *when* the escapes are removed:

- **expand:** escapes are kept while the value is being evaluated (so `$${x}` does not become a template on the next round) and are removed **once, from the final value**. The final value includes anything read from data. A data string `"cost $$5"` read with `$ref` or `${…}` therefore comes out as `"cost $5"`, and the content of `{"$raw": "$${x}"}` comes out as `"${x}"`. Values produced by `$literal` and by the `$sandbox` value form are final and are not unescaped. Raw moves such as `copy` are not unescaped either.
- **literal:** escapes are removed from **spec strings only**, at the moment the template is evaluated. Data is never unescaped, and `{"$raw": "$${x}"}` stays `"$${x}"`.

```python
data = {"price": "cost $$5"}
expand.apply({"/p": {"$ref": "/price"}}, source=data, dest={})               # → {"p": "cost $5"}
literal.apply({"/p": {"$ref": "/price"}}, source=data, dest={})              # → {"p": "cost $$5"}
expand.apply({"/p": {"$literal": {"$ref": "/price"}}}, source=data, dest={}) # → {"p": "cost $$5"}
```

## Literal mode is not a security boundary

Literal mode exists for correctness and convenience. **It does not protect you from untrusted input.** Keep these two facts in mind:

1. In expand mode, **data acts as code.** A source document can contain `{"$eval": …}`, `{"$func": …}` or templates that read other namespaces, and they run when the spec reads that value:

   ```python
   evil = {"x": {"$eval": [{"/leak": "${secrets:/key}"}], "$select": "/leak"}}
   engine = EngineBuilder().add_namespace("secrets").build()
   engine.apply({"/x": {"$ref": "/x"}}, source=evil, dest={},
                namespaces={"secrets": {"key": "K"}})
   # → {"x": "K"}
   ```

2. Literal mode stops this only as long as the *spec* does not opt back in. A spec can always `$expand` data:

   ```python
   engine = EngineBuilder(data="literal").add_namespace("secrets").build()
   engine.apply({"/x": {"$ref": "/x"}}, source=evil, dest={}, namespaces={"secrets": {"key": "K"}})
   # → {"x": {"$eval": [...], "$select": "/leak"}}     (verbatim)
   engine.apply({"/x": {"$expand": {"$ref": "/x"}}}, source=evil, dest={},
                namespaces={"secrets": {"key": "K"}})
   # → {"x": "K"}
   ```

To limit what a spec, or data it evaluates, may do, use a **sandbox**. For example, `policy={"constructs": {"deny": ["eval"]}}` forbids `$expand` and `$eval`, and `{"read": {"deny": ["secrets:"]}}` hides a namespace. See [Sandboxes](Sandboxes) and [Security-and-Limits](Security-and-Limits). For untrusted data, use literal mode **and** a sandbox.

## Async and compiled specs

Both modes, `$literal`, `$expand` and `$raw` behave identically on the async engine (`EngineBuilder(data="literal").build_async()`, [Async](Async)) and in compiled specs ([Compilation](Compilation)).
