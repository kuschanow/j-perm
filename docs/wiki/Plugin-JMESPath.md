# Plugin: JMESPath

`j-perm-jmespath` adds [JMESPath](https://jmespath.org) queries to j-perm templates: `"${? source.users[?age >= `18`].name}"` filters, projects and reshapes data in one expression. The query sees every namespace of the run by name, and reads go through the normal pointer machinery, so sandboxes apply.

## Install

```bash
pip install j-perm-jmespath
```

It depends on `j-perm >= 2.0` and `jmespath >= 1.0`.

```python
from j_perm import EngineBuilder
from j_perm_jmespath import JmesPathPlugin

engine = EngineBuilder().use(JmesPathPlugin()).build()

source = {"users": [{"name": "Ann", "age": 31}, {"name": "Bob", "age": 17}]}

engine.apply({"/adults": "${?source.users[?age >= `18`].name}"}, source=source, dest={})
# → {"adults": ["Ann"]}

engine.apply('/adults = "${?source.users[?age >= `18`].name}"', source=source, dest={})   # text syntax
# → {"adults": ["Ann"]}
```

## The `${? …}` template prefix

`${? query}` is a [template](Templates) placeholder whose body is a JMESPath expression (a space after `?` is optional).

* A string that is exactly one `${? …}` evaluates to the query's native result (list, dict, number, …).
* Inside a longer string the result is rendered as text: `"Users: ${?length(source.users)}"` → `"Users: 2"`.
* Nested `${…}` placeholders inside the query are expanded first: `"${?source.${/field}}"` with `/field` = `"users"` queries `source.users`.
* Casters wrap it like any placeholder: `"${int:${?source.s}}"`.
* A query that matches nothing returns `null`.

```python
engine.apply({
    "/n":      "Users: ${?length(source.users)}",
    "/minors": "${?source.users | [?age < `18`] | [0].name}",
    "/first":  "${?source.users[0].name}",
}, source=source, dest={})
# → {"n": "Users: 2", "minors": "Bob", "first": "Ann"}
```

Multiselect hashes and other braces work inside the placeholder: the body of a language prefix balances `{`/`}` and skips quoted literals (`'…'`, `` `…` ``, `"…"`), so the placeholder ends at the `}` that matches its own `${`:

```python
engine.apply({
    "/people": "${?source.users[].{name: name, adult: age >= `18`}}",
    "/one":    "${?{first: source.users[0].name, count: length(source.users)}}",
}, source=source, dest={})
# → {"people": [{"name": "Ann", "adult": True}, {"name": "Bob", "adult": False}], "one": {"first": "Ann", "count": 2}}
```

Remember that JMESPath literals use backticks (`` `18` ``) and raw strings single quotes; keys that are not identifiers are quoted with double quotes, which inside a JSON or text string need escaping: `"${?source.\"first name\"}"`.

## The query root: namespaces by name

The query runs against a root object whose keys are the run's [namespaces](Pointers-and-Namespaces):

| Root key | Data |
|---|---|
| `source` | the source document |
| `dest` | the destination built so far |
| `args` | function arguments, loop variables, caught-error info (`&:`) |
| `temp` | scratch space (`!:`) |
| host namespaces | e.g. `secrets` registered with `EngineBuilder().add_namespace("secrets")` and passed as `apply(…, namespaces={"secrets": …})` |
| script namespaces | declared in the spec with `namespace cache = {…}` |

Only the full names are keys — `src`, `@`, `&` and other aliases are not (`${?src.a}` is `null`). An unknown root key is `null`.

```python
engine = EngineBuilder().use(JmesPathPlugin()).add_namespace("secrets").build()

engine.apply("""
/x = 1
!:/t = 5
namespace cache = {n: 2}
foreach u in /users { /names[] = "${?args.u.name}" }
/r = ["${?dest.x}", "${?temp.t}", "${?cache.n}", "${?secrets.k}", "${?add(`2`, `3`)}"]
""", source=source, dest={}, namespaces={"secrets": {"k": "K"}})
# → {"x": 1, "names": ["Ann", "Bob"], "r": [1, 5, 2, "K", 5]}
```

`${?@}` returns the whole root and `${?*}` the list of namespace values.

**Limitation:** JMESPath functions applied to the root itself are not supported — `${?keys(@)}` / `${?values(@)}` raise a `JMESPathTypeError`. Apply them to a namespace instead: `${?keys(source)}`.

## Functions

All standard JMESPath functions (`length`, `sort_by`, `max_by`, `join`, `contains`, …) are available, plus two built-in helpers:

| Function | Result |
|---|---|
| `add(a, b)` | `a + b` (numbers) |
| `subtract(a, b)` | `a - b` (numbers) |

```python
engine.apply([{"/total": 3}, {"/next": "${?add(dest.total, `1`)}"}], source={}, dest={})
# → {"total": 3, "next": 4}
```

### Custom functions and options

Pass your own `jmespath.Options`; subclass `BuiltinFunctions` to keep `add` / `subtract`:

```python
import jmespath
from jmespath import functions as jf
from j_perm_jmespath import BuiltinFunctions, JmesPathPlugin

class MyFunctions(BuiltinFunctions):
    @jf.signature({"types": ["string"]})
    def _func_shout(self, s):
        return s.upper() + "!"

engine = EngineBuilder().use(
    JmesPathPlugin(jmespath.Options(custom_functions=MyFunctions()), prefix="jp:")
).build()

engine.apply('/r = "${jp: shout(source.w)}"; /s = "${jp: add(`1`, `2`)}"', source={"w": "hi"}, dest={})
# → {"r": "HI!", "s": 3}
```

`prefix` (default `"?"`) changes the placeholder prefix — here `${jp: …}`. Without the plugin (or when the plugin uses another prefix), `${?source.a}` raises `ValueError` with an install hint: it is never read as a plain pointer.

| `JmesPathPlugin(...)` argument | Default | Meaning |
|---|---|---|
| `options` | built-in `add` / `subtract` | `jmespath.Options` for every query |
| `prefix` | `"?"` | the template prefix |

Compiled queries are cached per expression. The plugin works the same on sync and async engines (`build_async()` / `apply_async`).

## Sandboxes

* **Reads.** Each namespace the query touches is read through a pointer to its root (`source:/`, `secrets:/`, …), so [sandbox](Sandboxes) `read` rules apply. Because a query reads **whole namespaces**, denying any part of a namespace denies that namespace in queries:

  ```python
  engine.apply({"/x": "${?secrets.k}"}, source={}, dest={}, namespaces={"secrets": {"k": "K"}},
               policy={"read": {"deny": ["secrets:"]}})
  # AccessDeniedError: sandbox: read secrets:/ is not allowed here

  engine.apply({"/x": "${?source.a}"}, source={"a": 1, "b": 2}, dest={},
               policy={"read": {"deny": ["/b"]}})
  # AccessDeniedError: sandbox: read source:/ is not allowed here   (only /b was denied)
  ```

  Queries that do not touch a denied namespace still work (`${?source.a}` under a `secrets:` deny). `${?@}` and `${?*}` read every namespace, so any `read` deny blocks them.

* **The prefix itself.** The `templates` restriction kind names template prefixes; deny `?` to forbid JMESPath in a sandboxed run:

  ```python
  engine.apply({"/x": "${?source}"}, source={}, dest={}, policy={"templates": {"deny": ["?"]}})
  # AccessDeniedError: sandbox: templates '?' is not allowed here
  ```

See also [Templates](Templates) and [Security and Limits](Security-and-Limits).
