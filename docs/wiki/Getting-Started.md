# Getting Started

j-perm transforms JSON documents with a **spec**: a list of steps that read from a `source` document and build a `dest` document. Specs can be written as JSON (lists of dicts) or in a compact text syntax, and the two mix freely.

## Installation

```bash
pip install j-perm
```

j-perm needs Python 3.10+. Its only required dependency is `regex`, which it uses for regex timeouts.

Optional extras and plugins:

| Package | What it adds |
|---|---|
| `pip install "j-perm[yaml]"` | PyYAML, needed for the `"yaml"` format of `serialize` / `deserialize` |
| `pip install j-perm-jmespath` | JMESPath queries in templates: `${? source.users[*].name}` ([Plugin-JMESPath](Plugin-JMESPath)) |
| `pip install j-perm-sql` | Parameterised SQL built from specs, plus `sql { … }` blocks in the text syntax ([Plugin-SQL](Plugin-SQL)) |

## Your first transformation

```python
from j_perm import build_default_engine

engine = build_default_engine()

source = {
    "user": {"first": "Ada", "last": "Lovelace"},
    "items": [
        {"sku": "A1", "price": 2.5, "qty": 4},
        {"sku": "B2", "price": 10, "qty": 1},
    ],
}
```

**JSON spec:**

```python
spec = [
    {"/name": "${/user/first} ${/user/last}"},
    {"op": "foreach", "in": "/items", "as": "it", "do": [
        {"/skus[]": "&:/it/sku"},
    ]},
    {"/count": {"$len": {"$ref": "/items"}}},
]

engine.apply(spec, source=source, dest={})
# → {"name": "Ada Lovelace", "skus": ["A1", "B2"], "count": 2}
```

**The same in text syntax:**

```python
text = """
/name = "${/user/first} ${/user/last}"
foreach it in /items {
    /skus[] = $(&:/it/sku)
}
/count = len($(/items))
"""

engine.apply(text, source=source, dest={})
# → {"name": "Ada Lovelace", "skus": ["A1", "B2"], "count": 2}
```

What happens, step by step:

1. `/name` is set to a [template](Templates) string. `${/user/first}` reads from the source.
2. `foreach` loops over `/items`. Each element is bound to `it` in the read-only `args` namespace (`&:`). `/skus[]` appends to a list in `dest`.
3. `/count` is set to the length of the source list. `{"$ref": …}` (text syntax: `$(…)`) reads a value, and `$len` (text syntax: `len(…)`) is one of the built-in [constructs](Constructs).

Expressions in the text syntax compile to the same constructs, so you can compute values inline:

```python
engine.apply('/total = sum(map($(/items), $(&:/it/price) * $(&:/it/qty), as: "it"))',
             source=source, dest={})
# → {"total": 20.0}
```

## The core idea

A spec is a **list of steps**. Each step reads from somewhere and writes into `dest`.

- **Reads** go to `source` by default. A pointer such as `/user/first` means "in the source".
- **Writes** go to `dest` by default. A key such as `/name` means "in the destination".
- To read something you already wrote, use the `dest:` namespace (also `d:` or `@:`), for example `${@:/name}`. See [Pointers-and-Namespaces](Pointers-and-Namespaces).

A spec can be a single step (a dict), a list of steps, a text string, or a list that mixes text strings and dicts:

```python
engine.apply({"/greeting": "Hello, ${/user/first}!"}, source=source, dest={})
# → {"greeting": "Hello, Ada!"}

mixed = [
    '/name = "${/user/first} ${/user/last}"',
    {"op": "foreach", "in": "/items", "as": "it", "do": [{"/skus[]": "&:/it/sku"}]},
    "/count = len($(/items))",
]
engine.apply(mixed, source=source, dest={})
# → {"name": "Ada Lovelace", "skus": ["A1", "B2"], "count": 2}
```

### Shorthand steps

A dict without an `"op"` key is a shorthand: each key is a destination path.

| Shorthand | Meaning |
|---|---|
| `{"/a": "/user/first"}` | **copy** from the pointer. A string that is a pointer (`/…` or `name:/…`) is copied; a missing source path is skipped. |
| `{"/b": "plain text"}`, `{"/c": 42}` | **set** a value (templates and constructs inside it are evaluated) |
| `{"/list[]": 1}` | **append** to a list (created if missing) |

```python
engine.apply([{"/a": "/user/first"}, {"/b": "plain text"}, {"/c": 42},
              {"/list[]": 1}, {"/list[]": 2}], source=source, dest={})
# → {"a": "Ada", "b": "plain text", "c": 42, "list": [1, 2]}

engine.apply({"/a": "/nope"}, source={}, dest={})
# → {}   (missing path, nothing copied)
```

The explicit `set` operation never treats its value as a pointer:

```python
engine.apply({"op": "set", "path": "/b", "value": "/user/first"}, source=source, dest={})
# → {"b": "/user/first"}
```

The same applies in the text syntax: a bare pointer in an expression is a string literal. Use `$(…)` to read the value:

```python
engine.apply("/b = /user/first", source=source, dest={})
# → {"b": "/user/first"}
```

## `apply` never mutates your inputs

`engine.apply(spec, source=..., dest=...)` deep-copies `dest` before it runs and returns a fresh deep copy of the result. The `source` is only read. You can pass the same objects to many runs:

```python
base = {"version": 1}
out = engine.apply({"/status": "done"}, source={}, dest=base)
# out  → {"version": 1, "status": "done"}
# base → {"version": 1}   (unchanged)
```

Both `source` and `dest` are keyword-only and required; pass `dest={}` to start from an empty document. An engine is reusable: build it once and call `apply` as often as you like.

Other keyword arguments of `apply`:

- `namespaces={...}`: data for extra namespaces ([Pointers-and-Namespaces](Pointers-and-Namespaces#host-namespaces)).
- `policy={...}`: a sandbox for the whole run ([Sandboxes](Sandboxes)).

For async code there is `build_default_async_engine()` together with `await engine.apply_async(...)` ([Async](Async)). To run one spec many times, compile it once with `engine.compile(spec)` ([Compilation](Compilation)).

## Where to go next

- [Pointers-and-Namespaces](Pointers-and-Namespaces): addressing data (`/a/0`, `/-`, slices, `dest:`, `args:`, `temp:`, your own namespaces)
- [Templates](Templates): `${…}` strings, casts, `${= expr}`
- [Operations](Operations): `set`, `copy`, `foreach`, `if`, `try` and the other steps
- [Constructs](Constructs): `$ref`, `$add`, `$map` and the other value expressions
- [Text-Syntax](Text-Syntax): the full text grammar
- [Functions](Functions): `def` / `$def`, `$func`, `$return`
- [Evaluation-Modes](Evaluation-Modes): what happens when your *data* contains `${…}`
- [Security-and-Limits](Security-and-Limits) and [Sandboxes](Sandboxes): running untrusted specs
- [Engine-and-Builder](Engine-and-Builder): customising the engine
