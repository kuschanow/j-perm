# Pointers and Namespaces

Every read and write in j-perm goes through a **pointer**: an RFC 6901 JSON Pointer (`/user/name`) with a few extensions, optionally prefixed by a **namespace** (`dest:/total`, `temp:/x`, `secrets:/db/password`). Reads go to `source` by default and writes go to `dest`.

## Pointer syntax

| Pointer | Meaning |
|---|---|
| `/user/name` | key `name` inside key `user` |
| `/items/0` | first list element |
| `/items/-1` | last list element (negative indexes count from the end when reading) |
| `/items/-` | *write only:* append to the list |
| `/items[1:3]` | *read only:* a slice of a list or string (Python semantics, `[start:end]`; either bound may be omitted or negative) |
| `/user/tags/../name` | `..` goes up one level |
| `/` (also `""` and `.`) | the whole document (works for scalars too) |
| `~1`, `~0` | escaped `/` and `~` inside a key (RFC 6901) |
| `~2`, `~3` | escaped `$` and `.` inside a key (j-perm extensions) |

```python
from j_perm import build_default_engine

engine = build_default_engine()
src = {"user": {"name": "Ann", "tags": ["a", "b"]},
       "items": [10, 20, 30, 40], "title": "Hello", "a/b": 1, "m~n": 2}

engine.apply({"/r": {"$ref": "/items/-1"}}, source=src, dest={})            # → {"r": 40}
engine.apply({"/r": {"$ref": "/items[1:3]"}}, source=src, dest={})          # → {"r": [20, 30]}
engine.apply({"/r": {"$ref": "/items[-2:]"}}, source=src, dest={})          # → {"r": [30, 40]}
engine.apply({"/r": {"$ref": "/title[0:4]"}}, source=src, dest={})          # → {"r": "Hell"}
engine.apply({"/r": {"$ref": "/user/tags/../name"}}, source=src, dest={})   # → {"r": "Ann"}
engine.apply({"/r": {"$ref": "/a~1b"}, "/s": {"$ref": "/m~0n"}}, source=src, dest={})
# → {"r": 1, "s": 2}
engine.apply({"/r": {"$ref": "/"}}, source=42, dest={})                     # → {"r": 42}
```

### Writing

Writes create missing parents as dicts. A numeric index past the end of an existing list pads the list with `null`, up to `Limits(ops={"list_max_items": …})` items (a larger index raises `LimitValueError`, see [Security-and-Limits](Security-and-Limits)).

```python
engine.apply([{"/list": [1]}, {"/list/-": 2}, {"/list[]": 3}], source={}, dest={})
# → {"list": [1, 2, 3]}      ("/list[]" is shorthand for "/list/-")

engine.apply({"/deep/new/key": 1}, source={}, dest={})
# → {"deep": {"new": {"key": 1}}}

engine.apply([{"/l": []}, {"/l/2": "x"}], source={}, dest={})
# → {"l": [None, None, "x"]}

engine.apply({"op": "set", "path": "/", "value": [1, 2]}, source={}, dest={})
# → [1, 2]                   (writing to "/" replaces the whole document)
```

A path that does not resolve raises `PathNotFoundError` (a subclass of both `KeyError` and `IndexError`) unless the construct has a default:

```python
engine.apply({"/r": {"$ref": "/missing"}}, source={}, dest={})
# PathNotFoundError: path '/missing' not found: no key 'missing'
engine.apply({"/r": {"$ref": "/missing", "$default": "n/a"}}, source={}, dest={})
# → {"r": "n/a"}
```

### Strict missing paths

Some forms are lenient about a missing path by default. That is convenient for transforming data and dangerous for rules: with a typo in the path, `{"$not": "${/user/blockd}"}` is true. `CorePlugin(missing_paths="error")` replaces all of it with one rule: **reading a path that does not exist is an error, unless the spec allows it.**

```python
strict = EngineBuilder(core=CorePlugin(missing_paths="error")).build()
strict.apply({"/ok": {"$not": "${/user/blockd}"}}, source={"user": {"blocked": True}}, dest={})
# PathNotFoundError: path '/user/blockd' not found: no key 'blockd'
```

| Form | Default | `missing_paths="error"` | Allowing a missing path |
|---|---|---|---|
| `${/p}`, `"id=${/p}"`, `${int:/p}` | `null` | error | `{"$ref": "/p", "$default": null}` |
| `{"/a": "/p"}`, `/a <- /p` | skipped | error | `/a <- /p ?? x`; `{"op": "copy", …, "ignore_missing": true}` |
| `foreach` over `in` | no iterations | error | `"default": []` |
| `if` / `while` with `path`, also with `equals` | false | error | `"exists": true` (asks whether it exists) |
| `$ref`, `$(/p)`, `copy`, `update`, `exec` … | error | error | `$default`, `default`, `$(/p) ?? x` |
| `$exists`, `exists /p` | `false` | `false` | |
| `delete` | nothing to do | nothing to do | (`del! /p` for an error) |

- A path that exists and holds `null` is not missing.
- A pointer that cannot itself be computed (`"/users/${/idd}"`) is an error even where a missing path is allowed.
- The rule is the same for templates found in data, where data is evaluated at all: always in expand mode, only by `$expand` in literal mode. So in expand mode a broken template in a document stops the run.
- `${? …}` follows JMESPath, where a missing field is `null`. The option cannot change that, so avoid it in access rules.
- Your own operations and constructs can follow the setting: `ctx.engine.strict_paths` is `True` in this mode.

### Pointers in the text syntax

In the text syntax a pointer is a token. On the left of `=` it is the target, and `$(…)` reads it. A bare pointer inside an expression is just a string. The token must start with `/` followed by a letter or `_` and may contain letters, digits, and `_ . / ~ -`. Slices (`[1:3]`) and a purely numeric first segment cannot be written as a token, so use `ref("…")` for them:

```python
engine.apply("/r = $(/items/0)", source=src, dest={})          # → {"r": 10}
engine.apply('/r = ref("/items[1:3]")', source=src, dest={})   # → {"r": [20, 30]}
engine.apply("/l[] = 1; /l/- = 2", source={}, dest={})         # → {"l": [1, 2]}
```

## Namespaces

A pointer is `[namespace:]path`. Four namespaces are built in:

| Namespace | Aliases | Writable | Contents |
|---|---|---|---|
| `source` | `src:` `s:` `_:` | no | the document passed as `apply(source=…)` |
| `dest` | `d:` `@:` | yes | the document being built, returned by `apply` |
| `args` | `a:` `&:` | no | function arguments, loop variables (`foreach … as`), caught-error info in `try`/`except` and `on_failure` |
| `temp` | `t:` `!:` | yes | scratch space that is **not** part of the result |

**Defaults:** a pointer without a prefix **reads from `source`** and **writes to `dest`**. So `{"/x": "${/x}"}` copies source `/x` to dest `/x`. To read back something the spec already wrote, prefix the pointer with `dest:` (or `@:`).

```python
spec = [
    {"/total": 10},
    {"temp:/rate": 0.2},
    {"/tax": {"$mul": [{"$ref": "dest:/total"}, {"$ref": "temp:/rate"}]}},
    {"/src_total": "${/total}"},
]
engine.apply(spec, source={"total": 99}, dest={})
# → {"total": 10, "tax": 2.0, "src_total": 99}      (temp:/rate is not in the result)
```

Text syntax:

```
/total = 10
temp:/rate = 0.2
/tax = $(dest:/total) * $(temp:/rate)
/src_total = $(/total)
```

All aliases are equivalent. `${d:/x}`, `${@:/x}` and `${dest:/x}` read the same value, and so do `${_:/v}`, `${s:/v}`, `${src:/v}` and `${/v}`.

`args` holds loop variables and function parameters:

```python
engine.apply({"op": "foreach", "in": "/items", "as": "n", "do": [{"/out[]": "${args:/n}"}]},
             source={"items": [1, 2]}, dest={})
# → {"out": [1, 2]}
```

### Read-only namespaces and errors

Writing to a read-only namespace raises `NamespaceError`. An unknown prefix also raises `NamespaceError`: it is never treated as a "missing value", so even a `$default` does not hide it.

```python
engine.apply({"source:/x": 1}, source={}, dest={})
# NamespaceError: namespace 'source' is read-only ('source:/x')
engine.apply({"/x": {"$ref": "nope:/a", "$default": 0}}, source={}, dest={})
# NamespaceError: unknown namespace 'nope' in pointer 'nope:/a'
```

Writing to `name:/` replaces the namespace's whole root:

```python
engine.apply([{"temp:/": {"a": 1}}, {"dest:/": {"b": "${t:/a}"}}], source={}, dest={})
# → {"b": 1}
```

## Host namespaces

Register your own namespace on the builder, then pass its data per run with `apply(namespaces=…)`:

```python
from j_perm import EngineBuilder

engine = EngineBuilder().add_namespace("secrets", "sec").build()

engine.apply(
    {"/db": "${secrets:/db/user}", "/pw_len": {"$len": {"$ref": "sec:/db/password"}}},
    source={}, dest={},
    namespaces={"secrets": {"db": {"user": "app", "password": "hunter2"}}},
)
# → {"db": "app", "pw_len": 7}
```

- Host namespaces are **read-only by default**. Pass `writable=True` to allow writes.
- A namespace without data starts as `{}` (or as `initial()`, see below).
- The keys of `namespaces=` may be names or aliases. Unknown names raise `NamespaceError`. `source` and `dest` get their data from `source=` / `dest=`, not from `namespaces=`. `temp` *can* be pre-filled: `namespaces={"temp": {...}}`.
- Combined with a [sandbox](Sandboxes), this lets you hide a namespace from part of a spec: `{"read": {"deny": ["secrets:"]}}`.

### `add_namespace` options

```python
EngineBuilder().add_namespace(name, *aliases, writable=False, scope="run",
                              initial=None, copy_in=False, prepare=None,
                              read=None, write=None, replace=None)
```

| Option | Meaning |
|---|---|
| `aliases` | other names: words, or one of the symbols `@ & ! _` |
| `writable` | pointers into it may be written |
| `scope` | how long a root lives: `"run"`, `"context"` or `"frame"` (see below) |
| `initial` | factory for the root when no data was given (default `{}`) |
| `copy_in` | deep-copy the data passed in `namespaces=` (otherwise writes go to **your** object) |
| `prepare` | any other transformation of that data (instead of `copy_in`) |
| `read(ctx)` | hook that returns the root (computed, lazy, external) |
| `write(ctx)` | hook that returns the root to modify in place (defaults to `read`) |
| `replace(ctx, value)` | hook called on a write to `name:/` |

You can also pass a ready `j_perm.namespaces.Namespace(name, aliases, …)` object. A later registration under the same name replaces the earlier one, which is how you re-register a built-in with other aliases.

A writable namespace without `copy_in` writes straight into the object you passed. Use that to collect side output:

```python
engine = (EngineBuilder()
          .add_namespace("audit", writable=True)
          .add_namespace("cfg", writable=True, copy_in=True)
          .build())
log, cfg = {}, {"mode": "a"}
engine.apply([{"audit:/seen": "${/id}"}, {"cfg:/mode": "b"}, {"/mode": "${cfg:/mode}"}],
             source={"id": 7}, dest={}, namespaces={"audit": log, "cfg": cfg})
# result → {"mode": "b"};  log → {"seen": 7};  cfg is still {"mode": "a"}
```

`initial`, `prepare` and hooks:

```python
EngineBuilder().add_namespace("counters", writable=True, initial=lambda: {"n": 0})
# [{"counters:/n": {"$add": [{"$ref": "counters:/n"}, 1]}}, {"/n": "${counters:/n}"}] → {"n": 1}

EngineBuilder().add_namespace("env", prepare=lambda d: {k.lower(): v for k, v in d.items()})
# {"/home": "${env:/home}"} with namespaces={"env": {"HOME": "/home/ann"}} → {"home": "/home/ann"}

EngineBuilder().add_namespace("env", read=lambda ctx: dict(os.environ))   # computed root

store = {}
EngineBuilder().add_namespace(
    "sink", writable=True,
    read=lambda ctx: store,                                          # reads and in-place writes
    replace=lambda ctx, value: (store.clear(), store.update(value)),  # writes to "sink:/"
)
```

### Scopes

| Scope | Root lifetime | Used by |
|---|---|---|
| `"run"` (default for host and script namespaces) | one root for the whole `apply`, shared with every function call | host namespaces, `namespace` declarations |
| `"context"` | the root follows the evaluation context. Context copies inherit it by reference, but a copy may rebind it without affecting its parent. | `source`, `dest`, `temp` |
| `"frame"` | a **fresh** root for every function call | `args`. Use it for function-local storage. |

```python
engine = EngineBuilder().add_namespace("loc", writable=True, scope="frame").build()
spec = [{"loc:/x": "outer"},
        {"$def": "f", "params": [], "body": [
            {"$return": {"$ref": "loc:/x", "$default": "none"}}]},
        {"/inside": {"$func": "f"}},
        {"/outside": "${loc:/x}"}]
engine.apply(spec, source={}, dest={})
# → {"inside": "none", "outside": "outer"}
```

With the default `"run"` scope the function would see, and change, the same root.

## Script namespaces

A spec can declare its own namespace for the rest of the run. Script namespaces have `"run"` scope and are writable unless `"writable": false` is given:

```python
spec = [{"op": "namespace", "name": "cache", "value": {"a": 1}},
        {"cache:/b": 2},
        {"/c": "${cache:/}"}]
engine.apply(spec, source={}, dest={})
# → {"c": {"a": 1, "b": 2}}
```

```
namespace cache = {"a": 1}
cache:/b = 2
/c = $(cache:/)
```

`namespace c` without a value starts as `{}`. Declaring an existing name (`dest`, a host namespace) or a name that clashes with a caster or template prefix (`int`, `str`, …) raises `NamespaceError`. In a sandbox, declarations are controlled by the `namespaces` restriction kind.

## Roles

Which namespace serves as the default for reads, the default for writes, the input and the result is a **role**, not a fixed name:

| Role | Default | Meaning |
|---|---|---|
| `default_read` | `source` | pointers without prefix when reading |
| `default_write` | `dest` | pointers without prefix when writing (must be writable) |
| `input` | `source` | receives `apply(source=…)` |
| `result` | `dest` | receives `apply(dest=…)`; its root is what `apply` returns |

```python
engine = EngineBuilder().namespace_roles(default_read="dest").build()
engine.apply([{"/a": 1}, {"/b": "${/a}"}, {"/c": "${source:/a}"}], source={"a": "src"}, dest={})
# → {"a": 1, "b": 1, "c": "src"}
```

A fuller example with custom input and result namespaces:

```python
engine = (EngineBuilder()
          .add_namespace("inp", copy_in=True)
          .add_namespace("out", writable=True)
          .namespace_roles(default_read="dest", input="inp", result="out", default_write="out")
          .build())
engine.apply([{"dest:/a": 1}, {"/r": "${/a}"}, {"/i": "${inp:/v}"}],
             source={"v": 2}, dest={"start": True})
# → {"start": True, "r": 1, "i": 2}
```

Pass canonical namespace names to `namespace_roles`, as its docstring asks. Aliases happen to be accepted too.

## Removing a namespace

Built-ins are registered like any other namespace, so they can be removed:

```python
engine = EngineBuilder().remove_namespace("temp").build()
engine.apply({"temp:/x": 1}, source={}, dest={})
# NamespaceError: unknown namespace 'temp' in pointer 'temp:/x'
```

## Gotchas

- **Short aliases take names.** A prefix is any identifier followed by `:`, so in `${a:b}` the `a:` is the `args` alias and the template reads `args:/b`:

  ```python
  spec = {"op": "foreach", "in": "/xs", "as": "b", "do": [{"/out[]": "${a:b}"}]}
  engine.apply(spec, source={"xs": [1], "a:b": "key"}, dest={})
  # → {"out": [1]}     (the loop variable b, not the source key "a:b")
  ```

  To address a key that contains a colon, start the pointer with `/`: `${/a:b}` and `{"$ref": "/a:b"}` read the source key `"a:b"`.
- **`word:/…` always names a namespace.** `${nope:/x}` raises `NamespaceError` rather than silently returning `null`, so a typo in a prefix fails loudly.
- **In the text syntax, `name:/x` without a space is always a pointer.** For a named function argument followed by a pointer, put a space after the colon: `sandbox(read: allow("/a"), /a)`.
- **`temp` is not private to a function.** It has `"context"` scope, so a function call shares the caller's `temp` root. Use a `"frame"`-scoped namespace for function-local state, or the `context` option of `$def` ([Functions](Functions)) for the function's `dest`.

See also: [Templates](Templates) (pointers inside `${…}`), [Sandboxes](Sandboxes) (path rules per namespace), [Engine-and-Builder](Engine-and-Builder).
