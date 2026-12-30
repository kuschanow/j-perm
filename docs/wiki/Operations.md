# Operations

An *operation* (a step) is one instruction of a spec: it writes into the result, loops, branches, calls a function or changes how the steps inside it run. This page lists every operation the core installs, its keys, a JSON example and its [text-syntax](Text-Syntax) equivalent. The value expressions used *inside* operations (`$ref`, `$add`, `$str_split` …) are on the [Constructs](Constructs) page.

**Contents**

- [Conventions](#conventions)
- [Quick reference](#quick-reference)
- [Shorthands](#shorthands) — [assign](#assign--path-value) · [append](#append--path-value) · [`~delete`](#delete-shorthand) · [`~assert`](#assert-shorthand)
- [Writing data](#writing-data) — [set](#set) · [copy](#copy) · [delete](#delete) · [update](#update) · [distinct](#distinct)
- [Control flow](#control-flow) — [if](#if) · [foreach](#foreach) · [while](#while) · [try](#try) · [exec](#exec) · [assert](#assert) · [`$break`](#break) · [`$continue`](#continue) · [`$exit`](#exit)
- [Functions](#functions) — [`$def` / `$func`](#def--func) · [`$return`](#return) · [`$raise`](#raise)
- [Codecs](#codecs) — [serialize](#serialize) · [deserialize](#deserialize) · [encode](#encode) · [decode](#decode) · [hash](#hash)
- [Scopes](#scopes) — [namespace](#namespace) · [`$literal`](#literal) · [`$sandbox`](#sandbox)

## Conventions

All examples assume:

```python
from j_perm import build_default_engine, build_default_async_engine, EngineBuilder, Limits

engine = build_default_engine()
```

`engine.apply(spec, source=..., dest=...)` returns the finished `dest`; `# →` shows that return value (as a Python value). A spec is one step or a list of steps; a string in a spec is [text syntax](Text-Syntax), so every text example below is passed to the same `engine.apply`.

Rules shared by all operations:

- **Every key is evaluated.** Option values go through the value pipeline, so `${…}` [templates](Templates) and `$`-[constructs](Constructs) work in `path`, `value`, `cond`, `from` and the rest. A `value` that is a plain string is a string — `{"op": "set", "path": "/a", "value": "/b"}` stores the text `"/b"` (only the [assign shorthand](#assign--path-value) treats a `/…` string as a pointer).
- **Reads and writes.** Pointers without a prefix *read* from `source` and *write* to `dest`; a prefix picks another [namespace](Pointers-and-Namespaces) (`@:/x` = dest, `&:/x` = function / loop arguments, `!:/x` = temp …). Writing into a read-only namespace (`source:`, `args:`, a `namespace` declared with `writable: false`) raises `NamespaceError`.
- **Missing paths** are skipped by the assign shorthand and `<-`, are an empty list for `foreach` and false for the `path` conditions of `if` / `while`. With `CorePlugin(missing_paths="error")` all of these raise unless the step allows it; see [Strict missing paths](Pointers-and-Namespaces#strict-missing-paths).
- **Fallbacks never hide fatal errors.** `default`, `ignore_missing` and the `path` conditions of `if` / `while` turn a *missing* path into a fallback, but never a denied access (`AccessDeniedError` from a [sandbox](Sandboxes)), an exceeded [limit](Security-and-Limits) (`LimitExceededError`) or an unknown namespace (`NamespaceError`) — these are `j_perm.FATAL_ERRORS` and always propagate.
- **Inline JSON steps.** Text syntax accepts a JSON step as a statement: `{"op": "update", "path": "/cfg", "value": {"a": 1}, "deep": true}`. Its values are text-syntax expressions (`$(/x) + 1` works), and nested step lists may contain text strings (`"do": ["/a = 1"]`). This is how operations and options without a dedicated syntax (`update`, `distinct`, `create`, `extend` …) are written in text.
- **Unknown keys are errors.** Every core operation checks its keys, both when it runs and when the spec is [compiled](Compilation): `{"op": "set", "path": "/a", "value": 1, "bogus": 2}` raises `ValueError: set: unknown key 'bogus' (allowed: create, extend, path, value)`. The allowed sets are in `j_perm.core_plugin.CORE_OP_KEYS`. Operations added by plugins are checked only if their handler declares `step_keys` (see [Extending](Extending)).

```python
engine.apply({"op": "set", "path": "/a", "value": 1, "bogus": 2}, source={}, dest={})
# → raises ValueError
```

## Quick reference

| Step | Purpose | Text syntax |
|---|---|---|
| `{"/a": value}` | assign / copy (shorthand) | `/a = expr`, `/a <- /b` |
| `{"/a[]": value}` | append (shorthand) | `/a[] = expr` |
| `{"~delete": …}` | delete (shorthand) | `del /a, /b` |
| `{"~assert": …}` | assert (shorthand) | `assert /a`, `assert /a == expr` |
| `set` | write a value | `/a = expr` |
| `copy` | copy data from a pointer | `/a <- /b`, `/a <-! /b`, `/a <- /b ?? expr` |
| `delete` | remove a path | `del /a`, `del! /a` |
| `update` | merge a mapping into a dict | inline JSON step |
| `distinct` | deduplicate a list in place | inline JSON step |
| `if` | branch | `if … { } elif … { } else { }` |
| `foreach` | loop over a list / dict | `foreach x in … { }` |
| `while` | loop while a condition holds | `while … { }`, `do { } while …` |
| `try` | catch errors | `try { } except { } finally { }` |
| `exec` | run steps stored as data | `exec /p`, `exec /p merge`, `exec { }` |
| `assert` | check a value | `assert /a == expr` |
| `$break` / `$continue` / `$exit` | loop / script control | `break`, `continue`, `exit` |
| `$def` / `$func` | define / call a function | `def f(x) { }`, `f(1)` |
| `$return` / `$raise` | leave a function / fail | `return expr`, `raise expr` |
| `serialize` / `deserialize` | JSON / YAML text ↔ value | `/a = serialize(…)`, `/a = deserialize(…)` |
| `encode` / `decode` | base64, hex, url … | `/a = encode(…)`, `/a = decode(…)` |
| `hash` | digest of a value | `/a = hash(…)` |
| `namespace` | declare a script namespace | `namespace n = expr` |
| `$literal` | run steps in literal mode | `literal { }` |
| `$sandbox` | run steps under restrictions | `sandbox(…) { }` |

---

## Shorthands

A dict step **without** an `"op"` key (and without `$`-keys) is a *shorthand*. It is rewritten into explicit operations before it runs, in this order: `~assert` entries, then `~delete` entries, then every remaining key as an assignment. One dict can mix them all:

```python
engine.apply({"~assert": "/id", "~delete": "/tmp", "/name": "/user/name", "/kind": "user"},
             source={"id": 7, "user": {"name": "Ann"}}, dest={"tmp": 1})
# → {'name': 'Ann', 'kind': 'user'}
```

### Assign — `{"/path": value}`

Each key is a destination pointer. A value that is a **pointer string** (`/…` or a known `prefix:/…`) becomes a [`copy`](#copy) with `ignore_missing: true`; any other value becomes a [`set`](#set) and is evaluated as an expression.

| Key | Required | Meaning |
|---|---|---|
| `"/dest/path"` | yes | destination; any number of such keys per dict |

```python
engine.apply({"/name": "/user/name", "/nick": "/user/nick", "/greeting": "Hi ${/user/name}", "/n": 1},
             source={"user": {"name": "Ann"}}, dest={})
# → {'name': 'Ann', 'greeting': 'Hi Ann', 'n': 1}
```

`/user/nick` does not exist, so `/nick` is silently skipped. To store a string that looks like a pointer, wrap it: `{"/p": {"$raw": "/not/a/pointer"}}`.

Text syntax: `/a = expr` is always a `set` (a bare pointer in an expression is a plain string); `/a <- /b` is the copy.

```python
engine.apply("/name <- /user/name\n/greeting = \"Hi ${/user/name}\"", source={"user": {"name": "Ann"}}, dest={})
# → {'name': 'Ann', 'greeting': 'Hi Ann'}
```

### Append — `{"/path[]": value}`

A key ending in `[]` appends to the list at that path (it is rewritten to `/path/-`). The list is created if missing; a list value is *extended* into it (see [set](#set), `extend`).

```python
engine.apply([{"/tags[]": "a"}, {"/tags[]": ["b", "c"]}, {"/tags[]": "/extra"}],
             source={"extra": "d"}, dest={})
# → {'tags': ['a', 'b', 'c', 'd']}
```

Text syntax: `/tags[] = expr`.

```python
engine.apply('/tags[] = "a"; /tags[] = ["b", "c"]', source={}, dest={})
# → {'tags': ['a', 'b', 'c']}
```

<a id="delete-shorthand"></a>
### `~delete`

`{"~delete": path}` or `{"~delete": [path, …]}` — one [`delete`](#delete) per path (missing paths are ignored).

```python
engine.apply({"~delete": ["/a", "/b"]}, source={}, dest={"a": 1, "b": 2, "c": 3})
# → {'c': 3}
```

Text syntax: `del /a, /b`.

<a id="assert-shorthand"></a>
### `~assert`

`{"~assert": path}`, `{"~assert": [path, …]}` — each path must exist (a plain `/path` in `source`; a namespaced one, such as `@:/x` for the dest, in that namespace); `{"~assert": {path: expected, …}}` — each path must also equal its value. Expands to [`assert`](#assert).

```python
engine.apply({"~assert": {"/status": "ok"}, "/done": True}, source={"status": "ok"}, dest={})
# → {'done': True}
engine.apply({"~assert": ["/id", "/name"]}, source={"id": 1}, dest={})
# → raises AssertionError
engine.apply([{"/x": 1}, {"~assert": {"@:/x": 1}}], source={}, dest={})
# → {'x': 1}
```

Text syntax: `assert /status == "ok"`, `assert /id`.

---

## Writing data

### set

Write a value at a destination path, creating missing parent objects.

| Key | Required | Meaning | Default |
|---|---|---|---|
| `path` | yes | destination pointer; a last segment `-` appends to a list | — |
| `value` | yes | the value (evaluated as an expression) | — |
| `extend` | no | when appending (`/-`) a list, add its items instead of the list itself | `true` |
| `create` | no | create missing parents: intermediate objects on the path, and for an append (`/-`) a missing or non-list parent list (a non-list parent `p` becomes `[p]`, `{}` becomes `[]`); `false` raises `PathNotFoundError` instead | `true` |

`path: "/"` replaces the whole `dest`. With `create: false` the parent of the path must already exist:

```python
engine.apply({"op": "set", "path": "/a/b", "value": 1, "create": False}, source={}, dest={})
# → raises PathNotFoundError
```

```python
engine.apply([
    {"op": "set", "path": "/user/name", "value": "${/first} ${/last}"},
    {"op": "set", "path": "/ids/-", "value": [1, 2]},
    {"op": "set", "path": "/pairs/-", "value": [1, 2], "extend": False},
], source={"first": "Ann", "last": "Lee"}, dest={})
# → {'user': {'name': 'Ann Lee'}, 'ids': [1, 2], 'pairs': [[1, 2]]}
```

Text syntax: `/path = expr`, `/path[] = expr`; the options through an inline JSON step.

```python
engine.apply('/user/name = "${/first} ${/last}"\n/ids[] = [1, 2]\n{"op": "set", "path": "/pairs/-", "value": [1, 2], "extend": false}',
             source={"first": "Ann", "last": "Lee"}, dest={})
# → {'user': {'name': 'Ann Lee'}, 'ids': [1, 2], 'pairs': [[1, 2]]}
```

### copy

Copy data from a pointer to a destination path. The copied data is stored verbatim (deep-copied) and **never interpreted**, even if it contains `${…}` or `$`-keys — see [Evaluation Modes](Evaluation-Modes).

| Key | Required | Meaning | Default |
|---|---|---|---|
| `from` | yes | source pointer (any namespace; slices like `/xs[1:]` work) | — |
| `path` | yes | destination pointer (`/-` appends) | — |
| `default` | no | value written when `from` does not resolve | — |
| `ignore_missing` | no | when `from` does not resolve and there is no `default`, do nothing instead of raising | `false` |
| `create`, `extend` | no | as in [set](#set) | `true` |

```python
src = {"user": {"name": "Ann"}, "xs": [1, 2, 3]}
engine.apply([
    {"op": "copy", "from": "/user/name", "path": "/name"},
    {"op": "copy", "from": "/xs[1:]", "path": "/tail"},
    {"op": "copy", "from": "/user/age", "path": "/age", "default": 0},
    {"op": "copy", "from": "/user/nick", "path": "/nick", "ignore_missing": True},
], source=src, dest={})
# → {'name': 'Ann', 'tail': [2, 3], 'age': 0}
engine.apply({"op": "copy", "from": "/user/nick", "path": "/nick"}, source=src, dest={})
# → raises PathNotFoundError
```

The [assign shorthand](#assign--path-value) `{"/name": "/user/name"}` is a copy with `ignore_missing: true`.

Text syntax: `/a <- /b` (ignore missing), `/a <-! /b` (strict), `/a <- /b ?? expr` (default). Text-syntax pointers cannot contain slices — use `/tail = slice($(/xs), 1)` (see [`$slice`](Constructs#slice)) or a JSON step.

```python
engine.apply("/name <- /user/name\n/age <- /user/age ?? 0\n/nick <- /user/nick",
             source=src, dest={})
# → {'name': 'Ann', 'age': 0}
engine.apply("/nick <-! /user/nick", source=src, dest={})
# → raises PathNotFoundError
```

### delete

Remove the value at a path.

| Key | Required | Meaning | Default |
|---|---|---|---|
| `path` | yes | pointer to remove (the `-` segment is not allowed) | — |
| `ignore_missing` | no | do nothing when the path does not exist | `true` |

```python
engine.apply([{"op": "delete", "path": "/tmp"}, {"op": "delete", "path": "/items/0"},
              {"op": "delete", "path": "/nope"}],
             source={}, dest={"tmp": 1, "items": ["a", "b"], "keep": True})
# → {'items': ['b'], 'keep': True}
engine.apply({"op": "delete", "path": "/nope", "ignore_missing": False}, source={}, dest={})
# → raises PathNotFoundError
```

Text syntax: `del /a, /b` (ignore missing), `del! /a` (strict). Shorthand: [`~delete`](#delete-shorthand).

```python
engine.apply("del /tmp, /items/0, /nope", source={}, dest={"tmp": 1, "items": ["a", "b"], "keep": True})
# → {'items': ['b'], 'keep': True}
```

### update

Merge a mapping into the dict at a destination path.

| Key | Required | Meaning | Default |
|---|---|---|---|
| `path` | yes | pointer to the target dict | — |
| `value` | one of | the mapping to merge (evaluated) | — |
| `from` | one of | pointer to the mapping to merge (copied verbatim) | — |
| `default` | no | mapping used when `from` does not resolve | — |
| `deep` | no | merge nested dicts recursively (lists and scalars still replace) | `false` |
| `create` | no | create the target as `{}` when it is missing | `true` |

The target and the merged value must both be dicts (`TypeError` otherwise).

```python
dest = {"cfg": {"db": {"host": "a", "port": 1}, "tags": ["x"]}}
engine.apply({"op": "update", "path": "/cfg", "value": {"db": {"port": 2}, "tags": ["y"]}, "deep": True},
             source={}, dest=dest)
# → {'cfg': {'db': {'host': 'a', 'port': 2}, 'tags': ['y']}}
engine.apply({"op": "update", "path": "/cfg", "from": "/patch"}, source={"patch": {"db": None}}, dest=dest)
# → {'cfg': {'db': None, 'tags': ['x']}}
```

Text syntax: an inline JSON step.

```python
engine.apply('{"op": "update", "path": "/cfg", "value": {"db": {"port": $(/port)}}, "deep": true}',
             source={"port": 2}, dest=dest)
# → {'cfg': {'db': {'host': 'a', 'port': 2}, 'tags': ['x']}}
```

### distinct

Remove duplicates from a list in `dest`, in place, keeping the first occurrence. Dicts and lists are compared by value.

| Key | Required | Meaning | Default |
|---|---|---|---|
| `path` | yes | pointer to the list | — |
| `key` | no | pointer inside each element to compare by (e.g. `/id`) | whole element |

```python
engine.apply({"op": "distinct", "path": "/users", "key": "/id"}, source={},
             dest={"users": [{"id": 1, "v": "a"}, {"id": 2}, {"id": 1, "v": "b"}]})
# → {'users': [{'id': 1, 'v': 'a'}, {'id': 2}]}
engine.apply({"op": "distinct", "path": "/xs"}, source={}, dest={"xs": [1, {"a": 1}, 1, {"a": 1}]})
# → {'xs': [1, {'a': 1}]}
```

Text syntax: an inline JSON step. For a value-level version use [`$unique`](Constructs#unique).

```python
engine.apply('{"op": "distinct", "path": "/xs"}', source={}, dest={"xs": [3, 1, 3]})
# → {'xs': [3, 1]}
```

---

## Control flow

Compound operations (`if`, `foreach`, `while`) **roll back**: if their body raises, `dest` is restored to what it was before the operation started, then the error propagates. `try` does not roll back its `do` block.

### if

Run one of two blocks depending on a condition.

| Key | Required | Meaning | Default |
|---|---|---|---|
| `cond` | one of | expression; its truthiness picks the branch | — |
| `path` | one of | pointer to test (instead of `cond`) | — |
| `equals` | no | with `path`: true when the value equals this | — |
| `exists` | no | with `path`: true when the path resolves (even to a falsy value) | `false` |
| `then` (or `do`) | no | steps run when the condition holds | — |
| `else` | no | steps run otherwise | — |

With `path` alone the condition is "the path resolves to a truthy value"; a missing path is false.

```python
engine.apply({"op": "if", "cond": {"$gte": [{"$ref": "/age"}, 18]},
              "then": [{"/group": "adult"}], "else": [{"/group": "minor"}]},
             source={"age": 15}, dest={})
# → {'group': 'minor'}
engine.apply({"op": "if", "path": "/count", "exists": True, "then": [{"/has_count": True}]},
             source={"count": 0}, dest={})
# → {'has_count': True}
```

Text syntax: `if expr { … } elif expr { … } else { … }` (`elif` becomes a nested `if` in `else`). The `path` / `equals` / `exists` forms are written as expressions: `exists /p`, `$(/p ?? null) == v`.

```python
engine.apply('if $(/age) >= 18 { /group = "adult" } elif $(/age) >= 13 { /group = "teen" } else { /group = "child" }',
             source={"age": 15}, dest={})
# → {'group': 'teen'}
engine.apply("if exists /count { /has_count = true }", source={"count": 0}, dest={})
# → {'has_count': True}
```

### foreach

Run a block once per element of a list (or per `[key, value]` pair of a dict). The current element is bound in the `args` namespace: `&:/item`, or `&:/<as>`.

| Key | Required | Meaning | Default |
|---|---|---|---|
| `in` | one of | pointer to the list / dict | — |
| `in_value` | one of | the list / dict as an expression | — |
| `as` | no | name of the loop variable | `"item"` |
| `do` | yes | steps run per element | — |
| `default` | no | used when `in` does not resolve | `[]` |
| `skip_empty` | no | do nothing for an empty input | `true` |
| `parallel` | no | async engine only: run iterations concurrently | `false` |
| `concurrency` | no | async engine only, with `parallel`: maximum concurrent iterations | unbounded |

The input may have at most `Limits(ops={"max_foreach_items": …})` elements (`LimitValueError`). [`$break`](#break) and [`$continue`](#continue) work inside the body.

```python
src = {"users": [{"name": "Ann", "age": 31}, {"name": "Bob", "age": 17}], "prices": {"tea": 2, "cake": 5}}
engine.apply([
    {"op": "foreach", "in": "/users", "as": "u", "do": [{"/names[]": "&:/u/name"}]},
    {"op": "foreach", "in": "/prices", "as": "kv", "do": [{"/menu[]": "${&:/kv/0}: ${&:/kv/1}"}]},
    {"op": "foreach", "in": "/missing", "do": [{"/never": True}]},
], source=src, dest={})
# → {'names': ['Ann', 'Bob'], 'menu': ['tea: 2', 'cake: 5']}
```

Text syntax: `foreach x in /pointer { … }` (a bare pointer becomes `in`, any other expression becomes `in_value`), `foreach x in expr default expr { … }`.

```python
engine.apply('foreach u in /users { /names[] = $(&:/u/name) }\nforeach n in [1, 2, 3] { /sq[] = $(&:/n) ** 2 }',
             source=src, dest={})
# → {'names': ['Ann', 'Bob'], 'sq': [1, 4, 9]}
```

**Parallel mode** ([async engine](Async) only). With `"parallel": true` every iteration runs concurrently on its own empty `dest`; the results are then merged into `dest` in input order (dicts merged recursively, lists concatenated), so append-style bodies keep the input order. `$break` / `$continue` are not allowed in parallel mode.

```python
aengine = build_default_async_engine()
spec = {"op": "foreach", "in": "/ids", "as": "id", "parallel": True, "concurrency": 2,
        "do": [{"/out[]": {"$mul": [{"$ref": "&:/id"}, 10]}}]}
asyncio.run(aengine.apply_async(spec, source={"ids": [1, 2, 3]}, dest={}))
# → {'out': [10, 20, 30]}
asyncio.run(aengine.apply_async('{"op": "foreach", "in": "/ids", "as": "id", "parallel": true, "do": ["/out[] = $(&:/id) * 10"]}',
                                 source={"ids": [1, 2, 3]}, dest={}))
# → {'out': [10, 20, 30]}
```

### while

Repeat a block while a condition holds.

| Key | Required | Meaning | Default |
|---|---|---|---|
| `cond` | one of | expression re-evaluated before every iteration | — |
| `path` | one of | pointer tested before every iteration (as in [if](#if)) | — |
| `equals`, `exists` | no | with `path`, as in [if](#if) | — |
| `do` | yes | steps of one iteration | — |
| `do_while` | no | run the body once before the first test | `false` |

A loop may run at most `Limits(ops={"max_loop_iterations": …})` times (`LimitRuntimeError`). [`$break`](#break) and [`$continue`](#continue) work inside the body. Conditions usually read `dest` (`@:/…`), which the body changes.

```python
engine.apply([{"/i": 0},
              {"op": "while", "cond": {"$lt": [{"$ref": "@:/i"}, 3]},
               "do": [{"/i": {"$add": [{"$ref": "@:/i"}, 1]}}]}],
             source={}, dest={})
# → {'i': 3}
engine.apply({"op": "while", "path": "@:/todo", "do": [{"op": "delete", "path": "/todo/0"}, {"/done[]": 1}]},
             source={}, dest={"todo": ["a", "b"]})
# → {'todo': [], 'done': [1, 1]}
```

Text syntax: `while expr { … }`, `do { … } while expr`.

```python
engine.apply("/i = 0\nwhile $(@:/i) < 3 { /i = $(@:/i) + 1 }", source={}, dest={})
# → {'i': 3}
engine.apply("/i = 10\ndo { /i = $(@:/i) + 1 } while $(@:/i) < 3", source={}, dest={})
# → {'i': 11}
```

### try

Run a block and handle the errors it raises.

| Key | Required | Meaning |
|---|---|---|
| `do` | yes | steps to run |
| `except` | no | steps run when `do` raises; the error is then considered handled |
| `finally` | no | steps run afterwards in every case |

Inside `except`, `&:/_error_type` is the exception class name and `&:/_error_message` its message. Without `except` the error propagates after `finally` runs. Changes made by `do` before the error are **kept**. `try` catches ordinary errors (`$raise`, `ValueError`, `PathNotFoundError` …) but **not** the fatal ones in `j_perm.FATAL_ERRORS` — `AccessDeniedError` (a [sandbox](Sandboxes) denial), `LimitExceededError` and its subclasses ([limits](Security-and-Limits)) and `NamespaceError`. Those, like `$break`, `$continue`, `$return` and `$exit`, pass through it, running `finally` on the way.

```python
engine.apply({"op": "try",
              "do": [{"/status": "started"}, {"$raise": "disk full"}],
              "except": [{"/error": "${&:/_error_type}: ${&:/_error_message}"}],
              "finally": [{"/finished": True}]},
             source={}, dest={})
# → {'status': 'started', 'error': 'JPermError: disk full', 'finished': True}
```

Text syntax: `try { … } except { … } finally { … }`.

```python
engine.apply('try { /n = int($(/raw)) } except { /n = 0; /why = $(&:/_error_type) }',
             source={"raw": "abc"}, dest={})
# → {'n': 0, 'why': 'ValueError'}
engine.apply('try { /x = $(nope:/a) } except { /caught = true }', source={}, dest={})
# → raises NamespaceError
```

### exec

Run steps that are stored as data (for example, a spec inside the source document).

| Key | Required | Meaning | Default |
|---|---|---|---|
| `from` | one of | pointer to the steps | — |
| `actions` | one of | the steps inline, run as written (not evaluated as a value first) | — |
| `default` | no | steps used when `from` does not resolve | — |
| `merge` | no | run on the current `dest`; when `false` the steps run on an empty `dest` and **their result replaces** the current one | `false` |

```python
src = {"rules": [{"/b": 2}, {"/c": "${@:/a}"}]}
engine.apply({"op": "exec", "from": "/rules", "merge": True}, source=src, dest={"a": 1})
# → {'a': 1, 'b': 2, 'c': 1}
engine.apply({"op": "exec", "from": "/rules"}, source=src, dest={"a": 1})
# → {'b': 2, 'c': None}
```

Text syntax: `exec /pointer`, `exec /pointer merge`, `exec { … }` (inline, not merged).

```python
engine.apply("exec /rules merge", source=src, dest={"a": 1})
# → {'a': 1, 'b': 2, 'c': 1}
```

> `exec` runs steps taken from data — treat it like `eval`: only on trusted specs, or inside a [sandbox](Sandboxes).

### assert

Check that a value exists (and optionally equals something); raise `AssertionError` otherwise.

| Key | Required | Meaning | Default |
|---|---|---|---|
| `path` | one of | pointer that must resolve (reads `source` by default) | — |
| `value` | one of | value to check instead of a pointer | — |
| `equals` | no | the value must be equal to this | — |
| `return` | no | instead of raising, produce the checked value (or `false` on failure) | `false` |
| `to_path` | no | with `return`: write that result to this dest path | — |

```python
engine.apply([{"op": "assert", "path": "/version", "equals": 2}, {"/ok": True}],
             source={"version": 2}, dest={})
# → {'ok': True}
engine.apply({"op": "assert", "path": "/version", "equals": 3}, source={"version": 2}, dest={})
# → raises AssertionError
engine.apply({"op": "assert", "path": "/version", "equals": 3, "return": True, "to_path": "/valid"},
             source={"version": 2}, dest={})
# → {'valid': False}
```

With `return: true` and no `to_path`, the result replaces the whole `dest`.

Text syntax: `assert /p`, `assert /p == expr` (path forms; other options through an inline JSON step). Shorthand: [`~assert`](#assert-shorthand).

```python
engine.apply('assert /version == 2\n/ok = true', source={"version": 2}, dest={})
# → {'ok': True}
```

<a id="break"></a>
### `$break`

`{"$break": null}` — leave the innermost `foreach` / `while`. Changes made before it are kept. The value is ignored.

```python
engine.apply({"op": "foreach", "in": "/xs", "as": "x", "do": [
    {"op": "if", "cond": {"$eq": [{"$ref": "&:/x"}, "stop"]}, "then": [{"$break": None}]},
    {"/out[]": "&:/x"}]}, source={"xs": ["a", "b", "stop", "c"]}, dest={})
# → {'out': ['a', 'b']}
```

Text syntax: `break`.

```python
engine.apply('foreach x in /xs { if $(&:/x) == "stop" { break }\n /out[] = $(&:/x) }',
             source={"xs": ["a", "b", "stop", "c"]}, dest={})
# → {'out': ['a', 'b']}
```

<a id="continue"></a>
### `$continue`

`{"$continue": null}` — skip the rest of the current iteration of the innermost loop.

```python
engine.apply({"op": "foreach", "in_value": [1, 2, 3, 4, 5], "as": "n", "do": [
    {"op": "if", "cond": {"$eq": [{"$mod": [{"$ref": "&:/n"}, 2]}, 0]}, "then": [{"$continue": None}]},
    {"/odd[]": "&:/n"}]}, source={}, dest={})
# → {'odd': [1, 3, 5]}
```

Text syntax: `continue`.

```python
engine.apply("foreach n in [1, 2, 3, 4, 5] { if $(&:/n) % 2 == 0 { continue }\n /odd[] = $(&:/n) }",
             source={}, dest={})
# → {'odd': [1, 3, 5]}
```

<a id="exit"></a>
### `$exit`

`{"$exit": null}` — stop the whole script without an error. Everything unwinds (loops, `if`, functions, `exec`), `finally` blocks still run, and `apply` returns the `dest` built so far.

```python
engine.apply([{"/a": 1}, {"op": "if", "cond": True, "then": [{"$exit": None}]}, {"/b": 2}],
             source={}, dest={})
# → {'a': 1}
```

Text syntax: `exit`.

```python
engine.apply("/a = 1; exit; /b = 2", source={}, dest={})
# → {'a': 1}
```

---

## Functions

Full details — parameters, `context` modes, `on_failure`, recursion limits — are on the [Functions](Functions) page.

<a id="def--func"></a>
### `$def` / `$func`

`$def` defines a function for the rest of the run; `$func` calls it, in step position or as a value (`{"$func": "name", "args": [...]}`). Arguments are bound in the `args` namespace (`&:/param`).

| `$def` key | Required | Meaning | Default |
|---|---|---|---|
| `$def` | yes | function name | — |
| `params` | no | parameter names | `[]` |
| `body` | yes | steps of the function | — |
| `return` | no | pointer into the function's result to return | whole result |
| `context` | no | `"copy"` (body works on a copy of the caller's dest), `"new"` (on `{}`), `"shared"` (on the caller's dest itself) | `"copy"` |
| `on_failure` | no | steps run instead of the body when it raises (like an `except`: same `context`, the error in `&:/_error_type` / `&:/_error_message`, `$return` works); fatal errors are not caught | — |

```python
engine.apply([
    {"$def": "greet", "params": ["name"], "body": [{"$return": "Hello, ${&:/name}!"}]},
    {"/msg": {"$func": "greet", "args": [{"$ref": "/user"}]}},
], source={"user": "Ann"}, dest={})
# → {'msg': 'Hello, Ann!'}
```

A function call used **as a step** is a procedure call: its value is discarded and only its changes to the document count. With the default `context: "copy"` they are applied only if the function finishes without an error; `"shared"` writes in place; `"new"` leaves the caller's document untouched. Call functions that compute a value in value position (`/x = f(…)`).

```python
engine.apply('/a = 1\ndef five() { return 5 }\nfive()', source={}, dest={})
# → {'a': 1}
engine.apply('/a = 1\ndef add_b() { /b = 2 }\nadd_b()', source={}, dest={})
# → {'a': 1, 'b': 2}
```

Text syntax: `def name(a, b) context=new { … } on_failure { … }`; calls are `name(args)` (in an expression or as a statement).

```python
engine.apply('def greet(name) { return "Hello, ${&:/name}!" }\n/msg = greet($(/user))',
             source={"user": "Ann"}, dest={})
# → {'msg': 'Hello, Ann!'}
```

<a id="return"></a>
### `$return`

`{"$return": expr}` — leave the current function with the value of `expr` (`null` for none). Works from inside loops and branches of the body.

```python
engine.apply([
    {"$def": "first_big", "params": ["xs"], "body": [
        {"op": "foreach", "in": "&:/xs", "as": "x", "do": [
            {"op": "if", "cond": {"$gt": [{"$ref": "&:/x"}, 10]}, "then": [{"$return": {"$ref": "&:/x"}}]}]},
        {"$return": None}]},
    {"/r": {"$func": "first_big", "args": [[3, 42, 99]]}},
], source={}, dest={})
# → {'r': 42}
```

Text syntax: `return`, `return expr`.

```python
engine.apply("def first_big(xs) { foreach x in &:/xs { if $(&:/x) > 10 { return $(&:/x) } }\n return null }\n/r = first_big([3, 42, 99])",
             source={}, dest={})
# → {'r': 42}
```

<a id="raise"></a>
### `$raise`

`{"$raise": expr}` — raise `j_perm.JPermError` with the value of `expr` (converted to a string) as the message. Catch it with [`try`](#try) or a function's `on_failure`.

```python
engine.apply({"$raise": "missing ${/field}"}, source={"field": "email"}, dest={})
# → raises JPermError
engine.apply({"op": "try", "do": [{"$raise": "missing ${/field}"}], "except": [{"/err": "&:/_error_message"}]},
             source={"field": "email"}, dest={})
# → {'err': 'missing email'}
```

Text syntax: `raise expr`.

```python
engine.apply('if not exists /email { raise "email is required" }', source={}, dest={})
# → raises JPermError
```

---

## Codecs

The codec operations share a shape: the input comes from `from` (a pointer, read verbatim) **or** `value` (an expression); the result is written to `path`; `create` / `extend` work as in [set](#set); `default` is written instead when `from` does not resolve or the conversion fails. In text syntax they are assignments whose right side looks like a call: `/dest = serialize(input, key: value, …)` — a bare pointer as the first argument becomes `from`, anything else becomes `value`.

### serialize

Render a value as JSON or YAML text.

| Key | Required | Meaning | Default |
|---|---|---|---|
| `from` / `value` | one of | the input | — |
| `path` | yes | destination pointer | — |
| `format` | no | `"json"` (compact), `"pretty_json"` (2-space indent), `"yaml"` (needs `pyyaml`) | `"json"` |
| `default` | no | written when the input is missing or cannot be rendered | — |
| `create`, `extend` | no | as in [set](#set) | `true` |

```python
engine.apply([{"op": "serialize", "from": "/order", "path": "/json"},
              {"op": "serialize", "from": "/order", "path": "/yaml", "format": "yaml"}],
             source={"order": {"id": 7, "items": ["tea"]}}, dest={})
# → {'json': '{"id":7,"items":["tea"]}', 'yaml': 'id: 7\nitems:\n- tea\n'}
```

Text syntax:

```python
engine.apply('/json = serialize(/order)\n/pretty = serialize({"a": 1}, format: "pretty_json")',
             source={"order": {"id": 7, "items": ["tea"]}}, dest={})
# → {'json': '{"id":7,"items":["tea"]}', 'pretty': '{\n  "a": 1\n}'}
```

### deserialize

Parse JSON or YAML text into a value. The parsed data is stored as data (never interpreted).

| Key | Required | Meaning | Default |
|---|---|---|---|
| `from` / `value` | one of | the text | — |
| `path` | yes | destination pointer | — |
| `format` | no | `"json"` (`"pretty_json"` is an alias), `"yaml"` (needs `pyyaml`, parsed with `safe_load`) | `"json"` |
| `default` | no | written when the input is missing or does not parse | — |
| `create`, `extend` | no | as in [set](#set) | `true` |

A document may expand to at most `Limits(ops={"deserialize_max_nodes": …})` values (counting YAML aliases after expansion, which stops "billion laughs" documents); exceeding it raises `LimitValueError` even when `default` is given.

```python
engine.apply([{"op": "deserialize", "from": "/raw", "path": "/data"},
              {"op": "deserialize", "value": "not json", "path": "/bad", "default": None}],
             source={"raw": '{"id": 7, "tags": ["a"]}'}, dest={})
# → {'data': {'id': 7, 'tags': ['a']}, 'bad': None}
small = EngineBuilder(limits=Limits(ops={'deserialize_max_nodes': 5})).build()
small.apply({"op": "deserialize", "value": "a: &x [1, 2, 3]\nb: *x", "format": "yaml",
             "path": "/d", "default": None}, source={}, dest={})
# → raises LimitValueError
```

Text syntax:

```python
engine.apply('/data = deserialize(/raw)\n/cfg = deserialize("port: 80", format: "yaml")',
             source={"raw": "[1, 2]"}, dest={})
# → {'data': [1, 2], 'cfg': {'port': 80}}
```

### encode

Encode text: text → bytes (`encoding`) → codec → ASCII string.

| Key | Required | Meaning | Default |
|---|---|---|---|
| `from` / `value` | one of | the text | — |
| `path` | yes | destination pointer | — |
| `codec` | no | `base64`, `base64url`, `base32`, `base16`, `hex`, `base85`, `ascii85`, `url` (percent-encoding) | `"base64"` |
| `encoding` | no | text encoding | `"utf-8"` |
| `default` | no | written when the input is missing or encoding fails | — |
| `create`, `extend` | no | as in [set](#set) | `true` |

```python
engine.apply([{"op": "encode", "value": "hello", "path": "/b64"},
              {"op": "encode", "value": "a b&c", "codec": "url", "path": "/q"}],
             source={}, dest={})
# → {'b64': 'aGVsbG8=', 'q': 'a%20b%26c'}
```

Text syntax:

```python
engine.apply('/b64 = encode("hello")\n/hex = encode("hello", codec: "hex")', source={}, dest={})
# → {'b64': 'aGVsbG8=', 'hex': '68656c6c6f'}
```

### decode

The inverse of [encode](#encode): codec string → bytes → text. Same keys.

```python
engine.apply([{"op": "decode", "from": "/token", "path": "/text"},
              {"op": "decode", "value": "%%%", "codec": "base64", "path": "/bad", "default": "?"}],
             source={"token": "aGVsbG8="}, dest={})
# → {'text': 'hello', 'bad': '?'}
```

Text syntax:

```python
engine.apply('/text = decode(/token, codec: "base64")', source={"token": "aGVsbG8="}, dest={})
# → {'text': 'hello'}
```

### hash

Compute a deterministic digest. A string is hashed as its `encoding` bytes; any other value is first serialized as canonical JSON (sorted keys), so equal objects always hash equally.

| Key | Required | Meaning | Default |
|---|---|---|---|
| `from` / `value` | one of | the data | — |
| `path` | yes | destination pointer | — |
| `algo` | no | `sha256`, `sha512`, `sha1`, `md5`, `sha3_256`, `sha3_512`, `blake2b`, `blake2s` | `"sha256"` |
| `output` | no | `hex`, `base64`, `base64url` | `"hex"` |
| `encoding` | no | text encoding of the input | `"utf-8"` |
| `default` | no | written when `from` does not resolve | — |
| `create`, `extend` | no | as in [set](#set) | `true` |

```python
engine.apply([{"op": "hash", "value": "hello", "path": "/sha"},
              {"op": "hash", "value": {"b": 1, "a": 2}, "algo": "md5", "path": "/h1"},
              {"op": "hash", "value": {"a": 2, "b": 1}, "algo": "md5", "path": "/h2"}],
             source={}, dest={})
# → {'sha': '2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824',
#   'h1': '620a7530f307c3f3f111d443a4109815', 'h2': '620a7530f307c3f3f111d443a4109815'}
```

Text syntax:

```python
engine.apply('/h = hash("hello", algo: "sha1", output: "base64")', source={}, dest={})
# → {'h': 'qvTGHdzF6KLavt4PO0gs2a6pQ00='}
```

---

## Scopes

### namespace

Declare a new [namespace](Pointers-and-Namespaces) for the rest of the run — a named scratch area addressed as `name:/…`.

| Key | Required | Meaning | Default |
|---|---|---|---|
| `name` | yes | the namespace name (must not exist yet, nor clash with a caster or template prefix) | — |
| `value` | no | its initial content (evaluated) | `{}` |
| `writable` | no | `false` makes it read-only after creation | `true` |

Declaring an existing name, or a name such as `int`, raises `NamespaceError`; so does writing into a read-only one.

The [assign shorthand](#assign--path-value) decides whether a value is a pointer *before* the steps of a list run, so in the same list as the declaration `{"/x": "cache:/x"}` is still a plain string — use an explicit `copy` (or text `/x <- cache:/x`) there.

```python
engine.apply([{"op": "namespace", "name": "cache", "value": {"hits": 0}},
              {"cache:/hits": 5},
              {"op": "copy", "from": "cache:/hits", "path": "/hits"}],
             source={}, dest={})
# → {'hits': 5}
engine.apply([{"op": "namespace", "name": "consts", "value": {"pi": 3.14}, "writable": False},
              {"consts:/pi": 3}], source={}, dest={})
# → raises NamespaceError
```

Text syntax: `namespace name`, `namespace name = expr` (`writable` through an inline JSON step).

```python
engine.apply('namespace cache = {"hits": 0}\ncache:/hits = $(cache:/hits) + 1\n/hits <- cache:/hits',
             source={}, dest={})
# → {'hits': 1}
```

<a id="literal"></a>
### `$literal`

`{"$literal": [steps]}` — run the steps in *literal* mode: values read from data (`$ref`, `${/x}` …) are used as-is and never evaluated again, whatever the engine's `data` mode. See [Evaluation Modes](Evaluation-Modes); the value form `{"$literal": expr}` is on the [Constructs](Constructs#literal) page.

```python
src = {"tmpl": "Hi ${/name}", "name": "Ann"}
engine.apply({"/a": {"$ref": "/tmpl"}}, source=src, dest={})
# → {'a': 'Hi Ann'}
engine.apply({"$literal": [{"/a": {"$ref": "/tmpl"}}]}, source=src, dest={})
# → {'a': 'Hi ${/name}'}
```

Text syntax: `literal { … }`.

```python
engine.apply("literal { /a = $(/tmpl) }", source=src, dest={})
# → {'a': 'Hi ${/name}'}
```

<a id="sandbox"></a>
### `$sandbox`

`{"$sandbox": {kind: {"allow" | "deny": [...]}, …}, "do": [steps]}` — run the steps under restrictions on what they may read, write, and which operations, constructs, functions, templates and namespaces they may use. Restrictions stack with enclosing sandboxes. A denied access raises `AccessDeniedError` — never replaced by a `default`. See [Sandboxes](Sandboxes) for the rule kinds and patterns; the value form is on the [Constructs](Constructs#sandbox) page.

```python
src = {"user": {"name": "Ann"}, "secret": "s3cr3t"}
engine.apply({"$sandbox": {"read": {"deny": ["/secret"]}},
              "do": [{"/name": "/user/name"}]}, source=src, dest={})
# → {'name': 'Ann'}
engine.apply({"$sandbox": {"read": {"deny": ["/secret"]}},
              "do": [{"op": "copy", "from": "/secret", "path": "/s", "default": None}]}, source=src, dest={})
# → raises AccessDeniedError
```

Text syntax: `sandbox(kind: allow(…) | deny(…), …) { … }`.

```python
engine.apply('sandbox(read: deny("/secret"), ops: deny("exec")) { /name <- /user/name }', source=src, dest={})
# → {'name': 'Ann'}
```
