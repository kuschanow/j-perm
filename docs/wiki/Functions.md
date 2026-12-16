# Functions

Define reusable logic with `$def` (text: `def name(params) { … }`) and call it with `$func` (text: `name(args)`). A call works inside any value or expression (it gives the function's value) and as a step (a procedure call that changes the document). Parameters arrive in the read-only `args` namespace (`&:`), and a function returns a value with `$return`.

## Defining and calling

**JSON:**

```python
from j_perm import build_default_engine

engine = build_default_engine()

spec = [
    {"$def": "greet", "params": ["name"], "body": [
        {"$return": "Hello, ${&:/name}!"},
    ]},
    {"/a": {"$func": "greet", "args": ["Ann"]}},
    {"/b": {"$func": "greet", "args": ["${/user}"]}},
]
engine.apply(spec, source={"user": "Bob"}, dest={})
# → {"a": "Hello, Ann!", "b": "Hello, Bob!"}
```

**Text syntax:**

```
def greet(name) {
    return "Hello, ${&:/name}!"
}
/a = greet("Ann")
/b = greet($(/user))
```

`$def` keys:

| Key | Default | Meaning |
|---|---|---|
| `"$def"` | (required) | function name |
| `params` | `[]` | parameter names |
| `body` | (required) | steps to run |
| `return` | none | pointer read from the function's `dest` when the body finishes (see [Return values](#return-values)) |
| `context` | `"copy"` | what the function's `dest` starts as: `"copy"`, `"new"` or `"shared"` |
| `on_failure` | none | steps to run instead if the body raises (like an `except` inside the function) |

`$func` keys: `"$func"` (the name) and `args` (a list, default `[]`). Arguments are evaluated in the caller before the call.

The text form takes the `context` option and an `on_failure` block:

```
def name(a, b) context=new {
    …
} on_failure {
    …
}
```

The text form has no equivalent of the `return` key. Use `return expr` instead.

Functions are registered when the `$def` step runs. Calling a function before its definition, or one that does not exist, raises `ValueError: Function 'later' is not defined.` A later `$def` with the same name replaces the earlier one. Passing the wrong number of arguments raises `ValueError: Expected 1 arguments, got 0 for function 'f'`.

## Parameters: `args:` / `&:`

Inside the body, parameter `x` is `&:/x` (or `args:/x`, `a:/x`). The namespace is read-only, and each call gets a fresh one:

```python
engine.apply("def add(a, b) { return $(args:/a) + $(&:/b) }\n/r = add(2, 3)",
             source={}, dest={})
# → {"r": 5}

engine.apply("def f(a) { &:/a = 2 }\n/r = f(1)", source={}, dest={})
# NamespaceError: namespace 'args' is read-only ('&:/a')
```

The `source` document is visible as usual: `{"$ref": "/config/env"}` inside a function reads the run's source. For local scratch storage that is fresh on every call, register a namespace with `scope="frame"` ([Pointers-and-Namespaces](Pointers-and-Namespaces#scopes)). The built-in `temp` is shared with the caller.

## Return values

A call returns, in order of precedence:

1. the value of the first `$return` that runs (text: `return expr`, or `return` alone for `null`). `$return` exits immediately, even from inside loops and `if` branches;
2. otherwise, the value at the `return` pointer, read from the function's `dest`;
3. otherwise, the function's whole `dest`.

```python
spec = [
    {"$def": "full", "params": ["u"], "body": [
        {"/n": "${&:/u/first} ${&:/u/last}"},
    ], "return": "/n"},
    {"/name": {"$func": "full", "args": [{"$ref": "/user"}]}},
]
engine.apply(spec, source={"user": {"first": "Ada", "last": "Lovelace"}}, dest={})
# → {"name": "Ada Lovelace"}
```

Early return from a loop:

```
def find(items, target) {
    foreach it in $(&:/items) {
        if $(&:/it/id) == $(&:/target) { return $(&:/it) }
    }
    return null
}
/hit = find($(/rows), 2)
/miss = find($(/rows), 9)
```

```python
# source={"rows": [{"id": 1, "v": "a"}, {"id": 2, "v": "b"}]}
# → {"hit": {"id": 2, "v": "b"}, "miss": None}
```

Without `$return` or `return`, the result is the function's whole `dest` (this is about calls in value position; a call used as a step discards its value, see [below](#calling-a-function-as-a-step)):

```python
spec = [{"/x": 1},
        {"$def": "f", "params": [], "body": [{"/y": 2}]},
        {"/r": {"$func": "f"}}]
engine.apply(spec, source={}, dest={})
# → {"x": 1, "r": {"x": 1, "y": 2}}       (default context "copy")
```

## `context`: the function's `dest`

| `context` | The body's `dest` starts as | Writes visible to the caller? |
|---|---|---|
| `"copy"` (default) | a deep copy of the caller's `dest` | no for a value call; for a [step call](#calling-a-function-as-a-step), yes once the function succeeds |
| `"new"` | `{}` | no |
| `"shared"` | the caller's `dest` object itself | yes |

```python
base = [{"/x": 1}]
f = lambda c: {"$def": "f", "params": [], "context": c, "body": [{"/y": 2}]}

engine.apply(base + [f("copy"), {"/r": {"$func": "f"}}], source={}, dest={})
# → {"x": 1, "r": {"x": 1, "y": 2}}
engine.apply(base + [f("new"), {"/r": {"$func": "f"}}], source={}, dest={})
# → {"x": 1, "r": {"y": 2}}
engine.apply(base + [f("shared"), {"/r": {"$func": "f"}}], source={}, dest={})
# → {"x": 1, "y": 2, "r": {"x": 1, "y": 2}}
```

With `"new"` the body cannot see the caller's document: `{"$exists": "@:/outer"}` is `false` inside.

### Calling a function as a step

A `$func` used as a **step** (text: `f()` as a statement) is a procedure call: the function's value (a `$return`, the `return` pointer) is **discarded**, and only its changes to the document count. What happens to them depends on `context`:

| `context` | Effect of a step call on the caller's `dest` |
|---|---|
| `"copy"` (default) | the body's changes to its copy are applied, but **only if the function finishes without an error** (an early `return` still applies them). A failing call leaves the document as it was. |
| `"shared"` | the body writes in place, so changes made before an error stay |
| `"new"` | untouched |

```python
engine.apply("/a = 1\ndef f() { /b = 2 }\nf()", source={}, dest={})
# → {"a": 1, "b": 2}
engine.apply("/a = 1\ndef f() context=new { /b = 2 }\nf()", source={}, dest={})
# → {"a": 1}
engine.apply([{"/a": 1}, {"$def": "f", "params": [], "body": [{"$return": 5}]}, {"$func": "f"}],
             source={}, dest={})
# → {"a": 1}
```

Transactional by default: with `"copy"` a call that fails changes nothing, with `"shared"` the writes made before the error remain:

```python
engine.apply('/a = 1\ndef f() { /b = 2\n raise "x" }\n'
             'try { f() } except { /e = $(&:/_error_message) }', source={}, dest={})
# → {"a": 1, "e": "x"}
engine.apply('/a = 1\ndef f() context=shared { /b = 2\n raise "x" }\n'
             'try { f() } except { /e = $(&:/_error_message) }', source={}, dest={})
# → {"a": 1, "b": 2, "e": "x"}
```

Assign the result (`/r = f()`) when you want the value.

## Calling functions from expressions

A call is an ordinary value, so it works in `set` values, construct arguments, text expressions, `${= …}` templates and `$map`:

```python
engine.apply(["def sq(n) { return $(&:/n) * $(&:/n) }",
              {"/a": "${= sq(4)}", "/b": "Square: ${= sq(3)}"}], source={}, dest={})
# → {"a": 16, "b": "Square: 9"}

engine.apply('def sq(n) { return $(&:/n) * $(&:/n) }\n'
             '/r = map([1, 2, 3], sq($(&:/n)), as: "n")', source={}, dest={})
# → {"r": [1, 4, 9]}
```

## Recursion and its limit

Functions can call themselves:

```
def fact(n) {
    if $(&:/n) <= 1 { return 1 }
    return $(&:/n) * fact($(&:/n) - 1)
}
/r = fact(5)          # → {"r": 120}
```

Nesting depth is capped by `Limits(run={"max_function_recursion_depth": …})` (default **50**, and 20 in `Limits.strict()`). Calls made from expressions and templates count too. Exceeding the cap raises `LimitRecursionError`, which is also a `RecursionError` and a `LimitExceededError`:

```python
from j_perm import EngineBuilder, Limits

engine = EngineBuilder(limits=Limits(run={'max_function_recursion_depth': 5})).build()
engine.apply([{"$def": "loop", "params": [], "body": [{"$func": "loop"}]}, {"$func": "loop"}],
             source={}, dest={})
# LimitRecursionError: Function recursion depth (6) exceeded maximum (5)
```

If CPython's own stack runs out first, you also get a `LimitRecursionError`, with a hint to lower the limit. Limit errors are fatal: neither `on_failure` nor `try` catches them (see below). See [Security-and-Limits](Security-and-Limits).

## Errors: `$raise` and `on_failure`

`{"$raise": message}` (text: `raise expr`) raises `JPermError` with the evaluated message:

```python
engine.apply('def check(n) { if $(&:/n) < 0 { raise "negative age: ${&:/n}" }; return $(&:/n) }\n'
             '/age = check(-1)', source={}, dest={})
# JPermError: negative age: -1
```

`$raise` can be caught by a `try` step ([Operations](Operations)). The `except` block then sees `&:/_error_message` and `&:/_error_type`:

```
def to_int(v) {
    try { return int($(&:/v)) } except { return 0 }
}
/a = to_int("42")      # → 42
/b = to_int("abc")     # → 0
```

A `$def` may also have an `on_failure` block. It works like an `except` around the whole body: when the body raises, `on_failure` runs **instead**, and its outcome is the call's outcome:

- it runs in a fresh call frame derived from the caller (so the caller's [sandbox](Sandboxes) applies), with the same `context` option as the body;
- `&:` holds the parameters plus `&:/_error_type` (the exception class name) and `&:/_error_message`;
- `$return` / `return` inside it gives the function's value; otherwise the value is its frame's `dest`, as for the body. As a step call, its changes to the document are applied like the body's.

```python
engine.apply('def p(v) { return int($(&:/v)) } on_failure { return 0 }\n'
             '/a = p("42")\n/b = p("abc")', source={}, dest={})
# → {"a": 42, "b": 0}

spec = [
    {"/x": 1},
    {"$def": "parse_age", "params": ["v"],
     "body": [{"$return": "${int:&:/v}"}],
     "on_failure": [{"/age_error": "could not parse ${&:/v}: ${&:/_error_type}"}]},
    {"$func": "parse_age", "args": ["abc"]},
]
engine.apply(spec, source={}, dest={})
# → {"x": 1, "age_error": "could not parse abc: ValueError"}
```

**Fatal errors are not caught.** A sandbox denial (`AccessDeniedError`), an exceeded limit (`LimitExceededError` and its subclasses such as `LimitRecursionError`) and an unknown namespace (`NamespaceError`) — the tuple `j_perm.FATAL_ERRORS` — pass through `on_failure` and `try` alike, as does `$exit`. A `try`'s `finally` block still runs. Errors raised by `$raise`, bad values (`ValueError`, …) and missing paths are caught as usual.

```python
engine = EngineBuilder(limits=Limits(run={'max_function_recursion_depth': 5})).build()
engine.apply("def loop() { loop() } on_failure { return 0 }\n/r = loop()", source={}, dest={})
# LimitRecursionError: Function recursion depth (6) exceeded maximum (5)
```

## Functions run with the caller's sandbox

A function body is checked against the [sandbox](Sandboxes) that is active **where it is called**, not where it was defined:

```python
engine = EngineBuilder().add_namespace("secrets").build()
ns = {"secrets": {"key": "K"}}
define = {"$def": "key", "params": [], "body": [{"$return": "${secrets:/key}"}]}

engine.apply([define, {"/k": {"$func": "key"}}], source={}, dest={}, namespaces=ns)
# → {"k": "K"}

engine.apply([define,
              {"$sandbox": {"read": {"deny": ["secrets:"]}}, "do": [{"/k": {"$func": "key"}}]}],
             source={}, dest={}, namespaces=ns)
# AccessDeniedError: sandbox: read secrets:/key is not allowed here
```

A function *defined* inside a sandbox and called outside it runs without that sandbox. Calls themselves can be restricted with the `functions` kind, for example `{"functions": {"deny": ["key"]}}`.

See also: [Operations](Operations) (`try`, `foreach`, `$exit`), [Constructs](Constructs) (`$map`, `$filter`), [Text-Syntax](Text-Syntax).
