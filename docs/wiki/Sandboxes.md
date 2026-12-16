# Sandboxes

A sandbox restricts what a region of a script may do: which paths it may read or write, and which operations, constructs, functions, template languages and namespaces it may use. Sandboxes nest and can only narrow. The host can impose an outermost one that the script cannot lift. A denied access raises `AccessDeniedError` and is never turned into a default value.

- [Three ways to open a sandbox](#three-ways-to-open-a-sandbox)
- [Rule format](#rule-format)
- [`read` and `write`: path rules](#read-and-write-path-rules)
- [Name kinds: `ops`, `constructs`, `functions`, `templates`, `namespaces`](#name-kinds)
- [Semantics](#semantics)
- [Worked example: secrets and user data](#worked-example-secrets-and-user-data)
- [Extensibility: how restrictions work](#extensibility-how-restrictions-work)

All examples on this page use this engine:

```python
from j_perm import EngineBuilder, AccessDeniedError

engine = EngineBuilder().add_namespace("secrets", "sec").build()
SECRETS = {"secrets": {"api_key": "sk-123", "db": {"password": "pw"}}}

def run(spec, source=None, **kw):
    kw.setdefault("namespaces", SECRETS)
    return engine.apply(spec, source=source or {}, dest={}, **kw)
```

## Three ways to open a sandbox

### Step form: `{"$sandbox": rules, "do": [...]}`

The steps in `do` run under the rules. Everything before and after the block is unaffected:

```python
run([{"/a": "${/x}"},
     {"$sandbox": {"read": {"deny": ["secrets:"]}}, "do": [
         {"/b": "${/x}"},
         {"/c": "${secrets:/api_key}"}]}],
    {"x": 1})
# AccessDeniedError: sandbox: read secrets:/api_key is not allowed here

run([{"$sandbox": {"read": {"deny": ["secrets:"]}}, "do": [{"/a": 1}]},
     {"/k": "${secrets:/api_key}"}])
# {'a': 1, 'k': 'sk-123'}
```

### Value form: `{"$sandbox": rules, "value": expr}`

Evaluates one expression under the rules:

```python
run({"/v": {"$sandbox": {"read": {"deny": ["/private"]}}, "value": "${/public}"}},
    {"public": 1, "private": 2})
# {'v': 1}
run({"/v": {"$sandbox": {"read": {"deny": ["/private"]}}, "value": "${/private}"}},
    {"public": 1, "private": 2})
# AccessDeniedError: sandbox: read source:/private is not allowed here
```

The result of the value form is **final**. In *expand* mode it is not evaluated again outside the sandbox, so data it returns cannot reach what the sandbox denied:

```python
run({"/v": {"$sandbox": {"read": {"deny": ["secrets:"]}}, "value": "${/u}"}},
    {"u": "$${secrets:/api_key}"})
# {'v': '${secrets:/api_key}'}
```

### Text syntax

Rules are named arguments, `kind: allow(...)` / `kind: deny(...)`. A block takes a `{ … }` body, and the expression form takes the expression as the last argument:

```python
run('sandbox(read: deny("secrets:/"), ops: deny("loops")) { /x = $(/a) }', {"a": 1})
# {'x': 1}
run('sandbox(read: deny("secrets:/"), ops: deny("loops")) { foreach i in /l { /n[] = $(&:/i) } }',
    {"l": [1]})
# AccessDeniedError: sandbox: ops 'foreach' is not allowed here
run('/x = sandbox(read: deny("/b"), $(/a))', {"a": 1, "b": 2})
# {'x': 1}
```

The rules may also be one computed value, `sandbox($(/rules)) { … }`, or a dict literal, `sandbox(read: {"deny": ["secrets:"]}) { … }`. In both JSON and text, the rules are spec and are evaluated, so they can come from a pointer or a template. Write `name: /x` (with a space) for a named argument: `name:/x` is a namespace pointer.

### Host policy: `apply(..., policy=rules)`

`engine.apply`, `apply_async`, `make_context` and `CompiledSpec.apply` take `policy=`, an outermost sandbox for the whole run. The script cannot lift it: an inner `allow` does not widen it.

```python
run({"/k": "${secrets:/api_key}"}, policy={"read": {"deny": ["secrets:"]}})
# AccessDeniedError: sandbox: read secrets:/api_key is not allowed here

run({"$sandbox": {"read": {"allow": ["secrets:"]}}, "do": [{"/k": "${secrets:/api_key}"}]},
    policy={"read": {"deny": ["secrets:"]}})
# AccessDeniedError: sandbox: read secrets:/api_key is not allowed here
```

## Rule format

A sandbox is a mapping `kind → rule`. A rule is exactly one of:

- `{"allow": [entries]}`: only these are permitted, everything else of this kind is denied.
- `{"deny": [entries]}`: everything except these is permitted.

A single string is accepted in place of a one-element list. Kinds you do not mention are not restricted. An unknown kind or a malformed rule is a `ValueError` when the sandbox is entered:

```python
run({"$sandbox": {"reads": {"deny": []}}, "do": []})
# ValueError: unknown sandbox restriction 'reads' (known: constructs, functions, namespaces,
#             ops, read, templates, write)
```

| Kind | Subject | Entries | Reported by |
|---|---|---|---|
| `read` | `(namespace, path)` of every pointer read | pointers | `${…}`, `$ref`, `copy from`, `foreach in`, JMESPath, … |
| `write` | `(namespace, path)` of every write or delete | pointers | `set`, `copy`, `delete`, `update`, `distinct`, … |
| `ops` | the name of the handler that runs a step (`foreach`, `set`) | names, patterns, groups | the main pipeline, for every step |
| `constructs` | the `$`-key (`$regex_match`) | names, patterns, groups | construct dispatch |
| `functions` | the function name | names, patterns | `$func` calls |
| `templates` | the template prefix (`?` for JMESPath) | names, patterns | `${<prefix> …}` |
| `namespaces` | the name of a namespace the script declares | names, patterns | `op: namespace` |

Plugins add their own kinds. [Plugin-SQL](Plugin-SQL) adds its operations to the `ops` group `io`.

## `read` and `write`: path rules

An entry is a pointer: `/user/token` (a subtree of the default namespace: `source` for `read`, `dest` for `write`), `dest:/out`, or `secrets:` / `secrets:/` (a whole namespace). An entry naming an unknown namespace is accepted and matches nothing.

**`deny` blocks the path, its children and its parents.** Reading a parent would expose the denied child, so `/user` and `/` are denied too. Paths are normalized before matching: `..` is applied and a trailing slice (`[0:1]`) is dropped.

```python
src = {"user": {"name": "Ada", "token": "t0k"}, "items": [1, 2]}
rules = {"read": {"deny": ["/user/token"]}}
# run({"$sandbox": rules, "do": [{"/x": "${<path>}"}]}, src) for each path:
```

| Path | Result |
|---|---|
| `/user/name` | ok |
| `/user/token` | denied |
| `/user/token/x` | denied (child) |
| `/user` | denied (parent) |
| `/` | denied (parent) |
| `/user/name/../token` | denied (normalized to `/user/token`) |
| `/items[0:1]` | ok |

**`allow` permits only the listed subtrees**, and their parents are *not* included. A namespace with no entry in the list is denied **completely**. That includes `args:`, which holds loop variables and function arguments, so list it when the region uses them:

```python
rules = {"read": {"allow": ["/user/name", "dest:/"]}}
```

| Path | Result |
|---|---|
| `/user/name` | ok |
| `/user` | denied |
| `/items` | denied |
| `dest:/x` | ok |
| `temp:/x` | denied (no `temp:` entry) |

```python
eng = EngineBuilder().build()
src = {"public": [1, 2], "token": "t0k"}
loop = {"op": "foreach", "in": "/public", "as": "n", "do": [{"/out[]": "${&:/n}"}]}
eng.apply({"$sandbox": {"read": {"allow": ["/public"]}}, "do": [loop]}, source=src, dest={})
# AccessDeniedError: sandbox: read args:/n is not allowed here
eng.apply({"$sandbox": {"read": {"allow": ["/public", "args:", "dest:"]}}, "do": [loop]},
          source=src, dest={})
# {'out': [1, 2]}
```

`write` rules work the same way for every write and delete, in any writable namespace:

```python
rules = {"write": {"allow": ["/out"]}}
run({"$sandbox": rules, "do": [{"/out/a": 1}]})     # {'out': {'a': 1}}
run({"$sandbox": rules, "do": [{"/other": 1}]})
# AccessDeniedError: sandbox: write dest:/other is not allowed here
run({"$sandbox": rules, "do": [{"temp:/x": 1}]})
# AccessDeniedError: sandbox: write temp:/x is not allowed here
```

In-place updates (`update`, `distinct`, append with `/a[]`) need both read and write access to their target.

**JMESPath reads whole namespaces.** A `${? …}` query ([Plugin-JMESPath](Plugin-JMESPath)) reads every namespace it touches as a whole (`source:/`). Any `read: deny` on a path inside that namespace therefore denies the query, even if the query never looks at that path:

```python
from j_perm_jmespath import JmesPathPlugin

eng = EngineBuilder().use(JmesPathPlugin()).build()
src = {"public": [1, 2], "token": "t0k"}
eng.apply({"$sandbox": {"read": {"deny": ["/token"]}}, "do": [{"/x": "${/public}"}]},
          source=src, dest={})
# {'x': [1, 2]}
eng.apply({"$sandbox": {"read": {"deny": ["/token"]}}, "do": [{"/x": "${?source.public}"}]},
          source=src, dest={})
# AccessDeniedError: sandbox: read source:/ is not allowed here
eng.apply({"$sandbox": {"templates": {"deny": ["?"]}}, "do": [{"/x": "${?source.public}"}]},
          source=src, dest={})
# AccessDeniedError: sandbox: templates '?' is not allowed here
```

## Name kinds

Entries for `ops`, `constructs`, `functions`, `templates` and `namespaces` are names, `fnmatch` patterns (`$str_*`, `fmt_*`, `*`) or group names:

```python
run({"$sandbox": {"ops": {"allow": ["set", "if"]}},
     "do": [{"op": "copy", "from": "/a", "path": "/b"}]}, {"a": 1})
# AccessDeniedError: sandbox: ops 'copy' is not allowed here
run({"$sandbox": {"constructs": {"deny": ["regex", "$str_*"]}},
     "do": [{"/x": {"$str_upper": "a"}}]})
# AccessDeniedError: sandbox: constructs '$str_upper' is not allowed here
run([{"$def": "f", "params": [], "body": [{"$return": 1}]},
     {"$sandbox": {"functions": {"allow": ["fmt_*"]}}, "do": [{"/x": {"$func": "f"}}]}])
# AccessDeniedError: sandbox: functions 'f' is not allowed here
run({"$sandbox": {"namespaces": {"deny": ["*"]}}, "do": [{"op": "namespace", "name": "cache"}]})
# AccessDeniedError: sandbox: namespaces 'cache' is not allowed here
```

Shorthand and text steps are reported under the operation they expand to: `{"/x": 1}` and `/x = 1` are `set`, and `/a <- /b` is `copy`.

### Built-in groups

`ops`:

| Group | Members |
|---|---|
| `loops` | `foreach`, `while` |
| `branches` | `if`, `try` |
| `functions` | `def`, `func`, `return`, `raise` |
| `writes` | `set`, `copy`, `delete`, `update`, `distinct` |
| `codecs` | `serialize`, `deserialize`, `encode`, `decode`, `hash` |
| `flow` | `break`, `continue`, `exit`, `assert` |
| `scopes` | `$literal`, `$sandbox`, `namespace`, `exec` |
| `io` | `sql`, `sql_write` (added by [Plugin-SQL](Plugin-SQL) when installed) |

`constructs` (the same table as `j_perm.CONSTRUCT_GROUPS`, which also selects the constructs an engine installs, see [Engine-and-Builder](Engine-and-Builder#choosing-the-constructs)):

| Group | Members |
|---|---|
| `refs` | `$ref`, `$raw`, `$cast`, `$type` |
| `regex` | `$regex_*` |
| `strings` | `$str_*`, `$concat` |
| `math` | `$add`, `$sub`, `$mul`, `$div`, `$pow`, `$mod`, `$round`, `$abs`, `$floor`, `$ceil`, `$sum`, `$avg`, `$min`, `$max` |
| `logic` | `$and`, `$or`, `$not`, `$if`, `$coalesce`, `$gt`, `$gte`, `$lt`, `$lte`, `$eq`, `$ne`, `$in`, `$exists` |
| `collections` | `$len`, `$keys`, `$values`, `$items`, `$reverse`, `$slice`, `$flatten`, `$sort`, `$unique`, `$map`, `$filter` |
| `eval` | `$expand`, `$eval` |

`$func`, `$literal` and `$sandbox` are in no construct group. Name them directly. Function calls are reported twice: under `constructs` / `ops` as `$func` / `func`, and under `functions` with the function's name. Plugins extend groups with `EngineBuilder.add_restriction_group(kind, group, members)`.

## Semantics

**Nesting only narrows.** Every enclosing sandbox and the host policy apply as well, so an inner `allow` cannot re-open what an outer one denies:

```python
run({"$sandbox": {"read": {"deny": ["/a"]}}, "do": [
    {"$sandbox": {"read": {"allow": ["/"]}}, "do": [{"/x": "${/a}"}]}]}, {"a": 1})
# AccessDeniedError: sandbox: read source:/a is not allowed here
```

**Functions run with the caller's sandbox**, not the one in effect where they were defined:

```python
define = {"$def": "get_key", "params": [], "body": [{"$return": "${secrets:/api_key}"}]}
run([define, {"/x": {"$func": "get_key"}}])
# {'x': 'sk-123'}
run([define, {"$sandbox": {"read": {"deny": ["secrets:"]}}, "do": [{"/x": {"$func": "get_key"}}]}])
# AccessDeniedError: sandbox: read secrets:/api_key is not allowed here
```

A function defined inside a sandbox and called outside it runs unrestricted.

**Denials are never defaults, and cannot be caught.** `$default`, `default`, `ignore_missing`, and `foreach`/`copy`/`exec` fallbacks only cover a *missing* value. `AccessDeniedError` always propagates: neither `op: try` nor a function's `on_failure` catches it, so a script cannot probe what it is denied and carry on. A `try`'s `finally` still runs, and the sandbox is restored when the block is left by the error:

```python
run({"$sandbox": {"read": {"deny": ["secrets:"]}},
     "do": [{"/x": {"$ref": "secrets:/api_key", "$default": "none"}}]})
# AccessDeniedError: sandbox: read secrets:/api_key is not allowed here
run({"op": "try",
     "do": [{"$sandbox": {"read": {"deny": ["secrets:"]}}, "do": [{"/x": "${secrets:/api_key}"}]}],
     "except": [{"/error": "${&:/_error_type}"}]})
# AccessDeniedError: sandbox: read secrets:/api_key is not allowed here
```

`AccessDeniedError` is a `JPermError` and a built-in `PermissionError`, with `.kind` and `.subject` (the subject as shown in the message). It is part of `FATAL_ERRORS`. See [Errors-and-Debugging](Errors-and-Debugging).

**Data read inside a sandbox stays inside.** In *expand* mode, data that looks like spec is evaluated inside the sandbox where it was read, so it cannot reach a denied namespace either.

**Cost.** Without an active sandbox, the checks are a single dictionary lookup. Inside one, each read, write, step and construct is matched against the rules.

**Compilation.** Sandboxes work the same in compiled specs. `policy=` is passed per run: `compiled.apply(..., policy=…)`.

### Async and parallel `foreach`

On an async engine, sandboxes work exactly as above, including in compiled specs and with `apply_async(policy=…)`. In a **parallel** `foreach` ([Async](Async#parallel-foreach)) each branch has its own sandbox stack: a `$sandbox` opened inside one branch restricts only that branch, never its siblings running at the same time. A `$sandbox` around the loop (or `policy=`) applies to every branch.

## Worked example: secrets and user data

A service maps user profiles into an outgoing request. The trusted part of the spec needs an API key from a host namespace. The mapping itself comes from the tenant (stored with their account), and the profile fields come from users. Neither may see the key or touch the trusted part of the result.

```python
from j_perm import EngineBuilder, Limits

engine = (EngineBuilder(data="literal", limits=Limits.strict())
          .add_namespace("secrets")
          .build())

pipeline = """
/request/auth = "Bearer ${secrets:/api_key}"
/request/tenant = $(/tenant)
sandbox(read:  allow("/user", "/mapping", "args:", "dest:/payload"),
        write: allow("/payload"),
        ops:   deny("loops"),
        constructs: deny("eval")) {
    exec /mapping merge
}
"""
mapping = [  # supplied by the tenant
    '/payload/name = $(/user/first) + " " + $(/user/last)',
    '/payload/note = $(/user/bio)',
]
user = {"first": "Ada", "last": "Lovelace", "bio": "${secrets:/api_key}"}   # hostile field

engine.apply(pipeline, source={"tenant": "acme", "user": user, "mapping": mapping},
             dest={}, namespaces={"secrets": {"api_key": "sk-123"}})
# {'request': {'auth': 'Bearer sk-123', 'tenant': 'acme'},
#  'payload': {'name': 'Ada Lovelace', 'note': '${secrets:/api_key}'}}
```

The layers:

- `data="literal"`: the hostile `bio` stays a string. It is copied, not evaluated.
- `read: allow(...)`: the mapping can read the user, its own loop variables (`args:`) and what it writes. It cannot read secrets, the rest of `source`, or `/request`.
- `write: allow("/payload")`: it can only build the payload.
- `constructs: deny("eval")`: it cannot opt back into evaluation with `expand(...)`.
- `ops: deny("loops")` plus `Limits.strict()`: bounded work.

Each attempt by a malicious mapping fails:

| Mapping | Result |
|---|---|
| `/payload/k = $(secrets:/api_key)` | `AccessDeniedError: sandbox: read secrets:/api_key is not allowed here` |
| `/payload/k = $(@:/request/auth)` | `AccessDeniedError: sandbox: read dest:/request/auth is not allowed here` |
| `/request/auth = "x"` | `AccessDeniedError: sandbox: write dest:/request/auth is not allowed here` |
| `/payload/x = expand($(/user/bio))` | `AccessDeniedError: sandbox: constructs '$expand' is not allowed here` |
| `foreach i in /user { /payload/n = 1 }` | `AccessDeniedError: sandbox: ops 'foreach' is not allowed here` |

If the whole spec is untrusted, pass the rules as `policy=` instead, so the script cannot run anything outside them.

## Extensibility: how restrictions work

The engine never hardcodes syntax classes such as "operation" or "construct". Every place that dispatches something reports it with `engine.guard(ctx, kind, subject)`:

- the main pipeline reports each step under `ops` (`Pipeline(guard_kind="ops")`);
- construct dispatch reports each `$`-key under `constructs`;
- the pointer processor reports every access under `read` / `write`;
- `$func` reports under `functions`, template prefixes under `templates`, `op: namespace` under `namespaces`.

A **restriction type** registered for a kind decides whether a sandbox rule permits a subject. The core registers them in `CorePlugin` (`j_perm.sandbox`):

| Class | For | Rule entries |
|---|---|---|
| `Restriction` | base class: `kind`, `compile(rule, engine, ctx) -> permits(subject)`, `describe(subject)` | anything your `compile` accepts |
| `NameRestriction(kind)` | string subjects | names, `fnmatch` patterns, groups (`add_group`) |
| `PathRestriction(kind, write=False)` | `(namespace, path)` subjects | pointers (the semantics above) |

`engine.guard` is free when no sandbox is active. Its `compile` runs once when the sandbox is entered, and `permits` runs per check.

A plugin adds its own kind with `add_restriction` and reports subjects with `engine.guard`:

```python
from urllib.parse import urlparse
from j_perm import EngineBuilder, NameRestriction

def fake_get(url):                    # stands in for a real HTTP client
    return {"url": url, "status": 200}

def http_get(node, ctx):
    url = ctx.engine.process_value(node["$http_get"], ctx)
    ctx.engine.guard(ctx, "hosts", urlparse(url).hostname)     # report the subject
    return fake_get(url)

class HttpPlugin:
    def install(self, b):
        b.add_restriction(NameRestriction("hosts"))
        b.add_restriction_group("hosts", "internal", ["*.corp", "localhost"])
        b.add_construct("$http_get", http_get)
        if b.has_restriction("constructs"):                   # only if the core is installed
            b.add_restriction_group("constructs", "io", ["$http_get"])

engine = EngineBuilder().use(HttpPlugin()).build()
spec = {"/r": {"$http_get": "https://${/host}/status"}}
engine.apply(spec, source={"host": "api.example.com"}, dest={},
             policy={"hosts": {"deny": ["internal"]}})
# {'r': {'url': 'https://api.example.com/status', 'status': 200}}
engine.apply(spec, source={"host": "db.corp"}, dest={}, policy={"hosts": {"deny": ["internal"]}})
# AccessDeniedError: sandbox: hosts 'db.corp' is not allowed here
engine.apply(spec, source={"host": "x"}, dest={}, policy={"constructs": {"deny": ["io"]}})
# AccessDeniedError: sandbox: constructs '$http_get' is not allowed here
```

A custom `Restriction` can use any rule format:

```python
from j_perm import Restriction

class MaxSize(Restriction):
    """Rule: {"max": N} — subjects are sizes."""
    kind = "size"
    def compile(self, rule, engine, ctx):
        limit = int(rule["max"])
        return lambda n: n <= limit
    def describe(self, subject):
        return f"{subject} items"

def take(node, ctx):
    items = ctx.engine.process_value(node["$take"], ctx)
    ctx.engine.guard(ctx, "size", len(items))
    return items

engine = EngineBuilder().add_restriction(MaxSize()).add_construct("$take", take).build()
engine.apply({"$sandbox": {"size": {"max": 3}}, "do": [{"/a": {"$take": [1, 2, 3, 4]}}]},
             source={}, dest={})
# AccessDeniedError: sandbox: size 4 items is not allowed here
```

A plugin's own named pipeline can report its steps under any kind with `Pipeline(guard_kind="…")`. Internal grammar pipelines, like the SQL query pipeline, use `guard_kind=None`: their nodes are syntax, not abilities, while the values they read still pass the `read` rules. More in [Extending](Extending).
