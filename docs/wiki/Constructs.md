# Constructs

A *construct* is a value expression: a dict with a `$`-key, such as `{"$ref": "/user/name"}` or `{"$add": [1, 2]}`, that is replaced by the value it computes wherever a value is expected (an operation's `value`, `cond`, `path` …, or the value of a shorthand assignment). This page lists every construct the core installs, grouped by purpose, with its forms, an example and the [text-syntax](Text-Syntax) equivalent. Steps (`set`, `foreach` …) are on the [Operations](Operations) page.

**Contents**

- [Conventions](#conventions)
- [References and evaluation](#references-and-evaluation) — [`$ref`](#ref) · [`$eval`](#eval) · [`$expand`](#expand) · [`$raw`](#raw) · [`$literal`](#literal) · [`$sandbox`](#sandbox) · [`$func`](#func)
- [Logic](#logic) — [`$and`](#and) · [`$or`](#or) · [`$not`](#not) · [`$if`](#if) · [`$coalesce`](#coalesce)
- [Comparison](#comparison) — [`$eq` `$ne` `$gt` `$gte` `$lt` `$lte`](#eq-ne-gt-gte-lt-lte) · [`$in`](#in) · [`$exists`](#exists)
- [Math](#math) — [`$add`](#add) · [`$sub`](#sub) · [`$mul`](#mul) · [`$div`](#div) · [`$pow`](#pow) · [`$mod`](#mod) · [`$round`](#round) · [`$abs` `$floor` `$ceil`](#abs-floor-ceil) · [`$sum` `$avg`](#sum-avg) · [`$min` `$max`](#min-max)
- [Strings](#strings) — [`$str_split`](#str_split) · [`$str_join`](#str_join) · [`$str_slice`](#str_slice) · [`$str_upper` `$str_lower`](#str_upper-str_lower) · [`$str_strip` `$str_lstrip` `$str_rstrip`](#str_strip-str_lstrip-str_rstrip) · [`$str_replace`](#str_replace) · [`$str_contains` `$str_startswith` `$str_endswith`](#str_contains-str_startswith-str_endswith) · [`$concat`](#concat)
- [Regular expressions](#regular-expressions) — [`$regex_match`](#regex_match) · [`$regex_search`](#regex_search) · [`$regex_findall`](#regex_findall) · [`$regex_replace`](#regex_replace) · [`$regex_groups`](#regex_groups)
- [Collections](#collections) — [`$len`](#len) · [`$keys` `$values` `$items`](#keys-values-items) · [`$reverse`](#reverse) · [`$slice`](#slice) · [`$flatten`](#flatten) · [`$type`](#type) · [`$sort`](#sort) · [`$unique`](#unique) · [`$map`](#map) · [`$filter`](#filter)
- [Casting](#casting) — [`$cast`](#cast)

## Conventions

Every example evaluates one expression by assigning it to `/r`:

```python
from j_perm import build_default_engine, EngineBuilder, Limits

engine = build_default_engine()

engine.apply({"/r": {"$add": [1, 2]}}, source={}, dest={})
# → {'r': 3}
engine.apply("/r = 1 + 2", source={}, dest={})          # the same in text syntax
# → {'r': 3}
```

Results are shown as Python values. General rules:

- **Arguments are evaluated.** Every argument of a construct goes through the value pipeline first, so arguments may be other constructs, `${…}` [templates](Templates) or pointers read with `$ref`. Constructs nest freely.
- **Option dicts are checked.** Constructs that take an options dict (`{"$sort": {"array": …, "key": …}}`) reject unknown keys: `{"$sort": {"by": "/x"}}` raises `ValueError` naming the allowed keys.
- **Expression or options?** A dict that contains a `$`-key, passed where an options dict is expected, is an *expression* and is used as the construct's main argument: `{"$sort": {"$ref": "/xs"}}` means `{"$sort": {"array": {"$ref": "/xs"}}}`. This works for the constructs whose main argument is `array` or `value` (`$sort`, `$unique`, `$min`, `$max`, `$flatten`, `$slice`, `$str_join`, `$round`); for the others (`$str_split`, `$regex_match` …) it is an error.
- **The `$raw: true` flag.** Adding `"$raw": true` next to any construct returns its result as-is, without evaluating it further (see [`$raw`](#raw) and [Evaluation Modes](Evaluation-Modes)).
- **Unknown names are errors.** A dict in a spec with a `$name` key but no installed construct raises [`UnknownConstructError`](Errors-and-Debugging#unknownconstructerror-an-unknown-name-in-a-value). Wrap plain data in `$raw`: `{"$raw": {"$oid": "abc"}}`. Data the spec reads is not checked.
- **Unknown keys are errors.** A construct accepts only its own companion keys: `$ref` takes `$default`, `$if` takes `$then` / `$else`, `$eval` takes `$select`, `$func` takes `args`, `$sandbox` takes `value`, and all of them take the `$raw` flag. Anything else next to the construct in a spec (`{"$ref": "/a", "$defualt": 1}`) raises `ValueError` naming the allowed keys (`j_perm.core_plugin.CORE_CONSTRUCT_KEYS`).
- **Limits.** Constructs that can produce huge results are capped by fields of `Limits` (named in each entry); exceeding one raises a `LimitExceededError` subclass. See [Security and Limits](Security-and-Limits).
- **Groups.** The constructs are grouped as `refs`, `eval`, `logic`, `math`, `strings`, `regex` and `collections` (`j_perm.CONSTRUCT_GROUPS`). The same names choose which built-ins an engine installs (`EngineBuilder(core=CorePlugin(constructs=["refs", "logic"]))`, see [Engine-and-Builder](Engine-and-Builder#choosing-the-constructs)) and allow or deny constructs in [Sandboxes](Sandboxes).

In text syntax, operators (`+`, `==`, `and`, `??`, `? :` …) and function calls (`len(x)`, `split(s, ",")`) compile to these constructs; a call to an unknown name is a call of a user [function](Functions).

---

## References and evaluation

<a id="ref"></a>
### `$ref`

Read the value at a pointer (deep-copied).

| Key | Required | Meaning |
|---|---|---|
| `$ref` | yes | pointer; may itself contain `${…}` templates; any [namespace](Pointers-and-Namespaces) and slices (`/xs[1:]`) |
| `$default` | no | value (evaluated) returned when the pointer does not resolve; without it a missing path raises `PathNotFoundError` |

A denied read or an unknown namespace is never replaced by `$default`. In the default *expand* [evaluation mode](Evaluation-Modes) a value read this way that itself looks like spec (`"Hi ${/name}"`) is evaluated too; add `"$raw": true` to prevent that.

```python
src = {"user": {"name": "Ann", "greeting": "Hi ${/user/name}"}, "field": "name"}
engine.apply({"/a": {"$ref": "/user/${/field}"},
              "/b": {"$ref": "/user/age", "$default": 18},
              "/c": {"$ref": "/user/greeting"},
              "/d": {"$ref": "/user/greeting", "$raw": True}}, source=src, dest={})
# → {'a': 'Ann', 'b': 18, 'c': 'Hi Ann', 'd': 'Hi ${/user/name}'}
engine.apply('/b = $(/user/age ?? 18)\n/d = $(/user/greeting) raw\n/e = ref("/user/" + $(/field))', source=src, dest={})
# → {'b': 18, 'd': 'Hi ${/user/name}', 'e': 'Ann'}
```

Text: `$(/p)`, `$(/p ?? default)`, `$(/p) raw`; `ref(expr, default: expr)` for a computed pointer. (A bare `/p` in a text expression is a string, not a read.)

<a id="eval"></a>
### `$eval`

Run steps on a fresh, empty `dest` and use the result as a value.

| Key | Required | Meaning |
|---|---|---|
| `$eval` | yes | a spec (steps, shorthand dicts, text) |
| `$select` | no | pointer into the result to return instead of the whole result |

The steps read the same `source` and arguments as the surrounding spec.

```python
engine.apply({"/r": {"$eval": [{"/a": 1}, {"/b": {"$add": [{"$ref": "@:/a"}, 1]}}], "$select": "/b"}},
             source={}, dest={})
# → {'r': 2}
engine.apply("/r = eval { /a = 1; /b = $(@:/a) + 1 }", source={}, dest={})
# → {'r': {'a': 1, 'b': 2}}
```

Text: `eval { … }`, `eval { … } select /p`.

<a id="expand"></a>
### `$expand`

Evaluate a value, then evaluate the *result* again as spec, until it stops changing (at most `Limits(run={"value_max_depth": …})` rounds, else `LimitRecursionError`). This is how a template stored in data is rendered in [literal mode](Evaluation-Modes), where data is otherwise never interpreted. Use it only on trusted data.

```python
lit = EngineBuilder(data="literal").build()
src = {"tmpl": "Hello ${/name}", "name": "Ann"}
lit.apply({"/a": {"$ref": "/tmpl"}, "/b": {"$expand": {"$ref": "/tmpl"}}}, source=src, dest={})
# → {'a': 'Hello ${/name}', 'b': 'Hello Ann'}
lit.apply("/b = expand($(/tmpl))", source=src, dest={})
# → {'b': 'Hello Ann'}
```

Text: `expand(expr)`.

<a id="raw"></a>
### `$raw`

`{"$raw": value}` returns `value` exactly as written — no templates, no constructs. Use it to put something that looks like spec into the result. As a flag, `"$raw": true` next to another construct returns that construct's result without further evaluation.

```python
engine.apply({"/a": {"$raw": {"$ref": "/x"}}, "/b": {"$raw": "${not a template}"}, "/c": {"$raw": "/not/a/pointer"}},
             source={}, dest={})
# → {'a': {'$ref': '/x'}, 'b': '${not a template}', 'c': '/not/a/pointer'}
engine.apply('/b = raw("${not a template}")', source={}, dest={})
# → {'b': '${not a template}'}
```

The value stays as it is everywhere: inside dicts and lists, and as an argument of other constructs (`{"$if": …, "$then": {"$raw": "${x}"}}` and `{"$concat": [{"$raw": "${x}"}, "!"]}` keep the `${x}`). See [Final values](Evaluation-Modes#final-values).

**`$raw` or `$literal`?** `$raw` does not evaluate the *spec* it wraps; [`$literal`](#literal) evaluates it, but not the *data* it reads. With `/tmpl` = `"Hi ${/name}"`:

| Value | Result |
|---|---|
| `{"$ref": "/tmpl"}` | `"Hi Ann"` |
| `{"$literal": {"$ref": "/tmpl"}}` | `"Hi ${/name}"` |
| `{"$raw": {"$ref": "/tmpl"}}` | `{"$ref": "/tmpl"}` |

The flag `"$raw": true` keeps only the result of its own construct; the arguments are still evaluated as usual. To read data verbatim throughout an expression, use `$literal`.

Text: `raw(expr)` (the expression as JSON, not evaluated); the flag is `$(/p) raw`.

<a id="literal"></a>
### `$literal`

`{"$literal": expr}` evaluates `expr` in *literal* (one-pass) mode: values read from data inside it are used verbatim, and the result is final — it is not evaluated again. The step form `{"$literal": [steps]}` is on the [Operations](Operations#literal) page; see [Evaluation Modes](Evaluation-Modes).

```python
src = {"tmpl": "Hi ${/name}", "name": "Ann"}
engine.apply({"/a": {"$ref": "/tmpl"}, "/b": {"$literal": {"$ref": "/tmpl"}}}, source=src, dest={})
# → {'a': 'Hi Ann', 'b': 'Hi ${/name}'}
engine.apply("/b = literal($(/tmpl))", source=src, dest={})
# → {'b': 'Hi ${/name}'}
```

Text: `literal(expr)`.

<a id="sandbox"></a>
### `$sandbox`

`{"$sandbox": rules, "value": expr}` evaluates `expr` under the restrictions `rules` (same format as the [`$sandbox` step](Operations#sandbox)); a denied access raises `AccessDeniedError`. The result is final, so data it returns is not evaluated again outside the sandbox. See [Sandboxes](Sandboxes).

```python
src = {"user": {"name": "Ann"}, "secret": "s3cr3t"}
engine.apply({"/r": {"$sandbox": {"read": {"deny": ["/secret"]}}, "value": {"$ref": "/user/name"}}},
             source=src, dest={})
# → {'r': 'Ann'}
engine.apply('/r = sandbox(read: deny("/secret"), $(/secret))', source=src, dest={})
# → raises AccessDeniedError
```

Text: `sandbox(kind: allow(…) | deny(…), …, expr)` — the last positional argument is the value.

<a id="func"></a>
### `$func`

`{"$func": name, "args": [expr, …]}` in value position calls a function defined with [`$def`](Operations#def--func) and returns its result. Arguments are evaluated first. (The same dict used as a step is a procedure call whose value is discarded.) See [Functions](Functions).

```python
engine.apply([{"$def": "full", "params": ["u"], "body": [{"$return": "${&:/u/first} ${&:/u/last}"}]},
              {"/r": {"$func": "full", "args": [{"$ref": "/user"}]}}],
             source={"user": {"first": "Ann", "last": "Lee"}}, dest={})
# → {'r': 'Ann Lee'}
engine.apply('def full(u) { return "${&:/u/first} ${&:/u/last}" }\n/r = full($(/user))',
             source={"user": {"first": "Ann", "last": "Lee"}}, dest={})
# → {'r': 'Ann Lee'}
```

Text: `name(arg, …)`.

---

## Logic

`$and`, `$or` and `$if` are **lazy**: operands that are not needed are not evaluated (so they cannot fail). The `cond` of an `if` / `while` and the `$if` condition use Python truthiness: `null`, `false`, `0`, `""`, `[]` and `{}` are false.

<a id="and"></a>
### `$and`

`{"$and": [a, b, …]}` — evaluate left to right; return the first falsy value, or the last value if all are truthy.

```python
engine.apply({"/r": {"$and": [{"$gt": [{"$ref": "/age"}, 18]}, {"$ref": "/verified"}]}},
             source={"age": 30, "verified": True}, dest={})
# → {'r': True}
engine.apply('/r = $(/age) > 18 and $(/verified)', source={"age": 30, "verified": True}, dest={})
# → {'r': True}
```

Text: `a and b`.

<a id="or"></a>
### `$or`

`{"$or": [a, b, …]}` — return the first truthy value, or the last value if none is truthy.

```python
engine.apply({"/r": {"$or": [{"$ref": "/nick"}, {"$ref": "/name"}]}}, source={"nick": "", "name": "Ann"}, dest={})
# → {'r': 'Ann'}
engine.apply("/r = $(/nick) or $(/name)", source={"nick": "", "name": "Ann"}, dest={})
# → {'r': 'Ann'}
```

Text: `a or b`. For "use a fallback only when the value is missing / null" use [`$coalesce`](#coalesce) (`??`) instead — `or` also replaces `0`, `""` and `false`.

<a id="not"></a>
### `$not`

`{"$not": value}` — `true` if `value` is falsy, else `false`.

```python
engine.apply({"/r": {"$not": {"$ref": "/items"}}}, source={"items": []}, dest={})
# → {'r': True}
engine.apply("/r = not $(/items)", source={"items": []}, dest={})
# → {'r': True}
```

Text: `not a`.

<a id="if"></a>
### `$if`

`{"$if": cond, "$then": a, "$else": b}` — `a` if `cond` is truthy, otherwise `b` (`null` when `$else` is omitted). Only the chosen branch is evaluated. For branching between *steps* use the [`if` operation](Operations#if).

```python
engine.apply({"/r": {"$if": {"$gte": [{"$ref": "/age"}, 18]}, "$then": "adult", "$else": "minor"}},
             source={"age": 15}, dest={})
# → {'r': 'minor'}
engine.apply('/r = $(/age) >= 18 ? "adult" : "minor"', source={"age": 15}, dest={})
# → {'r': 'minor'}
```

Text: `cond ? a : b` (nests to the right: `a ? b : c ? d : e`).

<a id="coalesce"></a>
### `$coalesce`

`{"$coalesce": [a, b, …]}` — the first value that is not `null`; `null` if all are. Only `null` falls through: `0`, `""`, `false` and `[]` are kept. Evaluation stops at the first non-null value.

In JSON a `$ref` to a missing path still raises — give it `"$default": null` to make "missing" count as null. The text operator does this for you: on the left of `??`, `$(/p)` reads a missing path as `null`.

```python
src = {"nick": None, "count": 0}
engine.apply({"/a": {"$coalesce": [{"$ref": "/nick"}, "anonymous"]},
              "/b": {"$coalesce": [{"$ref": "/count"}, 5]},
              "/c": {"$coalesce": [{"$ref": "/missing", "$default": None}, "fallback"]}},
             source=src, dest={})
# → {'a': 'anonymous', 'b': 0, 'c': 'fallback'}
engine.apply('/a = $(/nick) ?? "anonymous"\n/b = $(/count) ?? 5\n/c = $(/missing) ?? $(/nick) ?? "fallback"\n/d = 0 ?? 5',
             source=src, dest={})
# → {'a': 'anonymous', 'b': 0, 'c': 'fallback', 'd': 0}
```

Text: `a ?? b ?? c` (one flat `$coalesce`). Inside a read, `$(/p ?? x)` is the [`$ref` default](#ref) instead.

---

## Comparison

<a id="eq-ne-gt-gte-lt-lte"></a>
### `$eq` `$ne` `$gt` `$gte` `$lt` `$lte`

`{"$eq": [a, b]}` and friends — compare exactly two values with Python semantics (`==`, `!=`, `>`, `>=`, `<`, `<=`). Lists and dicts compare by value; ordering values of different types (`"a" > 1`) raises `TypeError`.

| Construct | Text |
|---|---|
| `{"$eq": [a, b]}` | `a == b` |
| `{"$ne": [a, b]}` | `a != b` |
| `{"$gt": [a, b]}` | `a > b` |
| `{"$gte": [a, b]}` | `a >= b` |
| `{"$lt": [a, b]}` | `a < b` |
| `{"$lte": [a, b]}` | `a <= b` |

```python
src = {"age": 30, "tags": ["a", "b"]}
engine.apply({"/adult": {"$gte": [{"$ref": "/age"}, 18]},
              "/same": {"$eq": [{"$ref": "/tags"}, ["a", "b"]]},
              "/young": {"$lt": [{"$ref": "/age"}, 18]}}, source=src, dest={})
# → {'adult': True, 'same': True, 'young': False}
engine.apply('/adult = $(/age) >= 18\n/same = $(/tags) == ["a", "b"]\n/young = $(/age) < 18', source=src, dest={})
# → {'adult': True, 'same': True, 'young': False}
```

<a id="in"></a>
### `$in`

`{"$in": [value, container]}` — membership: substring for strings, element for lists, key for dicts.

```python
src = {"role": "admin", "roles": ["admin", "dev"], "limits": {"cpu": 2}}
engine.apply({"/a": {"$in": [{"$ref": "/role"}, {"$ref": "/roles"}]},
              "/b": {"$in": ["cpu", {"$ref": "/limits"}]},
              "/c": {"$in": ["min", "admin"]}}, source=src, dest={})
# → {'a': True, 'b': True, 'c': True}
engine.apply('/a = $(/role) in $(/roles)\n/b = "gpu" in $(/limits)', source=src, dest={})
# → {'a': True, 'b': False}
```

Text: `value in container`.

<a id="exists"></a>
### `$exists`

`{"$exists": pointer}` — `true` if the pointer resolves (even to `null` or another falsy value). The pointer may contain templates and use any namespace.

```python
src = {"user": {"name": "Ann", "nick": None}}
engine.apply({"/a": {"$exists": "/user/nick"}, "/b": {"$exists": "/user/age"}, "/c": {"$exists": "@:/a"}},
             source=src, dest={})
# → {'a': True, 'b': False, 'c': True}
engine.apply("/a = exists /user/nick\n/b = not exists /user/age", source=src, dest={})
# → {'a': True, 'b': True}
engine.apply('/c = {"$exists": "/user/" + $(/field)}', source={**src, "field": "name"}, dest={})
# → {'c': True}
```

Text: `exists /pointer` takes a literal pointer only; for a computed pointer write the JSON construct inside the text expression, as in the last example.

---

## Math

The binary operators take a **list** of operands and fold it left to right (`{"$sub": [10, 3, 2]}` is `(10 - 3) - 2`); a single operand is returned unchanged. Operands must support the Python operator (`1 + "x"` raises `TypeError`).

<a id="add"></a>
### `$add`

Sum numbers, or concatenate strings or lists.

Limits: `add_max_number_result` (absolute value of a numeric result), `add_max_string_result` (string length), `list_max_items` (list length).

```python
engine.apply({"/n": {"$add": [1, 2, 3]}, "/s": {"$add": ["a", "b"]}, "/l": {"$add": [[1], [2, 3]]}},
             source={}, dest={})
# → {'n': 6, 's': 'ab', 'l': [1, 2, 3]}
engine.apply('/n = 1 + 2 + 3\n/s = "a" + "b"\n/l = [1] + [2, 3]', source={}, dest={})
# → {'n': 6, 's': 'ab', 'l': [1, 2, 3]}
```

Text: `a + b`. To join values of mixed types into a string use [`$concat`](#concat).

<a id="sub"></a>
### `$sub`

Subtract. Limit: `sub_max_number_result`.

```python
engine.apply({"/r": {"$sub": [{"$ref": "/total"}, {"$ref": "/discount"}, 1]}},
             source={"total": 100, "discount": 15}, dest={})
# → {'r': 84}
engine.apply("/r = $(/total) - $(/discount) - 1\n/neg = -$(/total)", source={"total": 100, "discount": 15}, dest={})
# → {'r': 84, 'neg': -100}
```

Text: `a - b`; unary `-x` (a non-literal operand compiles to `{"$sub": [0, x]}`).

<a id="mul"></a>
### `$mul`

Multiply numbers, or repeat a string / list by a number.

Limits: `mul_max_operand` (each numeric operand), `mul_max_string_result` (repeated string length), `list_max_items` (repeated list length).

```python
engine.apply({"/n": {"$mul": [{"$ref": "/price"}, {"$ref": "/qty"}]}, "/s": {"$mul": ["ab", 3]}},
             source={"price": 2.5, "qty": 4}, dest={})
# → {'n': 10.0, 's': 'ababab'}
engine.apply('/n = $(/price) * $(/qty)\n/l = [0] * 3', source={"price": 2.5, "qty": 4}, dest={})
# → {'n': 10.0, 'l': [0, 0, 0]}
```

Text: `a * b`.

<a id="div"></a>
### `$div`

True division (always a float for numbers). Division by zero raises `ZeroDivisionError`.

```python
engine.apply({"/r": {"$div": [100, 2, 5]}}, source={}, dest={})
# → {'r': 10.0}
engine.apply("/r = 7 / 2", source={}, dest={})
# → {'r': 3.5}
```

Text: `a / b`.

<a id="pow"></a>
### `$pow`

Exponentiation, folded left to right: `{"$pow": [2, 3, 2]}` is `(2 ** 3) ** 2`. A negative base with a fractional exponent raises `ValueError`.

Limits: `pow_max_base`, `pow_max_exponent`, and `pow_max_result` (checked *before* computing, so no huge number is ever built).

```python
engine.apply({"/r": {"$pow": [2, 3, 2]}}, source={}, dest={})
# → {'r': 64}
engine.apply("/r = 2 ** 10\n/s = 2 ** 3 ** 2", source={}, dest={})
# → {'r': 1024, 's': 512}
engine.apply("/r = 10 ** 20", source={}, dest={})
# → raises LimitValueError
```

Text: `a ** b` — **right**-associative, as in Python (`2 ** 3 ** 2` is `2 ** 9`), unlike the left fold of the JSON list.

<a id="mod"></a>
### `$mod`

Remainder (Python `%`, the sign follows the divisor).

```python
engine.apply({"/r": {"$mod": [100, 7, 3]}}, source={}, dest={})
# → {'r': 2}
engine.apply("/r = 7 % 3\n/s = -7 % 3", source={}, dest={})
# → {'r': 1, 's': 2}
```

Text: `a % b`.

<a id="round"></a>
### `$round`

Round a number. Forms: `{"$round": number}` (to an integer) or an options dict:

| Key | Required | Meaning | Default |
|---|---|---|---|
| `value` | yes | the number | — |
| `ndigits` | no | decimal places; negative rounds to tens, hundreds … | `null` (integer) |
| `mode` | no | `"round"` (Python `round`, half to even), `"ceil"`, `"floor"` | `"round"` |

```python
engine.apply({"/a": {"$round": 2.5}, "/b": {"$round": {"value": 3.14159, "ndigits": 2}},
              "/c": {"$round": {"value": 3.141, "ndigits": 2, "mode": "ceil"}},
              "/d": {"$round": {"value": 1234, "ndigits": -2}}}, source={}, dest={})
# → {'a': 2, 'b': 3.14, 'c': 3.15, 'd': 1200}
engine.apply('/b = round(3.14159, 2)\n/c = round(3.141, 2, mode: "ceil")', source={}, dest={})
# → {'b': 3.14, 'c': 3.15}
```

Text: `round(x)`, `round(x, ndigits)`, `round(x, ndigits, mode: "ceil")`.

<a id="abs-floor-ceil"></a>
### `$abs` `$floor` `$ceil`

`{"$abs": n}` absolute value, `{"$floor": n}` largest integer ≤ n, `{"$ceil": n}` smallest integer ≥ n. The argument must be a number (`ValueError` otherwise).

```python
engine.apply({"/a": {"$abs": -5}, "/f": {"$floor": -1.2}, "/c": {"$ceil": 1.2}}, source={}, dest={})
# → {'a': 5, 'f': -2, 'c': 2}
engine.apply("/a = abs(-5)\n/f = floor(-1.2)\n/c = ceil(1.2)", source={}, dest={})
# → {'a': 5, 'f': -2, 'c': 2}
```

Text: `abs(x)`, `floor(x)`, `ceil(x)`.

<a id="sum-avg"></a>
### `$sum` `$avg`

`{"$sum": list}` adds a list of numbers (`0` for `[]`); `{"$avg": list}` is their mean (the list must not be empty). Booleans and non-numbers raise `ValueError`.

```python
engine.apply({"/s": {"$sum": {"$ref": "/xs"}}, "/a": {"$avg": {"$ref": "/xs"}}}, source={"xs": [2, 4, 9]}, dest={})
# → {'s': 15, 'a': 5.0}
engine.apply("/s = sum($(/xs))\n/a = avg($(/xs))", source={"xs": [2, 4, 9]}, dest={})
# → {'s': 15, 'a': 5.0}
```

Text: `sum(list)`, `avg(list)`.

<a id="min-max"></a>
### `$min` `$max`

Smallest / largest element of a non-empty list. Forms: `{"$min": list}` or `{"$min": {"array": list, "key": pointer}}`, where `key` is a pointer inside each element to compare by (the whole element is returned).

```python
src = {"people": [{"name": "Ann", "age": 31}, {"name": "Bob", "age": 17}]}
engine.apply({"/lo": {"$min": [3, 1, 2]}, "/oldest": {"$max": {"array": {"$ref": "/people"}, "key": "/age"}}},
             source=src, dest={})
# → {'lo': 1, 'oldest': {'name': 'Ann', 'age': 31}}
engine.apply('/lo = min([3, 1, 2])\n/youngest = min($(/people), key: "/age")', source=src, dest={})
# → {'lo': 1, 'youngest': {'name': 'Bob', 'age': 17}}
```

Text: `min(list)`, `max(list, key: "/ptr")`.

---

## Strings

String constructs check their input: a non-string `string` raises `ValueError`. Those with several arguments take an options dict.

<a id="str_split"></a>
### `$str_split`

| Key | Required | Meaning | Default |
|---|---|---|---|
| `string` | yes | the text | — |
| `delimiter` | no | separator | `" "` |
| `maxsplit` | no | maximum number of splits (`-1`: all) | `-1` |

Limit: `str_max_split_results` (number of parts).

```python
engine.apply({"/a": {"$str_split": {"string": "a,b,c", "delimiter": ","}},
              "/b": {"$str_split": {"string": "k:v:w", "delimiter": ":", "maxsplit": 1}}}, source={}, dest={})
# → {'a': ['a', 'b', 'c'], 'b': ['k', 'v:w']}
engine.apply('/a = split("a,b,c", ",")\n/b = split("k:v:w", ":", maxsplit: 1)', source={}, dest={})
# → {'a': ['a', 'b', 'c'], 'b': ['k', 'v:w']}
```

Text: `split(string, delimiter)`, `split(string, delimiter, maxsplit: n)`.

<a id="str_join"></a>
### `$str_join`

`{"$str_join": {"array": list, "separator": str}}` — join the elements; non-strings are rendered as in a `${…}` template (numbers as text; `None` / booleans / lists / dicts per the engine's [`text_values` / `text_containers`](Templates#text-of-none-true-false-lists-and-dicts)). Default separator `""`. Limit: `str_max_join_result` (result length).

```python
engine.apply({"/r": {"$str_join": {"array": ["a", 1, True], "separator": "-"}}}, source={}, dest={})
# → {'r': 'a-1-true'}
engine.apply('/r = join($(/tags), ", ")', source={"tags": ["x", "y"]}, dest={})
# → {'r': 'x, y'}
```

Text: `join(list, separator)`.

<a id="str_slice"></a>
### `$str_slice`

`{"$str_slice": {"string": s, "start": i, "end": j}}` — substring, Python slice semantics (negative indices count from the end; both bounds optional).

```python
engine.apply({"/a": {"$str_slice": {"string": "hello", "start": 1, "end": 4}},
              "/b": {"$str_slice": {"string": "hello", "start": -3}}}, source={}, dest={})
# → {'a': 'ell', 'b': 'llo'}
engine.apply('/a = slice("hello", 1, 4)\n/b = slice("hello", -3)', source={}, dest={})
# → {'a': 'ell', 'b': 'llo'}
```

Text: `slice(string, start, end)` compiles to [`$slice`](#slice), which accepts strings too and gives the same result.

<a id="str_upper-str_lower"></a>
### `$str_upper` `$str_lower`

`{"$str_upper": s}` / `{"$str_lower": s}` — change case.

```python
engine.apply({"/u": {"$str_upper": {"$ref": "/name"}}, "/l": {"$str_lower": "MiXeD"}}, source={"name": "ann"}, dest={})
# → {'u': 'ANN', 'l': 'mixed'}
engine.apply('/u = upper($(/name))\n/l = lower("MiXeD")', source={"name": "ann"}, dest={})
# → {'u': 'ANN', 'l': 'mixed'}
```

Text: `upper(s)`, `lower(s)`.

<a id="str_strip-str_lstrip-str_rstrip"></a>
### `$str_strip` `$str_lstrip` `$str_rstrip`

Remove characters from both ends / the start / the end. Forms: `{"$str_strip": s}` (whitespace) or `{"$str_strip": {"string": s, "chars": "…"}}` (any of the given characters).

```python
engine.apply({"/a": {"$str_strip": "  hi  "}, "/b": {"$str_lstrip": "  hi  "},
              "/c": {"$str_rstrip": {"string": "file.txt~~", "chars": "~"}},
              "/d": {"$str_strip": {"string": "**hi**", "chars": "*"}}}, source={}, dest={})
# → {'a': 'hi', 'b': 'hi  ', 'c': 'file.txt', 'd': 'hi'}
engine.apply('/a = strip("  hi  ")\n/c = rstrip("file.txt~~", "~")', source={}, dest={})
# → {'a': 'hi', 'c': 'file.txt'}
```

Text: `strip(s)`, `strip(s, chars)`, `lstrip(…)`, `rstrip(…)`.

<a id="str_replace"></a>
### `$str_replace`

| Key | Required | Meaning | Default |
|---|---|---|---|
| `string` | yes | the text | — |
| `old` | yes | substring to replace | — |
| `new` | yes | replacement | — |
| `count` | no | maximum replacements (`-1`: all) | `-1` |

Limit: `str_max_replace_result` (result length, checked before replacing).

```python
engine.apply({"/a": {"$str_replace": {"string": "a-b-c", "old": "-", "new": "+"}},
              "/b": {"$str_replace": {"string": "aaa", "old": "a", "new": "b", "count": 2}}}, source={}, dest={})
# → {'a': 'a+b+c', 'b': 'bba'}
engine.apply('/b = replace("aaa", "a", "b", count: 2)', source={}, dest={})
# → {'b': 'bba'}
```

Text: `replace(string, old, new)`, `replace(…, count: n)`.

<a id="str_contains-str_startswith-str_endswith"></a>
### `$str_contains` `$str_startswith` `$str_endswith`

Substring tests: `{"$str_contains": {"string": s, "substring": x}}`, `{"$str_startswith": {"string": s, "prefix": x}}`, `{"$str_endswith": {"string": s, "suffix": x}}`.

```python
engine.apply({"/a": {"$str_contains": {"string": "hello", "substring": "ell"}},
              "/b": {"$str_startswith": {"string": "hello", "prefix": "he"}},
              "/c": {"$str_endswith": {"string": "hello", "suffix": "x"}}}, source={}, dest={})
# → {'a': True, 'b': True, 'c': False}
engine.apply('/a = contains("hello", "ell")\n/b = startswith("hello", "he")\n/c = endswith("hello", "x")',
             source={}, dest={})
# → {'a': True, 'b': True, 'c': False}
```

Text: `contains(s, x)`, `startswith(s, x)`, `endswith(s, x)`. (The `in` operator — [`$in`](#in) — is the same test for strings.)

<a id="concat"></a>
### `$concat`

`{"$concat": [part, …]}` — join the parts into one string; strings are used as-is, other values are rendered as in a `${…}` template (by default `None`, `True`, numbers as text, lists / dicts as Python writes them; see [`text_values`](Templates#text-of-none-true-false-lists-and-dicts)). Limit: `str_max_join_result`.

```python
engine.apply({"/r": {"$concat": ["id-", {"$ref": "/id"}, "-", None, "-", ["a"]]}}, source={"id": 42}, dest={})
# → {'r': 'id-42-null-["a"]'}
engine.apply('/r = concat("id-", $(/id))\n/t = "id-${/id}"', source={"id": 42}, dest={})
# → {'r': 'id-42', 't': 'id-42'}
```

Text: `concat(a, b, …)`.

---

## Regular expressions

The regex constructs use the [`regex`](https://pypi.org/project/regex/) module with a timeout, and take an options dict with `pattern`, `string` and an optional integer `flags` (Python `re` flag values: `IGNORECASE` = 2, `MULTILINE` = 8, `DOTALL` = 16 …).

Limits: `regex_timeout` (seconds per operation, `LimitTimeoutError`), `regex_allowed_flags` (bitmask of permitted flags; `None` = `IGNORECASE | MULTILINE | DOTALL | VERBOSE | ASCII`, `-1` = all; `Limits.strict()` allows only `IGNORECASE | MULTILINE`), `regex_max_matches` (`$regex_findall`), `str_max_replace_result` (`$regex_replace`).

In text syntax a backslash before a character other than `n t r " \` is kept, so `"\d+"` is the pattern `\d+` (in the Python strings below, `r'…'` keeps the backslashes for the text parser).

<a id="regex_match"></a>
### `$regex_match`

`true` if the **whole** string matches the pattern.

```python
engine.apply({"/a": {"$regex_match": {"pattern": "\\d+", "string": "123"}},
              "/b": {"$regex_match": {"pattern": "\\d+", "string": "123abc"}},
              "/c": {"$regex_match": {"pattern": "hello", "string": "HELLO", "flags": 2}}}, source={}, dest={})
# → {'a': True, 'b': False, 'c': True}
engine.apply(r'/a = regex_match("123", "\d+")' + '\n' + r'/c = regex_match("HELLO", "hello", flags: 2)', source={}, dest={})
# → {'a': True, 'c': True}
```

Text: `regex_match(string, pattern)`, `regex_match(…, flags: n)`.

<a id="regex_search"></a>
### `$regex_search`

The first match anywhere in the string, or `null`.

```python
engine.apply({"/a": {"$regex_search": {"pattern": "\\d+", "string": "ab12cd34"}},
              "/b": {"$regex_search": {"pattern": "\\d+", "string": "abc"}}}, source={}, dest={})
# → {'a': '12', 'b': None}
engine.apply(r'/a = regex_search("ab12cd34", "\d+")', source={}, dest={})
# → {'a': '12'}
```

Text: `regex_search(string, pattern)`.

<a id="regex_findall"></a>
### `$regex_findall`

All non-overlapping matches: a list of strings when the pattern has no group or one group (that group's text), a list of lists when it has several groups. Limit: `regex_max_matches`.

```python
engine.apply({"/a": {"$regex_findall": {"pattern": "\\d+", "string": "a1b22c333"}},
              "/b": {"$regex_findall": {"pattern": "(\\w)=(\\d)", "string": "x=1 y=2"}}}, source={}, dest={})
# → {'a': ['1', '22', '333'], 'b': [['x', '1'], ['y', '2']]}
engine.apply(r'/a = regex_findall("a1b22c333", "\d+")', source={}, dest={})
# → {'a': ['1', '22', '333']}
```

Text: `regex_findall(string, pattern)`.

<a id="regex_replace"></a>
### `$regex_replace`

| Key | Required | Meaning | Default |
|---|---|---|---|
| `pattern` | yes | the regex | — |
| `replacement` | yes | replacement text; `\1`, `\g<name>` refer to groups | — |
| `string` | yes | the text | — |
| `count` | no | maximum replacements (`0`: all) | `0` |
| `flags` | no | regex flags | `0` |

```python
engine.apply({"/a": {"$regex_replace": {"pattern": "\\s+", "replacement": " ", "string": "a   b \t c"}},
              "/b": {"$regex_replace": {"pattern": "(\\w+)@(\\w+)", "replacement": "\\2 at \\1", "string": "ann@host"}}},
             source={}, dest={})
# → {'a': 'a b c', 'b': 'host at ann'}
engine.apply(r'/b = regex_replace("ann@host", "(\w+)@(\w+)", "\2 at \1")', source={}, dest={})
# → {'b': 'host at ann'}
```

Text: `regex_replace(string, pattern, replacement)`, with `count:` / `flags:` named arguments. As in all text string functions (`replace`, `split`, `contains` …), the string comes **first**.

<a id="regex_groups"></a>
### `$regex_groups`

The capture groups of the first match: a list (`[]` without a match), or with `"named": true` a dict of the named groups (`{}` without a match).

```python
engine.apply({"/a": {"$regex_groups": {"pattern": "(\\w+)@(\\w+)", "string": "mail ann@host now"}},
              "/b": {"$regex_groups": {"pattern": "(?P<user>\\w+)@(?P<host>\\w+)", "string": "ann@host",
                                       "named": True}}}, source={}, dest={})
# → {'a': ['ann', 'host'], 'b': {'user': 'ann', 'host': 'host'}}
engine.apply(r'/b = regex_groups("ann@host", "(?P<user>\w+)@(?P<host>\w+)", named: true)', source={}, dest={})
# → {'b': {'user': 'ann', 'host': 'host'}}
```

Text: `regex_groups(string, pattern)`, `regex_groups(…, named: true)`.

---

## Collections

<a id="len"></a>
### `$len`

Length of a string, list or dict (`ValueError` for other types).

```python
engine.apply({"/a": {"$len": {"$ref": "/xs"}}, "/b": {"$len": "hello"}, "/c": {"$len": {"$raw": {"k": 1}}}},
             source={"xs": [1, 2, 3]}, dest={})
# → {'a': 3, 'b': 5, 'c': 1}
engine.apply('/a = len($(/xs))\n/c = len({"k": 1})', source={"xs": [1, 2, 3]}, dest={})
# → {'a': 3, 'c': 1}
```

Text: `len(x)`. (In JSON a literal dict argument is itself evaluated, so a dict whose keys start with `$` needs `$raw`.)

<a id="keys-values-items"></a>
### `$keys` `$values` `$items`

The keys, the values, or the `[key, value]` pairs of a dict, in insertion order.

```python
src = {"m": {"a": 1, "b": 2}}
engine.apply({"/k": {"$keys": {"$ref": "/m"}}, "/v": {"$values": {"$ref": "/m"}}, "/i": {"$items": {"$ref": "/m"}}},
             source=src, dest={})
# → {'k': ['a', 'b'], 'v': [1, 2], 'i': [['a', 1], ['b', 2]]}
engine.apply("/k = keys($(/m))\n/i = items($(/m))", source=src, dest={})
# → {'k': ['a', 'b'], 'i': [['a', 1], ['b', 2]]}
```

Text: `keys(d)`, `values(d)`, `items(d)`.

<a id="reverse"></a>
### `$reverse`

A reversed copy of a list or string.

```python
engine.apply({"/l": {"$reverse": [1, 2, 3]}, "/s": {"$reverse": "abc"}}, source={}, dest={})
# → {'l': [3, 2, 1], 's': 'cba'}
engine.apply('/s = reverse("abc")', source={}, dest={})
# → {'s': 'cba'}
```

Text: `reverse(x)`.

<a id="slice"></a>
### `$slice`

`{"$slice": {"array": x, "start": i, "end": j, "step": k}}` — a slice of a list (a list) or of a string (a string), with Python slice semantics (all bounds optional, negative indices count from the end). For a slice of data at a known path, a pointer slice such as `{"$ref": "/xs[1:3]"}` also works.

```python
engine.apply({"/a": {"$slice": {"array": [1, 2, 3, 4, 5], "start": 1, "end": 4}},
              "/b": {"$slice": {"array": [1, 2, 3, 4, 5], "step": 2}},
              "/c": {"$slice": {"array": [1, 2, 3], "start": -2}},
              "/s": {"$slice": {"array": "hello", "start": 1, "end": 4}}}, source={}, dest={})
# → {'a': [2, 3, 4], 'b': [1, 3, 5], 'c': [2, 3], 's': 'ell'}
engine.apply('/a = slice([1, 2, 3, 4, 5], 1, 4)\n/b = slice([1, 2, 3, 4, 5], null, null, 2)\n/s = slice("hello", -3)', source={}, dest={})
# → {'a': [2, 3, 4], 'b': [1, 3, 5], 's': 'llo'}
```

Text: `slice(x, start, end, step)` for lists and strings (trailing arguments optional).

<a id="flatten"></a>
### `$flatten`

Unwrap nested lists. Forms: `{"$flatten": list}` (one level) or `{"$flatten": {"array": list, "depth": n}}`; a negative depth flattens completely.

```python
engine.apply({"/a": {"$flatten": [[1, 2], [3, [4]]]}, "/b": {"$flatten": {"array": [1, [2, [3, [4]]]], "depth": -1}}},
             source={}, dest={})
# → {'a': [1, 2, 3, [4]], 'b': [1, 2, 3, 4]}
engine.apply("/b = flatten([1, [2, [3, [4]]]], depth: -1)", source={}, dest={})
# → {'b': [1, 2, 3, 4]}
```

Text: `flatten(list)`, `flatten(list, depth: n)`.

<a id="type"></a>
### `$type`

The JSON type name of a value: `"string"`, `"number"`, `"bool"`, `"list"`, `"dict"` or `"null"`.

```python
engine.apply({"/a": {"$type": {"$ref": "/x"}}, "/b": {"$type": True}, "/c": {"$type": None}}, source={"x": 1.5}, dest={})
# → {'a': 'number', 'b': 'bool', 'c': 'null'}
engine.apply('/a = type($(/x))\n/d = type([1])', source={"x": 1.5}, dest={})
# → {'a': 'number', 'd': 'list'}
```

Text: `type(x)`.

<a id="sort"></a>
### `$sort`

A sorted copy of a list. Forms: `{"$sort": list}` or an options dict:

| Key | Required | Meaning | Default |
|---|---|---|---|
| `array` | yes | the list | — |
| `key` | no | pointer inside each element to sort by | the element |
| `reverse` | no | descending order | `false` |

Elements (or keys) must be comparable with each other (`TypeError` otherwise).

```python
src = {"people": [{"name": "Ann", "age": 31}, {"name": "Bob", "age": 17}, {"name": "Cy", "age": 45}]}
engine.apply({"/a": {"$sort": [3, 1, 2]},
              "/b": {"$sort": {"array": {"$ref": "/people"}, "key": "/age", "reverse": True}}}, source=src, dest={})
# → {'a': [1, 2, 3], 'b': [{'name': 'Cy', 'age': 45}, {'name': 'Ann', 'age': 31}, {'name': 'Bob', 'age': 17}]}
engine.apply('/b = map(sort($(/people), key: "/age"), $(&:/item/name))', source=src, dest={})
# → {'b': ['Bob', 'Ann', 'Cy']}
```

Text: `sort(list)`, `sort(list, key: "/ptr", reverse: true)`.

<a id="unique"></a>
### `$unique`

Remove duplicates, keeping the first occurrence and the order. Dicts and lists are compared **by value**. Forms: `{"$unique": list}` or `{"$unique": {"array": list, "key": pointer}}` (compare by a field). The step version is the [`distinct` operation](Operations#distinct).

```python
engine.apply({"/a": {"$unique": [1, 2, 2, {"k": 1}, {"k": 1}, [1], [1]]},
              "/b": {"$unique": {"array": [{"id": 1, "v": "a"}, {"id": 1, "v": "b"}, {"id": 2}], "key": "/id"}}},
             source={}, dest={})
# → {'a': [1, 2, {'k': 1}, [1]], 'b': [{'id': 1, 'v': 'a'}, {'id': 2}]}
engine.apply('/a = unique([3, 1, 3])\n/b = unique($(/xs), key: "/id")', source={"xs": [{"id": 1}, {"id": 1}]}, dest={})
# → {'a': [3, 1], 'b': [{'id': 1}]}
```

Text: `unique(list)`, `unique(list, key: "/ptr")`.

<a id="map"></a>
### `$map`

Evaluate an expression once per element and collect the results.

| Key | Required | Meaning | Default |
|---|---|---|---|
| `in` | yes | the list (a dict is turned into `[key, value]` pairs) | — |
| `as` | no | name the element is bound to, read as `&:/<as>` | `"item"` |
| `expr` | yes | expression evaluated per element | — |

Limit: `map_filter_max_items` (input size).

```python
engine.apply({"/a": {"$map": {"in": [1, 2, 3], "as": "n", "expr": {"$mul": [{"$ref": "&:/n"}, 10]}}},
              "/b": {"$map": {"in": {"$ref": "/m"}, "as": "kv", "expr": "${&:/kv/0}=${&:/kv/1}"}}},
             source={"m": {"x": 1, "y": 2}}, dest={})
# → {'a': [10, 20, 30], 'b': ['x=1', 'y=2']}
engine.apply('/a = map([1, 2, 3], $(&:/item) * 10)\n/b = map($(/m), concat($(&:/kv/0), "=", $(&:/kv/1)), as: "kv")',
             source={"m": {"x": 1, "y": 2}}, dest={})
# → {'a': [10, 20, 30], 'b': ['x=1', 'y=2']}
```

Text: `map(list, expr)`, `map(list, expr, as: "name")` — `expr` is evaluated per element, not once.

<a id="filter"></a>
### `$filter`

Keep the elements for which a condition is truthy. Keys as for [`$map`](#map), with `cond` instead of `expr`. Limit: `map_filter_max_items`.

```python
src = {"people": [{"name": "Ann", "age": 31}, {"name": "Bob", "age": 17}]}
engine.apply({"/adults": {"$filter": {"in": {"$ref": "/people"}, "as": "p",
                                      "cond": {"$gte": [{"$ref": "&:/p/age"}, 18]}}}}, source=src, dest={})
# → {'adults': [{'name': 'Ann', 'age': 31}]}
engine.apply('/big = filter([1, 5, 10], $(&:/item) > 2)\n/names = map(filter($(/people), $(&:/p/age) < 18, as: "p"), $(&:/item/name))',
             source=src, dest={})
# → {'big': [5, 10], 'names': ['Bob']}
```

Text: `filter(list, cond)`, `filter(list, cond, as: "name")`.

---

## Casting

<a id="cast"></a>
### `$cast`

`{"$cast": {"value": v, "type": name}}` — apply a registered *caster*. Built-ins: `int`, `float`, `str` and `bool` (`bool` parses `"true"/"yes"/"on"/"1"` and `"false"/"no"/"off"/"0"/""`, case-insensitive; any other string is an error; non-strings use truthiness). The type may be computed. An unknown type raises `KeyError`; a failed conversion raises the caster's error (usually `ValueError`). Plugins add casters with `EngineBuilder.add_caster`; the same casters work in templates as `${int:/path}` (see [Templates](Templates)).

```python
engine.apply({"/a": {"$cast": {"value": "42", "type": "int"}},
              "/b": {"$cast": {"value": "off", "type": "bool"}},
              "/c": {"$cast": {"value": {"$ref": "/n"}, "type": {"$ref": "/t"}}}},
             source={"n": "1.5", "t": "float"}, dest={})
# → {'a': 42, 'b': False, 'c': 1.5}
engine.apply('/a = int("42")\n/b = bool("off")\n/s = str(3)', source={}, dest={})
# → {'a': 42, 'b': False, 's': '3'}
```

Text: `int(x)`, `float(x)`, `bool(x)`, `str(x)` for the built-in casters; other casters only in the JSON form (or `${name:…}` templates).
