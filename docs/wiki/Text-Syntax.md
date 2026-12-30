# Text Syntax

The text syntax is the main way to write j-perm specs in 2.0: a compact, brace-delimited language that compiles to the same JSON steps the engine runs. Every string step in a spec is parsed by the text stage and replaced by the JSON steps it produces, so text and JSON mix freely in one spec.

```python
from j_perm import build_default_engine

engine = build_default_engine()

spec = """
# totals per order
foreach o in /orders {
    /totals[] = $(&:/o/price) * $(&:/o/qty)
}
/sum = sum($(@:/totals))
/status = $(@:/sum) > 100 ? "big" : "small"
"""

engine.apply(spec, source={"orders": [{"price": 5, "qty": 3}, {"price": 50, "qty": 2}]}, dest={})
# → {"totals": [15, 100], "sum": 115, "status": "big"}
```

## Where text is accepted

| Place | Example |
|---|---|
| The whole spec is a string | `engine.apply('/a = 1; /b = 2', source=…, dest=…)` |
| A string element of a spec list (mixes with JSON steps) | `['/a = 1', {"op": "set", "path": "/b", "value": 2}]` |
| A string element of any nested step list in JSON (`do`, `then`, `body`, …) | `{"op": "if", "cond": true, "then": ["/x = 1"]}` |
| A text **expression** inside a template string | `"${= $(/price) * $(/qty)}"` (see [`${= …}`](#-expr--expressions-inside-templates)) |
| Code read from the document by `exec` | `exec /script` where `/script` holds a string |

The text stage is registered by the core language (`build_default_engine()` / `EngineBuilder()`) unless you pass `core=CorePlugin(text_syntax=False)`, or remove it with `remove_stage("parse_text")`; with it disabled a string step is an error. Parsing happens before execution and does not depend on the data, so text specs can be [compiled](Compilation) like JSON ones.

```python
engine.apply(['/a = 1', {"op": "set", "path": "/b", "value": 2}, '/c = $(@:/a) + $(@:/b)'],
             source={}, dest={})
# → {"a": 1, "b": 2, "c": 3}
```

## Lexical structure

* **Statements** are separated by newlines or `;`. Empty statements (`;;`, blank lines) are allowed, so one-liners work: `/a = 1; if $(@:/a) == 1 { /b = 2 } else { /b = 0 }`.
* **Blocks** are always `{ … }`. Indentation carries no meaning — `if $(/x) {` + newline + `/a = 1` + `}` at any indentation is the same program. Writing `if cond:` gives a syntax error with a hint.
* **Comments** start with `#` and run to the end of the line.
* **Line joining**: a newline inside `( … )`, `[ … ]` or `$( … )` is ignored, and dict literals `{ … }` may span lines too. Outside brackets a newline ends the statement, so `/x = 1 +` followed by `2` on the next line is an error — wrap it in parentheses.
* **Reserved words**: `foreach in while do if elif else try except finally def return raise break continue exit exec and or not exists true false null del assert raw serialize deserialize encode decode hash`. They cannot be used as unquoted dict keys or named-argument names (write `{"in": 1}`, not `{in: 1}`).
* **Soft words** — `default`, `context`, `on_failure`, `merge`, `select`, `eval`, `literal`, `sandbox`, `namespace` — have meaning only in their syntactic position and are ordinary identifiers elsewhere (`{default: 1}` is fine).

### Literals

| Literal | Examples | Notes |
|---|---|---|
| Integer | `0`, `42`, `-7` | `-7` folds to a number |
| Float | `3.14`, `-0.5` | digits on both sides of the dot; no exponent form (`1e3` is not a number) |
| String | `"text"`, `"a\nb"`, `"say \"hi\""` | double quotes only; escapes `\n \t \r \" \\` (any other `\x` stays as typed). Strings may contain `${…}` [templates](Templates) |
| Boolean / null | `true`, `false`, `null` | |
| List | `[1, "x", $(/a)]`, `[]` | trailing comma allowed; may span lines |
| Dict | `{"k": 1, name: $(/n)}`, `{}` | keys are strings or identifiers; trailing comma allowed; may span lines |
| Pointer | `/a/b` | a bare pointer **in an expression is a string literal** — see below |

## Pointers

A pointer is `[namespace:]/path`, exactly as in JSON specs (see [Pointers and Namespaces](Pointers-and-Namespaces)): `/user/name` (source when read, dest when written), `@:/total` or `dest:/total` (dest), `&:/item` (args — function arguments, loop variables), `!:/tmp` (temp), `_:/x` (source explicitly), `secrets:/key` (a host or script namespace).

What the lexer accepts as a pointer: an optional `name:` or `@: & : ! : _ :` prefix, `/`, then a letter or `_`, then letters, digits and `_ . / ~ -`. So `/items/0`, `/a/-`, `/a~1b` are fine, but a path whose first segment starts with a digit (`/0`) or that contains spaces or other characters cannot be written directly. Use the string forms instead: `ref("/0")` to read, an [inline JSON step](#inline-json-steps) to write.

Two rules that trip people up:

1. **`$( … )` reads, a bare pointer is a string.** `/out = $(/x)` copies the value; `/out = /x` stores the string `"/x"`. Likewise `lower(/x)` lowercases the text `"/x"` — write `lower($(/x))`. Statements that take a pointer by nature (`/a <- /b`, `del /a`, `assert /a`, `exists /a`, `foreach x in /items`, `exec /script`) take it bare.
2. **`name:/x` with no space is always a pointer.** Inside a call, `f(by:/x)` passes the string `"by:/x"`; for a named argument put a space after the colon: `sort($(/rows), key: "/age")`.

## Statements

### Writing data

| Text | Compiles to | Meaning |
|---|---|---|
| `/a = expr` | `{"op": "set", "path": "/a", "value": …}` | set (creates missing parents) |
| `/a[] = expr` | `{"op": "set", "path": "/a/-", "value": …}` | append; a list value extends the list (`set`'s default `extend: true`) |
| `/a <- /b` | `{"op": "copy", "from": "/b", "path": "/a", "ignore_missing": true}` | copy; a missing source is skipped (an error with [`missing_paths="error"`](Pointers-and-Namespaces#strict-missing-paths)) |
| `/a <- /b ?? expr` | … `"default": …` | copy, with a default when `/b` is missing |
| `/a <-! /b` | … `"ignore_missing": false` | strict copy: a missing source is an error |
| `del /a, /b` | one `{"op": "delete", "path": …, "ignore_missing": true}` per pointer | delete; missing paths are skipped |
| `del! /a` | … `"ignore_missing": false` | strict delete |
| `assert /a` | `{"op": "assert", "path": "/a"}` | fail unless `/a` exists |
| `assert /a == expr` | … `"equals": …` | fail unless `/a` exists and equals the value |

The target of `=`, `[] =`, `<-` can carry any namespace prefix: `@:/x = 1`, `!:/scratch = 2`, `cache:/k = 3`.

```text
/a = [1]
/a[] = [2, 3]          # extends → [1, 2, 3]
/name <- /user/name ?? "anonymous"
del /tmp
```

With source `{"user": {}}` and dest `{"tmp": 1}` this gives `{"a": [1, 2, 3], "name": "anonymous"}`.

### Control flow

| Text | Compiles to |
|---|---|
| `if c { … } elif c2 { … } else { … }` | `{"op": "if", "cond": …, "then": […], "else": [{"op": "if", …}]}` (an `elif` chain nests in `else`) |
| `foreach x in /items { … }` | `{"op": "foreach", "in": "/items", "as": "x", "do": […]}` |
| `foreach x in expr { … }` | same with `"in_value": …` (any expression that is not a bare pointer: `[1, 2]`, `$(/a) + $(/b)`, `keys($(/m))`) |
| `foreach x in /items default [] { … }` | … `"default": []` — used when `/items` is missing |
| `while c { … }` | `{"op": "while", "cond": …, "do": […]}` |
| `do { … } while c` | … `"do_while": true` (body runs at least once) |
| `try { … } except { … } finally { … }` | `{"op": "try", "do": […], "except": […], "finally": […]}` — `except` and `finally` are optional |
| `break`, `continue` | `{"$break": null}`, `{"$continue": null}` |
| `exit` | `{"$exit": null}` — stop the whole spec; the result so far is returned |
| `raise expr` | `{"$raise": …}` — raises `JPermError(str(value))` |

`elif`, `else`, `except`, `finally`, `on_failure` and the `while` of `do … while` may sit on the same line as the closing `}` or on the next line.

The loop variable is read through `args`: `$(&:/x)`. Inside `except`, the caught error is in `$(&:/_error_type)` and `$(&:/_error_message)`.

```text
foreach x in /items {
    if $(&:/x) == 2 { continue }
    if $(&:/x) == 4 { break }
    /seen[] = $(&:/x)
}
try {
    raise "bad " + $(/what)
} except {
    /error = $(&:/_error_type) + ": " + $(&:/_error_message)
}
```

With source `{"items": [1, 2, 3, 4, 5], "what": "input"}` this gives `{"seen": [1, 3], "error": "JPermError: bad input"}`.

### Functions

```text
def area(w, h) {
    return $(&:/w) * $(&:/h)
}
/a = area(3, 4)            # → 12
```

| Text | Compiles to |
|---|---|
| `def f(a, b) { … }` | `{"$def": "f", "params": ["a", "b"], "body": […]}` |
| `def f(a) context=new { … }` | … `"context": "new"` (`new`, `copy` — the default — or `shared`; see [Functions](Functions)) |
| `def f() { … } on_failure { … }` | … `"on_failure": […]` — run instead when the body fails, like an `except` (error in `$(&:/_error_type)`, `$(&:/_error_message)`; `return` works) |
| `return` / `return expr` | `{"$return": null}` / `{"$return": …}` |
| `f(1, $(/x))` (expression or statement) | `{"$func": "f", "args": [1, {"$ref": "/x"}]}` — as a statement it is a procedure call: the returned value is discarded and only the function's changes to the document are kept ([Functions](Functions#calling-a-function-as-a-step)) |

Arguments are positional and read inside the body as `$(&:/name)`. `return f(x)` returns the call's value. A call whose name matches a [built-in call](#built-in-calls) (`len`, `sort`, `split`, …) always means the built-in; to call a user function with such a name use JSON: `{"$func": "sort", "args": […]}`.

### Codec statements

`serialize`, `deserialize`, `encode`, `decode` and `hash` are operations, so they are written as an assignment whose right side is the call. A bare-pointer first argument becomes `from`, any other expression becomes `value`; named arguments are passed through as op parameters.

| Text | Compiles to |
|---|---|
| `/s = serialize(/data, format: "json")` | `{"op": "serialize", "path": "/s", "from": "/data", "format": "json"}` |
| `/d = deserialize(@:/s)` | `{"op": "deserialize", "path": "/d", "from": "@:/s"}` |
| `/b = encode("hi", codec: "base64")` | `{"op": "encode", "path": "/b", "value": "hi", "codec": "base64"}` |
| `/t = decode(/b64, codec: "base64")` | `{"op": "decode", …}` |
| `/h = hash("abc", algo: "md5")` | `{"op": "hash", "path": "/h", "value": "abc", "algo": "md5"}` |

Parameters and defaults are described in [Operations](Operations).

### Scopes and code

| Text | Compiles to | Meaning |
|---|---|---|
| `literal { … }` | `{"$literal": […]}` | run the block in literal mode: data is not re-expanded ([Evaluation Modes](Evaluation-Modes)) |
| `sandbox(read: deny("secrets:/"), ops: allow("set")) { … }` | `{"$sandbox": {"read": {"deny": ["secrets:/"]}, "ops": {"allow": ["set"]}}, "do": […]}` | run the block under extra restrictions ([Sandboxes](Sandboxes)) |
| `sandbox($(/rules)) { … }` | `{"$sandbox": {"$ref": "/rules"}, "do": […]}` | the whole rule set from one expression |
| `namespace cache` / `namespace cache = {}` | `{"op": "namespace", "name": "cache", "value": {}}` | declare a script namespace, then use `cache:/k` |
| `exec /script` / `exec /script merge` | `{"op": "exec", "from": "/script"[, "merge": true]}` | run steps stored in the document (JSON or a text string) |
| `exec { … }` | `{"op": "exec", "actions": […]}` | run an inline block |

`kind: allow(…)` / `kind: deny(…)` in `sandbox(…)` are shorthands; any expression giving `{"allow": […]}` or `{"deny": […]}` works too (`read: {"deny": ["secrets:"]}`).

### Inline JSON steps

A JSON object written where a statement is expected is a JSON step, unchanged. It may span lines and sits anywhere a statement can (top level or inside any block). Values inside it are text expressions, so `$( … )`, operators and calls work there; string items of a nested body list (`do`, `then`, …) are text steps again.

```text
/x = 1
{"/y": $(/a) + 1}; /z = $(@:/y)
foreach i in /items {
    {"op": "set", "path": "/out/-", "value": {"$mul": [$(&:/i), 10]}}
}
{"op": "if", "cond": $(/a) > 1, "then": ["/big = true"]}
```

With source `{"a": 5, "items": [3, 1]}` this gives `{"x": 1, "y": 6, "z": 6, "out": [30, 10], "big": true}`.

This is how to use an operation or an option that has no dedicated text form — `update`, `distinct`, plugin operations, `set` with `"extend": false`, `foreach` with `"skip_empty"`, a computed target path, a key the pointer lexer cannot spell:

```text
{"op": "update", "path": "/user", "value": {"role": "admin"}}
{"op": "distinct", "path": "/tags"}
{"op": "set", "path": "/l/-", "value": [2, 3], "extend": false}
{"op": "set", "path": "/by_id/${/id}", "value": $(/name)}
```

Likewise a JSON **value** is always allowed on the right of `=`: `/x = {"$sort": {"$ref": "/items"}}`.

## Expressions

### Reading values

| Text | Compiles to | Meaning |
|---|---|---|
| `$(/p)` | `{"$ref": "/p"}` | read; a missing path is an error |
| `$(/p ?? expr)` | `{"$ref": "/p", "$default": …}` | read with a default for a missing path |
| `$(/p) raw` | `{"$ref": "/p", "$raw": true}` | read without expanding templates found in the data |
| `ref(expr)` / `ref(expr, default: v)` | `{"$ref": …[, "$default": v]}` | read a computed pointer: `ref("/items/" + str($(/i)))` |
| `raw(expr)` | `{"$raw": …}` | the value as data, not interpreted |
| `exists /p` | `{"$exists": "/p"}` | `true` if the path exists (even when its value is `null`) |

On the default engine values read from the data that look like spec (`"${/y}"`) are expanded again; `raw` stops that. See [Evaluation Modes](Evaluation-Modes).

### Operators and precedence

From lowest to highest binding:

| Level | Operators | Compiles to | Notes |
|---|---|---|---|
| 1 | `c ? a : b` | `{"$if": c, "$then": a, "$else": b}` | right-associative: `a ? 1 : b ? 2 : 3` |
| 2 | `a ?? b ?? c` | `{"$coalesce": [a, b, c]}` | null-coalescing; on the left a `$(/p)` reads a missing path as `null` |
| 3 | `or` | `$or` | |
| 4 | `and` | `$and` | |
| 5 | `not` | `$not` | prefix |
| 6 | `== != < <= > >= in` | `$eq $ne $lt $lte $gt $gte $in` | left-associative, **not chained**: `1 < x < 3` means `(1 < x) < 3` |
| 7 | `+ -` | `$add $sub` | `+` also joins strings and lists |
| 8 | `* / %` | `$mul $div $mod` | `/` is true division (`7 / 2` → `3.5`); `"ab" * 2` repeats |
| 9 | `**` | `$pow` | right-associative |
| 10 | `-x`, `exists /p` | `$sub [0, x]`, `$exists` | unary minus binds tighter than `**`: `-2 ** 2` is `4` |

Parentheses group as usual. `in` tests membership in a list, a substring in a string, or a key in a dict.

`??` is a true null-coalesce: only `null` (or a missing `$(/p)`) falls through; `0`, `""` and `false` are kept. Use `or` for "falsy → default":

```text
/a = $(/zero) ?? 5          # 0      (zero is 0, kept)
/b = $(/missing) ?? "d"     # "d"    (missing path counts as null)
/c = $(/n) ?? 1             # 1      (n is null)
/d = "" ?? "x"              # ""
/e = "" or "x"              # "x"
/f = $(/n) > 0 ? "pos" : $(/n) < 0 ? "neg" : "zero"   # "zero" when n is 0
```

With source `{"zero": 0, "n": null}`, `/a`–`/e` are `0, "d", 1, "", "x"`. (`/f` is shown with `n = 0`.)

### Built-in calls

A call is `name(args)`; named arguments are written `name: value` with a space. The names below map to [constructs](Constructs). The table belongs to the engine: every caster is callable (`int(x)`, and a plugin's caster too), and plugins add functions of their own with `add_text_function` ([Extending](Extending#text-functions)).

| Call | Construct |
|---|---|
| `int(x)` `float(x)` `bool(x)` `str(x)` | `{"$cast": {"value": x, "type": "int"}}` … |
| `upper(s)` `lower(s)` | `$str_upper` `$str_lower` |
| `strip(s)` `lstrip(s)` `rstrip(s)`, optional 2nd arg `chars` | `$str_strip` `$str_lstrip` `$str_rstrip` |
| `split(s, sep, maxsplit: n)` | `$str_split` |
| `join(list, sep)` | `$str_join` |
| `replace(s, old, new, count: n)` | `$str_replace` |
| `contains(s, sub)` `startswith(s, p)` `endswith(s, p)` | `$str_contains` `$str_startswith` `$str_endswith` |
| `concat(a, b, …)` | `$concat` (renders every argument as text) |
| `regex_match(s, pat, flags: n)` `regex_search(s, pat, …)` `regex_findall(s, pat, …)` | `$regex_match` `$regex_search` `$regex_findall` (the string comes first, as in `replace`, `split`, `contains`) |
| `regex_groups(s, pat, flags: n, named: true)` | `$regex_groups` |
| `regex_replace(s, pat, repl, count: n, flags: n)` | `$regex_replace` |
| `len(x)` `keys(d)` `values(d)` `items(d)` `reverse(x)` `type(x)` | `$len` `$keys` `$values` `$items` `$reverse` `$type` |
| `sum(l)` `avg(l)` `abs(x)` `floor(x)` `ceil(x)` | `$sum` `$avg` `$abs` `$floor` `$ceil` |
| `round(x)` / `round(x, ndigits, mode: "ceil")` | `$round` |
| `sort(l, key: "/k", reverse: true)` `unique(l, key: …)` `min(l, key: …)` `max(l, key: …)` | `$sort` `$unique` `$min` `$max` |
| `slice(x, start, end, step)` | `$slice` — a list or a string (trailing arguments optional) |
| `flatten(l, depth: n)` | `$flatten` |
| `map(list, expr, as: "n")` `filter(list, cond, as: "n")` | `$map` `$filter` — the element is `$(&:/item)` (or the `as` name) |
| `expand(x)` | `$expand` — evaluate a value read from the data as spec |
| `literal(x)` | `$literal` — evaluate `x` in literal mode |
| `sandbox(rules…, value)` | `{"$sandbox": rules, "value": value}` — the last positional argument is the value |
| `ref(…)` `raw(…)` | see [Reading values](#reading-values) |

Any other name is a user function call: `f(a, b)` → `{"$func": "f", "args": [a, b]}`. A registered name wins over a user function of the same name. Calls are checked when the text is parsed: a built-in with the wrong number of arguments or an unknown named argument, or a user function call with a named argument, is a `TextSyntaxError` (`len() takes 1 positional argument(s), got 2`).

```text
/r = [upper("a"), split("a,b", ","), join(["a", "b"], "-"), slice("hello", 1, 3)]
/n = [len([1, 2]), sort([3, 1, 2], reverse: true), round(2.567, 2), slice([1, 2, 3, 4], 1, 3)]
/m = map([1, 2, 3], $(&:/item) * 10)
/f = filter([1, 2, 3, 4], $(&:/item) % 2 == 0)
/s = sort([{n: 2}, {n: 1}], key: "/n")
```

→ `{"r": ["A", ["a", "b"], "a-b", "el"], "n": [2, [3, 2, 1], 2.57, [2, 3]], "m": [10, 20, 30], "f": [2, 4], "s": [{"n": 1}, {"n": 2}]}`

### `eval { … }`

`eval { … }` runs a block against an empty dest and returns that dest; `eval { … } select /p` returns one path of it:

```text
/r = eval { /x = 1; /y = $(@:/x) + 1 } select /y     # → 2
```

## `${= expr}`: expressions inside templates

Inside any template string, `${= …}` holds a text-syntax expression. If the string is exactly one `${= …}` the result keeps its type; inside a longer string it is rendered as text. Casters combine with it: `${int:= …}`.

```python
engine.apply({"/total": "${= $(/price) * $(/qty)}",
              "/label": "Total: ${= $(/price) * $(/qty)} EUR",
              "/n": "${int:= int($(/s)) * 2}"},
             source={"price": 5, "qty": 3, "s": "21"}, dest={})
# → {"total": 15, "label": "Total: 15 EUR", "n": 42}
```

This works in JSON specs and in text strings alike (`/t = "${= $(/a) + 1}"`). More in [Templates](Templates).

## Seeing what text compiles to

`j_perm.text.parse_text(src)` returns the list of JSON steps a text block becomes; `parse_expr(src)` does the same for one expression. Both are pure (no engine needed); `parse_expr` caches by source string.

```python
from j_perm.text import parse_text, parse_expr

parse_text('/a <- /b ?? 5; if $(/x) > 0 { /pos = true }')
# → [{"op": "copy", "from": "/b", "path": "/a", "ignore_missing": True, "default": 5},
#    {"op": "if", "cond": {"$gt": [{"$ref": "/x"}, 0]},
#     "then": [{"op": "set", "path": "/pos", "value": True}]}]

parse_expr('$(/a ?? 0) + len($(/items))')
# → {"$add": [{"$ref": "/a", "$default": 0}, {"$len": {"$ref": "/items"}}]}
```

The [JSON reference](Operations) then tells you exactly what each step does.

## Syntax errors

A bad source raises `j_perm.TextSyntaxError` (also importable from `j_perm.text`). It is both a `JPermError` and a Python `SyntaxError`: `lineno` / `offset` (1-based) point at the first token the grammar rejects, and `expected` lists the tokens it would have accepted there.

```python
from j_perm import TextSyntaxError
from j_perm.text import parse_text

try:
    parse_text("/a = 1\nif $(/x) {\n  /b = \n}")
except TextSyntaxError as e:
    print(e)                  # unexpected end of line; expected an expression (line 3, column 8)
    print(e.lineno, e.offset) # 3 8
```

Errors are raised when the spec is parsed — before any step runs.

## Cheat sheet

| Construct | Syntax |
|---|---|
| Separator / block / comment | newline or `;` / `{ … }` / `# …` |
| Set, append | `/a = e`, `/a[] = e` |
| Copy | `/a <- /b`, `/a <- /b ?? e`, `/a <-! /b` |
| Delete, assert | `del /a, /b`, `del! /a`, `assert /a`, `assert /a == e` |
| Read | `$(/p)`, `$(/p ?? e)`, `$(/p) raw`, `ref(e)`, `exists /p` |
| Literals | `1`, `1.5`, `"s"`, `true`, `false`, `null`, `[…]`, `{k: v}` |
| Operators | `?:` `??` `or` `and` `not` `== != < <= > >= in` `+ -` `* / %` `**` unary `-` |
| Conditionals | `if e { } elif e { } else { }` |
| Loops | `foreach x in /p [default e] { }`, `foreach x in e { }`, `while e { }`, `do { } while e`, `break`, `continue` |
| Errors | `try { } except { } finally { }`, `raise e` (error info in `&:/_error_type`, `&:/_error_message`) |
| Functions | `def f(a, b) [context=new] { } [on_failure { }]`, `return [e]`, `f(x, y)` |
| Codecs | `/x = serialize(/y, format: "json")`, `deserialize`, `encode`, `decode`, `hash` |
| Scopes | `literal { }`, `sandbox(read: deny("secrets:/")) { }`, `namespace n = {}`, `eval { } [select /p]` |
| Code | `exec /p [merge]`, `exec { }`, `exit` |
| Inline JSON step | `{"op": "update", "path": "/u", "value": {…}}` |
| Template expression | `"${= e}"`, `"${int:= e}"` |

## JSON ⇄ text

| Task | JSON | Text |
|---|---|---|
| Set a value | `{"op": "set", "path": "/a", "value": 1}` or `{"/a": 1}` | `/a = 1` |
| Computed value | `{"/total": {"$mul": [{"$ref": "/price"}, {"$ref": "/qty"}]}}` | `/total = $(/price) * $(/qty)` |
| Append | `{"op": "set", "path": "/tags/-", "value": "x"}` | `/tags[] = "x"` |
| Copy with default | `{"op": "copy", "from": "/b", "path": "/a", "default": 0}` | `/a <- /b ?? 0` |
| Default for a read | `{"$ref": "/x", "$default": 0}` | `$(/x ?? 0)` |
| Condition | `{"op": "if", "cond": {"$gt": [{"$ref": "/age"}, 17]}, "then": [{"/adult": true}], "else": [{"/adult": false}]}` | `if $(/age) > 17 { /adult = true } else { /adult = false }` |
| Ternary | `{"$if": {"$ref": "/vip"}, "$then": 0.2, "$else": 0}` | `$(/vip) ? 0.2 : 0` |
| Loop | `{"op": "foreach", "in": "/users", "as": "u", "do": [{"/names/-": "${&:/u/name}"}]}` | `foreach u in /users { /names[] = $(&:/u/name) }` |
| Function | `{"$def": "inc", "params": ["n"], "body": [{"$return": {"$add": [{"$ref": "&:/n"}, 1]}}]}` + `{"/r": {"$func": "inc", "args": [1]}}` | `def inc(n) { return $(&:/n) + 1 }; /r = inc(1)` |
| String functions | `{"$str_upper": {"$ref": "/name"}}` | `upper($(/name))` |
| Try / except | `{"op": "try", "do": [{"op": "copy", "from": "/x", "path": "/y", "ignore_missing": false}], "except": [{"/err": "${&:/_error_message}"}]}` | `try { /y <-! /x } except { /err = $(&:/_error_message) }` |
| Serialize | `{"op": "serialize", "from": "/data", "path": "/json"}` | `/json = serialize(/data)` |

Every pair above produces the same result (checked by the wiki verification script).

## Notes and limits

* Named arguments of **user** function calls are not supported (functions take positional arguments only); `f(by: 3)` is a `TextSyntaxError`.
* A pointer whose first segment starts with a digit, or that contains characters outside `A-Z a-z 0-9 _ . / ~ -`, cannot be written as a bare pointer — use `ref("…")` to read and an inline JSON step to write.
* There is no `$(/p ?? d) raw`; use `ref` in JSON: `{"$ref": "/p", "$default": d, "$raw": true}`.
* Operations and options without a dedicated statement (`update`, `distinct`, plugin operations, `set`'s `create`/`extend`, `foreach`'s `skip_empty`, `namespace`'s `writable`, `$def`'s `return`) are written as [inline JSON steps](#inline-json-steps).
* Plugins may add their own text blocks; the SQL plugin adds `sql{ … }` / `sql_write{ … }` (see [Plugin-SQL](Plugin-SQL)).
