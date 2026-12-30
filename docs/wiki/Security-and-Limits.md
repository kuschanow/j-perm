# Security and Limits

j-perm runs specs that may come from configuration, from users, or from both. This page covers who you trust, what can go wrong, and the tools that bound it: `Limits` against resource exhaustion, [sandboxes](Sandboxes) against access, and the evaluation mode against data being read as spec. Every limit raises a subclass of `LimitExceededError`, and no default, fallback or `ignore_missing` ever turns a limit or a denied access into a value.

- [Threat model](#threat-model)
- [Limits](#limits)
- [What each limit protects against](#what-each-limit-protects-against)
- [Limit errors](#limit-errors)
- [Evaluation mode is not a security boundary](#evaluation-mode-is-not-a-security-boundary)
- [Checklist](#checklist)

## Threat model

| Scenario | Spec | Data | Main risks | Tools |
|---|---|---|---|---|
| **Trusted spec, trusted data** | yours | yours | bugs (endless loops, huge values) | default `Limits` |
| **Trusted spec, untrusted data** | yours | from users / third parties | data that *looks like spec* (`${…}`, `{"$ref": …}`) being evaluated and reaching secrets; oversized input | `data="literal"` or `$literal` regions, a `$sandbox` / `policy=` around the code that touches the data, `Limits` |
| **Untrusted spec** | from users | any | everything the language can do: reading any namespace, CPU / memory exhaustion, ReDoS, recursion | `Limits.strict()`, `apply(policy=…)` that the script cannot lift, deny `eval` constructs, no host namespaces it should not see |

j-perm has no I/O of its own. A spec can only reach what the engine gives it: the `source`, the namespaces you pass to `apply`, and the operations and constructs of the installed plugins. [Plugin-SQL](Plugin-SQL), for example, adds `op: sql` to the `io` group, so `policy={"ops": {"deny": ["io"]}}` takes it away.

### Trusted spec, untrusted data

In the default *expand* mode, data that looks like spec is evaluated too. A user who controls a field can make your spec read something it never meant to:

```python
from j_perm import EngineBuilder, AccessDeniedError

user_input = {"name": "${secrets:/api_key}"}          # attacker-controlled data
spec = {"/greeting": "Hello, ${/name}!"}               # trusted spec
SECRETS = {"secrets": {"api_key": "sk-123"}}

expand = EngineBuilder().add_namespace("secrets").build()
expand.apply(spec, source=user_input, dest={}, namespaces=SECRETS)
# {'greeting': 'Hello, sk-123!'}                       ← leaked

literal = EngineBuilder(data="literal").add_namespace("secrets").build()
literal.apply(spec, source=user_input, dest={}, namespaces=SECRETS)
# {'greeting': 'Hello, ${secrets:/api_key}!'}          ← data stays data

expand.apply(spec, source=user_input, dest={}, namespaces=SECRETS,
             policy={"read": {"deny": ["secrets:"]}})
# AccessDeniedError: sandbox: read secrets:/api_key is not allowed here
```

Use literal mode (engine-wide or with `$literal`) so data is never interpreted. **And** run the code that handles untrusted data inside a sandbox that cannot read what it should not, because literal mode alone is not a boundary (see [below](#evaluation-mode-is-not-a-security-boundary)). A full worked example is on [Sandboxes](Sandboxes#worked-example-secrets-and-user-data).

### Untrusted spec

```python
from j_perm import EngineBuilder, Limits

strict = EngineBuilder(limits=Limits.strict(), data="literal").add_namespace("secrets").build()
POLICY = {"read": {"deny": ["secrets:"]},
          "namespaces": {"deny": ["*"]},          # no script namespaces
          "constructs": {"deny": ["eval"]}}       # no $eval / $expand

strict.apply("/k = $(secrets:/api_key)", source={}, dest={}, namespaces=SECRETS, policy=POLICY)
# AccessDeniedError: sandbox: read secrets:/api_key is not allowed here
strict.apply("/n = len($(/items))", source={"items": [1, 2]}, dest={},
             namespaces=SECRETS, policy=POLICY)
# {'n': 2}
```

The host `policy` is the outermost sandbox: nested `$sandbox` blocks can only narrow it. Better still, do not pass a namespace to a run that should not see it at all.

## Limits

All limits live in one immutable `Limits` value, passed to the builder. They are grouped by owner: the core declares `run` (limits of a whole run) and `ops` (limits of individual operations and constructs), and plugins add groups of their own.

```python
from j_perm import EngineBuilder, Limits

engine = EngineBuilder(limits=Limits.strict()).build()

lim = Limits.strict().replace(run={'max_operations': 50_000}, ops={'regex_timeout': 1.0})
lim.run.max_operations, lim.ops.regex_timeout, lim.run.value_max_depth     # (50000, 1.0, 20)
```

`Limits()` (same as `Limits.default()`) is generous but caps every unbounded operation. `Limits.strict()` is meant for untrusted specs. `replace(group={field: value, …})` returns a copy with more overrides; reading `limits.<group>.<field>` gives the resolved value. An unknown group or field raises `ValueError` when the engine is built (a plugin's group is only known then), and a field passed without its group, such as `Limits(max_operations=5)`, raises `TypeError` naming the group: `Limits(run={'max_operations': 5})`.

Limits are applied when the engine is **built**: every component reads its values in its factory and keeps them, so a built engine never looks at the `Limits` object again. To run with other limits, build another engine (for example from `builder.copy()`).

### `run`: limits of a whole run

| Field | Default | `strict()` | Caps |
|---|---|---|---|
| `value_max_depth` | 50 | 20 | Rounds of value evaluation (expand-mode re-evaluation, `$expand`, nested deferred values). |
| `max_operations` | 1 000 000 | 10 000 | Executed steps per run. |
| `max_function_recursion_depth` | 50 | 20 | Nested `$func` calls. |
| `timeout` | `None` | `None` | Seconds one run may take. Off in both presets: set it yourself. See [Time](#what-each-limit-protects-against). |

### `ops`: limits of operations and constructs

| Field | Default | `strict()` | Caps |
|---|---|---|---|
| `max_loop_iterations` | 10 000 | 1 000 | Iterations of one `while`. |
| `max_foreach_items` | 100 000 | 10 000 | Items one `foreach` may iterate. |
| `map_filter_max_items` | 100 000 | 10 000 | Input size of `$map` / `$filter`. |
| `regex_timeout` | 2.0 s | 0.5 s | Time per regex operation. |
| `regex_allowed_flags` | `None` (all) | `re.IGNORECASE \| re.MULTILINE` | Flags a spec may pass to `$regex_*`. |
| `regex_max_matches` | 100 000 | 10 000 | Matches returned by `$regex_findall`. |
| `pow_max_base` | 1e6 | 1e4 | `$pow` base. |
| `pow_max_exponent` | 1000 | 100 | `$pow` exponent. |
| `pow_max_result` | 1e15 | 1e12 | `$pow` result, checked **before** computing. |
| `list_max_items` | 1 000 000 | 100 000 | Lists built by `$add` (concatenation) and `$mul` (repetition), and padding a list by writing past its end (`{"/a/5000000": 1}`). |
| `deserialize_max_nodes` | 1 000 000 | 100 000 | Values a `deserialize` result may expand to. |
| `mul_max_string_result` | 1 000 000 | 100 000 | Strings built by `$mul` (repetition). |
| `mul_max_operand` | 1e9 | 1e6 | Numeric operands of `$mul`. |
| `add_max_number_result` | 1e15 | 1e12 | Numeric `$add` results. |
| `add_max_string_result` | 100 000 000 | 1 000 000 | Strings built by `$add`. |
| `sub_max_number_result` | 1e15 | 1e12 | Numeric `$sub` results. |
| `str_max_split_results` | 100 000 | 10 000 | Parts produced by `$str_split`. |
| `str_max_join_result` | 10 000 000 | 1 000 000 | Result length of `$str_join` and `$concat`. |
| `str_max_replace_result` | 10 000 000 | 1 000 000 | Result length of `$str_replace` and `$regex_replace`. |
| `template_max_result` | 10 000 000 | 1 000 000 | Length of a string built by `${…}` interpolation. |

### Limits of plugins

A plugin declares its own group with a `LimitGroup` of `LimitField(default, strict=…, doc=…)` entries, registers it in `install` (`builder.add_limit_group(...)`) or as an entry point in `j_perm.limit_groups`, and reads the values in its factories from `bctx.limits.<group>`. Users set them like the core ones: `Limits.strict().replace(sql={'max_rows': 100})`. See [Extending](Extending#limits-of-a-plugin). `builder.limit_groups()` lists every group an engine will have.

## What each limit protects against

**Endless or huge execution: `max_operations`, loops, recursion.** `max_operations` counts every executed step of a run, including steps inside loop bodies, branches, functions and functions called *from expressions* (`{"/x": {"$func": "f"}}`). The counter is shared by every copy of the context, so nested bodies, value evaluation and async parallel branches all count towards one total per run. Evaluating a value (templates, constructs) is not counted: it is part of the step that asked for it.

```python
from j_perm import EngineBuilder, Limits, build_default_engine

engine = EngineBuilder(limits=Limits(run={'max_operations': 100})).build()
engine.apply({"op": "while", "cond": True, "do": [{"/n": 1}]}, source={}, dest={})
# LimitRuntimeError: Operation limit exceeded: 101 operations executed, maximum allowed is 100

engine = build_default_engine(limits=Limits(ops={'max_loop_iterations': 5, 'max_foreach_items': 3}))
engine.apply({"op": "while", "cond": True, "do": []}, source={}, dest={})
# LimitRuntimeError: While loop exceeded maximum iterations (5)
engine.apply({"op": "foreach", "in": "/xs", "do": []}, source={"xs": [1, 2, 3, 4]}, dest={})
# LimitValueError: Foreach array size (4) exceeds maximum (3)

build_default_engine().apply('def f(n) { return 1 + f($(&:/n) + 1) }; /r = f(0)',
                             source={}, dest={})
# LimitRecursionError: Function recursion depth (51) exceeded maximum (50)
```

The default recursion depth is 50. If you raise it and CPython's stack runs out first, you still get a `LimitRecursionError` (with a hint to lower the limit or raise `sys.setrecursionlimit()`), not a raw `RecursionError` from deep inside the engine.

**Time: `timeout`.** The other limits bound counts and sizes, not time: a `$map` inside a `$map` is one step, and with 10 000 items each it runs for minutes even under `Limits.strict()`. Give the whole run a time limit, on the engine or per call; the smaller one counts, so a call can only tighten the limit of the engine:

```python
engine = EngineBuilder(limits=Limits(run={'timeout': 2.0})).build()
engine.apply({"op": "while", "cond": True, "do": [{"/r": {"$map": {"in": "${/l}", "expr": {"$add": [1, 1]}}}}]},
             source={"l": list(range(1000))}, dest={}, timeout=0.5)
# RunTimeoutError: the run exceeded its time limit of 0.5s
```

- The time is checked before every step and every evaluated value, inside functions and parallel branches too, and once more at the end of the run. A regex gets the smaller of `regex_timeout` and the time left.
- `RunTimeoutError` is a `LimitTimeoutError`: the spec cannot catch it. A `finally` block gets no extra time, so do not rely on it for releasing resources.
- In an async engine an `await` that lasts beyond the limit is cancelled. The `asyncio` timeouts of your application work as before.
- **One long call of Python code is not interrupted**: a blocking query, your own function, a sort of a huge list. The error comes when it returns. Handlers that start something long should pass on `ctx.engine.time_left(ctx)` (see [Extending](Extending#rules-for-plugin-authors)). For a hard guarantee run the engine in a separate process and kill it.
- The clock starts when `apply` is called (`make_context` for a context of your own), so parsing text steps counts. Changes already made to writable host namespaces are not undone, as with any error.

**Memory amplification: lists, strings, numbers.** A short spec can double a value in a loop. The arithmetic constructs check the size of their result **before** building it:

```python
engine = build_default_engine(limits=Limits(ops={'list_max_items': 1000}))
engine.apply(["/l = [1, 2, 3, 4, 5, 6, 7, 8]",
              "while true { /l = $(@:/l) + $(@:/l) }"], source={}, dest={})
# LimitValueError: Addition result list length 1024 exceeds limit of 1000
engine.apply({"/l": {"$mul": [[0], 10**9]}}, source={}, dest={})
# LimitValueError: List multiplication would create list of length 1000000000, exceeding limit of 1000

build_default_engine().apply({"/r": {"$pow": [999, 999]}}, source={}, dest={})
# LimitValueError: Power result exceeds numeric limit of 1000000000000000.0
```

`$pow` estimates the size of the result before computing it, so even `999 ** 999` fails instantly instead of building a huge integer.

**Decompression bombs: `deserialize_max_nodes`.** A few lines of YAML with nested aliases (`&a` / `*a`) expand into billions of values. `deserialize` counts the values while it un-shares aliases and stops at the limit. The limit fires even when the step has a `default`:

```python
BOMB = "\n".join(["a: &a [x, x, x, x, x, x, x, x, x]"] +
                 [f"{n}: &{n} [{', '.join(['*' + p] * 9)}]" for p, n in zip("abcdefg", "bcdefgh")])
engine.apply({"op": "deserialize", "value": BOMB, "format": "yaml", "path": "/d", "default": None},
             source={}, dest={})
# LimitValueError: deserialize: document expands to more than 1000000 values
```

Aliases are expanded into independent copies, so the result never contains shared sub-objects.

**ReDoS: `regex_timeout`, `regex_allowed_flags`, `regex_max_matches`.** Regex constructs run on the `regex` module with a per-operation timeout. A spec may only use the flags you allow, and `$regex_findall` stops after `regex_max_matches`. `$regex_replace` results are capped by `str_max_replace_result`.

```python
import re

engine = build_default_engine(limits=Limits(ops={'regex_timeout': 0.5, 'regex_allowed_flags': re.IGNORECASE, 'regex_max_matches': 100}))
engine.apply({"/m": {"$regex_search": {"pattern": "(a|aa)+$", "string": "a" * 60 + "b"}}},
             source={}, dest={})
# LimitTimeoutError: Regex operation exceeded timeout of 0.5s
engine.apply({"/m": {"$regex_match": {"pattern": "a.b", "string": "a\nb", "flags": re.DOTALL}}},
             source={}, dest={})
# ValueError: Regex flags re.DOTALL contain disallowed flags. Allowed flags bitmask: re.IGNORECASE
engine.apply({"/m": {"$regex_findall": {"pattern": ".", "string": "x" * 500}}}, source={}, dest={})
# LimitValueError: $regex_findall found more than 100 matches
```

A disallowed flag is a plain `ValueError` (a spec error), not a `LimitExceededError`.

**Strings: templates, split, join, replace.**

```python
engine = build_default_engine(limits=Limits(ops={'template_max_result': 20}))
engine.apply({"/t": "${/a}${/a}${/a}"}, source={"a": "1234567890"}, dest={})
# LimitValueError: template result of length 30 exceeds limit of 20

engine = build_default_engine(limits=Limits(ops={'str_max_split_results': 10}))
engine.apply({"/p": {"$str_split": {"string": "a," * 50, "delimiter": ","}}}, source={}, dest={})
# LimitValueError: Split operation would create 11 items, exceeding limit of 10
```

**Self-referencing data: `value_max_depth`.** In expand mode, data that refers to itself would be evaluated forever:

```python
build_default_engine().apply({"/x": "${/a}"}, source={"a": "${/b}", "b": "${/a}"}, dest={})
# LimitRecursionError: value_max_depth exceeded
```

### Not covered by a limit

Limits cap what a spec can *amplify*, not the size of what you hand in. Bound `source` and namespace data yourself (request size limits, schema validation). Writing to a large list index (`{"/a/5000000": 1}` on a list) pads the list with `null`s only up to `list_max_items`; beyond it the write raises `LimitValueError`.

## Limit errors

```
JPermError
└── LimitExceededError               ← catch this for "any limit"
    ├── LimitValueError       sizes, counts, magnitudes
    ├── LimitRuntimeError     max_operations, while iterations
    ├── LimitRecursionError   function depth, value_max_depth
    └── LimitTimeoutError     regex timeout
        └── RunTimeoutError   time limit of the run
```

Limit errors are a branch of their own: none of them is a `ValueError`, `RuntimeError`, `RecursionError` or `TimeoutError`, so an `except ValueError` around a run that handles bad input never mistakes a hit limit for it. Catch `LimitExceededError` (or one subclass) for limits.

```python
from j_perm import LimitExceededError

engine = build_default_engine(limits=Limits.strict())
try:
    engine.apply({"op": "while", "cond": True, "do": []}, source={}, dest={})
except LimitExceededError as err:
    type(err).__name__, isinstance(err, RuntimeError), err.j_perm_stack
    # ('LimitRuntimeError', False, ["{'op': 'while', 'cond': True, 'do': [0 items]}"])
```

**Limits are never defaults, and never caught by the spec.** `$default`, `default`, `ignore_missing` and similar fallbacks only cover a *missing* value. A limit error (like an `AccessDeniedError` or `NamespaceError`, see `FATAL_ERRORS` in [Errors-and-Debugging](Errors-and-Debugging)) always propagates: neither `op: try` nor a function's `on_failure` catches it (a `finally` block still runs). Only the host that called `apply` sees it:

```python
engine = build_default_engine(limits=Limits(ops={'regex_timeout': 0.2}))
slow = {"$regex_search": {"pattern": "(a|aa)+$", "string": "a" * 60 + "b"}}
engine.apply({"/m": {"$ref": "/missing", "$default": slow}}, source={}, dest={})
# LimitTimeoutError: Regex operation exceeded timeout of 0.2s
engine.apply({"op": "try", "do": [{"/m": slow}], "except": [{"/caught": "${&:/_error_type}"}]},
             source={}, dest={})
# LimitTimeoutError: Regex operation exceeded timeout of 0.2s
```

So a spec cannot catch a limit error and retry until it gets through.

## Evaluation mode is not a security boundary

`data="literal"` (or a `$literal` region) means values read from the data are not evaluated again. That fixes the *injection* problem shown above, but it is a statement about semantics, not a wall:

- The spec can opt back in with `$expand` / `$eval`, for example on an untrusted field:

  ```python
  literal.apply({"/greeting": {"$expand": "Hello, ${/name}!"}},
                source=user_input, dest={}, namespaces=SECRETS)
  # {'greeting': 'Hello, sk-123!'}
  ```

- An untrusted *spec* can read secrets directly, in any mode.

To keep something out of reach, use a [sandbox](Sandboxes): `read` rules for namespaces and paths, `constructs: deny eval` against `$expand` / `$eval`, and `policy=` when the spec itself is untrusted. See [Evaluation-Modes](Evaluation-Modes) for what the modes do.

## Checklist

- **Untrusted data:** `EngineBuilder(data="literal")` (or `$literal` regions). Wrap the code that processes the data in `$sandbox` with `read: deny` for secrets. Pass host namespaces only to runs that need them.
- **Untrusted specs:** `Limits.strict()` with a time limit, which no preset sets: `.replace(run={"timeout": 2.0})`. Pass `apply(policy=…)` with at least `read` rules and `constructs: {"deny": ["eval"]}`, plus `ops: {"deny": ["io"]}` if SQL is installed. Expose no namespace the spec should not see.
- **Access rules:** `CorePlugin(missing_paths="error")`, so a typo in `{"$not": "${/user/blockd}"}` raises instead of allowing access (see [Strict missing paths](Pointers-and-Namespaces#strict-missing-paths)). Treat any error of a rule as a denial.
- Catch `LimitExceededError` and `AccessDeniedError` (a `PermissionError`) at the boundary where you run foreign specs.
- Errors are not logged at `ERROR` by j-perm. Log or report them yourself (see [Errors-and-Debugging](Errors-and-Debugging)).
- Bound the size of `source` and namespace data you hand in.
