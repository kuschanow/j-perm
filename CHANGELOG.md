# Changelog

## 2.2.0

- **Time limit of a run:** `Limits(run={"timeout": 2.0})` for the engine and `apply(…, timeout=0.5)`
  for one call (also `apply_async`, compiled specs and `make_context`); the smaller one counts.
  Beyond it the run raises the new `RunTimeoutError`, a `LimitTimeoutError` that the spec cannot
  catch. There is no limit by default, `Limits.strict()` included. The time is checked between steps
  and values, a regex gets no more than the time left, and an async `await` is cancelled; one long
  blocking call of Python code is not interrupted.
- For handlers: `engine.time_left(ctx)` and `engine.check_time(ctx)`.

## 2.1.0

- **Strict missing paths:** with `CorePlugin(missing_paths="error")` reading a path that does not
  exist raises `PathNotFoundError` everywhere the language is lenient by default: `${/path}` (gives
  null), `{"/a": "/b"}` and `/a <- /b` (skipped), `foreach` over `in` (empty), and the `path`
  conditions of `if` / `while` (false). The spec allows a missing path explicitly: `$default`,
  `default`, `??`, `ignore_missing`, `$exists`, `exists: true`. Meant for access rules, where a typo
  in `{"$not": "${/user/blockd}"}` would make the condition true. The default (`"null"`) is unchanged.
  Operations of plugins can follow it with `ctx.engine.strict_paths`.
- `parse_text(src, strict_copy=True)` compiles `<-` like `<-!`.

## 2.0.2

- **Unknown constructs are errors.** A dict in a spec with a `$name` key but no installed construct
  raises the new `UnknownConstructError` (a `ValueError`) with a "did you mean" hint, like an
  unknown `op` already did. It used to be copied as data, so a typo in a condition
  (`{"$egq": [1, 2]}`) was silently true. Write such data as `{"$raw": {"$oid": "abc"}}`.
  Only the spec is checked: documents with `$oid`, `$schema`, … are read as before (`$expand`,
  which evaluates data as spec, does check it).
- **Unknown keys next to a construct are errors**: `{"$ref": "/a", "$defualt": 1}` raises
  `ValueError: $ref: unknown key '$defualt' next to it (allowed: $default, $raw)`; such keys were
  ignored. The allowed keys are in `j_perm.core_plugin.CORE_CONSTRUCT_KEYS`. Constructs of plugins
  opt in with `add_construct(…, keys=[…])`. Constructs found in data are not checked.
- **`$raw`, `$literal` and `$sandbox` values are final everywhere.** In *expand* mode such a value
  could still be evaluated with what surrounds it: `$raw` inside a dict or list
  (`{"m": {"$raw": "${/n}"}}` gave the value of `/n`), all three as an argument of a construct
  (`{"$if": true, "$then": {"$raw": "${/n}"}}`). Now they are kept. Values written to a document or
  passed to a function are data, as before.
- Fixed: `$literal` / `$sandbox` values used in a mixed string (`"a ${= literal($(/x))}"`), in
  `$concat` or as the pointer of `$ref` / `$exists` / `$select` leaked an internal wrapper
  (`"a FrozenValue('…')"`, `TypeError`).

## 2.0.1

- **The builder no longer knows the language.** `EngineBuilder` assembles engines from
  registrations; the j-perm language is `CorePlugin`, installed by default, and its options
  moved there: `EngineBuilder(core=CorePlugin(constructs=…, casters=…, text_syntax=…,
  text_values=…, text_containers=…))`. Passing them to `EngineBuilder` raises `TypeError` with
  that hint. `EngineBuilder(core=False)` is a bare engine; `core=` also takes another language
  plugin.
- The kinds of the language (`construct`, `caster`, `template_prefix`, `text_function`) and the
  limit group `ops` are defined by `CorePlugin`. New builder kinds: `value_handler` (the value
  pipeline is assembled from registrations) and `component` (replace the pointer `resolver` /
  `processor`). `RegistryKind(claims=…)` lets a kind reserve `name:` words against namespaces.
- `BuildContext.casters`, `.text_functions` and `.render` gave way to `bctx.entries(kind)`;
  `builder.ops` / `.constructs` / `.text_functions()` to `builder.registered(kind)`,
  `builder.entries(kind)` and `j_perm.core_plugin.text_functions(builder)`. `CorePlugin` and
  `CORE_OP_KEYS` live in `j_perm.core_plugin` (`CorePlugin` is still exported from `j_perm`).
- **Text of values in strings.** How a value is written when it becomes part of a string
  (splicing `"p, ${/x}"`, `$concat`, `$str_join`, the `str` cast) is a setting of the language:
  `CorePlugin(text_values={None: "null", True: "yes", False: "no"},
  text_containers="values" | "json" | "python")`. Any string can be given for `None`, `True`
  and `False`.
- **Changed default:** 2.0.0 wrote these values as JSON (`null`, `true`, `{"a": 1}`); the default
  is now Python's text everywhere (`None`, `True`, `{'a': 1}`). For `None` / `True` / `False`
  this is the 1.x behavior; lists and dicts spliced into a template were JSON in 1.x (while
  `$str_join` wrote them as Python text) — `text_containers="json"` gives that. For the 2.0.0 output use
  `EngineBuilder(core=CorePlugin(text_values={None: "null", True: "true", False: "false"},
  text_containers="json"))`.
- The `str` cast (`${str:/x}`, `str(...)`) writes values the same way as splicing.
- Argument errors of `sandbox(...)` in the text syntax are located `TextSyntaxError`s, like the
  argument errors of every other text function (they were plain `ValueError`s).
- **j-perm-sql 1.0.2** requires `j-perm>=2.0.1` (no change in the plugin itself; its tests use
  `CorePlugin(text_syntax=…)`). `j-perm-jmespath 1.0.0` works with 2.0.1 unchanged.
- Building an engine is faster (~0.35 ms): resolved limit groups are cached.

## 2.0.0

A breaking release that tightens the language before its public announcement.
Step-by-step upgrade instructions: [Migration from 1.x](https://github.com/kuschanow/j-perm/wiki/Migration-from-1.x).

### Packaging

- **JMESPath moved to a plugin.** `${? …}` templates need `pip install j-perm-jmespath` and
  `EngineBuilder().use(JmesPathPlugin())`; without it they raise an error with that hint.
  The core depends only on `regex`; YAML support is the optional `j-perm[yaml]` extra.
- `LICENSE` (MIT) in the core and both plugins; `j_perm.__version__`.

### Engine assembly

- **`EngineBuilder` with plugins:** `EngineBuilder(limits=…).use(PluginA()).use(PluginB()).build()`
  (or `.build_async()`). A plugin is an object with `install(builder)`. `build_default_engine()` /
  `build_default_async_engine()` remain as shortcuts.
- **Registry kinds.** Everything the builder collects is a registry kind with a pair of methods,
  `add_<kind>(…)` / `remove_<kind>(key)` (`remove_op`, `remove_construct`, `remove_stage`,
  `remove_namespace`, …), plus the generic `add(kind, …)` / `remove(kind, *keys)`. Removing a key
  that is not registered is an error. `remove_*` takes out exactly what is registered at that
  point (e.g. after a `.use()`).
- Plugins define their own kinds with `RegistryKind`; declared as a `j_perm.registries` entry point,
  their `add_*` / `remove_*` methods appear on every builder as soon as the package is installed.
- `builder.copy()` gives an independent builder to derive variants from;
  `builder.registered(kind)` / `builder.registry_kinds()` for introspection.
- The text syntax and the JSON shorthands are ordinary stages (`"parse_text"`,
  `"assign_shorthand"`, …) and can be removed like anything else.
- `EngineBuilder(constructs=…)` selects built-ins by group, name or pattern
  (`["refs", "logic", "$str_*"]`) or installs a `{"$name": fn}` mapping as is.
  `j_perm.construct_groups` exposes `CONSTRUCT_GROUPS` and `select_constructs`; the 1.x
  handler maps (`CORE_HANDLERS`, `get_all_handlers`, …) were removed, and so were the
  module-level handler instances built with default limits (`add_handler`, `map_handler`, …;
  the `make_*` factories remain), the `Stage` alias of `StageProcessor`, and the
  `register_text_stage` / `build_default_shorthand_stages` helpers (an engine assembled
  without the builder registers the stage classes itself).

### Text syntax

- **Braces and `;` instead of indentation.** Blocks are `{ … }`; statements are separated by a
  newline or `;`, so whole scripts fit on one line.
- A JSON object can be a statement of its own (`{"op": "custom", …}` among text steps).
  The `op "name"(…)` statement was removed — use a JSON step.
- `slice()` works on strings and lists (`lslice` was removed); regex functions take the string
  first: `regex_replace(string, pattern, replacement)`, like `replace` / `split` / `contains`.
- Calls are checked at parse time (arity, named arguments); syntax errors carry line and column.
- Syntax errors raise `TextSyntaxError` (a `SyntaxError`; 1.x raised a plain `ValueError`).

### Templates and evaluation

- `${= expression}` evaluates a text-syntax expression inside a template.
- A missing pointer that contains a spaced operator (`${/age >= 18}`) raises a `ValueError`
  suggesting `${= …}` instead of quietly giving `None`.
- Bodies of template languages — `${= …}` and plugin prefixes such as `${? …}` — balance braces
  and skip quoted literals, so JMESPath multiselect hashes work: `${? users[].{n: name}}`.
- Nested templates compose a pointer: `${/user/${/key}}` reads `/user/<value of /key>` (fixes 1.x,
  which returned the pointer text `"/user/…"` instead of reading it).
- `??` is a true null-coalesce (only `null` / missing falls through; `0 ?? 5` is `0`).
- The `bool` caster understands `"true"`, `"false"`, `"yes"`, `"no"`, … and rejects other strings.
- Evaluation modes: re-processing of computed values (expand) stays the default; one-pass
  literal evaluation is opt-in with `EngineBuilder(data="literal")` or a `$literal` / `literal { }`
  region.
- `copy` and the pointer shorthand (`{"/a": "/b"}`, text `/a <- /b`) move data unevaluated in both
  modes: templates and `$`-constructs inside the copied value are kept as they are (1.x processed
  them again). Read with `$ref` / `$(…)` to have them evaluated in expand mode.
- The result of `deserialize` is data: templates and `$`-constructs in the parsed text are not
  evaluated (1.x processed them). Use `$expand` on the result to evaluate it.
- `$coalesce`, `$concat`, `$expand`, `$literal` and `$sandbox` are constructs; 1.x copied dicts with
  these keys as data. Wrap such a dict in `$raw` to keep it literal.

### Namespaces and sandboxes

- **Named namespaces:** pointers are `[name:]path` — `source:` / `src:` / `s:` / `_:`,
  `dest:` / `d:` / `@:`, `args:` / `a:` / `&:`, `temp:` / `t:` / `!:`. Hosts add their own
  (`builder.add_namespace("secrets", …)`, `apply(namespaces={…})`), scripts create temporary ones
  (`namespace cache = {}`). Built-in and custom namespaces share one implementation
  (`writable`, `scope="run" | "context" | "frame"`, `copy_in`, read / write hooks).
- **Sandboxes:** `$sandbox` / `sandbox(…) { }` restricts a region of a spec by kind — `read`,
  `write`, `ops`, `constructs`, `functions`, `templates`, `namespaces` — with allow or deny lists,
  paths and groups. Plugins can register their own restriction kinds. Functions run with the
  caller's restrictions.
- Sandbox denials, limit violations and namespace errors (`j_perm.FATAL_ERRORS`) are never
  swallowed: not by `${…}` defaults, `ignore_missing`, `try`/`except` or `on_failure`.

### Functions

- `on_failure` is the function's own `except`: it runs in the function's frame (same `context`),
  sees `&:/_error_message` and `&:/_error_type`, and `return` inside it gives the result.
- A call used as a statement (`f()`) is a procedure call: the returned value is discarded. With
  the default `context: "copy"` the function's changes are applied only if it finishes without an
  error; `"shared"` writes in place; `"new"` leaves the caller's document alone.
- The recursion limit counts calls made from expressions too; when Python's own stack runs out
  first, a `LimitRecursionError` is raised.

### Operations and constructs

- Core operations reject unknown keys (`set: unknown key 'bogus'`), at apply and compile time.
- `set` with `create: false` fails when the parent is missing; strict `delete` of a missing path
  raises `PathNotFoundError`; `exec` does not pre-process inline `actions`.
- `$unique` / `distinct` compare dicts and lists by value; `$slice` accepts strings.
- Constructs that take an options dict reject unknown options and bare values of the wrong shape.

### Extending

- Text-syntax functions are a table per engine: `add_text_function(...)` / `remove_text_function(...)`;
  the core registers its own (`len`, `sort`, …) the same way, and every caster — a plugin's too — is
  callable as `name(x)`. A registered name wins over a user function of that name.
- `add_template_prefix(..., quotes=…)`: the quote characters of a template language. A prefix that
  starts a namespace or caster name is rejected at `build()`.

### Limits and safety

- `Limits` is grouped by owner: `run` (`max_operations`, `max_function_recursion_depth`,
  `value_max_depth`) and `ops` (every limit of an operation or construct):
  `Limits(run={"max_operations": 50_000}, ops={"regex_timeout": 1.0})`, `limits.ops.regex_timeout`.
  Plugins declare their own groups (`LimitGroup` / `LimitField` with default and strict values,
  `builder.add_limit_group(...)` or the `j_perm.limit_groups` entry point). Unknown groups and
  fields are rejected at `build()`.
- Closed limit bypasses: list doubling with `$add` / `$mul`, `$pow` (checked before computing),
  `$str_replace` with an empty `old`, `$regex_replace` result length, `$regex_findall` match
  count, template length, list padding by index, YAML alias bombs.
- One operation counter per run, shared by copies of the context and function calls.

### Async and performance

- Performance (numbers on the Benchmarks wiki page):
  - loops, branches and blocks no longer deep-copy the document on every step; `if` / `foreach` /
    `while` keep a rollback snapshot only inside `try` / `on_failure`, where it can be observed
    (this removed quadratic behaviour in loops that append to `dest`);
  - values without a `$` skip the value pipeline, and expand mode stops re-evaluating data that
    cannot contain spec, so the default mode is about as fast as `data="literal"`;
  - uncompiled text specs are parsed once and cached;
  - handler lookup no longer sorts on every step.
- An async-only handler on a sync engine raises a `TypeError` that points to `build_async()`.

### Errors and logging

- Errors carry the language call stack (`exc.j_perm_stack` and a traceback note) and are logged at
  `DEBUG`, not `ERROR` — the caller decides what to log.
- An exception hierarchy: `JPermError`, `PathNotFoundError`, `UnknownStepError`,
  `LimitExceededError` (`LimitValueError`, `LimitRuntimeError`, `LimitRecursionError`,
  `LimitTimeoutError`), `NamespaceError`, `AccessDeniedError`, `TextSyntaxError`;
  `FATAL_ERRORS` groups the ones that are never caught by the language. Limit errors are a
  branch of their own: 1.x raised `ValueError` / `RuntimeError` / `RecursionError` /
  `TimeoutError` for limits, 2.0 raises `LimitExceededError` subclasses that are none of those.

### Plugins

- **j-perm-sql:** installs through `EngineBuilder().use(SqlPlugin(executor))`
  (`install_sql` / `install_sql_write` were removed); pointers in SQL
  text accept named namespaces; `in ($(/ids))` expands a list to one placeholder per item.
- **j-perm-jmespath 1.0.0:** new package; queries see every namespace (`source`, `dest`,
  `secrets`, …) and obey sandboxes.
