# Benchmarks

How fast is j-perm 2.0 compared with hand-written Python and other JSON
transformation tools available from Python? This page reports measured numbers
for six common jobs, including the ones where j-perm does badly.

**Summary.** j-perm is still the slowest tool in most scenarios measured
here: on 10 000 records (Python 3.14) the default engine is **60–560× slower
than hand-written Python**, 3–5× slower than the C-backed `jq` and 8–14×
slower than `jmespath`. Against the pure-Python interpreters it is in the same
range: on par with `glom` and `jsonata-python` for deep restructuring (within
8%), 1.3–1.4× slower on projection, 1.3–4× slower on filter + map, about 3×
slower on aggregation, and on par with `jsonata-python` for string templating. Every scenario scales
linearly with input size. What j-perm
offers in return — specs as data, a full language, limits, sandboxes — is not a
performance feature; if per-record cost matters, it is the wrong tool for the
hot path.

All code is in [`benchmarks/`](https://github.com/kuschanow/j-perm/tree/master/benchmarks)
in the repository; every number below can be reproduced with two commands (see
[Reproducing](#reproducing)).

---

## Methodology

**Machine.** AMD Ryzen 7 7700 (8 cores / 16 threads), Arch Linux
(kernel 7.3.8, glibc 2.44), CPython 3.14.11 (the python-build-standalone
build `uv` installs; other versions: [Python versions](#python-versions)). Single-threaded runs on a normal desktop session (IDE,
browser and an Android emulator using about half a core were running). CPU
frequency: the `performance` governor with boost on, so the benchmark's core
ran at about 5.3 GHz (limit 5.39 GHz), 68–72 °C, no thermal throttling.
Between two full runs the same measurement differed by 2% in the median case
and by up to 13% (small, fast cases); treat differences below ~15% as noise.
One run of the quick suite on 3.14 measured conditional templating 23% slower
than every other run (48 ms vs 38–41 ms, with jsonata unchanged); that run
was repeated, so single outliers of this size are possible.
One-time costs are the median of 31 single calls with the garbage collector
off (as for the scenarios; with it on, one engine build varies by ±20%). They
were measured after the last change to the engine builder; the scenarios were
run again then, on every Python version, and moved by less than the noise
(−6% to +3%), so the scenario tables keep the run they were written from.

**Versions.**

| Library | Version | Notes |
|---|---|---|
| j-perm | 2.0.1 (working tree of `develop`, see below) | |
| jmespath | 1.1.0 | pure Python |
| glom | 25.12.0 | pure Python |
| jq | 1.13.0 | Python bindings to libjq (C) |
| jsonata-python | 0.7.2 | pure-Python port of JSONata |
| json-logic-qubit | 0.9.1 | pure Python |

**Source pinning.** The numbers are for the 2.0 working tree on `develop`
(`results.json` records the git HEAD, that the tree was dirty, and a sha256
over the imported source files). Add `run.py --rev <commit>` to measure a
committed revision instead.

**What is measured.** Wall time of *one* transformation call — input document
in, output document out — at N = 10, 1 000 and 10 000 records (scenario 6: a
single record). One-time work is done before timing and reported separately
([One-time costs](#one-time-costs)): compiling a jq program, building a JSONata
expression, `engine.compile(spec)`, building engines.

**Correctness first.** Before timing, every tool's output is compared with the
pure-Python reference (floats with a relative tolerance of 1e-9) and the input
is checked for mutation. A mismatch aborts the run.

**Timing.** `timeit.Timer(...).repeat()` (garbage collector off inside a
batch, as `timeit` does). A batch repeats the call until it lasts at least
0.1 s; the reported value is the **median per-call time** over 7 batches (5 if
one call takes > 50 ms, 3 if > 0.5 s). Raw results, including min/max, batch
size and repeats, are in `benchmarks/results/results.json`. The whole run took
about 2.5 minutes.

**Scope cut at N = 10 000.** To keep the run short, at N = 10 000 only
`j-perm compiled`, `j-perm literal compiled` and the alternative-idiom
variants (`filter/map`, `+ jmespath plugin`) run. At N = 1 000 the skipped
variants (interpreted, text, text compiled, sandbox, async, `$map`) are within
15% of `j-perm compiled` (the tiny document: within 35%) (see the [variants chart](#j-perm-variants)).

### Tools and variants

| Name | What runs per call |
|---|---|
| `python` | hand-written comprehension / loop — the reference |
| `jmespath` | `jmespath.compile(expr)` once, `.search(doc)` |
| `glom` | `glom(doc, spec)`; specs use Python lambdas where glom has no built-in (arithmetic, conditionals, string building) |
| `jq` | `jq.compile(prog)` once, `.input_value(doc).first()` — includes the bindings' conversion of the Python object to JSON text and back |
| `jsonata` | `jsonata.Jsonata(expr)` once, `.evaluate(doc)` |
| `json-logic` | `jsonLogic(rule, data)`; only where a rules language fits |
| `j-perm` | `engine.apply(json_spec, source=doc, dest={})` — default engine, interpreted every call |
| `j-perm compiled` | `c = engine.compile(json_spec)` once, `c.apply(source=doc, dest={})` |
| `j-perm text` | `engine.apply(text_spec, …)` — parsed on the first call, then served from the parse cache |
| `j-perm text compiled` | `engine.compile(text_spec)` once |
| `j-perm literal compiled` | same JSON spec on `EngineBuilder(data="literal").build()`, compiled |
| `j-perm sandbox compiled` | compiled, run with `policy={"read": {"deny": [...]}, "ops": {"deny": ["while", "exec"]}, "functions": {"deny": ["*"]}}` |
| `j-perm async compiled` | `build_default_async_engine()`, `await c.apply_async(...)` on a persistent event loop |
| `j-perm $map compiled` | scenario 1 written as one `$map` value instead of a `foreach` loop |
| `j-perm filter/map [literal] compiled` | scenario 2 written as `map(filter(...))` instead of `foreach` + `if` |
| `j-perm + jmespath plugin` | scenario 1 as one `${? JMESPath}` projection; scenario 3 with `${? JMESPath}` templates for the aggregates |

The exact spec for every tool and scenario is in `benchmarks/scenarios.py`.

### Scenarios

| # | Scenario | Input | Output |
|---|---|---|---|
| 1 | Projection / rename | N flat records (10 fields, one nested `address`) | N reshaped records: rename, nest `name` and `location` |
| 2 | Filter + map | same records | records with `active and age >= 18` → `{id, total: price * qty}` (~36% kept) |
| 3 | Aggregation + group-by | same records | `count`, `sum`/`avg` of `price`, `max` of `qty`, count per city |
| 4 | Deep restructuring | N orders, each nested 4–5 levels with 3 line items | new tree per order: values from 10 places, joined name, re-mapped line items |
| 5 | Conditional templating | same records | N strings `"First Last (adult\|minor, City)"` |
| 6 | Tiny document | 1 record | 4 fields incl. a nested object and a condition — per-call overhead |

The j-perm text specs (JSON equivalents are in `scenarios.py`):

```text
# 1. projection
foreach r in /records {
    /people[] = {
        id: $(&:/r/id),
        name: {first: $(&:/r/first), last: $(&:/r/last)},
        email: $(&:/r/email),
        location: {city: $(&:/r/address/city), zip: $(&:/r/address/zip)}
    }
}

# 2. filter + map (the loop form)
foreach r in /records {
    if $(&:/r/active) and $(&:/r/age) >= 18 {
        /orders[] = {id: $(&:/r/id), total: $(&:/r/price) * $(&:/r/qty)}
    }
}
# 2. filter + map (the expression form, "filter/map" variants)
/orders = map(filter($(/records), $(&:/r/active) and $(&:/r/age) >= 18, as: "r"),
              {id: $(&:/r/id), total: $(&:/r/price) * $(&:/r/qty)}, as: "r")

# 3. aggregation + group-by
/count = len($(/records))
/sum_price = sum(map($(/records), $(&:/r/price), as: "r"))
/avg_price = avg(map($(/records), $(&:/r/price), as: "r"))
/max_qty = max(map($(/records), $(&:/r/qty), as: "r"))
/by_city = {}
# + the group-by loop as a JSON step in the same spec list (see "awkward" below):
# {"op": "foreach", "in": "/records", "as": "r", "do": [
#   {"op": "set", "path": "/by_city/${&:/r/address/city}",
#    "value": {"$add": [{"$ref": "@:/by_city/${&:/r/address/city}", "$default": 0}, 1]}}]}

# 5. conditional templating
foreach r in /records {
    /labels[] = "${&:/r/first} ${&:/r/last} (" + ($(&:/r/age) >= 18 ? "adult" : "minor") + ", ${&:/r/address/city})"
}

# 6. tiny document
/id = $(/id)
/name = {first: $(/first), last: $(/last)}
/city = $(/address/city)
/status = $(/age) >= 18 ? "adult" : "minor"
```

### What each competitor could not express

| Tool | Skipped in | Reason |
|---|---|---|
| jmespath | 2 Filter + map | no arithmetic; `price * qty` needs a custom function |
| jmespath | 3 Aggregation | no group-by (count/sum/avg/max alone would work) |
| json-logic | 1, 3, 4, 6 | a rules language: evaluates to values or lists of values, cannot build objects |
| json-logic | 2 (partial) | the condition and `price * qty` are JSON Logic rules; iteration and building `{id, total}` are a Python comprehension |
| jsonpath-ng | all | query-only (selects values, cannot build an output document); installed, not benchmarked |
| panzi-json-logic | all | installs into the same `json_logic` module name as json-logic-qubit; only one can be used |

Workarounds that were accepted and are part of the numbers: jmespath uses the
`cond && 'a' || 'b'` idiom for conditionals (scenarios 5, 6); glom specs embed
Python lambdas for arithmetic, `avg`/`max`, string building and conditions — in
scenario 5 the entire label is a lambda, which is why glom is the fastest
non-Python tool there.

---

## Results

### Time per call vs input size

![Median time per call vs N, log-log, one panel per scenario](images/benchmarks-scaling.png)

Each line is one tool; both axes are logarithmic. Parallel lines mean the same
per-record cost scaling; the vertical distance is the constant factor. All
j-perm lines are straight: every scenario is linear in N.

### Slowdown relative to hand-written Python

![Slowdown factor vs hand-written Python at N = 10 000, per scenario](images/benchmarks-relative.png)

### Tables (median time per call)

#### 1. Projection / rename

| Tool | N=10 | N=1,000 | N=10,000 | per record, N=10,000 | × Python, N=10,000 |
|---|---:|---:|---:|---:|---:|
| python | 1.63 µs | 198 µs | 2.84 ms | 0.284 µs | 1 |
| jmespath | 35.7 µs | 3.38 ms | 35.4 ms | 3.54 µs | 12 |
| glom | 363 µs | 34.7 ms | 363 ms | 36.3 µs | 128 |
| jq | 136 µs | 13.4 ms | 156 ms | 15.6 µs | 55 |
| jsonata | 399 µs | 38.7 ms | 393 ms | 39.3 µs | 138 |
| j-perm | 542 µs | 51.8 ms | — | — | — |
| j-perm compiled | 507 µs | 49.4 ms | 492 ms | 49.2 µs | 173 |
| j-perm text | 534 µs | 50.9 ms | — | — | — |
| j-perm text compiled | 512 µs | 49.4 ms | — | — | — |
| j-perm literal compiled | 513 µs | 48.6 ms | 494 ms | 49.4 µs | 174 |
| j-perm sandbox compiled | 591 µs | 55.5 ms | — | — | — |
| j-perm $map compiled | 502 µs | 47.8 ms | — | — | — |
| j-perm + jmespath plugin | 109 µs | 8.75 ms | 94.2 ms | 9.42 µs | 33 |

#### 2. Filter + map

| Tool | N=10 | N=1,000 | N=10,000 | per record, N=10,000 | × Python, N=10,000 |
|---|---:|---:|---:|---:|---:|
| python | 0.639 µs | 51.2 µs | 639 µs | 0.0639 µs | 1 |
| glom | 88 µs | 6.52 ms | 70.7 ms | 7.07 µs | 111 |
| jq | 97.2 µs | 9.17 ms | 99.5 ms | 9.95 µs | 156 |
| jsonata | 263 µs | 22.7 ms | 229 ms | 22.9 µs | 358 |
| json-logic | 35.8 µs | 2.92 ms | 30.3 ms | 3.03 µs | 47 |
| j-perm | 412 µs | 31.8 ms | — | — | — |
| j-perm compiled | 369 µs | 28.4 ms | 290 ms | 29 µs | 454 |
| j-perm text | 417 µs | 31.3 ms | — | — | — |
| j-perm text compiled | 369 µs | 28.5 ms | — | — | — |
| j-perm literal compiled | 368 µs | 28.3 ms | 282 ms | 28.2 µs | 442 |
| j-perm async compiled | 413 µs | 31.9 ms | — | — | — |
| j-perm filter/map compiled | 357 µs | 28.2 ms | 284 ms | 28.4 µs | 444 |
| j-perm filter/map literal compiled | 355 µs | 28.4 ms | 285 ms | 28.5 µs | 446 |

#### 3. Aggregation + group-by

| Tool | N=10 | N=1,000 | N=10,000 | per record, N=10,000 | × Python, N=10,000 |
|---|---:|---:|---:|---:|---:|
| python | 1.18 µs | 97 µs | 1.09 ms | 0.109 µs | 1 |
| glom | 231 µs | 19.4 ms | 205 ms | 20.5 µs | 189 |
| jq | 150 µs | 11.9 ms | 133 ms | 13.3 µs | 122 |
| jsonata | 264 µs | 19.4 ms | 216 ms | 21.6 µs | 198 |
| j-perm | 708 µs | 60.1 ms | — | — | — |
| j-perm compiled | 678 µs | 58.7 ms | 607 ms | 60.7 µs | 558 |
| j-perm text | 737 µs | 59.7 ms | — | — | — |
| j-perm text compiled | 708 µs | 59.6 ms | — | — | — |
| j-perm literal compiled | 696 µs | 59.1 ms | 600 ms | 60 µs | 552 |
| j-perm + jmespath plugin | 416 µs | 31.5 ms | 300 ms | 30 µs | 276 |

#### 4. Deep restructuring

| Tool | N=10 | N=1,000 | N=10,000 | per record, N=10,000 | × Python, N=10,000 |
|---|---:|---:|---:|---:|---:|
| python | 5.99 µs | 812 µs | 24.2 ms | 2.42 µs | 1 |
| jmespath | 151 µs | 16.8 ms | 172 ms | 17.2 µs | 7 |
| glom | 1.3 ms | 133 ms | 1.36 s | 136 µs | 56 |
| jq | 381 µs | 39.7 ms | 441 ms | 44.1 µs | 18 |
| jsonata | 1.33 ms | 139 ms | 1.37 s | 137 µs | 56 |
| j-perm | 1.48 ms | 148 ms | — | — | — |
| j-perm compiled | 1.46 ms | 148 ms | 1.47 s | 147 µs | 60 |
| j-perm text | 1.5 ms | 142 ms | — | — | — |
| j-perm text compiled | 1.47 ms | 142 ms | — | — | — |
| j-perm literal compiled | 1.45 ms | 140 ms | 1.42 s | 142 µs | 59 |

#### 5. Conditional templating

| Tool | N=10 | N=1,000 | N=10,000 | per record, N=10,000 | × Python, N=10,000 |
|---|---:|---:|---:|---:|---:|
| python | 0.965 µs | 105 µs | 1.08 ms | 0.108 µs | 1 |
| jmespath | 50.2 µs | 4.71 ms | 47.9 ms | 4.79 µs | 44 |
| glom | 21.2 µs | 1.37 ms | 13.4 ms | 1.34 µs | 12 |
| jq | 114 µs | 11.6 ms | 121 ms | 12.1 µs | 112 |
| jsonata | 394 µs | 39.7 ms | 391 ms | 39.1 µs | 362 |
| json-logic | 52.6 µs | 5.56 ms | 53.9 ms | 5.39 µs | 50 |
| j-perm | 430 µs | 40.4 ms | — | — | — |
| j-perm compiled | 417 µs | 38.2 ms | 379 ms | 37.9 µs | 352 |
| j-perm text | 470 µs | 42.8 ms | — | — | — |
| j-perm text compiled | 450 µs | 41.7 ms | — | — | — |
| j-perm literal compiled | 395 µs | 38.4 ms | 378 ms | 37.8 µs | 350 |

#### 6. Tiny document (per-call overhead)

| Tool | N=1 | per record, N=1 | × Python, N=1 |
|---|---:|---:|---:|
| python | 0.13 µs | 0.13 µs | 1 |
| jmespath | 5.38 µs | 5.38 µs | 41 |
| glom | 17.2 µs | 17.2 µs | 132 |
| jq | 13.2 µs | 13.2 µs | 101 |
| jsonata | 35.8 µs | 35.8 µs | 275 |
| j-perm | 53.5 µs | 53.5 µs | 410 |
| j-perm compiled | 48.3 µs | 48.3 µs | 370 |
| j-perm text | 58.5 µs | 58.5 µs | 448 |
| j-perm text compiled | 48.5 µs | 48.5 µs | 372 |
| j-perm literal compiled | 48.2 µs | 48.2 µs | 369 |
| j-perm sandbox compiled | 64.4 µs | 64.4 µs | 494 |
| j-perm async compiled | 58.8 µs | 58.8 µs | 451 |

### j-perm variants

![j-perm variants relative to j-perm compiled, per scenario, at N = 1 000](images/benchmarks-jperm-variants.png)

Ratios at N = 1 000 (N = 1 for the tiny document); `j-perm compiled` = 1.00.
The idiom matters little: `foreach` + `if` vs `map(filter(...))`,
`foreach` + append vs `$map`, and the default vs the literal evaluation mode
are all within a few percent of each other.

### Python versions

j-perm supports Python 3.10–3.14. The quick suite (N = 10 and 1 000) was run on
each of them on the same machine, with the interpreters `uv` installs
(python-build-standalone builds: 3.10.22, 3.11.16, 3.12.13, 3.13.15, 3.14.11).
Median time per call of `j-perm compiled` at N = 1 000:

| Scenario | 3.10 | 3.11 | 3.12 | 3.13 | 3.14 | 3.10 → 3.14 |
|---|---:|---:|---:|---:|---:|---:|
| 1. Projection | 79.7 ms | 56.8 ms | 51.6 ms | 50.6 ms | 49.6 ms | 1.61× |
| 2. Filter + map | 46.3 ms | 32.3 ms | 29.1 ms | 28.9 ms | 28.8 ms | 1.60× |
| 3. Aggregation | 102.0 ms | 73.9 ms | 65.5 ms | 66.0 ms | 58.4 ms | 1.75× |
| 4. Deep restructuring | 235.6 ms | 169.7 ms | 147.4 ms | 143.8 ms | 144.2 ms | 1.63× |
| 5. Conditional templating | 62.9 ms | 43.6 ms | 38.8 ms | 39.4 ms | 38.5 ms | 1.64× |
| 6. Tiny document (N = 1) | 80.8 µs | 58.3 µs | 50.0 µs | 49.6 µs | 49.7 µs | 1.63× |

- **3.10 is the slowest by far**: 1.6–1.75× slower than 3.14 (and 1.4×
  slower than 3.11, the release with the "faster CPython" interpreter work).
- **3.12 is 10–17% faster than 3.11, 3.13 is on par with 3.12, and 3.14 adds
  another 0–13%** (aggregation gains the most).
- **Relative standing is about the same on every version.** The C-backed `jq`
  does not change with the interpreter; the pure-Python tools follow the same
  curve as j-perm (`jsonata-python` gains about as much from 3.11 to 3.14,
  `glom` and `jmespath` stay flat after 3.11).

Raw results: `benchmarks/results/python-3.1x.json`.

### One-time costs

![One-time costs: engine build, parse, compile](images/benchmarks-setup.png)

| One-time operation | Median |
|---|---:|
| j-perm: engine.compile(restructure JSON spec) | 6.41 µs |
| j-perm: engine.compile(tiny JSON spec) | 7.85 µs |
| j-perm: engine.compile(restructure text spec) | 14.9 µs |
| jmespath: parse(restructure expression), uncached | 75.3 µs |
| j-perm: EngineBuilder().use(JmesPathPlugin()).build() | 325 µs |
| j-perm: EngineBuilder(data='literal').build() | 330 µs |
| jsonata: Jsonata(restructure expression) | 362 µs |
| j-perm: build_default_engine() | 382 µs |
| jq: jq.compile(restructure program) | 819 µs |
| j-perm: parse_text(tiny text spec), uncached | 1.96 ms |
| j-perm: parse_text(restructure text spec), uncached | 5.73 ms |

`engine.compile(text spec)` above hits the parse cache (the suite compiles the
same text repeatedly); the first compile of a text costs its parse, the
`parse_text` rows.

---

## Where j-perm is strong

- **Expressiveness.** j-perm expressed all six scenarios without host-language
  code. jmespath could not do arithmetic or group-by; JSON Logic cannot build
  objects at all; glom needed Python lambdas for arithmetic, averages and
  string building. Only jq and JSONata matched j-perm on coverage.
- **Competitive with the pure-Python interpreters.** At N = 10 000 j-perm was
  as fast as `glom` and `jsonata-python` on deep restructuring (1.47 s vs
  1.36 s and 1.37 s), as fast as `jsonata-python` on conditional templating
  (379 ms vs 391 ms), and within 25–40% of both on projection.
- **Cheap setup.** Building an engine takes ~0.35 ms, about as long as
  building a JSONata expression (0.36 ms) and less than compiling a jq program
  (0.82 ms); compiling a JSON spec on a built engine takes 6–8 µs. Specs are plain data, so they can be stored,
  generated, and compiled when they are loaded.
- **Predictable cost.** Every scenario scales linearly, and the choice of
  idiom (`foreach` vs `$map` / `filter`, default vs literal mode, compiled vs
  interpreted) changes the time by a few percent, not by multiples.
- **Sandboxes and async cost little.** A host `policy` (read / ops / function
  restrictions) added 12% at N = 1 000 (projection) and 33% on the tiny
  document. The async engine was 13% slower on filter + map at N = 1 000 and
  22% slower on the tiny document. The resource limits are on in every j-perm
  number above.
- **An escape hatch to a faster engine.** Delegating to the JMESPath plugin
  was 5.2× faster than the native form for projection
  (`${?source.records[].{…}}`, 94 ms vs 492 ms at N = 10 000) and 2× faster
  for the aggregates.

## Where j-perm is weak

- **Raw speed.** At N = 10 000 the compiled engine is 60–560× slower than
  hand-written Python; per record it spends 29–147 µs where Python spends
  0.06–2.4 µs.
- **Against the fast tools.** Versus `jq`: 2.9–4.6× slower. Versus
  `jmespath` where it applies: 7.9–14× slower. Versus `json-logic` on the two
  scenarios it covers: 7–9.6× slower.
- **Against glom where glom runs Python.** Conditional templating is 28×
  slower than glom, whose spec there is a plain Python lambda; filter + map and
  aggregation are 3–4× slower than glom.
- **Per-call overhead.** A 4-field transform of one record costs ~48 µs
  compiled, against 5 µs for jmespath and 13 µs for jq. j-perm is not
  suitable for very high call rates on small documents.
- **`engine.compile` helps little.** Compiled vs interpreted differs by
  0–12%: compilation removes stage processing and handler resolution for
  *steps*, but most of the time goes into evaluating *values* (`$ref`,
  `${…}`, containers, constructs), which is the same in both.
- **The first parse of a text spec is slow.** The text parser is an Earley
  parser: a 4-line spec takes 2.0 ms, a 20-line one 5.7 ms. Later calls with
  the same text hit the cache, but a service that builds many different text
  specs pays this every time.

## Scenarios that were awkward in j-perm

- **Group-by (scenario 3).** The text syntax has no computed target path:
  `/by_city/${…} = …` does not parse, and `$( … )` accepts only a literal
  pointer. The step is written as a JSON step inside the text spec,
  `{"op": "set", "path": "/by_city/${&:/r/address/city}", …}`; the natural
  statement (`/by_city/<city> += 1`) cannot be written.
Everything else (projection, nested restructuring with an inner `map`,
string building with a ternary) was direct to write in both the JSON and the
text syntax.

## Hotspots found by profiling

`benchmarks/profile_jperm.py <scenario> <N> [literal]` reproduces these
(`cProfile`, compiled spec, after one warm-up call; profiled times are
inflated by the profiler).

Where the time goes (N = 1 000):

1. **`$ref` deep-copies what it reads.** In aggregation `$(/records)` is read
   four times, so the whole input list is copied four times per call;
   `copy.deepcopy` is the top function by own time (120 033 calls). The copy
   keeps data read from `source` / `dest` from being aliased into the output.
2. **Per-value dispatch.** Each value goes through `process_value`, a context
   copy and the value pipeline; in deep restructuring this is ~57 000
   `process_value` calls and ~26 000 context copies per call.
3. **Pointer resolution.** `_get_pointer` parses each pointer string on every
   read (17 002 calls in deep restructuring).

## Practical advice from these numbers

- Compile specs that run many times (`engine.compile`); it is a modest win
  for JSON specs and avoids the first parse for text specs.
- Write the spec in whatever idiom reads best — loops vs `$map` / `filter`,
  default vs literal mode differ little in speed.
- For big projections and aggregates, the JMESPath plugin is 2–5× faster than
  the native constructs.
- If a transformation runs on large inputs or at high call rates and does not
  need specs-as-data or sandboxing, hand-written Python, jq or jmespath will
  be one to two orders of magnitude faster.

---

## Reproducing

From the repository root:

```bash
python3 -m venv benchmarks/.venv && benchmarks/.venv/bin/pip install -r benchmarks/requirements.txt
benchmarks/.venv/bin/python benchmarks/run.py && benchmarks/.venv/bin/python benchmarks/charts.py
```

Add `--rev <commit>` to measure a committed revision instead of the working tree. `run.py --quick` skips N = 10 000 (about a minute); `charts.py --tables` prints
the tables on this page from `results.json`. See `benchmarks/README.md` for
all options.
