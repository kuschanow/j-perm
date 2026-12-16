# Benchmarks

How fast is j-perm 2.0 compared with hand-written Python and other JSON
transformation tools available from Python? This page reports measured numbers
for six common jobs, including the ones where j-perm does badly.

**Summary.** j-perm is still the slowest tool in most scenarios measured
here: on 10 000 records (Python 3.14) the default engine is **80–530× slower
than hand-written Python**, 3–5× slower than the C-backed `jq` and 9–15×
slower than `jmespath`. Against the pure-Python interpreters it is in the same
range: on par with `glom` and `jsonata-python` for deep restructuring (within
7%), 1.3–1.4× slower on projection, 1.3–4× slower on filter + map, about 3×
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
browser and an Android emulator using about half a core were running); CPU
frequency scaling was not pinned. Between two full runs the same measurement
differed by 2% in the median case and by up to 13% (small, fast cases); treat
differences below ~15% as noise.

**Versions.**

| Library | Version | Notes |
|---|---|---|
| j-perm | 2.0.0 (working tree of `develop`, see below) | |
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
about 3 minutes.

**Scope cut at N = 10 000.** To keep the run short, at N = 10 000 only
`j-perm compiled`, `j-perm literal compiled` and the alternative-idiom
variants (`filter/map`, `+ jmespath plugin`) run. At N = 1 000 the skipped
variants (interpreted, text, text compiled, sandbox, async, `$map`) are within
20% of `j-perm compiled` (see the [variants chart](#j-perm-variants)).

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
| python | 2.35 µs | 281 µs | 4.23 ms | 0.423 µs | 1 |
| jmespath | 51.8 µs | 4.74 ms | 49.3 ms | 4.93 µs | 12 |
| glom | 541 µs | 52.3 ms | 530 ms | 53 µs | 125 |
| jq | 188 µs | 19.3 ms | 211 ms | 21.1 µs | 50 |
| jsonata | 594 µs | 59.7 ms | 585 ms | 58.5 µs | 138 |
| j-perm | 820 µs | 79 ms | — | — | — |
| j-perm compiled | 762 µs | 74.2 ms | 738 ms | 73.8 µs | 174 |
| j-perm text | 810 µs | 76.8 ms | — | — | — |
| j-perm text compiled | 760 µs | 73.9 ms | — | — | — |
| j-perm literal compiled | 759 µs | 73.9 ms | 735 ms | 73.5 µs | 174 |
| j-perm sandbox compiled | 890 µs | 82.6 ms | — | — | — |
| j-perm $map compiled | 746 µs | 71.8 ms | — | — | — |
| j-perm + jmespath plugin | 164 µs | 13.3 ms | 143 ms | 14.3 µs | 34 |

#### 2. Filter + map

| Tool | N=10 | N=1,000 | N=10,000 | per record, N=10,000 | × Python, N=10,000 |
|---|---:|---:|---:|---:|---:|
| python | 0.997 µs | 81.5 µs | 969 µs | 0.0969 µs | 1 |
| glom | 134 µs | 9.93 ms | 106 ms | 10.6 µs | 110 |
| jq | 137 µs | 13.5 ms | 135 ms | 13.5 µs | 139 |
| jsonata | 402 µs | 33.9 ms | 340 ms | 34 µs | 351 |
| json-logic | 57 µs | 4.66 ms | 49.1 ms | 4.91 µs | 51 |
| j-perm | 615 µs | 49.4 ms | — | — | — |
| j-perm compiled | 550 µs | 44.2 ms | 434 ms | 43.4 µs | 448 |
| j-perm text | 622 µs | 49.8 ms | — | — | — |
| j-perm text compiled | 550 µs | 43.5 ms | — | — | — |
| j-perm literal compiled | 549 µs | 42.7 ms | 438 ms | 43.8 µs | 452 |
| j-perm async compiled | 595 µs | 44.9 ms | — | — | — |
| j-perm filter/map compiled | 552 µs | 41.8 ms | 438 ms | 43.8 µs | 452 |
| j-perm filter/map literal compiled | 536 µs | 42.4 ms | 430 ms | 43 µs | 444 |

#### 3. Aggregation + group-by

| Tool | N=10 | N=1,000 | N=10,000 | per record, N=10,000 | × Python, N=10,000 |
|---|---:|---:|---:|---:|---:|
| python | 2.02 µs | 152 µs | 1.71 ms | 0.171 µs | 1 |
| glom | 344 µs | 27.9 ms | 304 ms | 30.4 µs | 178 |
| jq | 218 µs | 17.3 ms | 187 ms | 18.7 µs | 109 |
| jsonata | 402 µs | 29.3 ms | 323 ms | 32.3 µs | 188 |
| j-perm | 1.11 ms | 91.1 ms | — | — | — |
| j-perm compiled | 1.06 ms | 90.2 ms | 908 ms | 90.8 µs | 530 |
| j-perm text | 1.18 ms | 93.2 ms | — | — | — |
| j-perm text compiled | 1.11 ms | 91.4 ms | — | — | — |
| j-perm literal compiled | 1.04 ms | 90.6 ms | 909 ms | 90.9 µs | 530 |
| j-perm + jmespath plugin | 654 µs | 47.4 ms | 475 ms | 47.5 µs | 277 |

#### 4. Deep restructuring

| Tool | N=10 | N=1,000 | N=10,000 | per record, N=10,000 | × Python, N=10,000 |
|---|---:|---:|---:|---:|---:|
| python | 8.97 µs | 1.17 ms | 27.9 ms | 2.79 µs | 1 |
| jmespath | 221 µs | 22.4 ms | 236 ms | 23.6 µs | 8 |
| glom | 1.96 ms | 200 ms | 2.06 s | 206 µs | 74 |
| jq | 525 µs | 55.3 ms | 616 ms | 61.6 µs | 22 |
| jsonata | 2.03 ms | 206 ms | 2.09 s | 209 µs | 75 |
| j-perm | 2.24 ms | 222 ms | — | — | — |
| j-perm compiled | 2.16 ms | 214 ms | 2.20 s | 220 µs | 79 |
| j-perm text | 2.2 ms | 218 ms | — | — | — |
| j-perm text compiled | 2.18 ms | 213 ms | — | — | — |
| j-perm literal compiled | 2.12 ms | 212 ms | 2.18 s | 218 µs | 78 |

#### 5. Conditional templating

| Tool | N=10 | N=1,000 | N=10,000 | per record, N=10,000 | × Python, N=10,000 |
|---|---:|---:|---:|---:|---:|
| python | 1.42 µs | 158 µs | 1.57 ms | 0.157 µs | 1 |
| jmespath | 71.1 µs | 6.68 ms | 68.1 ms | 6.81 µs | 43 |
| glom | 31.9 µs | 2.03 ms | 20.3 ms | 2.03 µs | 13 |
| jq | 163 µs | 16 ms | 167 ms | 16.7 µs | 106 |
| jsonata | 605 µs | 58.9 ms | 592 ms | 59.2 µs | 378 |
| json-logic | 79.3 µs | 7.79 ms | 76.8 ms | 7.68 µs | 49 |
| j-perm | 676 µs | 63.6 ms | — | — | — |
| j-perm compiled | 612 µs | 63.5 ms | 577 ms | 57.7 µs | 368 |
| j-perm text | 717 µs | 71.6 ms | — | — | — |
| j-perm text compiled | 684 µs | 65.6 ms | — | — | — |
| j-perm literal compiled | 618 µs | 60.5 ms | 575 ms | 57.5 µs | 367 |

#### 6. Tiny document (per-call overhead)

| Tool | N=1 | per record, N=1 | × Python, N=1 |
|---|---:|---:|---:|
| python | 0.204 µs | 0.204 µs | 1 |
| jmespath | 8.4 µs | 8.4 µs | 41 |
| glom | 28.1 µs | 28.1 µs | 138 |
| jq | 19.3 µs | 19.3 µs | 95 |
| jsonata | 55 µs | 55 µs | 270 |
| j-perm | 81.5 µs | 81.5 µs | 400 |
| j-perm compiled | 72.9 µs | 72.9 µs | 358 |
| j-perm text | 89 µs | 89 µs | 437 |
| j-perm text compiled | 73.5 µs | 73.5 µs | 361 |
| j-perm literal compiled | 72.4 µs | 72.4 µs | 355 |
| j-perm sandbox compiled | 97.1 µs | 97.1 µs | 476 |
| j-perm async compiled | 84.9 µs | 84.9 µs | 417 |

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
| 1. Projection | 112.6 ms | 81.2 ms | 73.5 ms | 73.3 ms | 71.7 ms | 1.57× |
| 2. Filter + map | 69.4 ms | 46.7 ms | 42.4 ms | 42.3 ms | 42.0 ms | 1.65× |
| 3. Aggregation | 151.1 ms | 107.2 ms | 97.2 ms | 96.5 ms | 83.3 ms | 1.81× |
| 4. Deep restructuring | 329.6 ms | 240.0 ms | 215.8 ms | 216.4 ms | 202.9 ms | 1.62× |
| 5. Conditional templating | 88.5 ms | 62.7 ms | 57.0 ms | 56.3 ms | 55.7 ms | 1.59× |
| 6. Tiny document (N = 1) | 115.2 µs | 83.6 µs | 73.9 µs | 72.7 µs | 69.8 µs | 1.65× |

- **3.10 is the slowest by far**: about 1.6× slower than 3.14 (and 1.4× slower
  than 3.11, the release with the "faster CPython" interpreter work).
- **3.12 is ~10% faster than 3.11, 3.13 is on par with 3.12, and 3.14 adds
  another 1–14%** (aggregation gains the most).
- **Relative standing is about the same on every version.** The C-backed `jq`
  does not change with the interpreter; the pure-Python tools follow the same
  curve as j-perm (`jsonata-python` gains about as much from 3.11 to 3.14,
  `glom` and `jmespath` stay flat after 3.11).
- The interpreter build matters as well: a locally built CPython 3.11.0 (GCC)
  was about 13% slower than the python-build-standalone 3.11.16 here
  (projection: 93.6 ms vs 81.2 ms).

Raw results: `benchmarks/results/python-3.1x.json`.

### One-time costs

![One-time costs: engine build, parse, compile](images/benchmarks-setup.png)

| One-time operation | Median |
|---|---:|
| j-perm: `engine.compile(restructure JSON spec)` | 9.82 µs |
| j-perm: `engine.compile(tiny JSON spec)` | 11.7 µs |
| j-perm: `engine.compile(restructure text spec)` | 22.2 µs |
| jmespath: `parse(restructure expression), uncached` | 122 µs |
| j-perm: `EngineBuilder().use(JmesPathPlugin()).build()` | 353 µs |
| j-perm: `EngineBuilder(data='literal').build()` | 354 µs |
| j-perm: `build_default_engine()` | 372 µs |
| jsonata: `Jsonata(restructure expression)` | 550 µs |
| jq: `jq.compile(restructure program)` | 1.24 ms |
| j-perm: `parse_text(tiny text spec)` | 2.83 ms |
| j-perm: `parse_text(restructure text spec)` | 8.67 ms |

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
  as fast as `glom` and `jsonata-python` on deep restructuring (2.20 s vs
  2.06 s and 2.09 s), as fast as `jsonata-python` on conditional templating
  (577 ms vs 592 ms), and within 30–40% of both on projection.
- **Cheap setup.** Building an engine takes ~0.35 ms and compiling a JSON
  spec 10–12 µs — less than compiling a jq program (1.2 ms) or a JSONata
  expression (0.55 ms). Specs are plain data, so they can be stored,
  generated, and compiled when they are loaded.
- **Predictable cost.** Every scenario scales linearly, and the choice of
  idiom (`foreach` vs `$map` / `filter`, default vs literal mode, compiled vs
  interpreted) changes the time by a few percent, not by multiples.
- **Sandboxes and async cost little.** A host `policy` (read / ops / function
  restrictions) added 11% at N = 1 000 (projection) and 33% on the tiny
  document. The async engine was 2% slower on filter + map at N = 1 000 and
  16% slower on the tiny document. The resource limits are on in every j-perm
  number above.
- **An escape hatch to a faster engine.** Delegating to the JMESPath plugin
  was 5.2× faster than the native form for projection
  (`${?source.records[].{…}}`, 143 ms vs 738 ms at N = 10 000) and 1.9× faster
  for the aggregates.

## Where j-perm is weak

- **Raw speed.** At N = 10 000 the compiled engine is 80–530× slower than
  hand-written Python; per record it spends 43–220 µs where Python spends
  0.1–2.8 µs.
- **Against the fast tools.** Versus `jq`: 3.2–4.9× slower. Versus
  `jmespath` where it applies: 8.5–15× slower. Versus `json-logic` on the two
  scenarios it covers: 7.5–9× slower.
- **Against glom where glom runs Python.** Conditional templating is 28×
  slower than glom, whose spec there is a plain Python lambda; filter + map and
  aggregation are 3–4× slower than glom.
- **Per-call overhead.** A 4-field transform of one record costs ~73 µs
  compiled, against 8 µs for jmespath and 19 µs for jq. j-perm is not
  suitable for very high call rates on small documents.
- **`engine.compile` helps little.** Compiled vs interpreted differs by
  0–13%: compilation removes stage processing and handler resolution for
  *steps*, but most of the time goes into evaluating *values* (`$ref`,
  `${…}`, containers, constructs), which is the same in both.
- **The first parse of a text spec is slow.** The text parser is an Earley
  parser: a 4-line spec takes 2.8 ms, a 20-line one 8.7 ms. Later calls with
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
