# j-perm benchmarks

Compares j-perm 2.0 with hand-written Python, `jmespath`, `glom`, `jq` (libjq
bindings), `jsonata-python` and `json-logic-qubit` on six transformation
scenarios. Results and analysis: [`docs/wiki/Benchmarks.md`](../docs/wiki/Benchmarks.md).

## Run

From the repository root:

```bash
python3 -m venv benchmarks/.venv && benchmarks/.venv/bin/pip install -r benchmarks/requirements.txt
benchmarks/.venv/bin/python benchmarks/run.py && benchmarks/.venv/bin/python benchmarks/charts.py
```

The published results measure the working tree (`results.json` records the git
HEAD, whether the tree was dirty and a hash of the imported sources). Add
`--rev <commit>` to benchmark a commit instead (exported with `git archive`).

`run.py` writes `benchmarks/results/results.json` (timings + machine info:
CPU, OS, Python, library versions, j-perm revision + source hash); `charts.py` renders
`docs/wiki/images/benchmarks-*.png` from it. A full run takes about 3–4
minutes on a desktop CPU.

j-perm is not pip-installed into the venv: the scripts import it from `src/`
and the JMESPath plugin from `plugins/j_perm_jmespath/src` (or from the
`--rev` export).

Options:

| Flag | Effect |
|---|---|
| `--quick` | skip N = 10 000 (about 1 minute) |
| `--only projection,tiny,setup` | run selected scenarios (`setup` = one-time costs) |
| `--tools jq,j-perm compiled` | run selected tools (the Python reference always runs) |
| `--batch 0.1` / `--repeats 7` | min seconds per timing batch / repeats for fast cases |
| `--out path.json` | write results elsewhere |
| `--rev REV` | benchmark git revision REV (exported to a temp dir) instead of the working tree; `JPERM_ROOT=dir` does the same for any directory with `src/` + `plugins/` |

## Files

| File | Contents |
|---|---|
| `scenarios.py` | input generators, the pure-Python reference and the spec for every tool per scenario |
| `run.py` | verification + timing harness |
| `charts.py` | matplotlib charts; `charts.py --tables` prints the markdown tables used in the wiki page |
| `profile_jperm.py` | `cProfile` of one j-perm scenario: `profile_jperm.py projection 1000 [literal]` |

## Method in short

- Every tool's output is checked against the Python reference (and the input
  is checked for mutation) before it is timed; a mismatch aborts the run.
- One-time work (compiling a jq program, `engine.compile`, building a
  JSONata expression) happens outside the timed call and is reported
  separately in the `setup` section.
- Timing uses `timeit` (GC off inside a batch); a batch lasts ≥ 0.1 s; the
  reported number is the median per-call time over 7 batches (5 if a call
  takes > 50 ms, 3 if > 0.5 s).
- At N = 10 000 only `j-perm compiled`, `j-perm literal compiled` and the
  alternative-idiom variants (`filter/map`, `+ jmespath plugin`) run, to keep
  the run short; the other j-perm variants are within 10% of
  `j-perm compiled` at N = 1 000.
