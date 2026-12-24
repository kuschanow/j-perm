"""Run every benchmark scenario, verify outputs, write results/results.json.

    benchmarks/.venv/bin/python benchmarks/run.py            # full run
    benchmarks/.venv/bin/python benchmarks/run.py --quick    # sizes 10 and 1000 only
    benchmarks/.venv/bin/python benchmarks/run.py --only projection,tiny
    benchmarks/.venv/bin/python benchmarks/run.py --rev a78d9e3   # a committed revision

Method (per scenario × tool × size):

1. Build the tool's spec once (compile / parse / build) and time that once
   ("setup", a cold single measurement).
2. Call it once on the input and assert the output equals the pure-Python
   reference (floats with a relative tolerance), and that the input document
   was not mutated.
3. Pick ``number`` so one batch takes >= ``--batch`` seconds, then time
   ``repeats`` batches with ``timeit`` (GC disabled during a batch, as timeit
   does).  Report the median per-call time; min and max are kept too.
"""
from __future__ import annotations

import argparse
import copy
import datetime as dt
import gc
import json
import math
import os
import platform
import statistics
import subprocess
import sys
import time
import timeit
from importlib import metadata
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))


def _export_rev() -> None:
    """``--rev REV``: benchmark a committed revision instead of the working tree.

    Exports ``src/`` and the JMESPath plugin of REV with ``git archive`` into a
    temporary directory and points ``JPERM_ROOT`` at it (must happen before
    ``scenarios`` imports j-perm).
    """
    if "--rev" not in sys.argv:
        return
    import tempfile
    rev = sys.argv[sys.argv.index("--rev") + 1]
    import atexit
    import shutil
    dest = tempfile.mkdtemp(prefix=f"jperm-{rev}-")
    atexit.register(shutil.rmtree, dest, True)
    archive = subprocess.run(["git", "archive", rev, "src", "plugins/j_perm_jmespath/src"],
                             cwd=HERE.parent, check=True, capture_output=True).stdout
    subprocess.run(["tar", "-x", "-C", dest], input=archive, check=True)
    os.environ["JPERM_ROOT"] = dest
    os.environ["JPERM_REV"] = subprocess.check_output(
        ["git", "rev-parse", "--short", rev], cwd=HERE.parent, text=True).strip()


_export_rev()

import scenarios  # noqa: E402  (also puts src/ and plugin src/ on sys.path)
import j_perm  # noqa: E402


# ─────────────────────────────────────────────────────────────────────────────
# Output comparison
# ─────────────────────────────────────────────────────────────────────────────

def same(a, b, path="$"):
    """Raise AssertionError with a path if *a* and *b* differ (JSON semantics)."""
    if isinstance(a, bool) or isinstance(b, bool):
        assert a is b or (type(a) is type(b) and a == b), f"{path}: {a!r} != {b!r}"
    elif isinstance(a, (int, float)) and isinstance(b, (int, float)):
        assert math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-12), f"{path}: {a!r} != {b!r}"
    elif isinstance(a, dict) and isinstance(b, dict):
        assert set(a) == set(b), f"{path}: keys {sorted(a)} != {sorted(b)}"
        for k in a:
            same(a[k], b[k], f"{path}.{k}")
    elif isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        assert len(a) == len(b), f"{path}: len {len(a)} != {len(b)}"
        for i, (x, y) in enumerate(zip(a, b)):
            same(x, y, f"{path}[{i}]")
    else:
        assert a == b, f"{path}: {a!r} != {b!r}"


# ─────────────────────────────────────────────────────────────────────────────
# Timing
# ─────────────────────────────────────────────────────────────────────────────

#: j-perm variants not run at N >= LARGE (to keep the full run under ~10 min);
#: their cost at that size follows from the smaller sizes (linear scaling).
LARGE = 10000
SKIP_AT_LARGE = {"j-perm", "j-perm text", "j-perm text compiled", "j-perm sandbox compiled",
                 "j-perm $map compiled", "j-perm async compiled"}


def measure(call, *, probe: float, batch: float, max_repeats: int):
    # *probe* — the time of one (verification) call — decides the batch size.
    number = max(1, int(batch / probe)) if probe > 0 else 1000
    if probe > 0.5:
        repeats = 3
    elif probe > 0.05:
        repeats = 5
    else:
        repeats = max_repeats
    raw = timeit.Timer(call).repeat(repeat=repeats, number=number)
    per_call = [t / number for t in raw]
    return {
        "median_s": statistics.median(per_call),
        "min_s": min(per_call),
        "max_s": max(per_call),
        "number": number,
        "repeats": repeats,
    }


# ─────────────────────────────────────────────────────────────────────────────
# One-time costs: engine build, parse, compile (the deep-restructuring specs)
# ─────────────────────────────────────────────────────────────────────────────

def setup_costs(repeats: int = 31) -> list:
    import jmespath.parser
    import jq
    import jsonata
    from j_perm import EngineBuilder, build_default_engine
    from j_perm.text import _parse_text_cached, parse_text
    from j_perm_jmespath import JmesPathPlugin

    eng = scenarios.ENGINE

    def jmes_parse():
        jmespath.parser.Parser.purge()          # bypass jmespath's expression cache
        jmespath.parser.Parser().parse(scenarios.S4_JMESPATH)

    cases = [
        ("j-perm: build_default_engine()", build_default_engine),
        ("j-perm: EngineBuilder(data='literal').build()", lambda: EngineBuilder(data="literal").build()),
        ("j-perm: EngineBuilder().use(JmesPathPlugin()).build()",
         lambda: EngineBuilder().use(JmesPathPlugin()).build()),
        # parse_text caches by source: clear it so every call is a first parse
        ("j-perm: parse_text(restructure text spec), uncached",
         lambda: (_parse_text_cached.cache_clear(), parse_text(scenarios.S4_TEXT))),
        ("j-perm: parse_text(tiny text spec), uncached",
         lambda: (_parse_text_cached.cache_clear(), parse_text(scenarios.S6_TEXT))),
        ("j-perm: engine.compile(restructure JSON spec)", lambda: eng.compile(scenarios.S4_JSON)),
        ("j-perm: engine.compile(restructure text spec)", lambda: eng.compile(scenarios.S4_TEXT)),
        ("j-perm: engine.compile(tiny JSON spec)", lambda: eng.compile(scenarios.S6_JSON)),
        ("jq: jq.compile(restructure program)", lambda: jq.compile(scenarios.S4_JQ)),
        ("jsonata: Jsonata(restructure expression)", lambda: jsonata.Jsonata(scenarios.S4_JSONATA)),
        ("jmespath: parse(restructure expression), uncached", jmes_parse),
    ]
    rows = []
    for what, fn in cases:
        fn()
        times = []
        gc.collect()
        gc.disable()             # as for the scenarios: no collection inside a timed call
        try:
            for _ in range(repeats):
                t0 = time.perf_counter()
                fn()
                times.append(time.perf_counter() - t0)
        finally:
            gc.enable()
        rows.append({"what": what, "median_s": statistics.median(times), "min_s": min(times),
                     "repeats": repeats})
    return rows


# ─────────────────────────────────────────────────────────────────────────────
# Machine info
# ─────────────────────────────────────────────────────────────────────────────

def cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or platform.machine()


def source_info() -> dict:
    """Identify the j-perm source that was benchmarked: git revision of the
    repository, whether src/ or plugins/ had uncommitted changes, the import
    root, and a sha256 over every .py file actually imported from it."""
    import hashlib
    root = scenarios.ROOT

    def git(*args):
        try:
            return subprocess.check_output(["git", *args], cwd=root, text=True,
                                           stderr=subprocess.DEVNULL).strip()
        except Exception:
            return None

    pkgs = [Path(j_perm.__file__).parent]
    try:
        import j_perm_jmespath
        pkgs.append(Path(j_perm_jmespath.__file__).parent)
    except ImportError:
        pass
    h = hashlib.sha256()
    for pkg in pkgs:
        for f in sorted(pkg.rglob("*.py")):
            h.update(f.relative_to(pkg.parent).as_posix().encode())
            h.update(f.read_bytes())
    in_repo = scenarios.JPERM_ROOT == root
    rev = os.environ.get("JPERM_REV")
    return {
        "git_head": git("rev-parse", "--short", "HEAD"),
        "import_root": ("repository working tree" if in_repo else
                        f"git archive {rev}" if rev else str(scenarios.JPERM_ROOT)),
        "working_tree_dirty": bool(git("status", "--porcelain", "--", "src", "plugins")) if in_repo else None,
        "source_sha256": h.hexdigest()[:16],
        "j_perm_file": str(Path(j_perm.__file__)),
    }


def machine_info() -> dict:
    libs = {}
    for dist in ("jmespath", "glom", "jq", "jsonata-python", "json-logic-qubit", "regex", "matplotlib"):
        try:
            libs[dist] = metadata.version(dist)
        except metadata.PackageNotFoundError:
            libs[dist] = None
    libs["j-perm"] = j_perm.__version__
    return {
        "cpu": cpu_model(),
        "logical_cpus": os.cpu_count(),
        "os": platform.platform(),
        "python": f"{platform.python_implementation()} {platform.python_version()}",
        "libraries": libs,
        "j_perm_source": source_info(),
        "date": dt.datetime.now().isoformat(timespec="seconds"),
    }


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────

def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--quick", action="store_true", help="drop the largest size (10 000)")
    ap.add_argument("--only", default="", help="comma-separated scenario keys")
    ap.add_argument("--tools", default="", help="comma-separated tool names (python always runs)")
    ap.add_argument("--batch", type=float, default=0.1, help="min seconds per timing batch")
    ap.add_argument("--repeats", type=int, default=7, help="repeats for fast cases")
    ap.add_argument("--out", default=str(HERE / "results" / "results.json"))
    ap.add_argument("--rev", help="benchmark this git revision (exported with git archive) "
                                  "instead of the working tree")
    args = ap.parse_args()

    only = {s for s in args.only.split(",") if s}
    tools_filter = {s for s in args.tools.split(",") if s}
    started = time.perf_counter()
    out = {"machine": machine_info(),
           "method": {"batch_s": args.batch, "max_repeats": args.repeats,
                      "statistic": "median per-call wall time (time.perf_counter via timeit, GC off "
                                   "inside a batch)"},
           "scenarios": {}}

    for key, sc in scenarios.SCENARIOS.items():
        if only and key not in only:
            continue
        sizes = [n for n in sc["sizes"] if not (args.quick and n >= 10000)]
        tools = {"python": lambda f=sc["python"]: ({}, f), **sc["tools"]}
        if tools_filter:
            tools = {k: v for k, v in tools.items() if k == "python" or k in tools_filter}
        rec = {"title": sc["title"], "sizes": sizes, "skipped": sc.get("skipped", {}),
               "notes": sc.get("notes", {}), "results": []}
        out["scenarios"][key] = rec
        print(f"\n== {key}: {sc['title']}", flush=True)

        prepared = {}
        for tool, factory in tools.items():
            gc.collect()
            t0 = time.perf_counter()
            _, fn = factory()
            prepared[tool] = (fn, time.perf_counter() - t0)

        for n in sizes:
            doc = sc["make"](n)
            pristine = copy.deepcopy(doc)
            expected = sc["python"](doc)
            for tool, (fn, setup_s) in prepared.items():
                if n >= LARGE and tool in SKIP_AT_LARGE:
                    continue
                gc.collect()
                t0 = time.perf_counter()
                got = fn(doc)
                probe = time.perf_counter() - t0
                try:
                    same(got, expected)
                    same(doc, pristine)
                except AssertionError as e:
                    raise SystemExit(f"[{key}] {tool} N={n}: output differs from reference: {e}")
                gc.collect()
                m = measure(lambda: fn(doc), probe=probe, batch=args.batch, max_repeats=args.repeats)
                m.update(tool=tool, n=n, setup_s=setup_s, per_record_s=m["median_s"] / n)
                rec["results"].append(m)
                print(f"  N={n:>6}  {tool:<26} {m['median_s'] * 1e3:12.4f} ms/call "
                      f"({m['repeats']}x{m['number']})", flush=True)

    if not only or "setup" in only:
        print("\n== setup (one-time costs)", flush=True)
        out["setup"] = setup_costs()
        for row in out["setup"]:
            print(f"  {row['what']:<55} {row['median_s'] * 1e3:10.3f} ms")

    out["total_runtime_s"] = time.perf_counter() - started
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(out, indent=2) + "\n")
    print(f"\nwrote {args.out} in {out['total_runtime_s']:.0f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
