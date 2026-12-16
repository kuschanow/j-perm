"""cProfile j-perm on one scenario to see where the time goes.

    benchmarks/.venv/bin/python benchmarks/profile_jperm.py [scenario] [N] [variant]

scenario: projection (default) | filter_map | aggregation | restructure | templating | tiny
variant:  compiled (default) | literal  — the default ("expand") engine or data="literal"
Prints the top functions by own time and by cumulative time.
"""
from __future__ import annotations

import cProfile
import io
import pstats
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import scenarios  # noqa: E402

SPECS = {"projection": scenarios.S1_JSON, "filter_map": scenarios.S2_JSON, "aggregation": scenarios.S3_JSON,
         "restructure": scenarios.S4_JSON, "templating": scenarios.S5_JSON, "tiny": scenarios.S6_JSON}


def main() -> int:
    key = sys.argv[1] if len(sys.argv) > 1 else "projection"
    n = int(sys.argv[2]) if len(sys.argv) > 2 else 1000
    variant = sys.argv[3] if len(sys.argv) > 3 else "compiled"
    engine = scenarios.LITERAL_ENGINE if variant == "literal" else scenarios.ENGINE
    sc = scenarios.SCENARIOS[key]
    doc = sc["make"](n)
    compiled = engine.compile(SPECS[key])
    compiled.apply(source=doc, dest={})  # warm-up
    prof = cProfile.Profile()
    prof.enable()
    compiled.apply(source=doc, dest={})
    prof.disable()
    for order in ("tottime", "cumulative"):
        buf = io.StringIO()
        st = pstats.Stats(prof, stream=buf).strip_dirs().sort_stats(order)
        st.print_stats(18)
        print(f"===== {key} N={n} {variant}: by {order} =====")
        print("\n".join(line for line in buf.getvalue().splitlines() if line.strip()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
