"""Render docs/wiki/images/benchmarks-*.png from benchmarks/results/results.json.

    benchmarks/.venv/bin/python benchmarks/charts.py            # write the PNGs
    benchmarks/.venv/bin/python benchmarks/charts.py --tables   # print markdown tables
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.colors import TwoSlopeNorm, LinearSegmentedColormap  # noqa: E402

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
OUT = ROOT / "docs" / "wiki" / "images"

# One fixed color per tool (identity never depends on rank). The pure-Python
# reference is neutral gray; j-perm variants share orange and differ by style.
STYLE = {
    "python": dict(color="#666666", ls="-", marker="o"),
    "jq": dict(color="#257de0", ls="-", marker="s"),
    "jmespath": dict(color="#00b894", ls="-", marker="^"),
    "glom": dict(color="#d28e05", ls="-", marker="v"),
    "jsonata": dict(color="#e24d8b", ls="-", marker="D"),
    "json-logic": dict(color="#6a4ce2", ls="-", marker="P"),
    "j-perm compiled": dict(color="#f47230", ls="-", marker="o", lw=2.6),
    "j-perm literal compiled": dict(color="#f47230", ls="--", marker="o", lw=2.0, mfc="white"),
    "j-perm + jmespath plugin": dict(color="#f47230", ls=":", marker="x", lw=2.0),
    "j-perm filter/map literal compiled": dict(color="#f47230", ls="-.", marker="d", lw=2.0, mfc="white"),
}
COMPETITORS = ["python", "jq", "jmespath", "glom", "jsonata", "json-logic",
               "j-perm compiled", "j-perm literal compiled", "j-perm + jmespath plugin",
               "j-perm filter/map literal compiled"]
SHORT = {"tiny": "Tiny document", "aggregation": "Aggregation"}
TEXT = "#191919"
MUTED = "#666666"
GRID = "#e4e4e4"

plt.rcParams.update({
    "font.size": 10, "axes.edgecolor": "#bbbbbb", "axes.labelcolor": TEXT, "xtick.color": MUTED,
    "ytick.color": MUTED, "axes.titleweight": "bold", "axes.titlesize": 11, "figure.dpi": 110,
    "axes.spines.top": False, "axes.spines.right": False,
})


def fmt_time(s: float) -> str:
    if s >= 1:
        return f"{s:.2f} s"
    if s >= 1e-3:
        return f"{s * 1e3:.3g} ms"
    return f"{s * 1e6:.3g} µs"


def time_axis(ax, which="y"):
    from matplotlib.ticker import FuncFormatter
    f = FuncFormatter(lambda v, _: fmt_time(v))
    (ax.yaxis if which == "y" else ax.xaxis).set_major_formatter(f)


def rows(sc, tool):
    return sorted((r for r in sc["results"] if r["tool"] == tool), key=lambda r: r["n"])


def chart_scaling(data):
    keys = [k for k in data["scenarios"] if k != "tiny"]
    fig, axes = plt.subplots(2, 3, figsize=(15, 9))
    axes = axes.ravel()
    for ax, key in zip(axes, keys):
        sc = data["scenarios"][key]
        for tool in COMPETITORS:
            rs = rows(sc, tool)
            if not rs:
                continue
            st = STYLE[tool]
            ax.plot([r["n"] for r in rs], [r["median_s"] for r in rs], color=st["color"], ls=st["ls"],
                    marker=st["marker"], lw=st.get("lw", 1.6), ms=7, label=tool,
                    mfc=st.get("mfc", st["color"]), mew=1.6)
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_title(sc["title"])
        ax.set_xlabel("N (records / orders), log")
        ax.set_ylabel("median time per call, log")
        time_axis(ax)
        ax.grid(True, which="major", color=GRID, lw=0.8)
        ax.set_axisbelow(True)
    # last panel: tiny document, bars
    ax = axes[-1]
    sc = data["scenarios"]["tiny"]
    tools = [t for t in COMPETITORS if rows(sc, t)]
    vals = [rows(sc, t)[0]["median_s"] for t in tools]
    ypos = range(len(tools))
    ax.barh(list(ypos), vals, color=[STYLE[t]["color"] for t in tools], height=0.6)
    ax.set_yticks(list(ypos), tools)
    ax.invert_yaxis()
    ax.set_xscale("log")
    time_axis(ax, "x")
    for y, v in zip(ypos, vals):
        ax.text(v * 1.15, y, fmt_time(v), va="center", color=TEXT, fontsize=9)
    ax.set_xlim(min(vals) / 2, max(vals) * 8)
    ax.set_title(sc["title"])
    ax.set_xlabel("median time per call, log")
    ax.grid(True, axis="x", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    handles, labels = axes[0].get_legend_handles_labels()
    seen = dict(zip(labels, handles))
    for a in axes[1:-1]:
        h, l = a.get_legend_handles_labels()
        seen.update(zip(l, h))
    order = [t for t in COMPETITORS if t in seen]
    fig.legend([seen[t] for t in order], order, loc="lower center", ncol=(len(order) + 1) // 2,
               frameon=False, fontsize=9, handlelength=3.2)
    fig.suptitle("Time per call vs input size (lower is better)", fontsize=13, fontweight="bold")
    fig.tight_layout(rect=(0, 0.07, 1, 0.97))
    fig.savefig(OUT / "benchmarks-scaling.png")
    plt.close(fig)


def chart_relative(data):
    """Slowdown vs pure Python at the largest size of each scenario."""
    keys = list(data["scenarios"])
    fig, axes = plt.subplots(2, 3, figsize=(15, 9))
    for ax, key in zip(axes.ravel(), keys):
        sc = data["scenarios"][key]
        n = max(sc["sizes"])
        at = {r["tool"]: r["median_s"] for r in sc["results"] if r["n"] == n}
        base = at["python"]
        tools = sorted((t for t in COMPETITORS if t in at and t != "python"), key=lambda t: at[t])
        vals = [at[t] / base for t in tools]
        ax.barh(range(len(tools)), vals, color=[STYLE[t]["color"] for t in tools], height=0.6)
        ax.set_yticks(range(len(tools)), tools)
        ax.invert_yaxis()
        ax.set_xscale("log")
        for y, v in enumerate(vals):
            ax.text(v * 1.12, y, f"{v:,.0f}×" if v >= 10 else f"{v:.1f}×", va="center", color=TEXT,
                    fontsize=9)
        ax.set_xlim(1, max(vals) * 6)
        ax.set_title(f"{SHORT.get(key, sc['title'])} (N={n:,})")
        ax.set_xlabel("times slower than hand-written Python, log")
        ax.grid(True, axis="x", color=GRID, lw=0.8)
        ax.set_axisbelow(True)
    fig.suptitle("Slowdown relative to hand-written Python at the largest size (lower is better)",
                 fontsize=13, fontweight="bold")
    fig.tight_layout(rect=(0, 0, 1, 0.96))
    fig.savefig(OUT / "benchmarks-relative.png")
    plt.close(fig)


VARIANTS = ["j-perm", "j-perm compiled", "j-perm text", "j-perm text compiled", "j-perm literal compiled",
            "j-perm sandbox compiled", "j-perm async compiled", "j-perm $map compiled",
            "j-perm filter/map compiled", "j-perm filter/map literal compiled", "j-perm + jmespath plugin"]


def chart_variants(data, n_by_key):
    """j-perm variants relative to `j-perm compiled`, heatmap (scenario × variant)."""
    keys = list(data["scenarios"])
    grid, labels = [], []
    for key in keys:
        sc = data["scenarios"][key]
        n = n_by_key.get(key, min(sc["sizes"], key=lambda x: abs(x - 1000)))
        at = {r["tool"]: r["median_s"] for r in sc["results"] if r["n"] == n}
        base = at["j-perm compiled"]
        grid.append([at[v] / base if v in at else None for v in VARIANTS])
        labels.append(f"{sc['title']}\n(N={n:,})")
    fig, ax = plt.subplots(figsize=(15, 5.2))
    cmap = LinearSegmentedColormap.from_list("div", ["#257de0", "#f4f4f4", "#e76624"])
    import numpy as np
    arr = np.array([[np.nan if v is None else np.log2(v) for v in row] for row in grid])
    norm = TwoSlopeNorm(vcenter=0, vmin=-3.5, vmax=3.5)
    ax.imshow(arr, cmap=cmap, norm=norm, aspect="auto")
    for i, row in enumerate(grid):
        for j, v in enumerate(row):
            ax.text(j, i, "—" if v is None else f"{v:.2f}×", ha="center", va="center",
                    color=TEXT if v is not None else MUTED, fontsize=10)
    short = {"j-perm": "interpreted", "j-perm compiled": "compiled", "j-perm text": "text\n(uncompiled)",
             "j-perm text compiled": "text\ncompiled", "j-perm literal compiled": "literal\ncompiled",
             "j-perm sandbox compiled": "sandbox\ncompiled", "j-perm async compiled": "async\ncompiled",
             "j-perm $map compiled": "$map\ncompiled", "j-perm filter/map compiled": "filter/map\ncompiled",
             "j-perm filter/map literal compiled": "filter/map\nliteral compiled",
             "j-perm + jmespath plugin": "+ jmespath\nplugin"}
    ax.set_xticks(range(len(VARIANTS)), [short[v] for v in VARIANTS], fontsize=9)
    ax.set_yticks(range(len(labels)), labels, fontsize=9)
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0)
    ax.set_title("j-perm variants: time relative to `j-perm compiled` (<1 faster, >1 slower; — not measured)",
                 fontsize=12)
    fig.tight_layout()
    fig.savefig(OUT / "benchmarks-jperm-variants.png")
    plt.close(fig)


def chart_setup(data):
    rows_ = sorted(data["setup"], key=lambda r: r["median_s"])
    fig, ax = plt.subplots(figsize=(11, 5))
    colors = ["#f47230" if r["what"].startswith("j-perm") else "#257de0" for r in rows_]
    vals = [r["median_s"] for r in rows_]
    ax.barh(range(len(rows_)), vals, color=colors, height=0.6)
    ax.set_yticks(range(len(rows_)), [r["what"] for r in rows_], fontsize=9)
    ax.invert_yaxis()
    ax.set_xscale("log")
    time_axis(ax, "x")
    for y, v in enumerate(vals):
        ax.text(v * 1.12, y, fmt_time(v), va="center", color=TEXT, fontsize=9)
    ax.set_xlim(min(vals) / 2, max(vals) * 6)
    ax.set_xlabel("median time, log")
    ax.set_title("One-time costs: building engines, parsing and compiling specs")
    ax.grid(True, axis="x", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    fig.tight_layout()
    fig.savefig(OUT / "benchmarks-setup.png")
    plt.close(fig)


def tables(data) -> str:
    """Markdown result tables (one per scenario) — pasted into the wiki page."""
    out = []
    for sc in data["scenarios"].values():
        sizes = sc["sizes"]
        nmax = max(sizes)
        at = {(r["tool"], r["n"]): r for r in sc["results"]}
        tools = list(dict.fromkeys(r["tool"] for r in sc["results"]))
        py = at[("python", nmax)]["median_s"]
        out.append(f"#### {sc['title']}\n")
        out.append("| Tool | " + " | ".join(f"N={n:,}" for n in sizes)
                   + f" | per record, N={nmax:,} | × Python, N={nmax:,} |")
        out.append("|---|" + "---:|" * (len(sizes) + 2))
        for t in tools:
            cells = [fmt_time(at[(t, n)]["median_s"]) if (t, n) in at else "—" for n in sizes]
            r = at.get((t, nmax))
            per = fmt_time(r["per_record_s"]) if r else "—"
            rel = "1" if t == "python" else (f"{r['median_s'] / py:,.0f}" if r else "—")
            out.append(f"| {t} | " + " | ".join(cells) + f" | {per} | {rel} |")
        out.append("")
    if "setup" in data:
        out.append("| One-time operation | Median |\n|---|---:|")
        for r in sorted(data["setup"], key=lambda r: r["median_s"]):
            out.append(f"| {r['what']} | {fmt_time(r['median_s'])} |")
    return "\n".join(out)


def main() -> int:
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    src = Path(args[0]) if args else HERE / "results" / "results.json"
    data = json.loads(src.read_text())
    if "--tables" in sys.argv:
        print(tables(data))
        return 0
    OUT.mkdir(parents=True, exist_ok=True)
    chart_scaling(data)
    chart_relative(data)
    chart_variants(data, {"tiny": 1})
    if "setup" in data:
        chart_setup(data)
    print(f"charts written to {OUT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
