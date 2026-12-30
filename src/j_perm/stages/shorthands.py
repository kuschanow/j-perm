"""Shorthand expansion — turns compact DSL syntax into explicit op-dicts.

Architecture
------------
Instead of a separate "first-match" tree, shorthand expansion is now implemented
as a sequence of ``StageProcessor``s registered in the main ``StageRegistry``
with different priorities:

* ``AssertShorthandStage``  (priority 100) — extracts ``~assert`` / ``~assertD``
* ``DeleteShorthandStage``  (priority  50) — extracts ``~delete``
* ``AssignShorthandStage``  (priority   0) — fallback for ``/path`` and ``/path[]``

Each processor:
1. Iterates over steps
2. For dicts without ``"op"``, extracts ITS specific keys and expands them
3. Leaves remaining keys in the dict for subsequent processors

This eliminates the need for ``ShorthandNode`` / ``ShorthandRegistry`` — we
reuse the existing ``StageNode`` / ``StageRegistry`` infrastructure.

Example transformation
----------------------
Input::

    {"~assert": "/required", "~delete": "/tmp", "/result": "/value"}

After AssertShorthandStage (priority 100)::

    [{"op": "assert", "path": "/required"}, {"~delete": "/tmp", "/result": "/value"}]

After DeleteShorthandStage (priority 50)::

    [{"op": "assert", "path": "/required"}, {"op": "delete", "path": "/tmp"}, {"/result": "/value"}]

After AssignShorthandStage (priority 0)::

    [{"op": "assert", "path": "/required"}, {"op": "delete", "path": "/tmp"}, {"op": "copy", "from": "/value", "path": "/result"}]
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, List

from ..core import ExecutionContext, StageMatcher, StageProcessor


# ─────────────────────────────────────────────────────────────────────────────
# ~assert / ~assertD
# ─────────────────────────────────────────────────────────────────────────────


class AssertShorthandMatcher(StageMatcher):
    """Match if any step is a dict containing ``~assert`` or ``~assertD`` keys."""

    def matches(self, steps: List[Any], ctx: ExecutionContext) -> bool:
        return any(
            isinstance(s, Mapping) and "op" not in s and ("~assert" in s or "~assertD" in s)
            for s in steps
        )


class AssertShorthandProcessor(StageProcessor):
    """Extract and expand ``~assert`` / ``~assertD`` keys from shorthand dicts.

    ``~assertD`` checks paths in ``dest`` (an unprefixed ``/p`` becomes ``dest:/p``).

    Expansion rules:
    * Value is a mapping  → each entry becomes ``{op, path, equals}``
    * Value is a list     → each item becomes ``{op, path}``
    * Value is a scalar   → single ``{op, path}``

    Leaves other keys in the dict for subsequent processors.
    """

    def apply(self, steps: List[Any], ctx: ExecutionContext) -> List[Any]:
        out: List[Any] = []
        for step in steps:
            if isinstance(step, Mapping) and "op" not in step:
                expanded = []
                remaining = {}

                for key, value in step.items():
                    if key in ("~assert", "~assertD"):
                        # ~assertD checks dest: unprefixed paths get the dest: prefix
                        fix = (lambda p: p if not isinstance(p, str) or not p.startswith("/")
                               else "dest:" + p) if key == "~assertD" else (lambda p: p)
                        if isinstance(value, Mapping):
                            expanded.extend(
                                [{"op": "assert", "path": fix(p), "equals": eq} for p, eq in value.items()]
                            )
                        else:
                            paths = value if isinstance(value, list) else [value]
                            expanded.extend([{"op": "assert", "path": fix(p)} for p in paths])
                    else:
                        remaining[key] = value

                out.extend(expanded)
                if remaining:
                    out.append(remaining)
            else:
                out.append(step)
        return out


# ─────────────────────────────────────────────────────────────────────────────
# ~delete
# ─────────────────────────────────────────────────────────────────────────────


class DeleteShorthandMatcher(StageMatcher):
    """Match if any step is a dict containing ``~delete`` key."""

    def matches(self, steps: List[Any], ctx: ExecutionContext) -> bool:
        return any(
            isinstance(s, Mapping) and "op" not in s and "~delete" in s
            for s in steps
        )


class DeleteShorthandProcessor(StageProcessor):
    """Extract and expand ``~delete`` keys from shorthand dicts.

    Expansion rule:
    * One ``delete`` op per path (value can be a single path or a list).
    """

    def apply(self, steps: List[Any], ctx: ExecutionContext) -> List[Any]:
        out: List[Any] = []
        for step in steps:
            if isinstance(step, Mapping) and "op" not in step:
                expanded = []
                remaining = {}

                for key, value in step.items():
                    if key == "~delete":
                        paths = value if isinstance(value, list) else [value]
                        expanded.extend([{"op": "delete", "path": p} for p in paths])
                    else:
                        remaining[key] = value

                out.extend(expanded)
                if remaining:
                    out.append(remaining)
            else:
                out.append(step)
        return out


# ─────────────────────────────────────────────────────────────────────────────
# Fallback: /path or /path[] → set / copy / append
# ─────────────────────────────────────────────────────────────────────────────


class AssignShorthandMatcher(StageMatcher):
    """Match if any step is a dict without ``"op"`` (fallback for all remaining keys)."""

    def matches(self, steps: List[Any], ctx: ExecutionContext) -> bool:
        return any(isinstance(s, Mapping) and "op" not in s for s in steps)


class AssignShorthandProcessor(StageProcessor):
    """Expand remaining pointer-keyed shorthand dicts into ``set`` / ``copy`` ops.

    Expansion rules:
    * Key ends with ``[]``         → append (path rewritten to ``path/-``)
    * Value is a string starting
      with ``/``                   → ``copy`` (pointer reference)
    * Otherwise                    → ``set`` (literal value)

    The ``copy`` skips a missing source, unless the engine is strict about
    missing paths (``CorePlugin(missing_paths="error")``).

    If no keys remain after previous processors, the step is removed (empty dict).
    """

    def apply(self, steps: List[Any], ctx: ExecutionContext) -> List[Any]:
        out: List[Any] = []
        for step in steps:
            if isinstance(step, Mapping) and "op" not in step:
                # Skip steps with special constructs (e.g., $def, $func, $ref, etc.)
                if any(key.startswith("$") for key in step.keys()):
                    out.append(step)
                    continue

                if not step:
                    # Empty dict after all extractions — skip it
                    continue

                for key, value in step.items():
                    append = key.endswith("[]")
                    dst = f"{key[:-2]}/-" if append else key

                    if ctx.engine.namespaces.is_pointer(value, ctx):
                        out.append({"op": "copy", "from": value, "path": dst,
                                    "ignore_missing": not ctx.engine.strict_paths})
                    else:
                        out.append({"op": "set", "path": dst, "value": value})
            else:
                out.append(step)
        return out
