"""Named groups of the built-in ``$``-constructs.

One table serves two purposes:

* choosing which built-ins an engine gets::

      EngineBuilder(core=CorePlugin(constructs=["refs", "logic", "strings", "$len"]))

  (group names, construct names and ``fnmatch`` patterns such as
  ``"$str_*"`` may be mixed; each handler is created at build time, so it
  gets the builder's limits and its async twin under ``build_async()``);

* sandbox rules: ``{"constructs": {"deny": ["regex"]}}`` — the same names are
  registered as restriction groups of the ``constructs`` kind.

``$func``, ``$literal`` and ``$sandbox`` are always installed by the core.
"""
from __future__ import annotations

from fnmatch import fnmatchcase
from typing import Iterable

__all__ = ["CONSTRUCT_GROUPS", "select_constructs"]

#: group name → construct names / ``fnmatch`` patterns
CONSTRUCT_GROUPS: dict[str, tuple[str, ...]] = {
    "refs": ("$ref", "$raw", "$cast", "$type"),
    "eval": ("$eval", "$expand"),
    "logic": ("$and", "$or", "$not", "$if", "$coalesce", "$gt", "$gte",
              "$lt", "$lte", "$eq", "$ne", "$in", "$exists"),
    "math": ("$add", "$sub", "$mul", "$div", "$pow", "$mod", "$round",
             "$abs", "$floor", "$ceil", "$sum", "$avg", "$min", "$max"),
    "strings": ("$str_*", "$concat"),
    "regex": ("$regex_*",),
    "collections": ("$len", "$keys", "$values", "$items", "$reverse", "$slice",
                    "$flatten", "$sort", "$unique", "$map", "$filter"),
}


def select_constructs(names: Iterable[str], available: Iterable[str]) -> list[str]:
    """The constructs of *available* that *names* select, in *available* order.

    Each name is a group from :data:`CONSTRUCT_GROUPS`, a construct name or an
    ``fnmatch`` pattern.  A name that selects nothing is an error (typo guard).
    """
    available = list(available)
    chosen: set[str] = set()
    for name in names:
        patterns = CONSTRUCT_GROUPS.get(name, (name,))
        hit = {k for k in available for p in patterns if fnmatchcase(k, p)}
        if not hit:
            raise ValueError(f"constructs: {name!r} matches no built-in construct "
                             f"(groups: {', '.join(CONSTRUCT_GROUPS)})")
        chosen |= hit
    return [k for k in available if k in chosen]
