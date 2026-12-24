"""Built-in type casters for template substitution and $cast construct.

This module defines the standard type conversion functions used by both
template expressions (``${int:...}``) and the ``$cast`` construct
(``{"$cast": {"value": ..., "type": "int"}}``).

Exports
-------
BUILTIN_CASTERS
    Dictionary mapping type names to caster functions.
    Default types: int, float, bool, str.  ``str`` writes values the way
    templates splice them; a ``CorePlugin`` with ``text_values`` /
    ``text_containers`` uses its own renderer for it.

Custom casters are passed as ``CorePlugin(casters=...)`` or added with
``builder.add_caster(name, fn)``.
"""

from __future__ import annotations

from typing import Any, Callable

from .text_values import DEFAULT_RENDERER

# ─────────────────────────────────────────────────────────────────────────────
# Built-in casters
# ─────────────────────────────────────────────────────────────────────────────

_TRUE = frozenset({"true", "yes", "on", "1"})
_FALSE = frozenset({"false", "no", "off", "0", ""})


def _to_bool(x: Any) -> bool:
    """``bool`` caster: strings are parsed, other values use Python truthiness.

    ``"true"/"yes"/"on"/"1"`` → ``True``; ``"false"/"no"/"off"/"0"/""`` →
    ``False`` (case and surrounding whitespace ignored); any other string is an
    error rather than silently ``True``.
    """
    if isinstance(x, str):
        s = x.strip().lower()
        if s in _TRUE:
            return True
        if s in _FALSE:
            return False
        raise ValueError(f"cannot cast {x!r} to bool")
    return bool(x)


BUILTIN_CASTERS: dict[str, Callable[[Any], Any]] = {
    "int": lambda x: int(x),
    "float": lambda x: float(x),
    "bool": _to_bool,
    "str": DEFAULT_RENDERER,   # replaced by the engine's text_values renderer
}
