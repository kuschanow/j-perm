"""Built-in type casters for template substitution and $cast construct.

This module defines the standard type conversion functions used by both
template expressions (``${int:...}``) and the ``$cast`` construct
(``{"$cast": {"value": ..., "type": "int"}}``).

Exports
-------
BUILTIN_CASTERS
    Dictionary mapping type names to caster functions.
    Default types: int, float, bool, str.

Custom casters can be registered by passing a custom casters dict to
``build_default_engine(casters=...)``.
"""

from __future__ import annotations

from typing import Any, Callable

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
    "str": lambda x: str(x),
}
