"""Special-construct dispatch — ``$ref``, ``$eval``, and extensible peers.

A *special construct* is a dict that contains a recognised marker key
(e.g. ``$ref``, ``$eval``).  The entire dict is replaced by the value
produced by the corresponding handler function.

Exports
-------
SpecialFn
    Type alias for the handler signature: ``(node, ctx) → Any``.

SpecialMatcher
    Fires on dicts that contain at least one registered special key.

SpecialResolveHandler
    Dispatches to the correct ``SpecialFn`` based on which key is present.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import Any, Callable

from ..core import _DATA_KEY, ActionHandler, ActionMatcher, ExecutionContext

# -- type alias ---------------------------------------------------------

#: Signature for a single special-construct handler.
#: *node* is the full dict (e.g. ``{"$ref": "/foo", "$default": 0}``).
SpecialFn = Callable[[Mapping[str, Any], ExecutionContext], Any]


# -- matcher ------------------------------------------------------------


class SpecialMatcher(ActionMatcher):
    """Match dicts that carry at least one key from *keys*.

    ``keys`` is the set of all registered special keys (e.g. ``{"$ref", "$eval"}``).
    """

    def __init__(self, keys: set[str]) -> None:
        self._keys = keys

    def matches(self, step: Any) -> bool:
        return isinstance(step, Mapping) and bool(self._keys.intersection(step.keys()))


# -- handler ------------------------------------------------------------


class SpecialResolveHandler(ActionHandler):
    """Dispatch a special-construct dict to its registered handler.

    The first key in the dict that appears in *specials* wins.  The handler
    receives the entire original dict so it can read auxiliary keys
    (e.g. ``$default``).

    Should never return *step* unchanged in normal operation — if it does,
    it means ``SpecialMatcher`` let through a dict that has no handler,
    which is a wiring bug.

    *node_keys* maps a construct to the keys allowed next to it (itself and the
    ``$raw`` flag always are); any other key in the **spec** is an error.
    Constructs without an entry, and dicts that come from data, are not checked.
    """

    def __init__(self, specials: Mapping[str, SpecialFn] | None = None, *,
                 guard_kind: str | None = "constructs",
                 node_keys: Mapping[str, Collection[str]] | None = None) -> None:
        self._node_keys = node_keys or {}
        self._specials: dict[str, SpecialFn] = dict(specials) if specials else {}
        #: sandbox kind the dispatched key is reported under (``None``: none)
        self.guard_kind = guard_kind

    def _guard(self, key: str, ctx: ExecutionContext) -> None:
        if self.guard_kind is not None:
            ctx.engine.guard(ctx, self.guard_kind, key)

    def _check_keys(self, key: str, node: Mapping[str, Any], ctx: ExecutionContext) -> None:
        if len(node) == 1:
            return
        allowed = self._node_keys.get(key)
        if allowed is None or ctx.metadata.get(_DATA_KEY):
            return
        for k in node:
            if k != key and k != "$raw" and k not in allowed:
                raise ValueError(f"{key}: unknown key {k!r} next to it "
                                 f"(allowed: {', '.join(sorted({*allowed, '$raw'}))})")

    def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        for key, fn in self._specials.items():
            if key in step:
                self._check_keys(key, step, ctx)
                self._guard(key, ctx)
                result = fn(step, ctx)
                if step.get("$raw") is True:
                    from .signals import RawValueSignal
                    raise RawValueSignal(result)
                return result
        return step
