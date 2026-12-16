"""j_perm_jmespath — JMESPath queries inside j-perm templates.

Adds the ``${? <jmespath>}`` template prefix to an engine::

    from j_perm import EngineBuilder
    from j_perm_jmespath import JmesPathPlugin

    engine = EngineBuilder().use(JmesPathPlugin()).build()
    engine.apply({"/names": "${?source.users[?age >= `18`].name}"},
                 source={"users": [...]}, dest={})

The query runs against one document with four namespaces:

=========  ============================================================
``source`` the source document
``dest``   the destination being built
``args``   function arguments, loop variables, caught-error info (``&:``)
``temp``   the scratch space (``!:``)
=========  ============================================================

Nested ``${…}`` placeholders inside the query are expanded first.  Two
arithmetic helpers are built in — ``add(a, b)`` and ``subtract(a, b)`` — and you
can pass your own ``jmespath.Options`` (e.g. with ``custom_functions``).
"""
from __future__ import annotations

from typing import Any, Optional

import jmespath
from jmespath import functions as _jp_funcs

__all__ = ["JmesPathPlugin", "BuiltinFunctions", "make_resolver", "DEFAULT_OPTIONS"]


class BuiltinFunctions(_jp_funcs.Functions):
    """JMESPath functions available by default (subclass to add more)."""

    @_jp_funcs.signature({"types": ["number"]}, {"types": ["number"]})
    def _func_add(self, a: float, b: float) -> float:
        """``add(a, b)`` → ``a + b``."""
        return a + b

    @_jp_funcs.signature({"types": ["number"]}, {"types": ["number"]})
    def _func_subtract(self, a: float, b: float) -> float:
        """``subtract(a, b)`` → ``a - b``."""
        return a - b


DEFAULT_OPTIONS = jmespath.Options(custom_functions=BuiltinFunctions())


def make_resolver(options: Optional[jmespath.Options] = None):
    """Return a ``resolver(body, ctx)`` that evaluates *body* as JMESPath."""
    opts = options if options is not None else DEFAULT_OPTIONS
    cache: dict[str, Any] = {}

    def resolve(body: str, ctx: Any) -> Any:
        compiled = cache.get(body)
        if compiled is None:
            if len(cache) >= 1024:
                cache.clear()
            compiled = cache[body] = jmespath.compile(body)
        data = {
            "source": ctx.source,
            # inside the value pipeline ``ctx.dest`` is the value being
            # resolved; the real destination is kept in metadata.
            "dest": ctx.metadata.get("_real_dest", ctx.dest),
            "temp": ctx.temp,
            "args": ctx.temp_read_only,
        }
        return compiled.search(data, options=opts)

    return resolve


class JmesPathPlugin:
    """Register the ``${? …}`` template prefix.

    Args:
        options: ``jmespath.Options`` for every query (default: the built-in
            ``add`` / ``subtract`` functions).
        prefix:  the template prefix (default ``"?"``).
    """

    name = "jmespath"

    def __init__(self, options: Optional[jmespath.Options] = None, *, prefix: str = "?") -> None:
        self.options = options
        self.prefix = prefix

    def install(self, builder: Any, /) -> None:
        builder.add_template_prefix(self.prefix, make_resolver(self.options))
