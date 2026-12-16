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

__version__ = "1.0.0"

import copy
from typing import Any, Optional

import jmespath
from jmespath import functions as _jp_funcs

__all__ = ["__version__", "JmesPathPlugin", "BuiltinFunctions", "make_resolver", "DEFAULT_OPTIONS"]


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
        return compiled.search(_Roots(ctx), options=opts)

    return resolve


class _Roots(dict):
    """The query root: ``{namespace: data}`` for every namespace (``source``,
    ``dest``, ``args``, ``temp``, host and script ones), read lazily through
    the engine's pointer processor — so a sandbox's ``read`` rules apply to
    each namespace the query touches (a query reads a whole namespace).

    A ``dict`` subclass so field access and ``*`` projections work; the stored
    values are placeholders, every read goes through :meth:`_read`.  JMESPath
    functions type-check by class name, so ``keys(@)`` / ``values(@)`` on the
    root itself are not supported (``keys(source)`` is).
    """

    def __init__(self, ctx: Any) -> None:
        super().__init__((name, None) for name in ctx.engine.namespaces.visible(ctx))
        self._ctx = ctx

    def _read(self, name: str) -> Any:
        return self._ctx.engine.processor.get(f"{name}:/", self._ctx)

    def __getitem__(self, name: str) -> Any:
        if name not in self:
            raise KeyError(name)
        return self._read(name)

    def get(self, name: str, default: Any = None) -> Any:
        return self._read(name) if name in self else default

    def values(self) -> list:  # type: ignore[override]
        return [self._read(n) for n in self]

    def items(self) -> list:  # type: ignore[override]
        return [(n, self._read(n)) for n in self]

    def __copy__(self) -> dict:
        return dict(self.items())

    def __deepcopy__(self, memo: dict) -> dict:
        # a result holding the root (``${?@}``, ``${?[@]}``) becomes plain data;
        # copying the object itself would copy the context and the engine
        return copy.deepcopy(dict(self.items()), memo)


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
