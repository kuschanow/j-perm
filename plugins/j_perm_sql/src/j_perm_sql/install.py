"""Wiring SQL support into an engine.

Two equivalent entry points:

* :class:`SqlPlugin` / :class:`SqlWritePlugin` — for :class:`j_perm.EngineBuilder`::

      engine = EngineBuilder().use(SqlPlugin(executor)).build()

* :func:`install_sql` / :func:`install_sql_write` — patch an engine that is
  already built (e.g. one you assembled by hand).

Both register the isolated SQL pipeline, the single top-level operation
(``op: sql`` / ``op: sql_write``) and, optionally, the ``sql{ … }`` text block.
"""
from __future__ import annotations

import inspect
from typing import Any, Callable, Optional

from j_perm import ActionNode, OpMatcher, StageNode

from .dialect import RenderOptions
from .handler import AsyncSqlHandler, SqlHandler, SqlRenderer
from .pipeline import (
    SQL_PIPELINE_NAME,
    SQL_WRITE_PIPELINE_NAME,
    build_sql_pipeline,
    build_sql_write_pipeline,
)

__all__ = ["SqlPlugin", "SqlWritePlugin", "install_sql", "install_sql_write"]


def _handler(executor: Callable[..., Any], renderer: SqlRenderer):
    """Sync or async ``op`` handler, chosen by the executor."""
    if inspect.iscoroutinefunction(executor):
        return AsyncSqlHandler(executor, renderer)
    return SqlHandler(executor, renderer)


class _SqlPluginBase:
    _pipeline_name: str
    _read_only: bool
    _default_op: str

    @staticmethod
    def _build_pipeline(opts: RenderOptions):  # pragma: no cover - overridden
        raise NotImplementedError

    def __init__(self, executor: Callable[..., Any], *, paramstyle: str = "qmark",
                 dialect: Optional[RenderOptions] = None, op: Optional[str] = None,
                 text_syntax: bool = True) -> None:
        self.executor = executor
        self.options = dialect if dialect is not None else RenderOptions(paramstyle=paramstyle)
        self.op = op or self._default_op
        self.text_syntax = text_syntax

    # -- shared pieces ------------------------------------------------------

    def _pipeline(self):
        return type(self)._build_pipeline(self.options)

    def _op_handler(self):
        return _handler(self.executor, SqlRenderer(self.options, self._pipeline_name))

    def _text_stage(self):
        from .text.block import SqlBlockMatcher, SqlBlockStage, _header_re
        tag = self._default_op
        return (f"{tag}_text", SqlBlockStage(tag, self.op, read_only=self._read_only),
                SqlBlockMatcher(_header_re(tag)))

    # -- EngineBuilder plugin -----------------------------------------------

    def install(self, builder: Any, /) -> None:
        builder.add_pipeline(self._pipeline_name, factory=lambda bctx: self._pipeline())
        builder.add_op(self.op, factory=lambda bctx: self._op_handler())
        if builder.has_restriction("ops"):   # sandboxes: ops: deny("io")
            builder.add_restriction_group("ops", "io", [self.op])
        if self.text_syntax:
            name, stage, matcher = self._text_stage()
            builder.add_stage(name, stage, matcher=matcher, priority=1500)

    # -- patch a built engine -----------------------------------------------

    def install_into(self, engine: Any) -> Any:
        engine.register_pipeline(self._pipeline_name, self._pipeline())
        engine.main_pipeline.registry.register(ActionNode(
            name=self.op, priority=10, matcher=OpMatcher(self.op), handler=self._op_handler()))
        ops = engine.restrictions.get("ops")
        if ops is not None:
            ops.add_group("io", [self.op])
        if self.text_syntax:
            name, stage, matcher = self._text_stage()
            engine.main_pipeline.stages.register(StageNode(
                name=name, priority=1500, matcher=matcher, processor=stage))
        return engine


class SqlPlugin(_SqlPluginBase):
    """Read-only SQL (``SELECT``) support.

    Args:
        executor:  ``executor(sql, params) -> result``.  A coroutine function
                   registers the async handler (use ``engine.apply_async``).
        paramstyle: placeholder style when *dialect* is not given
                    (``qmark`` | ``format`` | ``numeric`` | ``named``).
        dialect:   an explicit :class:`RenderOptions`; overrides *paramstyle*.
        op:        operation name (default ``"sql"``).
        text_syntax: also register the ``sql{ … }`` text block (default ``True``).
    """

    name = "sql"
    _pipeline_name = SQL_PIPELINE_NAME
    _read_only = True
    _default_op = "sql"
    _build_pipeline = staticmethod(build_sql_pipeline)


class SqlWritePlugin(_SqlPluginBase):
    """Write (DML) support — ``INSERT`` / ``UPDATE`` / ``DELETE``.

    A separate plugin with its own pipeline and ``op`` (default
    ``"sql_write"``), so ``op: sql`` stays guaranteed read-only.  Same arguments
    as :class:`SqlPlugin`; the text block is ``sql_write{ … }``.
    """

    name = "sql_write"
    _pipeline_name = SQL_WRITE_PIPELINE_NAME
    _read_only = False
    _default_op = "sql_write"
    _build_pipeline = staticmethod(build_sql_write_pipeline)


def install_sql(engine, executor, *, paramstyle: str = "qmark", dialect=None, op: str = "sql",
                text_syntax: bool = True):
    """Install read-only SQL support into an already-built *engine*.

    Same arguments as :class:`SqlPlugin`.  Returns *engine* for chaining.
    """
    return SqlPlugin(executor, paramstyle=paramstyle, dialect=dialect, op=op,
                     text_syntax=text_syntax).install_into(engine)


def install_sql_write(engine, executor, *, paramstyle: str = "qmark", dialect=None,
                      op: str = "sql_write", text_syntax: bool = True):
    """Install write (DML) SQL support into an already-built *engine*.

    Same arguments as :class:`SqlWritePlugin`.  Returns *engine* for chaining.
    """
    return SqlWritePlugin(executor, paramstyle=paramstyle, dialect=dialect, op=op,
                          text_syntax=text_syntax).install_into(engine)
