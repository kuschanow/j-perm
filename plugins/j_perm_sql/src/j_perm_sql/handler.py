"""The single top-level ``op: sql`` operation (sync + async).

Schema::

    {"op": "sql", "query": <SQL construct tree>, "to": "/dest/path"}

* ``query`` — the SQL construct tree (rendered via the isolated SQL pipeline).
* ``to``    — optional destination pointer; the executor's result is written
              there (template-expanded).  If omitted, the result is discarded.

Rendering is identical for sync and async; only the executor call differs
(call vs ``await``).  A single class can't expose both a sync and an async
``execute`` (same method name), and ``Pipeline.run_async`` dispatches to the
async path only for :class:`AsyncActionHandler` — hence two classes over one
shared :class:`SqlRenderer`.
"""
from __future__ import annotations

from j_perm import ActionHandler, AsyncActionHandler, SetHandler
from j_perm.core import Compound

from .dialect import RenderOptions
from .render import (
    ACTIVE_PIPELINE_KEY,
    ASYNC_VALUE_CACHE_KEY,
    COMPILE_CACHE_KEY,
    SQL_PIPELINE_NAME,
    _NeedAsyncValue,
    is_fragment,
)

#: Attribute under which a compiled query spec carries its per-node compilation
#: cache (see :func:`j_perm_sql.render.render`).  Stored on the spec — not in the
#: context — so it survives across runs of the same compiled query.
_NODE_CACHE_ATTR = "_sql_node_cache"


class SqlRenderer:
    """Render a SQL construct tree to ``(sql, params)`` for a target dialect.

    *pipeline_name* selects which isolated pipeline the tree (and all its
    recursion) is dispatched through — the read-only ``"sql"`` pipeline by
    default, or the write pipeline for ``op: sql_write``.
    """

    def __init__(self, opts: RenderOptions, pipeline_name: str = SQL_PIPELINE_NAME) -> None:
        self.opts = opts
        self.pipeline_name = pipeline_name

    def _render_ctx(self, ctx, extra_metadata: dict | None = None):
        # The render pipeline builds ``ctx.value`` (the SQL fragment); the
        # document stays untouched and ``dest:`` pointers inside ``$val`` read
        # it as usual.  The active pipeline name is threaded through metadata
        # so recursion stays in this pipeline.
        metadata = {**ctx.metadata, ACTIVE_PIPELINE_KEY: self.pipeline_name}
        if extra_metadata:
            metadata.update(extra_metadata)
        render_ctx = ctx.copy(new_metadata=metadata)
        render_ctx.value = {}
        return render_ctx

    def _finalize(self, frag) -> tuple:
        if not is_fragment(frag):
            raise ValueError("top-level SQL query must be a SQL construct")
        return self.opts.finalize(frag["sql"], frag["params"])

    def render(self, query, ctx) -> tuple:
        """Render *query* through the interpreted SQL pipeline."""
        render_ctx = self._render_ctx(ctx)
        frag = ctx.engine.run_pipeline(self.pipeline_name, query, render_ctx).value
        return self._finalize(frag)

    def render_compiled(self, compiled_query, ctx) -> tuple:
        """Render a pre-compiled query spec, reusing per-node compilation.

        *compiled_query* is the :class:`~j_perm.core.CompiledSpec` produced for
        the ``query`` key at compile time (its top node is already resolved).
        Nested nodes are compiled lazily on first run and memoised on the spec,
        so repeated executions of the same compiled query stay fully compiled.
        """
        cache = getattr(compiled_query, _NODE_CACHE_ATTR, None)
        if cache is None:
            cache = {}
            setattr(compiled_query, _NODE_CACHE_ATTR, cache)
        render_ctx = self._render_ctx(ctx, {COMPILE_CACHE_KEY: cache})
        ctx.engine.get_pipeline(self.pipeline_name).run_compiled(compiled_query, render_ctx)
        return self._finalize(render_ctx.value)

    async def render_async(self, query, ctx) -> tuple:
        """Async twin of :meth:`render`.

        Renders synchronously, but each embedded engine value (``$val`` etc.) is
        resolved via ``process_value_async``: an unresolved value raises
        :class:`~j_perm_sql.render._NeedAsyncValue`, we ``await`` it, cache it by
        ``id(node)``, and restart the render.  After *k* distinct value nodes the
        render runs ``k+1`` times (cheap — pure string building over a scratch
        dest), and never resolves values through the (async) value pipeline
        synchronously.
        """
        cache: dict = {}
        while True:
            render_ctx = self._render_ctx(ctx, {ASYNC_VALUE_CACHE_KEY: cache})
            try:
                frag = ctx.engine.run_pipeline(self.pipeline_name, query, render_ctx).value
                return self._finalize(frag)
            except _NeedAsyncValue as exc:
                cache[id(exc.node)] = await ctx.engine.process_value_async(exc.node, render_ctx)

    async def render_compiled_async(self, compiled_query, ctx) -> tuple:
        """Async twin of :meth:`render_compiled` (same restart protocol)."""
        node_cache = getattr(compiled_query, _NODE_CACHE_ATTR, None)
        if node_cache is None:
            node_cache = {}
            setattr(compiled_query, _NODE_CACHE_ATTR, node_cache)
        value_cache: dict = {}
        pipeline = ctx.engine.get_pipeline(self.pipeline_name)
        while True:
            render_ctx = self._render_ctx(
                ctx, {COMPILE_CACHE_KEY: node_cache, ASYNC_VALUE_CACHE_KEY: value_cache})
            try:
                pipeline.run_compiled(compiled_query, render_ctx)
                return self._finalize(render_ctx.value)
            except _NeedAsyncValue as exc:
                value_cache[id(exc.node)] = await ctx.engine.process_value_async(exc.node, render_ctx)


class _SqlCompound(Compound):
    """Mixin marking the ``op: sql`` handlers as compilable.

    The ``query`` subtree is compiled against the handler's isolated SQL
    pipeline (read or write) rather than the main pipeline, so the engine never
    needs to know the SQL constructs.
    """

    _renderer: SqlRenderer

    def nested_spec_keys(self, step) -> list[str]:
        return ["query"] if "query" in step else []

    def nested_spec_pipeline(self, step, key) -> str:
        return self._renderer.pipeline_name


_SET = SetHandler()   # writes like op: set (namespaces, sandbox, "/-" append)


def _write_result(step, ctx, result):
    if "to" in step:
        path = ctx.engine.process_value(step["to"], ctx)
        _SET.write(ctx, path, result, extend=False)
    return ctx.dest


async def _write_result_async(step, ctx, result):
    if "to" in step:
        path = await ctx.engine.process_value_async(step["to"], ctx)
        _SET.write(ctx, path, result, extend=False)
    return ctx.dest


class SqlHandler(ActionHandler, _SqlCompound):
    """``op: sql`` with a synchronous executor ``executor(sql, params) -> result``."""

    def __init__(self, executor, renderer: SqlRenderer) -> None:
        self._executor = executor
        self._renderer = renderer

    def execute(self, step, ctx):
        sql, params = self._renderer.render(step["query"], ctx)
        result = self._executor(sql, params)
        return _write_result(step, ctx, result)

    def execute_compiled(self, step, ctx, nested):
        sql, params = self._renderer.render_compiled(nested["query"], ctx)
        result = self._executor(sql, params)
        return _write_result(step, ctx, result)


class AsyncSqlHandler(AsyncActionHandler, _SqlCompound):
    """``op: sql`` with an async executor ``await executor(sql, params) -> result``."""

    def __init__(self, executor, renderer: SqlRenderer) -> None:
        self._executor = executor
        self._renderer = renderer

    async def execute(self, step, ctx):
        sql, params = await self._renderer.render_async(step["query"], ctx)
        result = await self._executor(sql, params)
        return await _write_result_async(step, ctx, result)

    async def execute_compiled(self, step, ctx, nested):
        sql, params = await self._renderer.render_compiled_async(nested["query"], ctx)
        result = await self._executor(sql, params)
        return await _write_result_async(step, ctx, result)
