"""Scope blocks — run nested steps with a temporarily changed context.

A :class:`ScopeHandler` runs its body (a nested spec) between an *enter* and
an *exit*: ``enter(step, ctx)`` changes the context and returns a callable
that undoes the change, called when the body finishes (or fails).  The
built-in scopes are ``$literal`` (one-pass evaluation for a region) and
``$sandbox`` (restrictions for a region); plugins can make their own.
"""
from __future__ import annotations

from typing import Any, Callable

from ..core import (
    ActionHandler, AsyncActionHandler, CompiledSpec, Compound, ExecutionContext,
    FrozenValue, _FROZEN_KEY, _LITERAL_KEY,
)

#: ``enter(step, ctx) -> exit()`` (``exit`` may be ``None``).
ScopeEnter = Callable[[Any, ExecutionContext], Callable[[], None] | None]


class ScopeHandler(ActionHandler, Compound):
    """Run ``step[body_key]`` inside a scope opened by *enter*."""

    def __init__(self, body_key: str, enter: ScopeEnter) -> None:
        self._body_key = body_key
        self._enter = enter

    def nested_spec_keys(self, step: Any) -> list[str]:
        return [self._body_key] if step.get(self._body_key) is not None else []

    def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        return self._run(step, ctx, None)

    def execute_compiled(self, step: Any, ctx: ExecutionContext,
                         nested: dict[str, CompiledSpec]) -> Any:
        return self._run(step, ctx, nested)

    def _run(self, step: Any, ctx: ExecutionContext, nested: Any) -> Any:
        body = step.get(self._body_key)
        exit_ = self._enter(step, ctx)
        try:
            if body is None:
                return ctx.dest
            if nested and self._body_key in nested:
                return nested[self._body_key].run_body(ctx)
            return ctx.engine.run_body(body, ctx)
        finally:
            if exit_ is not None:
                exit_()


class AsyncScopeHandler(ScopeHandler, AsyncActionHandler):
    """Async :class:`ScopeHandler`."""

    async def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        return await self._arun(step, ctx, None)

    async def execute_compiled_async(self, step: Any, ctx: ExecutionContext,
                                     nested: dict[str, CompiledSpec]) -> Any:
        return await self._arun(step, ctx, nested)

    async def _arun(self, step: Any, ctx: ExecutionContext, nested: Any) -> Any:
        body = step.get(self._body_key)
        exit_ = self._enter(step, ctx)
        try:
            if body is None:
                return ctx.dest
            if nested and self._body_key in nested:
                return await nested[self._body_key].run_body_async(ctx)
            return await ctx.engine.run_body_async(body, ctx)
        finally:
            if exit_ is not None:
                exit_()


# ─────────────────────────────────────────────────────────────────────────────
# $literal
# ─────────────────────────────────────────────────────────────────────────────

def set_flag(ctx: ExecutionContext, key: str, value: Any) -> Callable[[], None]:
    """Set ``ctx.metadata[key]`` and return a callable that restores it."""
    md = ctx.metadata
    had, old = key in md, md.get(key)
    md[key] = value

    def restore() -> None:
        if had:
            md[key] = old
        else:
            md.pop(key, None)
    return restore


def enter_literal(step: Any, ctx: ExecutionContext) -> Callable[[], None]:
    return set_flag(ctx, _LITERAL_KEY, True)


def literal_step_handler(is_async: bool = False) -> ScopeHandler:
    """``{"$literal": <steps>}`` — run *steps* in literal (one-pass) mode.

    Inside, values read from the data are never interpreted, whatever the
    engine's ``data`` mode.  Text syntax: ``literal { … }``.
    """
    cls = AsyncScopeHandler if is_async else ScopeHandler
    return cls("$literal", enter_literal)


def _frozen(result: Any, ctx: ExecutionContext) -> Any:
    if ctx.engine.literal_data:
        return result
    ctx.metadata[_FROZEN_KEY][0] += 1  # tells the outermost call to unwrap
    return FrozenValue(result)


def literal_construct(node: Any, ctx: ExecutionContext) -> Any:
    """``{"$literal": <value>}`` — evaluate *value* in literal (one-pass) mode.

    The result is final: in *expand* mode it is not evaluated again.
    Text syntax: ``literal(expr)``.
    """
    restore = enter_literal(node, ctx)
    try:
        result = ctx.engine.process_value(node["$literal"], ctx)
    finally:
        restore()
    return _frozen(result, ctx)


async def literal_construct_async(node: Any, ctx: ExecutionContext) -> Any:
    restore = enter_literal(node, ctx)
    try:
        result = await ctx.engine.process_value_async(node["$literal"], ctx)
    finally:
        restore()
    return _frozen(result, ctx)


# ─────────────────────────────────────────────────────────────────────────────
# $sandbox
# ─────────────────────────────────────────────────────────────────────────────

def _policy_spec(node: Any, ctx: ExecutionContext) -> Any:
    # the rules are spec, not data: evaluate them (they may be computed), then
    # compile against the engine's restriction types
    return ctx.engine.process_value(node["$sandbox"], ctx)


def enter_sandbox(step: Any, ctx: ExecutionContext) -> Callable[[], None]:
    from ..sandbox import compile_policy, push_policy
    return push_policy(ctx, compile_policy(_policy_spec(step, ctx), ctx.engine, ctx))


async def _enter_sandbox_async(step: Any, ctx: ExecutionContext) -> Callable[[], None]:
    from ..sandbox import compile_policy, push_policy
    spec = await ctx.engine.process_value_async(step["$sandbox"], ctx)
    return push_policy(ctx, compile_policy(spec, ctx.engine, ctx))


class AsyncSandboxHandler(AsyncScopeHandler):
    """Async ``$sandbox`` step (rules are evaluated asynchronously)."""

    def __init__(self) -> None:
        super().__init__("do", enter_sandbox)

    async def _arun(self, step: Any, ctx: ExecutionContext, nested: Any) -> Any:
        exit_ = await _enter_sandbox_async(step, ctx)
        try:
            body = step.get("do")
            if body is None:
                return ctx.dest
            if nested and "do" in nested:
                return await nested["do"].run_body_async(ctx)
            return await ctx.engine.run_body_async(body, ctx)
        finally:
            exit_()


def sandbox_step_handler(is_async: bool = False) -> ScopeHandler:
    """``{"$sandbox": {<kind>: {"allow"|"deny": [...]}, …}, "do": <steps>}``.

    Runs *steps* under the given restrictions (on top of any enclosing
    sandbox).  Text syntax: ``sandbox(read: deny secrets:) { … }``.
    """
    return AsyncSandboxHandler() if is_async else ScopeHandler("do", enter_sandbox)


def sandbox_construct(node: Any, ctx: ExecutionContext) -> Any:
    """``{"$sandbox": {…rules…}, "value": <expr>}`` — evaluate *expr* under
    the restrictions.

    The result is final (like ``$literal``): in *expand* mode it is not
    evaluated again outside the sandbox, so data it returns cannot reach
    what the sandbox denied.
    """
    restore = enter_sandbox(node, ctx)
    try:
        result = ctx.engine.process_value(node.get("value"), ctx)
    finally:
        restore()
    return _frozen(result, ctx)


async def sandbox_construct_async(node: Any, ctx: ExecutionContext) -> Any:
    restore = await _enter_sandbox_async(node, ctx)
    try:
        result = await ctx.engine.process_value_async(node.get("value"), ctx)
    finally:
        restore()
    return _frozen(result, ctx)


# ─────────────────────────────────────────────────────────────────────────────
# namespace — declare a script namespace
# ─────────────────────────────────────────────────────────────────────────────

class NamespaceHandler(ActionHandler):
    """``{"op": "namespace", "name": "cache", "value": {}, "writable": true}``

    Creates the namespace ``cache:`` for the rest of the run (text syntax:
    ``namespace cache = {}``).  ``writable`` defaults to ``true``;
    ``false`` makes it read-only after creation.
    """

    def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        name = step.get("name")
        if not isinstance(name, str):
            raise ValueError("namespace: 'name' must be a string")
        value = ctx.engine.process_value(step.get("value", {}), ctx)
        return self._declare(step, ctx, name, value)

    @staticmethod
    def _declare(step: Any, ctx: ExecutionContext, name: str, value: Any) -> Any:
        writable = step.get("writable", True)
        if not isinstance(writable, bool):
            raise ValueError("namespace: 'writable' must be true or false")
        ctx.engine.guard(ctx, "namespaces", name)
        ctx.engine.namespaces.declare(ctx, name, value, writable=writable)
        return ctx.dest


class AsyncNamespaceHandler(NamespaceHandler, AsyncActionHandler):
    """Async ``namespace``."""

    async def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        name = step.get("name")
        if not isinstance(name, str):
            raise ValueError("namespace: 'name' must be a string")
        value = await ctx.engine.process_value_async(step.get("value", {}), ctx)
        return self._declare(step, ctx, name, value)
