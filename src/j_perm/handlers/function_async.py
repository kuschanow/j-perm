"""Async twins of the function handlers (``handlers/function.py``).

* :class:`AsyncDefHandler` registers an **async** function closure that awaits
  its body, so async operations inside a ``$func`` body are awaited.
* :class:`AsyncCallHandler` awaits the closure result (and tolerates a plain
  sync closure, awaiting only when the result is awaitable).
* :class:`AsyncRaiseHandler` / :class:`AsyncReturnHandler` resolve their value
  through the async value pipeline.
"""

from __future__ import annotations

from ..errors import FATAL_ERRORS, LimitRecursionError, python_stack_exhausted

import inspect
from typing import Any

from ..core import AsyncActionHandler, catching, data_args, CompiledSpec, ExecutionContext
from .function import CALLERS_KEY, _STEP_KEEP, _caller, _context_args, _error_args, DefHandler, CallHandler, RaiseHandler, ReturnHandler, JPermError
from .signals import ReturnSignal, ExitSignal


class AsyncDefHandler(DefHandler, AsyncActionHandler):
    """Async ``$def`` — stores an async function closure."""

    def _make_function(self, step: Any, ctx: ExecutionContext,
                       compiled_body: Any, compiled_on_failure: Any) -> Any:
        function_name = step["$def"]
        params = step.get("params", [])
        body = step["body"]
        return_path = step.get("return")
        on_failure = step.get("on_failure", None)
        context = step.get("context", "copy")
        copy_args = _context_args(context, function_name)

        async def run(actions: Any, compiled: Any, args: tuple, extra: dict, as_step: bool) -> Any:
            ctx_copy = _caller(ctx).copy(
                new_temp_read_only={**dict(zip(params, args)), **extra},
                new_call=True, **copy_args)
            try:
                if compiled is not None:
                    result = await compiled.run_async(ctx_copy)
                else:
                    result = await ctx.engine.apply_to_context_async(actions, ctx_copy)
            except ReturnSignal as e:
                result = e.value
                returned = True
            else:
                returned = False
            if as_step:
                return _STEP_KEEP if context == "new" else ctx_copy.dest
            if return_path and not returned:
                return ctx.engine.processor.get(return_path, ctx.copy(new_source=result))
            return result

        async def function(*args, as_step: bool = False):
            if len(args) != len(params):
                raise ValueError(
                    f"Expected {len(params)} arguments, got {len(args)} for function '{function_name}'")
            try:
                if on_failure is not None:
                    with catching(_caller(ctx)):   # its frame sees the body's leftovers
                        return await run(body, compiled_body, args, {}, as_step)
                return await run(body, compiled_body, args, {}, as_step)
            except (ExitSignal, *FATAL_ERRORS):
                raise
            except Exception as e:
                if on_failure is None:
                    raise
                return await run(on_failure, compiled_on_failure, args, _error_args(e), as_step)

        return function

    async def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        function = self._make_function(step, ctx, None, None)
        ctx.metadata["__functions__"] = ctx.metadata.get("__functions__", {})
        ctx.metadata["__functions__"][step["$def"]] = function
        return ctx.dest

    async def execute_compiled_async(
            self, step: Any, ctx: ExecutionContext, nested: dict[str, CompiledSpec]) -> Any:
        compiled_body = nested.get("body")
        compiled_on_failure = nested.get("on_failure")
        function = self._make_function(step, ctx, compiled_body, compiled_on_failure)
        ctx.metadata["__functions__"] = ctx.metadata.get("__functions__", {})
        ctx.metadata["__functions__"][step["$def"]] = function
        return ctx.dest


class AsyncCallStepHandler(AsyncActionHandler):
    """Async twin of :class:`~j_perm.handlers.function.CallStepHandler`."""

    def __init__(self, call: "AsyncCallHandler") -> None:
        self.call = call

    async def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        dest = await self.call.execute(step, ctx, as_step=True)
        return ctx.dest if dest is _STEP_KEEP else dest


class AsyncCallHandler(CallHandler, AsyncActionHandler):
    """Async ``$func`` — awaits the (possibly async) function closure."""

    async def execute(self, step: Any, ctx: ExecutionContext, *, as_step: bool = False) -> Any:
        function_name = step["$func"]
        raw_args = step.get("args", [])
        functions = ctx.metadata.get("__functions__", {})
        if function_name not in functions:
            raise ValueError(f"Function '{function_name}' is not defined.")
        ctx.engine.guard(ctx, "functions", function_name)

        args_ctx = data_args(ctx)
        args = [await ctx.engine.process_value_async(arg, args_ctx) for arg in raw_args]

        call_stack = ctx.metadata.get('_function_call_stack', [])
        call_stack.append(function_name)
        ctx.metadata['_function_call_stack'] = call_stack

        try:
            if len(call_stack) > ctx.engine.max_function_recursion_depth:
                raise LimitRecursionError(
                    f"Function recursion depth ({len(call_stack)}) "
                    f"exceeded maximum ({ctx.engine.max_function_recursion_depth})"
                )

            function = functions[function_name]
            callers = ctx.metadata.setdefault(CALLERS_KEY, [])
            callers.append(ctx)  # the body runs with the caller's context (and sandbox)
            try:
                result = function(*args, as_step=as_step) if as_step else function(*args)
                if inspect.isawaitable(result):
                    result = await result
                return result
            except RecursionError:          # CPython's own stack ran out first
                raise python_stack_exhausted(len(call_stack)) from None
            finally:
                callers.pop()
        finally:
            call_stack.pop()


class AsyncRaiseHandler(RaiseHandler, AsyncActionHandler):
    """Async ``$raise``."""

    async def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        message = await ctx.engine.process_value_async(step["$raise"], ctx)
        raise JPermError(str(message))


class AsyncReturnHandler(ReturnHandler, AsyncActionHandler):
    """Async ``$return``."""

    async def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        value = await ctx.engine.process_value_async(step["$return"], ctx)
        raise ReturnSignal(value)
