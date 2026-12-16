from typing import Any

from ..core import ActionHandler, ActionMatcher, Compound, CompiledSpec, ExecutionContext
from ..errors import JPermError, LimitRecursionError, python_stack_exhausted
from .signals import ReturnSignal, ExitSignal


class DefMatcher(ActionMatcher):
    """Match a step by checking the def field.
    """

    def matches(self, step: Any) -> bool:
        return isinstance(step, dict) and "$def" in step


class CallMatcher(ActionMatcher):
    """Match a step by checking the func field.
    """

    def matches(self, step: Any) -> bool:
        return isinstance(step, dict) and "$func" in step


#: metadata key: stack of the contexts that called the functions now running.
#: One list shared by every copy of the run's metadata (see Engine.process_value).
CALLERS_KEY = "_function_callers"


def _caller(ctx: ExecutionContext) -> ExecutionContext:
    """The context a function body is derived from: the innermost running
    call's context (so the caller's sandbox applies), else *ctx* (the definer)."""
    callers = ctx.metadata.get(CALLERS_KEY)
    return callers[-1] if callers else ctx


class DefHandler(ActionHandler, Compound):
    """``def: <function_name>``: Defines a function with the given name and body.

    Schema::

        {"$def": "<function_name>",
         "params": ["<param_name>", "<second_param_name>"]  # optional, default is empty dict
         "body": <function_body>,
         "return": "<path/in/local/ctx>"  # optional, default is None
         "on_failure": <failure_actions>  # optional, default is None,
         "context": "new|copy|shared"  # optional, default is "copy"}

    * ``<function_name>``: The name of the function to define.
    * ``params``: The list of parameters for the function. This is optional and can be an empty list if the function does not take any parameters.
    * ``body``: The body of the function, which can be a list of any valid J-Perm actions. This is the code that will be executed when the function is called.
    * ``return``: An optional path in the local context where the return value of the function will be stored. If not provided, the function will return the entire dest after executing the body.
    * ``on_failure``: An optional set of actions to execute if the function execution fails. This can be used to handle errors gracefully.
    """

    def nested_spec_keys(self, step: Any) -> list[str]:
        return [k for k in ("body", "on_failure") if k in step]

    def _make_function(
        self,
        step: Any,
        ctx: ExecutionContext,
        compiled_body: Any,
        compiled_on_failure: Any,
    ) -> Any:
        function_name = step["$def"]
        params = step.get("params", [])
        body = step["body"]
        return_path = step.get("return")
        on_failure = step.get("on_failure", None)
        context = step.get("context", "copy")

        def function(*args):
            if len(args) != len(params):
                raise ValueError(f"Expected {len(params)} arguments, got {len(args)} for function '{function_name}'")
            try:
                call_ctx = _caller(ctx)

                copy_args = {}
                if context == "new":
                    copy_args = {"new_dest": {}}
                elif context == "shared":
                    copy_args = {}
                elif context == "copy":
                    copy_args = {"deepcopy_dest": True}
                else:
                    raise ValueError(f"Invalid context option '{context}' in function definition '{function_name}'")

                ctx_copy = call_ctx.copy(
                    new_temp_read_only={param: arg for param, arg in zip(params, args)},
                    new_call=True,
                    **copy_args
                )
                if compiled_body is not None:
                    result = compiled_body.run(ctx_copy)
                else:
                    result = ctx.engine.apply_to_context(body, ctx_copy)
                if return_path:
                    temp_ctx = ctx.copy(new_source=result)
                    return ctx.engine.processor.get(return_path, temp_ctx)
                return result
            except ReturnSignal as e:
                return e.value
            except ExitSignal:
                raise  # $exit unwinds the whole script — bypass on_failure
            except Exception as e:
                if on_failure is not None:
                    call_ctx = _caller(ctx)
                    ctx_copy = call_ctx.copy(
                        new_temp_read_only={param: arg for param, arg in zip(params, args)},
                        new_call=True,
                    )
                    if compiled_on_failure is not None:
                        return compiled_on_failure.run(ctx_copy)
                    return ctx.engine.apply_to_context(on_failure, ctx_copy)
                else:
                    raise e

        return function

    def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        function = self._make_function(step, ctx, None, None)
        ctx.metadata["__functions__"] = ctx.metadata.get("__functions__", {})
        ctx.metadata["__functions__"][step["$def"]] = function
        return ctx.dest

    def execute_compiled(self, step: Any, ctx: ExecutionContext, nested: dict[str, CompiledSpec]) -> Any:
        compiled_body = nested.get("body")
        compiled_on_failure = nested.get("on_failure")
        function = self._make_function(step, ctx, compiled_body, compiled_on_failure)
        ctx.metadata["__functions__"] = ctx.metadata.get("__functions__", {})
        ctx.metadata["__functions__"][step["$def"]] = function
        return ctx.dest


class CallHandler(ActionHandler):
    """``$func: <function_name>``: Calls a previously defined function.

    Schema::

        {"$func": "<function_name>",
         "args": [<arg1>, <arg2>, …]}  # optional, default is empty list

    * ``<function_name>``: The name of the function to call. This should match the name of a function defined using the ``def`` action.
    * ``args``: An optional list of arguments to pass to the function. If not provided, the function will be called with no arguments.
    """

    def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        function_name = step["$func"]
        raw_args = step.get("args", [])
        functions = ctx.metadata.get("__functions__", {})
        if function_name not in functions:
            raise ValueError(f"Function '{function_name}' is not defined.")
        ctx.engine.guard(ctx, "functions", function_name)

        # Process arguments through value pipeline
        args = [ctx.engine.process_value(arg, ctx) for arg in raw_args]

        # Track function call depth to prevent stack overflow
        call_stack = ctx.metadata.get('_function_call_stack', [])
        call_stack.append(function_name)
        ctx.metadata['_function_call_stack'] = call_stack

        try:
            # Check recursion depth
            if len(call_stack) > ctx.engine.max_function_recursion_depth:
                raise LimitRecursionError(
                    f"Function recursion depth ({len(call_stack)}) "
                    f"exceeded maximum ({ctx.engine.max_function_recursion_depth})"
                )

            function = functions[function_name]
            callers = ctx.metadata.setdefault(CALLERS_KEY, [])
            callers.append(ctx)  # the body runs with the caller's context (and sandbox)
            try:
                return function(*args)
            except RecursionError as e:
                if isinstance(e, LimitRecursionError):
                    raise
                raise python_stack_exhausted(len(call_stack)) from None
            finally:
                callers.pop()
        finally:
            # Pop from call stack
            call_stack.pop()


class RaiseMatcher(ActionMatcher):
    """Match a step by checking the $raise field.
    """

    def matches(self, step: Any) -> bool:
        return isinstance(step, dict) and "$raise" in step


class RaiseHandler(ActionHandler):
    """``$raise: <message>``: Raises a custom error with the specified message.

    Schema::

        {"$raise": "<error_message>"}

    * ``<error_message>``: The error message to raise. This is the only configurable parameter.

    This operation raises a ``JPermError`` exception with the provided message.
    The error can be caught by the ``on_failure`` handler in function definitions.
    """

    def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        message = ctx.engine.process_value(step["$raise"], ctx)
        raise JPermError(str(message))


# ─────────────────────────────────────────────────────────────────────────────
# $return — exit the current function with a value
# ─────────────────────────────────────────────────────────────────────────────

class ReturnMatcher(ActionMatcher):
    """Match a step by checking the ``$return`` field."""

    def matches(self, step: Any) -> bool:
        return isinstance(step, dict) and "$return" in step


class ReturnHandler(ActionHandler):
    """``$return`` — exit the current function, returning a value.

    Schema::

        {"$return": <value>}

    * ``<value>`` — expression evaluated through the value pipeline and
      returned from the enclosing function.  Use ``null`` to return ``None``.

    Raises :class:`~j_perm.handlers.signals.ReturnSignal` which is caught by
    :class:`DefHandler`.  This allows early returns from anywhere inside the
    function body (e.g. from inside a loop or an ``if`` branch), and supersedes
    the ``"return": "/path"`` parameter in ``$def`` when more control is needed.

    Example — early return from inside a loop::

        {
            "$def": "find_first",
            "params": ["items", "target"],
            "body": [
                {
                    "op": "foreach",
                    "in": "&:/items",
                    "as": "item",
                    "do": [
                        {
                            "op": "if",
                            "cond": {"$eq": [{"$ref": "&:/item"}, {"$ref": "&:/target"}]},
                            "then": [{"$return": {"$ref": "&:/item"}}]
                        }
                    ]
                },
                {"$return": null}
            ]
        }
    """

    def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        value = ctx.engine.process_value(step["$return"], ctx)
        raise ReturnSignal(value)
