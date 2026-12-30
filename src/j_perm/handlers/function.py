from typing import Any

from ..core import ActionHandler, catching, data_args, ActionMatcher, Compound, CompiledSpec, ExecutionContext
from ..errors import FATAL_ERRORS, JPermError, LimitRecursionError, python_stack_exhausted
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


_STEP_KEEP = object()   # a step call that leaves the caller's document alone


def _context_args(context: str, function_name: str) -> dict:
    """``ctx.copy`` arguments for a function's ``context`` option."""
    if context == "new":
        return {"new_dest": {}}
    if context == "shared":
        return {}
    if context == "copy":
        return {"deepcopy_dest": True}
    raise ValueError(f"Invalid context option '{context}' in function definition '{function_name}'")


def _error_args(exc: BaseException) -> dict:
    """What ``on_failure`` / ``except`` see in ``args:`` about the error."""
    return {"_error_type": type(exc).__name__, "_error_message": str(exc)}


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
        copy_args = _context_args(context, function_name)

        def run(actions: Any, compiled: Any, args: tuple, extra: dict, as_step: bool) -> Any:
            # body and on_failure run alike: a fresh call frame derived from
            # the caller (its sandbox applies), dest per ``context``
            ctx_copy = _caller(ctx).copy(
                new_temp_read_only={**dict(zip(params, args)), **extra},
                new_call=True, **copy_args)
            try:
                if compiled is not None:
                    result = compiled.run(ctx_copy)
                else:
                    result = ctx.engine.apply_to_context(actions, ctx_copy)
            except ReturnSignal as e:
                result = e.value
                returned = True
            else:
                returned = False
            if as_step:   # the frame's document, not the returned value
                return _STEP_KEEP if context == "new" else ctx_copy.dest
            if return_path and not returned:
                return ctx.engine.processor.get(return_path, ctx.copy(new_source=result))
            return result

        def function(*args, as_step: bool = False):
            if len(args) != len(params):
                raise ValueError(f"Expected {len(params)} arguments, got {len(args)} for function '{function_name}'")
            try:
                if on_failure is not None:
                    with catching(_caller(ctx)):   # its frame sees the body's leftovers
                        return run(body, compiled_body, args, {}, as_step)
                return run(body, compiled_body, args, {}, as_step)
            except (ExitSignal, *FATAL_ERRORS):
                raise  # $exit, sandbox denials and limits are not failures to handle
            except Exception as e:
                if on_failure is None:
                    raise
                return run(on_failure, compiled_on_failure, args, _error_args(e), as_step)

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


class CallStepHandler(ActionHandler):
    """A ``$func`` call used as a *step* (a procedure call).

    The function's changes to the document are applied — with ``context:
    "copy"`` (the default) only if it finishes without an error, which makes
    it transactional; with ``"shared"`` they happen in place; with ``"new"``
    the caller's document is untouched.  A ``$return`` value is ignored.
    """

    def __init__(self, call: "CallHandler") -> None:
        self.call = call

    def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        dest = self.call.execute(step, ctx, as_step=True)
        return ctx.dest if dest is _STEP_KEEP else dest


class CallHandler(ActionHandler):
    """``$func: <function_name>``: Calls a previously defined function.

    Schema::

        {"$func": "<function_name>",
         "args": [<arg1>, <arg2>, …]}  # optional, default is empty list

    * ``<function_name>``: The name of the function to call. This should match the name of a function defined using the ``def`` action.
    * ``args``: An optional list of arguments to pass to the function. If not provided, the function will be called with no arguments.
    """

    def execute(self, step: Any, ctx: ExecutionContext, *, as_step: bool = False) -> Any:
        function_name = step["$func"]
        raw_args = step.get("args", [])
        functions = ctx.metadata.get("__functions__", {})
        if function_name not in functions:
            raise ValueError(f"Function '{function_name}' is not defined.")
        ctx.engine.guard(ctx, "functions", function_name)

        # Process arguments through value pipeline
        args_ctx = data_args(ctx)
        args = [ctx.engine.process_value(arg, args_ctx) for arg in raw_args]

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
                return function(*args, as_step=as_step) if as_step else function(*args)
            except RecursionError:          # CPython's own stack ran out first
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
