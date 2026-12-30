"""Core abstractions, registries, Pipeline, and Engine.

This module owns every *interface* in the system.  Nothing here depends on a
concrete implementation — all concrete classes live in the sub-packages
(``stages``, ``handlers``, ``resolvers``) or in ``factory``.

Execution flow (``Engine.apply`` entry point)::

    spec (raw user input)
      │
      ▼
    StageRegistry.run_all(steps, ctx)   ← batch pre-processing (tree, run ALL)
      │
      ▼
    for step in steps:
        Middleware chain (per-step, by priority)
        ActionTypeRegistry.resolve(step) → [handler, ...]   ← select (tree, first-match)
        for handler in handlers:
            ctx.dest = handler.execute(step, ctx)
                │
                └─ ctx.engine.process_value(val, ctx)       ← value substitution
                       └── value_pipeline.run([val], …)     ← stabilisation loop
"""

from __future__ import annotations

from .errors import JPermError, LimitRuntimeError, LimitRecursionError, RunTimeoutError

import asyncio
import copy
import inspect
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from collections.abc import Mapping
from typing import Any, Callable, List, Optional, Tuple, Union

_log = logging.getLogger("j_perm")
_log_values = logging.getLogger("j_perm.values")

# Metadata key for the language-level execution stack
_LANG_EXEC_STACK_KEY = "_lang_exec_stack"


def _repr_step(step: Any, max_len: Optional[int] = 200) -> str:
    """Compact human-readable representation of a DSL step for the language call stack.

    Args:
        step:    The DSL step to format.
        max_len: Maximum string length before truncating with ``"..."``.
                 ``None`` disables truncation (shows the full step).
    """

    def _trunc(s: str) -> str:
        if max_len is None or len(s) <= max_len:
            return s
        return s[:max_len - 3] + "..."

    try:
        if not isinstance(step, dict):
            return _trunc(repr(step))
        parts = []
        for k, v in step.items():
            if isinstance(v, list):
                vr = f"[{len(v)} items]"
            elif isinstance(v, dict) and len(repr(v)) > 50:
                vr = "{...}"
            else:
                vr = repr(v)
            parts.append(f"{k!r}: {vr}")
        return _trunc("{" + ", ".join(parts) + "}")
    except Exception:
        return "<unprintable step>"


def _format_lang_stack(frames: list) -> str:
    """Format a list of language stack frames for human-readable display."""
    if not frames:
        return "  (empty)"
    lines = [f"  #{i + 1:<3} {frame}" for i, frame in enumerate(frames)]
    return "\n".join(lines)


# ─────────────────────────────────────────────────────────────────────────────
# Private helpers (Engine internals — not exported)
# ─────────────────────────────────────────────────────────────────────────────


def _tuples_to_lists(obj: Any) -> Any:
    """Recursively convert tuples → lists (JMESPath does not see tuples)."""
    if isinstance(obj, (tuple, list)):
        return [_tuples_to_lists(x) for x in obj]
    if isinstance(obj, dict):
        return {k: _tuples_to_lists(v) for k, v in obj.items()}
    return obj


# ─────────────────────────────────────────────────────────────────────────────
# ExecutionContext
# ─────────────────────────────────────────────────────────────────────────────


class ExecutionContext:
    """Shared mutable state threaded through an entire ``apply`` call.

    The data a script works with lives in *namespaces* (see
    :mod:`j_perm.namespaces`).  Their roots are stored in two places:

    * ``frame`` — roots that follow the evaluation context (namespace scope
      ``"context"`` / ``"frame"``): every :meth:`copy` gets its own dict, so a
      copy can rebind a root (``new_dest=…``) without touching its parent.
    * ``shared`` — roots of ``"run"``-scoped namespaces, one dict for the
      whole run, shared by every copy.

    The built-in namespaces keep their classic accessors: ``source``,
    ``dest``, ``temp`` and ``temp_read_only`` (= ``args``) read and write
    ``frame["source"]`` and so on.

    Attributes:
        engine:   back-reference to the owning :class:`Engine`.
        metadata: side-channel data for stages / middlewares / handlers
                  within one run (sandboxes, call stacks, counters …).
    """

    def __init__(
            self,
            source: Any = None,
            dest: Any = None,
            engine: 'Engine' = None,  # type: ignore[assignment]
            metadata: Optional[dict[str, Any]] = None,
            temp_read_only: Optional[dict[str, Any]] = None,
            temp: Optional[dict[str, Any]] = None,
            *,
            frame: Optional[dict[str, Any]] = None,
            shared: Optional[dict[str, Any]] = None,
    ) -> None:
        self.engine = engine
        self.metadata: dict[str, Any] = {} if metadata is None else metadata
        if frame is None:
            frame = {
                "source": source,
                "dest": dest,
                "args": {} if temp_read_only is None else temp_read_only,
                "temp": {} if temp is None else temp,
            }
        self.frame: dict[str, Any] = frame
        self.shared: dict[str, Any] = {} if shared is None else shared
        #: what a ``builds="value"`` pipeline is building (the value being
        #: evaluated); not a namespace — ``dest`` stays the real document.
        self.value: Any = None

    # -- classic accessors (built-in namespaces) -----------------------------

    @property
    def source(self) -> Any:
        """Root of ``source:`` — the input document."""
        return self.frame.get("source")

    @source.setter
    def source(self, value: Any) -> None:
        self.frame["source"] = value

    @property
    def dest(self) -> Any:
        """Root of ``dest:`` — the document being built (and, inside a value
        evaluation, the value being built)."""
        return self.frame.get("dest")

    @dest.setter
    def dest(self, value: Any) -> None:
        self.frame["dest"] = value

    @property
    def temp(self) -> Any:
        """Root of ``temp:`` — scratch data, not part of the result."""
        return self.frame.get("temp")

    @temp.setter
    def temp(self, value: Any) -> None:
        self.frame["temp"] = value

    @property
    def temp_read_only(self) -> Any:
        """Root of ``args:`` — function arguments and loop variables."""
        return self.frame.get("args")

    @temp_read_only.setter
    def temp_read_only(self, value: Any) -> None:
        self.frame["args"] = value

    def __repr__(self) -> str:
        return f"ExecutionContext(frame={list(self.frame)}, shared={list(self.shared)})"

    def copy(
            self,
            new_source: Any = None,
            new_dest: Any = None,
            new_metadata: Optional[dict[str, Any]] = None,
            new_temp_read_only: Optional[dict[str, Any]] = None,
            new_temp: Optional[dict[str, Any]] = None,
            new_engine: Optional['Engine'] = None,
            deepcopy_source: bool = False,
            deepcopy_dest: bool = False,
            deepcopy_metadata: bool = False,
            deepcopy_temp_read_only: bool = False,
            deepcopy_temp: bool = False,
            *,
            new_call: bool = False,
            new_value: Any = None,
    ) -> ExecutionContext:
        """Return a copy of this context with optional overrides.

        The copy gets its own ``frame`` (other roots are inherited by
        reference) and shares ``shared``.  ``new_call=True`` starts a function
        call: roots of ``"frame"``-scoped namespaces start fresh (the
        built-in ``args`` is then set from *new_temp_read_only*).

        Handy for preparing an isolated sub-context before calling
        ``Engine.run_pipeline`` (e.g. ``ctx.copy(deepcopy_dest=True)`` so the
        named pipeline cannot mutate the caller's document).
        """
        frame = dict(self.frame)
        engine = new_engine if new_engine is not None else self.engine
        if new_call and engine is not None:
            for ns in engine.namespaces.namespaces:
                if ns.scope == "frame":
                    frame[ns.name] = ns.fresh()

        def pick(key: str, new: Any, deep: bool) -> None:
            if new is not None:
                frame[key] = new
            elif deep:
                frame[key] = copy.deepcopy(frame.get(key))

        pick("source", new_source, deepcopy_source)
        pick("dest", new_dest, deepcopy_dest)
        pick("args", new_temp_read_only, deepcopy_temp_read_only)
        pick("temp", new_temp, deepcopy_temp)
        metadata = new_metadata if new_metadata is not None else (
            copy.deepcopy(self.metadata) if deepcopy_metadata else self.metadata)
        clone = ExecutionContext(engine=engine, metadata=metadata, frame=frame,
                                 shared=self.shared)
        clone.value = new_value if new_value is not None else self.value
        return clone


# ─────────────────────────────────────────────────────────────────────────────
# ValueResolver — path-addressing abstraction
# ─────────────────────────────────────────────────────────────────────────────


class ValueResolver(ABC):
    """Abstract interface for reading/writing paths inside documents.

    Swap the concrete implementation and the entire system adapts to a
    different addressing scheme (JSON Pointer, dot-notation, …).

    Default implementation: ``resolvers.pointer.PointerResolver`` (wraps
    ``PointerManager``).
    """

    @abstractmethod
    def get(self, path: str, data: Any) -> Any:
        """Read the value at *path*.  Raises ``KeyError`` / ``IndexError`` if absent."""

    @abstractmethod
    def set(self, path: str, data: Any, value: Any) -> Any:
        """Write *value* at *path*.  Returns the (possibly new) *data* root."""

    @abstractmethod
    def delete(self, path: str, data: Any) -> Any:
        """Delete the value at *path*.  Returns the (possibly new) *data* root."""

    def exists(self, path: str, data: Any) -> bool:
        """Check whether *path* resolves to a value.

        Default: wraps ``get`` in a try/except.  Override for cheaper probes.
        """
        try:
            self.get(path, data)
            return True
        except (KeyError, IndexError, TypeError):
            return False


class ValueProcessor(ABC):
    """Abstract interface for processing values during substitution.

    The main use case is to support custom functions in the value pipeline.
    """

    @abstractmethod
    def resolve(self, path: str, ctx: ExecutionContext) -> Tuple[str, Any]:
        """Resolves path with prefix and returns normalized path and data source."""
        pass

    @abstractmethod
    def get(self, pointer: str, ctx: ExecutionContext) -> Any:
        """Read the value at *pointer*"""

    @abstractmethod
    def set(self, pointer: str, ctx: ExecutionContext, value: Any) -> None:
        """Write *value* at *pointer*"""

    @abstractmethod
    def delete(self, pointer: str, ctx: ExecutionContext) -> None:
        """Delete the value at *pointer*"""

    def exists(self, pointer: str, ctx: ExecutionContext) -> bool:
        """Checks if path exists with prefix support.

        Args:
            pointer: JSON pointer with optional prefix
            ctx: Execution context

        Returns:
            True if path exists, False otherwise
        """
        processed_path, data_source = self.resolve(pointer, ctx)
        return ctx.engine.resolver.exists(processed_path, data_source)


# ─────────────────────────────────────────────────────────────────────────────
# Stage system — tree-structured batch pre-processing
# ─────────────────────────────────────────────────────────────────────────────


class StageMatcher(ABC):
    """Predicate that decides whether a StageNode should fire.

    If a node has ``matcher=None`` it fires unconditionally.

    Set ``context_aware = True`` in a subclass if ``matches`` reads from *ctx*
    (source, dest, metadata, etc.).  Compilation skips pipelines that contain
    any context-aware stage matcher or processor.
    """

    context_aware: bool = False

    @abstractmethod
    def matches(self, steps: List[Any], ctx: ExecutionContext) -> bool: ...


class StageProcessor(ABC):
    """Batch transformation of the full step list.

    Use cases: shorthand expansion, step validation/rewriting, sorting, …

    Set ``context_aware = True`` in a subclass if ``apply`` reads from *ctx*.
    Compilation skips pipelines that contain any context-aware stage processor.
    """

    context_aware: bool = False

    @abstractmethod
    def apply(self, steps: List[Any], ctx: ExecutionContext) -> List[Any]:
        """Return the (possibly transformed) step list."""


class AsyncStageProcessor(ABC):
    """Async version of StageProcessor for async batch transformations."""

    @abstractmethod
    async def apply(self, steps: List[Any], ctx: ExecutionContext) -> List[Any]:
        """Return the (possibly transformed) step list asynchronously."""


@dataclass
class StageNode:
    """Single node in the stage tree.

    Unlike ``ActionNode`` there is no *exclusive* flag — ``StageRegistry``
    always runs **every** matching node (``run_all`` semantics).

    Field combinations::

        processor + no children   → leaf: just run this processor
        no processor + children   → group container (no own logic)
        processor + children      → children run first, then this processor
    """

    name: str
    priority: int
    processor: Optional[Union[StageProcessor, AsyncStageProcessor]] = None
    matcher: Optional[StageMatcher] = None  # None ⇒ always fires
    children: Optional['StageRegistry'] = None


class StageRegistry:
    """Tree-structured registry with *run-all* dispatch semantics.

    ``run_all`` iterates nodes by descending priority.  For every node whose
    matcher fires (or that has no matcher) it first recurses into ``children``,
    then invokes ``processor``.  **All** matching nodes execute — there is no
    short-circuit.

    ::

        steps = registry.run_all(steps, ctx)
    """

    def __init__(self) -> None:
        self._nodes: List[StageNode] = []
        self._ordered: List[StageNode] = []   # by priority, kept on register

    # -- registration ------------------------------------------------------

    def register(self, node: StageNode) -> None:
        """Add a node to this registry level."""
        self._nodes.append(node)
        self._ordered = sorted(self._nodes, key=lambda n: n.priority, reverse=True)

    def register_group(
            self,
            name: str,
            registry: 'StageRegistry',
            *,
            matcher: Optional[StageMatcher] = None,
            priority: int = 0,
            processor: Optional[StageProcessor] = None,
    ) -> None:
        """Mount a sub-registry as a group node.

        Sugar for ``register(StageNode(…, children=registry))``.
        """
        self.register(StageNode(
            name=name, priority=priority,
            processor=processor, matcher=matcher,
            children=registry,
        ))

    # -- execution ----------------------------------------------------------

    def run_all(self, steps: List[Any], ctx: ExecutionContext) -> List[Any]:
        """Execute all matching processors in priority-descending order.

        Returns the fully transformed step list.
        """
        for node in self._ordered:
            if node.matcher is None or node.matcher.matches(steps, ctx):
                if node.children is not None:
                    steps = node.children.run_all(steps, ctx)
                if node.processor is not None:
                    steps = node.processor.apply(steps, ctx)
        return steps

    # -- introspection ------------------------------------------------------

    def nodes(self) -> List[StageNode]:
        """Return nodes sorted by descending priority."""
        return list(self._ordered)

    # -- async execution ----------------------------------------------------

    async def run_all_async(self, steps: List[Any], ctx: ExecutionContext) -> List[Any]:
        """Async version of run_all that supports both sync and async processors.

        For AsyncStageProcessor instances, awaits them. For sync processors,
        calls them directly. Returns the fully transformed step list.
        """
        for node in self._ordered:
            if node.matcher is None or node.matcher.matches(steps, ctx):
                if node.children is not None:
                    steps = await node.children.run_all_async(steps, ctx)
                if node.processor is not None:
                    # Check if processor is async
                    if isinstance(node.processor, AsyncStageProcessor):
                        steps = await node.processor.apply(steps, ctx)
                    else:
                        steps = node.processor.apply(steps, ctx)
        return steps




# ─────────────────────────────────────────────────────────────────────────────
# Middleware — per-step cross-cutting concerns
# ─────────────────────────────────────────────────────────────────────────────


class Middleware(ABC):
    """Per-step hook that runs *after* the previous step's handler has updated
    ``ctx.dest``, but *before* the current step is dispatched.

    Intended for validation, logging, metrics — **not** for value substitution
    (that is the handler's job via ``process_value``).

    Class attributes (set in subclass)::

        name:     str   – unique key
        priority: int   – higher = earlier; baseline = 0
    """

    name: str
    priority: int

    @abstractmethod
    def process(self, step: Any, ctx: ExecutionContext) -> Any:
        """Transform (or validate) a single step before dispatch."""


class AsyncMiddleware(ABC):
    """Async version of Middleware for async per-step processing.

    Class attributes (set in subclass)::

        name:     str   – unique key
        priority: int   – higher = earlier; baseline = 0
    """

    name: str
    priority: int

    @abstractmethod
    async def process(self, step: Any, ctx: ExecutionContext) -> Any:
        """Transform (or validate) a single step before dispatch asynchronously."""


# ─────────────────────────────────────────────────────────────────────────────
# ControlFlowSignal — base for $break / $continue / $return
# ─────────────────────────────────────────────────────────────────────────────


class ControlFlowSignal(Exception):
    """Base class for control flow signals ($break, $continue, $return, $exit).

    These are NOT errors — they implement loop/function control flow.
    They inherit from ``Exception`` so that ``Pipeline.run`` can distinguish
    them from real errors and skip error annotation / logging.

    Concrete subclasses live in ``handlers/signals.py``.
    """


# ─────────────────────────────────────────────────────────────────────────────
# PipelineSignal — extensible in-pipeline control flow
# ─────────────────────────────────────────────────────────────────────────────


class PipelineSignal(Exception):
    """Base class for signals that ``Pipeline.run`` intercepts during execution.

    ``Pipeline.run`` wraps each ``handler.execute(step, ctx)`` call in a
    ``try/except PipelineSignal`` block and calls ``signal.handle(ctx)``.

    * If ``handle`` returns normally, execution continues with the next step.
    * If ``handle`` re-raises (or raises any exception), the signal propagates
      up the call stack — allowing ``Engine.process_value`` (or any other
      caller) to catch ``PipelineSignal`` and react accordingly.

    This keeps ``core.py`` free from concrete signal knowledge: it only knows
    the abstract contract.  Concrete signals (e.g. ``RawValueSignal``) live in
    ``handlers/signals.py`` and self-describe their behaviour via ``handle``.

    Example — a signal that stops value-pipeline stabilisation::

        class RawValueSignal(PipelineSignal):
            def __init__(self, value):
                self.value = value
            def handle(self, ctx):
                ctx.value = self.value   # (in a value pipeline)
                raise self          # propagate → process_value catches & breaks

    Example — a signal that silently mutates ctx without propagating::

        class SomeLocalSignal(PipelineSignal):
            def handle(self, ctx):
                ctx.dest = ...      # just update dest, no re-raise
    """

    def handle(self, ctx: 'ExecutionContext') -> None:
        """React to the signal.  Override in subclasses.

        *ctx* is the active ``ExecutionContext`` at the point the signal was
        raised.  The default implementation is a no-op (signal is silently
        swallowed by ``Pipeline.run``).
        """


# ─────────────────────────────────────────────────────────────────────────────
# Action system — tree-structured per-step dispatch
# ─────────────────────────────────────────────────────────────────────────────


class ActionMatcher(ABC):
    """Predicate: does this *step* belong to the given tree node?

    Examples::

        OpMatcher("set")     → step.get("op") == "set"
        AlwaysMatcher()      → True
    """

    @abstractmethod
    def matches(self, step: Any) -> bool: ...


class ActionHandler(ABC):
    """Execute a single DSL action.

    The handler is responsible for calling ``ctx.engine.process_value(…)``
    whenever it needs a substituted value — there is no automatic pre-pass.
    """

    @abstractmethod
    def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        """Run the action.  Return the new ``dest``."""


class AsyncActionHandler(ABC):
    """Async version of ActionHandler for operations that benefit from async execution.

    The handler is responsible for calling ``await ctx.engine.process_value_async(…)``
    whenever it needs a substituted value.
    """

    @abstractmethod
    async def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        """Run the action asynchronously.  Return the new ``dest``."""


class Compound(ABC):
    """Mixin for ``ActionHandler`` subclasses that contain nested DSL specs.

    Implementing this interface serves two purposes:

    1. **Compilation** — ``Pipeline.compile`` calls ``nested_spec_keys`` to
       discover which keys inside the step dict hold nested specs, then
       recursively compiles them.

    2. **Compiled execution** — ``Pipeline.run_compiled`` calls
       ``execute_compiled`` instead of ``execute``, passing the pre-compiled
       nested specs so that nested bodies skip stage processing and matcher
       resolution on every run.

    Handlers that do *not* know their nested specs at compile time (e.g.
    ``ExecHandler``) should **not** implement this interface.
    """

    @abstractmethod
    def nested_spec_keys(self, step: Any) -> List[str]:
        """Return the keys in *step* whose values are nested DSL specs.

        Only return keys that actually exist in the given step — the compiler
        will skip missing keys automatically, but being explicit is cleaner.
        """

    def nested_spec_pipeline(self, step: Any, key: str) -> Optional[str]:
        """Return the name of the pipeline a nested spec should compile against.

        By default (``None``) a nested spec is compiled — and later executed —
        against the *same* pipeline that owns this handler (``foreach``/``if``
        bodies are plain main-pipeline scripts).  Return a registered pipeline
        name to have :meth:`Pipeline.compile` compile *step[key]* against a
        different, isolated pipeline instead — e.g. a plugin whose nested spec
        is written in its own dialect and resolves through its own registry.
        The engine stays oblivious to the plugin: it merely looks the name up
        in its named-pipeline registry.
        """
        return None

    def execute_compiled(
            self,
            step: Any,
            ctx: 'ExecutionContext',
            nested: dict[str, 'CompiledSpec'],
    ) -> Any:
        """Execute *step* using pre-compiled nested specs.

        The default implementation ignores *nested* and falls back to the
        regular ``execute`` method.  Override in handlers that call
        ``ctx.engine.apply_to_context`` on nested bodies so they can use
        ``compiled_body.run(sub_ctx)`` instead.
        """
        return self.execute(step, ctx)  # type: ignore[attr-defined]

    async def execute_compiled_async(
            self,
            step: Any,
            ctx: 'ExecutionContext',
            nested: dict[str, 'CompiledSpec'],
    ) -> Any:
        """Async version of :meth:`execute_compiled`.

        Called by :meth:`Pipeline.run_compiled_async`.  The default awaits the
        synchronous :meth:`execute_compiled` result if it happens to be a
        coroutine (the pattern used by handlers whose ``execute_compiled`` is
        itself ``async def``, e.g. the SQL plugin), otherwise returns it as-is.
        Compound handlers that recurse into nested bodies should override this
        to run those bodies via ``compiled_body.run_async(sub_ctx)`` /
        ``ctx.engine.apply_to_context_async(...)``.
        """
        result = self.execute_compiled(step, ctx, nested)
        return await result if inspect.isawaitable(result) else result


@dataclass
class ActionNode:
    """Node in the action-type tree.

    Field combinations::

        handler, no children   → leaf action
        no handler, children   → group (no fallback)
        handler + children     → group with fallback handler

    ``exclusive`` controls resolution after this node:

    * ``True`` (default) – stop collecting once this node yields ≥ 1 handler
      (standard *first-match*).
    * ``False`` – keep going; all collected handlers will execute in sequence.

    The *fallback* rule: ``handler`` is only selected when
    ``children.resolve()`` returns an empty list.  If children matched,
    the parent handler is skipped entirely.
    """

    name: str
    priority: int
    matcher: ActionMatcher
    handler: Optional[Union[ActionHandler, AsyncActionHandler]] = None
    children: Optional['ActionTypeRegistry'] = None
    exclusive: bool = True


class ActionTypeRegistry:
    """Hierarchical registry with *select* (``resolve``) and *run-all*
    (``run_all``) dispatch modes.

    Each instance is one level of the tree and may be nested as the
    ``children`` of an ``ActionNode``.

    ``resolve``
        Walk nodes by descending priority.  Honour ``exclusive`` and the
        group-fallback rule.  Return the *selected* handler list — execution
        is the caller's job.

    ``run_all``
        Walk nodes by descending priority, **ignoring** ``exclusive``.
        Execute every matching handler immediately, updating ``ctx.dest``
        as it goes.  Useful for middleware-style "apply everything" logic.
    """

    def __init__(self) -> None:
        self._nodes: List[ActionNode] = []
        self._ordered: List[ActionNode] = []   # by priority, kept on register

    # -- registration -------------------------------------------------------

    def register(self, node: ActionNode) -> None:
        """Add a node to this registry level."""
        self._nodes.append(node)
        self._ordered = sorted(self._nodes, key=lambda n: n.priority, reverse=True)

    def register_group(
            self,
            name: str,
            registry: 'ActionTypeRegistry',
            *,
            matcher: ActionMatcher,
            priority: int = 0,
            handler: Optional[ActionHandler] = None,
            exclusive: bool = True,
    ) -> None:
        """Mount a sub-registry as a group node.

        Sugar for ``register(ActionNode(…, children=registry))``.
        """
        self.register(ActionNode(
            name=name, priority=priority,
            matcher=matcher, handler=handler,
            children=registry, exclusive=exclusive,
        ))

    # -- dispatch (select) --------------------------------------------------

    def resolve(self, step: Any) -> List[ActionHandler]:
        """Select handlers for *step* using the full exclusive / fallback rules.

        Returns an ordered list (may be empty).  The caller (Pipeline) raises
        if the list is empty.

        Algorithm::

            for node by priority desc:
                if matcher matches:
                    node_resolved = False
                    if children:
                        sub = children.resolve(step)
                        if sub → extend; node_resolved = True
                    if not node_resolved and handler:
                        append handler          # fallback
                    if exclusive and list non-empty → break
        """
        return [node.handler for node in self.resolve_nodes(step)]

    def resolve_nodes(self, step: Any) -> List['ActionNode']:
        """Like :meth:`resolve`, but returns the selected nodes (with names)."""
        handlers: List[ActionNode] = []
        for node in self._ordered:
            if node.matcher.matches(step):
                node_resolved = False
                if node.children is not None:
                    sub = node.children.resolve_nodes(step)
                    if sub:
                        handlers.extend(sub)
                        node_resolved = True
                if not node_resolved and node.handler is not None:
                    handlers.append(node)
                if node.exclusive and handlers:
                    break
        return handlers

    # -- dispatch (run-all) -------------------------------------------------

    def run_all(self, step: Any, ctx: ExecutionContext) -> Any:
        """Execute **all** matching handlers in priority-descending order.

        Unlike ``resolve``, ``exclusive`` is ignored and every matching node
        (including nested children) fires.  Each handler sees the ``ctx.dest``
        that the previous handler left behind.

        Returns the final ``ctx.dest``.
        """
        for node in self._ordered:
            if node.matcher.matches(step):
                if node.children is not None:
                    ctx.dest = node.children.run_all(step, ctx)
                if node.handler is not None:
                    ctx.dest = node.handler.execute(step, ctx)
        return ctx.dest

    # -- introspection ------------------------------------------------------

    def nodes(self) -> List[ActionNode]:
        """Return nodes sorted by descending priority."""
        return list(self._ordered)


# ─────────────────────────────────────────────────────────────────────────────
# CompiledStep / CompiledSpec — result of Pipeline.compile()
# ─────────────────────────────────────────────────────────────────────────────


@dataclass
class CompiledStep:
    """A single step that has been fully resolved during compilation.

    Attributes:
        step:     Normalised step dict (after all stage processors ran).
        handlers: Handler instances selected by the matcher tree — already
                  resolved, no matcher evaluation needed at run time.
        nested:   Pre-compiled sub-specs for handlers that implement
                  :class:`Compound` (e.g. the ``do`` body of a ``foreach``).
    """

    step: Any
    handlers: List[ActionHandler]
    nested: dict[str, 'CompiledSpec'] = field(default_factory=dict)


class CompiledSpec:
    """A compiled DSL script — the result of :meth:`Engine.compile`.

    ``CompiledSpec`` is a self-contained, reusable entity.  It holds the
    normalised steps and pre-resolved handlers for the entire script,
    including recursively compiled nested specs for compound operations
    (``foreach``, ``while``, ``if``, ``try``, ``$def``).

    The object keeps a strong reference to the *source_spec* it was compiled
    from so that the original Python objects stay alive (relevant when
    nested-body references are compared by identity during execution).

    Engine reference
    ----------------
    ``_engine`` is the :class:`Engine` instance that compiled this spec.
    ``apply`` / ``apply_async`` delegate to it.  The engine reference is
    *excluded* from pickle so the object survives serialisation; after
    unpickling you must re-attach an engine::

        restored = pickle.loads(data)
        restored.attach_engine(engine)
        result = restored.apply(source=..., dest=...)

    Or pass *engine* directly to ``apply``::

        result = restored.apply(source=..., dest=..., engine=engine)

    ``run(ctx)`` does *not* need ``_engine`` — it uses ``ctx.engine`` and
    therefore works even after unpickling (provided ctx carries a live engine).
    """

    def __init__(
            self,
            steps: List[CompiledStep],
            source_spec: Any,
            engine: Optional['Engine'] = None,
            pipeline: Optional['Pipeline'] = None,
    ) -> None:
        self.steps = steps
        self._source_spec = source_spec
        self._engine = engine
        #: The pipeline that compiled (and must execute) this spec.  ``None``
        #: for specs restored from a pickle — :meth:`run` then falls back to the
        #: engine's ``main_pipeline``.  Set so that a spec compiled against an
        #: isolated/named pipeline runs through that pipeline, not the main one.
        self._pipeline = pipeline

    # -- execution --------------------------------------------------------------

    def run(self, ctx: 'ExecutionContext') -> Any:
        """Run this compiled spec inside an existing execution context.

        Uses ``ctx.engine`` rather than ``self._engine``, so this method works
        even after unpickling (before :meth:`attach_engine` is called).

        Returns a deep copy of ``ctx.dest`` after execution.
        """
        pipeline = self._pipeline if self._pipeline is not None else ctx.engine.main_pipeline
        pipeline.run_compiled(self, ctx)
        return copy.deepcopy(ctx.dest)

    async def run_async(self, ctx: 'ExecutionContext') -> Any:
        """Async version of :meth:`run`.

        Drives :meth:`Pipeline.run_compiled_async` so that any
        ``AsyncActionHandler`` reached through the compiled steps (directly or
        inside compound bodies) is awaited.  Returns a deep copy of ``ctx.dest``.
        """
        pipeline = self._pipeline if self._pipeline is not None else ctx.engine.main_pipeline
        await pipeline.run_compiled_async(self, ctx)
        return copy.deepcopy(ctx.dest)

    def run_body(self, ctx: 'ExecutionContext') -> Any:
        """Like :meth:`run`, but returns ``ctx.dest`` itself (no copy) — for
        compound handlers whose body updates the document they are building."""
        pipeline = self._pipeline if self._pipeline is not None else ctx.engine.main_pipeline
        pipeline.run_compiled(self, ctx)
        return ctx.dest

    async def run_body_async(self, ctx: 'ExecutionContext') -> Any:
        """Async :meth:`run_body`."""
        pipeline = self._pipeline if self._pipeline is not None else ctx.engine.main_pipeline
        await pipeline.run_compiled_async(self, ctx)
        return ctx.dest

    def apply(
            self,
            *,
            source: Any,
            dest: Any,
            engine: Optional['Engine'] = None,
            namespaces: Optional[Mapping[str, Any]] = None,
            policy: Optional[Mapping[str, Any]] = None,
            timeout: Optional[float] = None,
    ) -> Any:
        """Execute the compiled script with the given *source* and *dest*.

        Args:
            source: Read-only input document.
            dest:   Starting destination document (deep-copied before use).
            engine: Override the stored engine.  Required if the object was
                    unpickled without calling :meth:`attach_engine` first.
            timeout: see :meth:`Engine.apply`.

        Returns:
            Deep copy of the final ``dest`` after execution.
        """
        eng = engine or self._engine
        if eng is None:
            raise RuntimeError(
                "CompiledSpec has no engine attached. "
                "Call attach_engine() or pass engine= to apply()."
            )
        return eng.apply_compiled(self, source=source, dest=dest, namespaces=namespaces,
                                  policy=policy, timeout=timeout)

    async def apply_async(
            self,
            *,
            source: Any,
            dest: Any,
            engine: Optional['Engine'] = None,
            namespaces: Optional[Mapping[str, Any]] = None,
            policy: Optional[Mapping[str, Any]] = None,
            timeout: Optional[float] = None,
    ) -> Any:
        """Async version of :meth:`apply`."""
        eng = engine or self._engine
        if eng is None:
            raise RuntimeError(
                "CompiledSpec has no engine attached. "
                "Call attach_engine() or pass engine= to apply_async()."
            )
        return await eng.apply_compiled_async(self, source=source, dest=dest, namespaces=namespaces,
                                        policy=policy, timeout=timeout)

    def attach_engine(self, engine: 'Engine') -> 'CompiledSpec':
        """Set the engine reference and return *self* for chaining."""
        self._engine = engine
        return self

    # -- pickle support ---------------------------------------------------------

    def __getstate__(self) -> dict:
        return {'steps': self.steps, '_source_spec': self._source_spec}

    def __setstate__(self, state: dict) -> None:
        self.__dict__.update(state)
        self._engine = None
        self._pipeline = None

    # -- repr -------------------------------------------------------------------

    def __repr__(self) -> str:
        return f"CompiledSpec({len(self.steps)} steps)"


# ─────────────────────────────────────────────────────────────────────────────
# Pipeline — pure step processor
# ─────────────────────────────────────────────────────────────────────────────


#: per-branch stacks kept in metadata (lists mutated in place by push/pop)
_BRANCH_STACK_KEYS = (_LANG_EXEC_STACK_KEY, "_function_call_stack", "_function_callers")


_SCALARS = (int, float, bool, type(None))


def _inert(value: Any) -> bool:
    """A scalar the value pipeline returns unchanged: a number, bool, None, or
    a string without ``$`` (no template, no escape)."""
    return type(value) in _SCALARS or (type(value) is str and "$" not in value)


def _deep_inert(value: Any) -> bool:
    """Plain JSON data without a single ``$`` in any string or key: evaluating
    it again would give an equal value (no template, construct or escape)."""
    stack = [value]
    while stack:
        v = stack.pop()
        t = type(v)
        if t is dict:
            for k, item in v.items():
                if type(k) is not str or "$" in k:
                    return False
                stack.append(item)
        elif t is list:
            stack.extend(v)
        elif not (t in _SCALARS or (t is str and "$" not in v)):
            return False
    return True


#: metadata key — how many enclosing ``try`` / ``on_failure`` regions could
#: observe the document after an error.  Absent means "unknown" (a context the
#: caller drives itself), which counts as observable.
CATCHERS_KEY = "_catchers"


def needs_rollback(ctx: "ExecutionContext") -> bool:
    """Whether a step must snapshot ``dest`` to undo its changes on an error.

    Without an enclosing ``try`` / ``on_failure`` an error ends the run and
    ``apply`` discards the document, so the (whole-document) snapshot would
    be pure cost — and inside a loop that appends to ``dest`` it makes the
    loop quadratic."""
    return ctx.metadata.get(CATCHERS_KEY, 1) > 0


class catching:
    """Context manager: mark a region whose errors are caught (``try``,
    ``on_failure``), so steps inside it keep their rollback snapshots."""

    __slots__ = ("metadata",)

    def __init__(self, ctx: "ExecutionContext") -> None:
        self.metadata = ctx.metadata

    def __enter__(self) -> None:
        self.metadata[CATCHERS_KEY] = self.metadata.get(CATCHERS_KEY, 1) + 1

    def __exit__(self, *exc: Any) -> None:
        self.metadata[CATCHERS_KEY] -= 1


def branch_metadata(metadata: dict) -> dict:
    """Metadata for a concurrently running branch (parallel ``foreach``).

    The branch gets its own dict — so a sandbox it opens or leaves never
    affects a sibling — and its own copies of the in-place stacks (language
    call stack, function call stacks).  Run-wide counters (operations) stay
    shared, so limits still apply to the run as a whole.
    """
    md = dict(metadata)
    for key in _BRANCH_STACK_KEYS:
        if key in md:
            md[key] = list(md[key])
    return md


def check_step_keys(step: Any, allowed: Any) -> None:
    """Reject keys an operation does not know (``handler.step_keys``)."""
    if isinstance(step, Mapping):
        unknown = [k for k in step if k not in allowed and k != "op"]
        if unknown:
            name = step.get("op") or next((k for k in step if k in allowed), "step")
            raise ValueError(f"{name}: unknown key {unknown[0]!r} "
                             f"(allowed: {', '.join(sorted(k for k in allowed if k != 'op'))})")


def _async_in_sync(handler: Any) -> TypeError:
    return TypeError(
        f"{type(handler).__name__} is async (e.g. a plugin built with an async "
        f"executor): build the engine with .build_async() and call apply_async()")


#: metadata key: ``(deadline, timeout)`` of the run — monotonic clock, seconds.
_DEADLINE_KEY = "_deadline"


def _valid_timeout(timeout: Any) -> Optional[float]:
    if timeout is None:
        return None
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not timeout > 0:
        raise ValueError(f"timeout must be a positive number of seconds or None, got {timeout!r}")
    return timeout


def _start_clock(ctx: ExecutionContext, timeout: Optional[float]) -> None:
    if timeout is not None:
        ctx.metadata[_DEADLINE_KEY] = (time.monotonic() + timeout, timeout)


def _check_time(ctx: ExecutionContext) -> None:
    """Raise :class:`RunTimeoutError` once the run is past its deadline.

    The deadline is an immutable tuple in the metadata, so every copy made
    during the run (values, functions, parallel branches) has the same one.
    """
    deadline = ctx.metadata.get(_DEADLINE_KEY)
    if deadline is None:
        # a context built by hand: the clock starts with its first step
        _start_clock(ctx, getattr(ctx.engine, 'timeout', None))
    elif time.monotonic() >= deadline[0]:
        raise RunTimeoutError(deadline[1])


def _count_operation(ctx: ExecutionContext) -> None:
    """Count one executed operation against ``engine.max_operations``.

    The counter is one shared ``[n]`` cell per run, so copies of the metadata
    (value evaluation, parallel branches) all count towards the same limit.
    """
    md = ctx.metadata
    cell = md.get('_operation_count')
    if cell is None:
        cell = md['_operation_count'] = [0]
    cell[0] += 1
    max_ops = getattr(ctx.engine, 'max_operations', float('inf'))
    if cell[0] > max_ops:
        raise LimitRuntimeError(
            f"Operation limit exceeded: {cell[0]} operations executed, "
            f"maximum allowed is {max_ops}"
        )


class Pipeline:
    """Self-contained step processor: stages → middlewares → dispatch.

    A Pipeline knows nothing about other pipelines, does not create contexts,
    and does not deepcopy anything.  All of that is ``Engine``'s job.

    Both *main_pipeline* and *value_pipeline* are plain ``Pipeline`` instances
    — they differ only in their stage/handler configuration.

    Execution::

        steps = spec if list else [spec]
        steps = self.stages.run_all(steps, ctx)

        for step in steps:
            step = middleware chain …
            handlers = self.registry.resolve(step)
            for handler in handlers:
                ctx.<builds> = handler.execute(step, ctx)   # dest or value
    """

    def __init__(
            self,
            *,
            registry: Optional[ActionTypeRegistry] = None,
            stages: Optional[StageRegistry] = None,
            middlewares: Optional[List[Middleware]] = None,
            track_execution: bool = False,
            guard_kind: Optional[str] = None,
            count_operations: bool = True,
            builds: str = "dest",
    ) -> None:
        if builds not in ("dest", "value"):
            raise ValueError(f'Pipeline(builds=...) must be "dest" or "value", got {builds!r}')
        self.builds = builds
        """What the steps build: ``"dest"`` (the document — operations) or
        ``"value"`` (``ctx.value`` — value evaluation, rendering).  Each
        handler's return value is stored there."""
        self.count_operations = count_operations
        """Count executed steps against ``engine.max_operations`` (off for the
        value pipeline: evaluating a value is part of the step that asked)."""
        self.guard_kind = guard_kind
        """Sandbox kind each step is reported under (the name of the node that
        handles it); ``None`` — steps of this pipeline are not checked."""
        self.registry = registry or ActionTypeRegistry()
        self.stages = stages or StageRegistry()
        self._middlewares = list(middlewares) if middlewares else []
        self.track_execution = track_execution

    def _before(self, step: Any, ctx: ExecutionContext) -> None:
        """Per-handler checks: time limit, operation limit and sandbox."""
        _check_time(ctx)
        if self.count_operations:
            _count_operation(ctx)
        if self.guard_kind is not None and ctx.metadata.get("_policies"):
            for node in self.registry.resolve_nodes(step):
                ctx.engine.guard(ctx, self.guard_kind, node.name)

    # -- registration -------------------------------------------------------

    def register_middleware(self, middleware: Middleware) -> None:
        """Add a per-step middleware."""
        self._middlewares.append(middleware)

    # -- execution ----------------------------------------------------------

    def run(self, spec: Any, ctx: ExecutionContext) -> None:
        """Run the pipeline.  Context is created/owned by Engine.

        *spec* is either a single step or a list of steps.  For the
        value_pipeline the Engine wraps the value in ``[value]`` so that a
        list-typed value is not mistakenly unpacked into multiple steps.

        After ``run`` returns, the result lives in ``ctx.dest`` (``ctx.value``
        for a pipeline built with ``builds="value"``).
        """
        steps: List[Any] = spec if isinstance(spec, list) else [spec]
        steps = self.stages.run_all(steps, ctx)

        for step in steps:
            for mw in sorted(self._middlewares, key=lambda m: m.priority, reverse=True):
                step = mw.process(step, ctx)

            handlers = self.registry.resolve(step)
            if not handlers:
                raise UnknownStepError(step, self.registry)
            for handler in handlers:
                # Track language-level execution stack
                if self.track_execution:
                    lang_stack = ctx.metadata.setdefault(_LANG_EXEC_STACK_KEY, [])
                    repr_max = getattr(ctx.engine, 'trace_repr_max', 200)
                    frame = _repr_step(step, max_len=repr_max)
                    lang_stack.append(frame)
                    if getattr(ctx.engine, 'trace_logging', False):
                        _log.debug("%s→ %s", "  " * (len(lang_stack) - 1), frame)
                else:
                    lang_stack = None

                try:
                    self._before(step, ctx)
                    if getattr(handler, 'step_keys', None) is not None:
                        check_step_keys(step, handler.step_keys)
                    if isinstance(handler, AsyncActionHandler):
                        raise _async_in_sync(handler)
                    setattr(ctx, self.builds, handler.execute(step, ctx))
                except PipelineSignal as sig:
                    sig.handle(ctx)
                except ControlFlowSignal:
                    raise  # $break / $continue / $return — not errors, don't annotate
                except Exception as e:
                    if lang_stack is not None and not hasattr(e, '_j_perm_lang_stack'):
                        e._j_perm_lang_stack = list(lang_stack)
                    raise
                finally:
                    if lang_stack is not None:
                        lang_stack.pop()

    # -- async execution ----------------------------------------------------

    async def run_async(self, spec: Any, ctx: ExecutionContext) -> None:
        """Run the pipeline asynchronously.

        Supports async stages, middlewares, and handlers. Sync components
        are called directly, async components are awaited.

        *spec* is either a single step or a list of steps.
        After ``run_async`` returns, the result lives in ``ctx.dest`` (``ctx.value``
        for a pipeline built with ``builds="value"``).
        """
        steps: List[Any] = spec if isinstance(spec, list) else [spec]
        # Use async version of stages if any are async
        steps = await self.stages.run_all_async(steps, ctx)

        for step in steps:
            # Process middlewares (check if async)
            for mw in sorted(self._middlewares, key=lambda m: m.priority, reverse=True):
                if isinstance(mw, AsyncMiddleware):
                    step = await mw.process(step, ctx)
                else:
                    step = mw.process(step, ctx)

            handlers = self.registry.resolve(step)
            if not handlers:
                raise UnknownStepError(step, self.registry)
            for handler in handlers:
                # Track language-level execution stack
                if self.track_execution:
                    lang_stack = ctx.metadata.setdefault(_LANG_EXEC_STACK_KEY, [])
                    repr_max = getattr(ctx.engine, 'trace_repr_max', 200)
                    frame = _repr_step(step, max_len=repr_max)
                    lang_stack.append(frame)
                    if getattr(ctx.engine, 'trace_logging', False):
                        _log.debug("%s→ %s", "  " * (len(lang_stack) - 1), frame)
                else:
                    lang_stack = None

                try:
                    self._before(step, ctx)
                    if getattr(handler, 'step_keys', None) is not None:
                        check_step_keys(step, handler.step_keys)
                    # Check if handler is async
                    if isinstance(handler, AsyncActionHandler):
                        setattr(ctx, self.builds, await handler.execute(step, ctx))
                    else:
                        setattr(ctx, self.builds, handler.execute(step, ctx))
                except PipelineSignal as sig:
                    sig.handle(ctx)
                except ControlFlowSignal:
                    raise  # $break / $continue / $return — not errors, don't annotate
                except Exception as e:
                    if lang_stack is not None and not hasattr(e, '_j_perm_lang_stack'):
                        e._j_perm_lang_stack = list(lang_stack)
                    raise
                finally:
                    if lang_stack is not None:
                        lang_stack.pop()

    # -- compilation ------------------------------------------------------------

    def compile(self, spec: Any, ctx: 'ExecutionContext') -> Optional['CompiledSpec']:
        """Compile *spec* into a :class:`CompiledSpec`.

        Runs all stage processors once (with the provided *ctx*) to normalise
        the step list, then resolves handlers for each step via the registry.
        Recursively compiles nested specs for handlers that implement
        :class:`Compound`.

        Returns ``None`` if any stage matcher or processor in this pipeline has
        ``context_aware = True`` (compilation requires context-independent stages).
        """
        for node in self.stages.nodes():
            if node.matcher is not None and getattr(node.matcher, 'context_aware', False):
                return None
            if node.processor is not None and getattr(node.processor, 'context_aware', False):
                return None

        original_spec = spec
        steps: List[Any] = spec if isinstance(spec, list) else [spec]
        steps = self.stages.run_all(steps, ctx)

        compiled_steps: List[CompiledStep] = []
        for step in steps:
            handlers = self.registry.resolve(step)
            if not handlers:
                raise UnknownStepError(step, self.registry)

            nested: dict[str, CompiledSpec] = {}
            for handler in handlers:
                if getattr(handler, 'step_keys', None) is not None:
                    check_step_keys(step, handler.step_keys)   # once, at compile time
                if isinstance(handler, Compound):
                    for key in handler.nested_spec_keys(step):
                        if isinstance(step, dict) and key in step and step[key] is not None:
                            target_name = handler.nested_spec_pipeline(step, key)
                            target = ctx.engine.get_pipeline(target_name) if target_name is not None else self
                            sub = target.compile(step[key], ctx)
                            if sub is not None:
                                nested[key] = sub

            compiled_steps.append(CompiledStep(step=step, handlers=handlers, nested=nested))

        return CompiledSpec(steps=compiled_steps, source_spec=original_spec, pipeline=self)

    def run_compiled(self, compiled: 'CompiledSpec', ctx: 'ExecutionContext') -> None:
        """Execute a :class:`CompiledSpec` — skip stages and matcher resolution.

        Semantics are identical to :meth:`run` except that stage processors and
        ``registry.resolve`` are bypassed (handlers were resolved at compile time).

        .. warning::
            Middlewares that change the dispatch key of a step (``op``, ``$def``,
            ``$func``, etc.) are incompatible with compiled pipelines.
        """
        for compiled_step in compiled.steps:
            step = compiled_step.step

            for mw in sorted(self._middlewares, key=lambda m: m.priority, reverse=True):
                step = mw.process(step, ctx)

            for handler in compiled_step.handlers:
                if self.track_execution:
                    lang_stack = ctx.metadata.setdefault(_LANG_EXEC_STACK_KEY, [])
                    repr_max = getattr(ctx.engine, 'trace_repr_max', 200)
                    frame = _repr_step(step, max_len=repr_max)
                    lang_stack.append(frame)
                    if getattr(ctx.engine, 'trace_logging', False):
                        _log.debug("%s→ %s", "  " * (len(lang_stack) - 1), frame)
                else:
                    lang_stack = None

                try:
                    self._before(step, ctx)
                    if isinstance(handler, AsyncActionHandler):
                        raise _async_in_sync(handler)
                    if isinstance(handler, Compound) and compiled_step.nested:
                        setattr(ctx, self.builds, handler.execute_compiled(step, ctx, compiled_step.nested))
                    else:
                        setattr(ctx, self.builds, handler.execute(step, ctx))
                except PipelineSignal as sig:
                    sig.handle(ctx)
                except ControlFlowSignal:
                    raise
                except Exception as e:
                    if lang_stack is not None and not hasattr(e, '_j_perm_lang_stack'):
                        e._j_perm_lang_stack = list(lang_stack)
                    raise
                finally:
                    if lang_stack is not None:
                        lang_stack.pop()

    async def run_compiled_async(self, compiled: 'CompiledSpec', ctx: 'ExecutionContext') -> None:
        """Async version of :meth:`run_compiled`."""
        for compiled_step in compiled.steps:
            step = compiled_step.step

            for mw in sorted(self._middlewares, key=lambda m: m.priority, reverse=True):
                if isinstance(mw, AsyncMiddleware):
                    step = await mw.process(step, ctx)
                else:
                    step = mw.process(step, ctx)

            for handler in compiled_step.handlers:
                if self.track_execution:
                    lang_stack = ctx.metadata.setdefault(_LANG_EXEC_STACK_KEY, [])
                    repr_max = getattr(ctx.engine, 'trace_repr_max', 200)
                    frame = _repr_step(step, max_len=repr_max)
                    lang_stack.append(frame)
                    if getattr(ctx.engine, 'trace_logging', False):
                        _log.debug("%s→ %s", "  " * (len(lang_stack) - 1), frame)
                else:
                    lang_stack = None

                try:
                    self._before(step, ctx)
                    if isinstance(handler, Compound) and compiled_step.nested:
                        setattr(ctx, self.builds, await handler.execute_compiled_async(step, ctx, compiled_step.nested))
                    elif isinstance(handler, AsyncActionHandler):
                        setattr(ctx, self.builds, await handler.execute(step, ctx))
                    else:
                        setattr(ctx, self.builds, handler.execute(step, ctx))
                except PipelineSignal as sig:
                    sig.handle(ctx)
                except ControlFlowSignal:
                    raise
                except Exception as e:
                    if lang_stack is not None and not hasattr(e, '_j_perm_lang_stack'):
                        e._j_perm_lang_stack = list(lang_stack)
                    raise
                finally:
                    if lang_stack is not None:
                        lang_stack.pop()


# ─────────────────────────────────────────────────────────────────────────────
# UnescapeRule — post-stabilisation escape cleanup
# ─────────────────────────────────────────────────────────────────────────────


@dataclass
class UnescapeRule:
    """A single unescape pass applied after the value-stabilisation loop.

    Each handler that introduces an escape convention (e.g. ``$${`` for
    template literals) exports a matching unescape function and registers it
    here.  Engine applies all rules in descending *priority* order once the
    value has converged.

    Attributes:
        name:     Human-readable label (for debugging / deduplication).
        priority: Higher = runs first.  Use 0 as baseline.
        unescape: ``value → value`` — must recurse into containers itself
                  (see ``handlers.template.template_unescape`` for an example).
    """

    name: str
    priority: int
    unescape: Callable[[Any], Any]


# ─────────────────────────────────────────────────────────────────────────────
# Engine — orchestrator / public entry point
# ─────────────────────────────────────────────────────────────────────────────


class UnknownStepError(JPermError, ValueError):
    """No handler matches a step — usually a typo in ``op`` or a ``$``-key."""

    def __init__(self, step: Any, registry: "ActionTypeRegistry") -> None:
        import difflib
        hint = ""
        name = None
        if isinstance(step, dict):
            if isinstance(step.get("op"), str):
                name = step["op"]
            else:
                name = next((k for k in step if isinstance(k, str) and k.startswith("$")), None)
        if name is not None:
            known = sorted({n.name for n in registry._nodes} |
                           {"$" + n.name for n in registry._nodes})
            close = difflib.get_close_matches(name, known, n=1)
            if close:
                hint = f" (did you mean {close[0]!r}?)"
        super().__init__(f"unhandled step: {_repr_step(step, max_len=200)}{hint}")
        self.step = step


def _annotate_failure(e: BaseException) -> None:
    """Expose the language call stack of a failed run on the exception.

    Sets the public ``e.j_perm_stack`` (list of steps, outermost first), adds a
    traceback note on Python 3.11+, and logs it at ``DEBUG`` on the ``j_perm``
    logger.  Errors are *not* logged at ``ERROR``: the caller decides whether a
    raised exception is a failure worth reporting.
    """
    stack = getattr(e, "_j_perm_lang_stack", None)
    if not stack or getattr(e, "j_perm_stack", None) is not None:
        return
    text = _format_lang_stack(stack)
    try:
        e.j_perm_stack = list(stack)  # type: ignore[attr-defined]
    except AttributeError:  # pragma: no cover - exceptions with __slots__
        return
    # BaseException.add_note exists on Python 3.11+; a no-op on 3.10
    getattr(e, "add_note", lambda _note: None)(
        "j-perm language call stack (innermost last):\n" + text)
    _log.debug("j-perm execution failed: %s: %s\nLanguage call stack (innermost last):\n%s",
               type(e).__name__, e, text)


_LITERAL_KEY = "_literal"
_FROZEN_KEY = "_frozen"
#: set while a computed value is evaluated again (*expand* mode): what the
#: pipeline sees then is data, not the text of the spec
_DATA_KEY = "_data"
#: ``[bool, depth]`` of the construct being evaluated: did it get a final value
#: as an argument (then its result is final too); *depth* of the language call
#: stack tells its own arguments from the steps it runs
_FINAL_KEY = "_final_args"


class FrozenValue:
    """A value that must not be evaluated again (``$literal``, ``$sandbox``,
    ``$raw`` in *expand* mode, and what constructs make of them).

    The value pipeline treats it as an opaque leaf of the container it is in;
    the ``process_value`` call that evaluates the container unwraps it.
    Internal — never visible to handlers.  *escaped*: the value still has its
    template escapes (``$${``), removed together with those of the container.
    """

    __slots__ = ("value", "escaped")

    def __init__(self, value: Any, escaped: bool = False) -> None:
        self.value = value
        self.escaped = escaped

    def __eq__(self, other: Any) -> bool:
        return isinstance(other, FrozenValue) and other.value == self.value

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return f"FrozenValue({self.value!r})"


def _has_frozen(v: Any) -> bool:
    if isinstance(v, list):
        return any(_has_frozen(x) for x in v)
    if isinstance(v, dict):
        return any(_has_frozen(x) for x in v.values())
    return isinstance(v, FrozenValue)


def _map_frozen(v: Any, unwrap: Callable[[FrozenValue], Any]) -> Any:
    """Replace every :class:`FrozenValue` in *v* with ``unwrap(frozen)``."""
    if isinstance(v, FrozenValue):
        return unwrap(v)
    if isinstance(v, list):
        return [_map_frozen(x, unwrap) for x in v]
    if isinstance(v, dict):
        return {k: _map_frozen(x, unwrap) for k, x in v.items()}
    return v


def _escape_text(v: Any) -> Any:
    """Escape every ``$`` in the strings of *v* (undone by the unescape rules)."""
    if isinstance(v, str):
        return v.replace("$", "$$")
    if isinstance(v, (list, tuple)):
        return [_escape_text(x) for x in v]
    if isinstance(v, dict):
        return {_escape_text(k): _escape_text(x) for k, x in v.items()}
    return v


def data_args(ctx: "ExecutionContext") -> "ExecutionContext":
    """A context for evaluating values that are handed over as data (function
    arguments): a final one does not make the construct's result final."""
    if _FINAL_KEY not in ctx.metadata:
        return ctx
    return ctx.copy(new_metadata={k: v for k, v in ctx.metadata.items() if k != _FINAL_KEY})


class DeferredValue:
    """A value-pipeline result that still has to be evaluated.

    ``process_value`` evaluates every value in **one pass**: whatever a handler
    returns is final, so data read from ``source``/``dest`` is never interpreted
    as a spec.  A handler that turns *spec text* into a construct (``${= …}``)
    returns ``DeferredValue(construct, finish)`` instead; ``process_value`` then
    evaluates *construct* and applies ``finish(result)`` if given.
    """

    __slots__ = ("value", "finish")

    def __init__(self, value: Any, finish: Optional[Callable[[Any], Any]] = None) -> None:
        self.value = value
        self.finish = finish

    def __repr__(self) -> str:
        return f"DeferredValue({self.value!r})"


class Engine:
    """Top-level orchestrator.  Holds the resolver and all pipelines, creates
    execution contexts, and owns the value-stabilisation loop.

    Pipeline categories:

    * ``main_pipeline`` – entry point, invoked by ``apply()``.
    * ``value_pipeline`` – used by ``process_value()`` (with stabilisation).
    * ``_pipelines`` (named) – invoked on demand via ``run_pipeline(name, …)``.

    Algorithms (see individual method docs for details):

    * ``apply``          – normalize source, deepcopy dest, run main_pipeline,
                           return deepcopy of result.
    * ``process_value``  – loop ``value_pipeline.run([val])`` until output ==
                           input or ``value_max_depth`` exceeded.
    * ``run_pipeline``   – run a named pipeline over the *given* context as-is
                           (no isolation); caller owns context preparation.
    """

    def __init__(
            self,
            *,
            resolver: ValueResolver,
            processor: ValueProcessor,
            main_pipeline: Pipeline,
            value_pipeline: Optional[Pipeline] = None,
            value_max_depth: int = 50,
            pipelines: Optional[dict[str, Pipeline]] = None,
            unescape_rules: Optional[List[UnescapeRule]] = None,
            custom_functions: Optional[dict[str, Callable]] = None,
            max_operations: int = 1_000_000,
            timeout: Optional[float] = None,
            max_function_recursion_depth: int = 50,
            trace_logging: bool = False,
            trace_repr_max: Optional[int] = 200,
            literal_data: bool = False,
            namespaces: Optional[Any] = None,
            restrictions: Optional[Mapping[str, Any]] = None,
    ) -> None:
        from .namespaces import NamespaceTable
        self.namespaces = namespaces if namespaces is not None else NamespaceTable()
        """:class:`~j_perm.namespaces.NamespaceTable` — the addressable data areas."""
        self.restrictions: dict[str, Any] = dict(restrictions or {})
        """kind → :class:`~j_perm.sandbox.Restriction` usable in sandboxes."""
        self.resolver = resolver
        self.literal_data = literal_data
        """``True`` → values are evaluated in one pass (data is never interpreted)."""
        self.strict_paths = False
        """``True`` → reading a missing path is an error unless the spec allows it
        (``CorePlugin(missing_paths="error")``)."""
        self.processor = processor
        self.main_pipeline = main_pipeline
        self.value_pipeline = value_pipeline
        # the value pipeline always builds ``ctx.value`` (never the document)
        if value_pipeline is not None:
            value_pipeline.builds = "value"
        self.value_max_depth = value_max_depth
        self.max_operations = max_operations
        self.timeout = _valid_timeout(timeout)
        """Seconds one run may take; ``None`` — no limit."""
        self.max_function_recursion_depth = max_function_recursion_depth
        self._pipelines = dict(pipelines) if pipelines else {}
        self._unescape_rules = sorted(unescape_rules or [], key=lambda r: r.priority, reverse=True)
        self._fast_signature: Any = None
        self.trace_logging = trace_logging
        """If ``True``, emit a ``DEBUG`` log line for every main-pipeline step as it executes."""
        self.trace_repr_max = trace_repr_max
        """Max characters per step in the language call stack / trace output.
        ``None`` disables truncation and shows each step in full.
        """
        for name, func in (custom_functions or {}).items():
            setattr(self, name, func)

    # -- time limit ---------------------------------------------------------

    def time_left(self, ctx: ExecutionContext) -> Optional[float]:
        """Seconds left of the run (not below 0), ``None`` without a limit.

        For handlers that start something long: pass it on as the timeout of a
        query or a request.
        """
        deadline = ctx.metadata.get(_DEADLINE_KEY)
        return None if deadline is None else max(0.0, deadline[0] - time.monotonic())

    def check_time(self, ctx: ExecutionContext) -> None:
        """Raise :class:`~j_perm.errors.RunTimeoutError` if the time of the run
        is up.  Done before every step and value; a handler with a long loop of
        its own can call it there."""
        _check_time(ctx)

    async def _within_time(self, work: Any, ctx: ExecutionContext) -> Any:
        """Await *work*, cancelling it at the deadline of the run."""
        if _DEADLINE_KEY not in ctx.metadata:
            _start_clock(ctx, self.timeout)
        left = self.time_left(ctx)
        if left is None:
            return await work
        own: list = []       # a TimeoutError of the script is not ours

        async def watched() -> Any:
            try:
                return await work
            except asyncio.TimeoutError as exc:
                own.append(exc)
                raise

        try:
            return await asyncio.wait_for(watched(), left)
        except asyncio.TimeoutError:
            if own:
                raise
            raise RunTimeoutError(ctx.metadata[_DEADLINE_KEY][1]) from None
        finally:
            work.close()     # cancelled before it started: never awaited

    # -- sandbox ------------------------------------------------------------

    def guard(self, ctx: ExecutionContext, kind: str, subject: Any) -> None:
        """Raise :class:`~j_perm.errors.AccessDeniedError` if an active sandbox
        does not allow *subject* of *kind*.  Free when no sandbox is active."""
        policies = ctx.metadata.get("_policies")
        if policies:
            for policy in policies:
                policy.check(self, kind, subject)

    def guard_path(self, ctx: ExecutionContext, access: str, namespace: Any, path: str) -> None:
        """:meth:`guard` for a pointer access (*access* is ``read`` / ``write``)."""
        if ctx.metadata.get("_policies"):
            self.guard(ctx, access, (namespace, path))

    # -- registration -------------------------------------------------------

    def register_pipeline(self, name: str, pipeline: Pipeline) -> None:
        """Register a named pipeline (callable via ``run_pipeline``)."""
        self._pipelines[name] = pipeline

    def get_pipeline(self, name: str) -> Pipeline:
        """Return the named pipeline registered under *name*.

        Raises ``KeyError`` if no pipeline is registered under that name.
        Used by :meth:`Pipeline.compile` to compile a compound handler's nested
        spec against an isolated pipeline (see ``Compound.nested_spec_pipeline``)
        and by handlers that dispatch a compiled sub-spec through it.
        """
        return self._pipelines[name]

    def register_custom_function(self, name: str, func: Callable[[Any], Any]) -> None:
        """Add a custom function as an Engine method (callable from handlers)."""
        setattr(self, name, func)

    # -- compilation --------------------------------------------------------

    def compile(self, spec: Any) -> Optional[CompiledSpec]:
        """Compile *spec* into a reusable :class:`CompiledSpec`.

        Runs all stage processors once and resolves handlers for each step.
        Nested specs inside compound operations (``foreach``, ``while``,
        ``if``, ``try``, ``$def``) are compiled recursively.

        Returns ``None`` if the main pipeline contains a context-aware stage
        (i.e. a stage that reads from the execution context at runtime and
        cannot safely be evaluated with a dummy context at compile time).

        The returned :class:`CompiledSpec` stores a reference to this engine
        and can be executed directly::

            compiled = engine.compile(spec)
            result = compiled.apply(source=data, dest={})
        """
        dummy_ctx = ExecutionContext(source={}, dest={}, engine=self)
        compiled = self.main_pipeline.compile(spec, dummy_ctx)
        if compiled is not None:
            compiled._engine = self
        return compiled

    def apply_compiled(self, compiled: CompiledSpec, *, source: Any, dest: Any,
                       namespaces: Optional[Mapping[str, Any]] = None,
                       policy: Optional[Mapping[str, Any]] = None,
                       timeout: Optional[float] = None) -> Any:
        """Execute a :class:`CompiledSpec` with the given *source* and *dest*.

        Equivalent to :meth:`apply` but skips stage processing and matcher
        resolution (they were resolved at compile time).

        *source* is normalized (tuples → lists); *dest* is deep-copied.
        Returns a deep copy of the final ``dest``.
        """
        from .handlers.signals import ExitSignal

        ctx = self.make_context(source=source, dest=dest, namespaces=namespaces,
                                policy=policy, timeout=timeout)
        ctx.metadata[CATCHERS_KEY] = 0   # a failed run discards its document
        try:
            self.main_pipeline.run_compiled(compiled, ctx)
        except ExitSignal:
            pass  # $exit — clean, error-free early termination
        except Exception as e:
            if not isinstance(e, (PipelineSignal, ControlFlowSignal)):
                _annotate_failure(e)
            raise
        _check_time(ctx)     # the last step may have taken too long
        return self.result_of(ctx)

    async def apply_compiled_async(self, compiled: CompiledSpec, *, source: Any, dest: Any,
                                   namespaces: Optional[Mapping[str, Any]] = None,
                                   policy: Optional[Mapping[str, Any]] = None,
                                   timeout: Optional[float] = None) -> Any:
        """Async version of :meth:`apply_compiled`."""
        from .handlers.signals import ExitSignal

        ctx = self.make_context(source=source, dest=dest, namespaces=namespaces,
                                policy=policy, timeout=timeout)
        ctx.metadata[CATCHERS_KEY] = 0   # a failed run discards its document
        try:
            await self._within_time(self.main_pipeline.run_compiled_async(compiled, ctx), ctx)
        except ExitSignal:
            pass  # $exit — clean, error-free early termination
        except Exception as e:
            if not isinstance(e, (PipelineSignal, ControlFlowSignal)):
                _annotate_failure(e)
            raise
        _check_time(ctx)     # the last step may have taken too long
        return self.result_of(ctx)

    def apply_compiled_to_context(self, compiled: CompiledSpec, ctx: 'ExecutionContext') -> Any:
        """Like :meth:`apply_to_context`, but uses a :class:`CompiledSpec`.

        Runs ``main_pipeline.run_compiled(compiled, ctx)`` and returns a deep
        copy of the resulting ``ctx.dest``.  The caller is responsible for
        providing a properly initialised context.

        Like :meth:`apply_to_context`, this **propagates** a ``$exit``
        ``ExitSignal``; use :meth:`run_compiled_in_context` for an entry point
        that treats ``$exit`` as a clean finish.
        """
        self.main_pipeline.run_compiled(compiled, ctx)
        return copy.deepcopy(ctx.dest)

    async def apply_compiled_to_context_async(self, compiled: CompiledSpec, ctx: 'ExecutionContext') -> Any:
        """Async version of :meth:`apply_compiled_to_context`.

        Also propagates ``$exit``; use :meth:`run_compiled_in_context_async` for
        an entry point that treats ``$exit`` as a clean finish.
        """
        await self.main_pipeline.run_compiled_async(compiled, ctx)
        return copy.deepcopy(ctx.dest)

    def run_compiled_in_context(self, compiled: CompiledSpec, ctx: 'ExecutionContext') -> Any:
        """Run a compiled script in a caller-provided context (entry-point twin
        of :meth:`apply_compiled_to_context`).

        Identical to :meth:`apply_compiled_to_context` except that a ``$exit``
        ``ExitSignal`` is treated as a clean early finish (swallowed, result
        returned).  Real errors still propagate.  Returns a deep copy of
        ``ctx.dest``.
        """
        from .handlers.signals import ExitSignal
        try:
            return self.apply_compiled_to_context(compiled, ctx)
        except ExitSignal:
            return copy.deepcopy(ctx.dest)  # $exit — clean, error-free finish

    async def run_compiled_in_context_async(self, compiled: CompiledSpec, ctx: 'ExecutionContext') -> Any:
        """Async version of :meth:`run_compiled_in_context`."""
        from .handlers.signals import ExitSignal
        try:
            return await self._within_time(self.apply_compiled_to_context_async(compiled, ctx), ctx)
        except ExitSignal:
            return copy.deepcopy(ctx.dest)  # $exit — clean, error-free finish

    # -- public API ---------------------------------------------------------

    def make_context(self, *, source: Any, dest: Any,
                     namespaces: Optional[Mapping[str, Any]] = None,
                     policy: Optional[Mapping[str, Any]] = None,
                     timeout: Optional[float] = None) -> ExecutionContext:
        """A fresh run context (what :meth:`apply` uses).

        Args:
            source:     input document (tuples → lists).
            dest:       starting document (deep-copied).
            namespaces: data of host namespaces declared with
                        ``EngineBuilder.add_namespace`` — ``{"secrets": {...}}``.
                        Passed by reference (a writable namespace is
                        modified in place).
            policy:     an outermost sandbox for the whole run, same format
                        as ``$sandbox`` rules; the script cannot lift it.
            timeout:    seconds the run may take, counted from this call.  It
                        can only tighten the limit of the engine.
        """
        table = self.namespaces
        ctx = ExecutionContext(engine=self)
        limits = [t for t in (self.timeout, _valid_timeout(timeout)) if t is not None]
        _start_clock(ctx, min(limits, default=None))
        table.input.load(ctx, source)
        table.result.load(ctx, dest)
        for name, data in (namespaces or {}).items():
            ns = table.lookup(name)
            if ns is None:
                from .errors import NamespaceError
                raise NamespaceError(f"unknown namespace {name!r} (declare it with "
                                     f"EngineBuilder.add_namespace)")
            if ns is table.input or ns is table.result:
                from .errors import NamespaceError
                raise NamespaceError(f"{name!r} gets its data from "
                                     f"{'source=' if ns is table.input else 'dest='}")
            ns.load(ctx, data)
        if policy is not None:
            from .sandbox import compile_policy, push_policy
            push_policy(ctx, compile_policy(policy, self, ctx))
        return ctx

    def result_of(self, ctx: ExecutionContext) -> Any:
        """The finished document of a run: a deep copy of the root of the
        ``result`` namespace (``dest`` by default)."""
        return copy.deepcopy(self.namespaces.result.root(ctx, for_write=True))

    def apply(self, spec: Any, *, source: Any, dest: Any,
              namespaces: Optional[Mapping[str, Any]] = None,
              policy: Optional[Mapping[str, Any]] = None,
              timeout: Optional[float] = None) -> Any:
        """Execute a DSL script through *main_pipeline*.

        *source* is normalized (tuples → lists for JMESPath compatibility).
        *dest* is deep-copied before processing; the return value is another
        deep copy so the caller's original is never touched.

        *timeout* (seconds) bounds the run together with the limit of the
        engine, whichever is less; :class:`~j_perm.errors.RunTimeoutError`
        beyond.  It is checked between steps and values: one long call of
        Python code is not interrupted, the error comes when it returns.

        On an unhandled error the language-level call stack is attached to
        the exception (``exc.j_perm_stack`` and a traceback note) and logged
        at ``DEBUG``; the error is re-raised for the caller to handle.
        """
        from .handlers.signals import ExitSignal

        ctx = self.make_context(source=source, dest=dest, namespaces=namespaces,
                                policy=policy, timeout=timeout)
        ctx.metadata[CATCHERS_KEY] = 0   # a failed run discards its document
        try:
            self.main_pipeline.run(spec, ctx)
        except ExitSignal:
            pass  # $exit — clean, error-free early termination
        except Exception as e:
            if not isinstance(e, (PipelineSignal, ControlFlowSignal)):
                _annotate_failure(e)
            raise
        _check_time(ctx)     # the last step may have taken too long
        return self.result_of(ctx)

    async def apply_async(self, spec: Any, *, source: Any, dest: Any,
                          namespaces: Optional[Mapping[str, Any]] = None,
                          policy: Optional[Mapping[str, Any]] = None,
                          timeout: Optional[float] = None) -> Any:
        """Async version of apply().

        Execute a DSL script through *main_pipeline* asynchronously.
        Supports async handlers, stages, and middlewares.  With a time limit
        (see :meth:`apply`) an ``await`` that lasts too long is cancelled.

        On an unhandled error the language-level call stack is attached to
        the exception (``exc.j_perm_stack`` and a traceback note) and logged
        at ``DEBUG``; the error is re-raised for the caller to handle.
        """
        from .handlers.signals import ExitSignal

        ctx = self.make_context(source=source, dest=dest, namespaces=namespaces,
                                policy=policy, timeout=timeout)
        ctx.metadata[CATCHERS_KEY] = 0   # a failed run discards its document
        try:
            await self._within_time(self.main_pipeline.run_async(spec, ctx), ctx)
        except ExitSignal:
            pass  # $exit — clean, error-free early termination
        except Exception as e:
            if not isinstance(e, (PipelineSignal, ControlFlowSignal)):
                _annotate_failure(e)
            raise
        _check_time(ctx)     # the last step may have taken too long
        return self.result_of(ctx)

    def run_body(self, spec: Any, ctx: ExecutionContext) -> Any:
        """Run a nested body in *ctx* and return ``ctx.dest`` itself.

        What compound handlers (loops, branches, blocks) use: the body updates
        the document the handler returns, so — unlike :meth:`apply_to_context`
        — nothing is copied.
        """
        self.main_pipeline.run(spec, ctx)
        return ctx.dest

    async def run_body_async(self, spec: Any, ctx: ExecutionContext) -> Any:
        """Async :meth:`run_body`."""
        await self.main_pipeline.run_async(spec, ctx)
        return ctx.dest

    def apply_to_context(self, spec: Any, ctx: ExecutionContext) -> Any:
        """Like ``apply``, but takes a pre-constructed context and mutates it in-place.

        The caller is responsible for normalizing the source and deep-copying
        the dest if necessary.  Returns a deep copy of ``ctx.dest``.

        This is also the internal runner for nested bodies, so it **propagates**
        a ``$exit`` ``ExitSignal`` rather than swallowing it.  If you use this as
        your *own* entry point, catch ``ExitSignal`` yourself or call
        :meth:`run_script_in_context`, which does exactly that.
        """
        self.main_pipeline.run(spec, ctx)
        return copy.deepcopy(ctx.dest)

    async def apply_to_context_async(self, spec: Any, ctx: ExecutionContext) -> Any:
        """Async version of apply_to_context().

        Also propagates ``$exit``; use :meth:`run_script_in_context_async` if you
        need an entry point that treats ``$exit`` as a clean finish.
        """
        await self.main_pipeline.run_async(spec, ctx)
        return copy.deepcopy(ctx.dest)

    def run_script_in_context(self, spec: Any, ctx: ExecutionContext) -> Any:
        """Run a whole script in a caller-provided context (entry-point twin of
        :meth:`apply_to_context`).

        Identical to :meth:`apply_to_context` except that a ``$exit``
        ``ExitSignal`` is treated as a **clean early finish** — it is swallowed
        and the document built so far is returned, exactly as :meth:`apply`
        does at the top level.  Real errors still propagate unchanged.

        Use this (rather than :meth:`apply_to_context`) when you drive an entire
        script through a context you built yourself (e.g. to thread ``metadata``
        / ``temp`` side channels) and want ``$exit`` to mean "stop, keep the
        result" instead of surfacing as an exception::

            ctx = ExecutionContext(source=src, dest={}, engine=engine)
            result = engine.run_script_in_context(spec, ctx)  # $exit → clean

        Returns a deep copy of ``ctx.dest``.
        """
        from .handlers.signals import ExitSignal
        try:
            return self.apply_to_context(spec, ctx)
        except ExitSignal:
            return copy.deepcopy(ctx.dest)  # $exit — clean, error-free finish

    async def run_script_in_context_async(self, spec: Any, ctx: ExecutionContext) -> Any:
        """Async version of :meth:`run_script_in_context`."""
        from .handlers.signals import ExitSignal
        try:
            return await self._within_time(self.apply_to_context_async(spec, ctx), ctx)
        except ExitSignal:
            return copy.deepcopy(ctx.dest)  # $exit — clean, error-free finish

    def run_pipeline(self, name: str, spec: Any, ctx: ExecutionContext) -> ExecutionContext:
        """Run a named pipeline over the given context, as-is.

        The pipeline runs over *ctx* directly — no sub-context is created and
        nothing is deep-copied.  The caller owns all context preparation
        (isolation, dest seeding, ``temp``/``metadata``).  After the run, the
        result lives in ``ctx.dest``; the same (now mutated) *ctx* is returned
        for ergonomic chaining and cyclic / fix-point drivers.

        The parent's ``lang_exec_stack`` (if any) is already present in *ctx*,
        so named-pipeline steps stay visible in the integrated trace.

        Typical call site (inside a handler)::

            result = ctx.engine.run_pipeline("name", spec, ctx).dest

        To isolate the caller's document, prepare an isolated context first::

            sub = ctx.copy(deepcopy_dest=True)
            ctx.engine.run_pipeline("name", spec, sub)
        """
        if name not in self._pipelines:
            raise KeyError(f"Pipeline {name!r} not registered")
        pipeline = self._pipelines[name]
        log_pl = logging.getLogger(f"j_perm.pipeline.{name}")
        if log_pl.isEnabledFor(logging.DEBUG):
            parent_stack = ctx.metadata.get(_LANG_EXEC_STACK_KEY)
            depth = len(parent_stack) if parent_stack is not None else 0
            log_pl.debug("%s→ [pipeline:%s]", "  " * depth, name)
        try:
            pipeline.run(spec, ctx)
        except Exception as e:
            if not isinstance(e, (PipelineSignal, ControlFlowSignal)):
                lang_stack = getattr(e, '_j_perm_lang_stack', None)
                if lang_stack:
                    log_pl.debug(
                        "pipeline %r failed: %s: %s\n"
                        "Language call stack (innermost last):\n%s",
                        name, type(e).__name__, e,
                        _format_lang_stack(lang_stack),
                    )
            raise
        return ctx

    async def run_pipeline_async(self, name: str, spec: Any, ctx: ExecutionContext) -> ExecutionContext:
        """Async version of run_pipeline().

        Runs the named pipeline over the given *ctx* as-is (no isolation) and
        returns that same, now-mutated context.  The caller owns context
        preparation.

        Typical call site (inside an async handler)::

            result = (await ctx.engine.run_pipeline_async("name", spec, ctx)).dest
        """
        if name not in self._pipelines:
            raise KeyError(f"Pipeline {name!r} not registered")
        pipeline = self._pipelines[name]
        log_pl = logging.getLogger(f"j_perm.pipeline.{name}")
        if log_pl.isEnabledFor(logging.DEBUG):
            parent_stack = ctx.metadata.get(_LANG_EXEC_STACK_KEY)
            depth = len(parent_stack) if parent_stack is not None else 0
            log_pl.debug("%s→ [pipeline:%s]", "  " * depth, name)
        try:
            await pipeline.run_async(spec, ctx)
        except Exception as e:
            if not isinstance(e, (PipelineSignal, ControlFlowSignal)):
                lang_stack = getattr(e, '_j_perm_lang_stack', None)
                if lang_stack:
                    log_pl.debug(
                        "pipeline %r failed: %s: %s\n"
                        "Language call stack (innermost last):\n%s",
                        name, type(e).__name__, e,
                        _format_lang_stack(lang_stack),
                    )
            raise
        return ctx

    def is_literal(self, ctx: ExecutionContext) -> bool:
        """``True`` when values are evaluated in *literal* (one-pass) mode.

        Enabled for the whole engine with ``EngineBuilder(data="literal")`` or
        for a region with the ``$literal`` block / construct.
        """
        return self.literal_data or bool(ctx.metadata.get(_LITERAL_KEY))

    def _pass_ctx(self, current: Any, ctx: ExecutionContext, data: bool) -> tuple:
        md = dict(ctx.metadata)
        args = md[_FINAL_KEY] = [False, len(md.get(_LANG_EXEC_STACK_KEY, ()))]
        if data:
            md[_DATA_KEY] = True
        value_ctx = ctx.copy(new_value=current, new_metadata=md)
        value_ctx.value = current
        return value_ctx, args

    def _freeze(self, value: Any, ctx: ExecutionContext, escaped: bool = False) -> Any:
        """Mark *value* as final (literal mode needs no marks: one pass)."""
        if isinstance(value, FrozenValue) or self.is_literal(ctx):
            return value
        ctx.metadata[_FROZEN_KEY][0] += 1     # there is something to unwrap
        return FrozenValue(value, escaped)

    def _thaw(self, frozen: FrozenValue) -> Any:
        return self._unescape_value(frozen.value) if frozen.escaped else frozen.value

    def splice_final(self, value: Any) -> Any:
        """Unwrap the final values in *value* for building a string that is
        evaluated again: their ``$`` are escaped, so they stay text."""
        return _map_frozen(value, lambda f: _escape_text(self._thaw(f)))

    def _apply_finishers(self, current: Any, finishers: list, ctx: ExecutionContext) -> Any:
        for finish in reversed(finishers):
            if finish is None:
                continue
            if isinstance(current, FrozenValue):
                current = self._freeze(finish(self._thaw(current)), ctx)
            else:
                current = finish(self.splice_final(current))
        return current

    def _value_pass(self, current: Any, ctx: ExecutionContext, data: bool) -> Any:
        """Run the value pipeline over *current* once.

        A :class:`DeferredValue` (spec text compiled to a construct, e.g.
        ``${= …}``) is evaluated right away and its finishers applied.  *data*:
        *current* is the result of an earlier pass, not spec (nested
        evaluations inherit this).

        In *expand* mode a result that must not be evaluated again is returned
        as a :class:`FrozenValue`: ``$raw``, ``$literal``, ``$sandbox``, and any
        construct that got such a value as an argument.
        """
        trace = _log_values.isEnabledFor(logging.DEBUG)
        finishers: list = []
        for _ in range(self.value_max_depth):
            value_ctx, args = self._pass_ctx(current, ctx, data)
            try:
                self.value_pipeline.run([current], value_ctx)
            except PipelineSignal:
                current = self._freeze(value_ctx.value, ctx, escaped=True)
                break
            result = value_ctx.value
            if trace and result is not current:
                self._trace_value(ctx, current, result)
            if isinstance(result, DeferredValue):
                finishers.append(result.finish)
                current = result.value
                continue
            # the arguments are evaluated: so is what the construct made of them
            current = self._freeze(result, ctx) if args[0] else result
            break
        else:
            raise LimitRecursionError("value_max_depth exceeded")
        return self._apply_finishers(current, finishers, ctx)

    async def _value_pass_async(self, current: Any, ctx: ExecutionContext, data: bool) -> Any:
        trace = _log_values.isEnabledFor(logging.DEBUG)
        finishers: list = []
        for _ in range(self.value_max_depth):
            value_ctx, args = self._pass_ctx(current, ctx, data)
            try:
                await self.value_pipeline.run_async([current], value_ctx)
            except PipelineSignal:
                current = self._freeze(value_ctx.value, ctx, escaped=True)
                break
            result = value_ctx.value
            if trace and result is not current:
                self._trace_value(ctx, current, result)
            if isinstance(result, DeferredValue):
                finishers.append(result.finish)
                current = result.value
                continue
            # the arguments are evaluated: so is what the construct made of them
            current = self._freeze(result, ctx) if args[0] else result
            break
        else:
            raise LimitRecursionError("value_max_depth exceeded")
        return self._apply_finishers(current, finishers, ctx)

    def _trace_value(self, ctx: ExecutionContext, before: Any, after: Any) -> None:
        indent = "  " * len(ctx.metadata.get(_LANG_EXEC_STACK_KEY, []))
        _log_values.debug("%s  %s → %s", indent,
                          _repr_step(before, max_len=self.trace_repr_max),
                          _repr_step(after, max_len=self.trace_repr_max))

    def _prepare_value_ctx(self, ctx: ExecutionContext) -> None:
        # Mutable per-run state must be one shared object across the metadata
        # copies made for every value pass, or it would be lost (e.g. calls made
        # from expressions would not count towards the recursion limit).
        md = ctx.metadata
        if '_function_call_stack' not in md:
            md['_function_call_stack'] = []
        if _FROZEN_KEY not in md:
            md[_FROZEN_KEY] = [0]
        if '_function_callers' not in md:
            md['_function_callers'] = []
        if '_operation_count' not in md:
            md['_operation_count'] = [0]

    def _unescape_value(self, value: Any) -> Any:
        for rule in self._unescape_rules:
            value = rule.unescape(value)
        return value

    def _finish_value(self, current: Any, ctx: ExecutionContext, *, literal: bool,
                      unescape: bool, embed: bool) -> Any:
        if embed:
            return current      # evaluated again with its container: keep the marks
        frozen = ctx.metadata[_FROZEN_KEY][0] and _has_frozen(current)
        if unescape and not literal:
            if frozen:
                args = ctx.metadata.get(_FINAL_KEY)
                if args is not None and args[1] == len(ctx.metadata.get(_LANG_EXEC_STACK_KEY, ())):
                    args[0] = True
            current = self._unescape_value(current)
            return _map_frozen(current, self._thaw) if frozen else current
        return _map_frozen(current, lambda f: f.value) if frozen else current

    def enable_value_fast_path(self) -> None:
        """Declare that the value pipeline is the standard one (constructs,
        templates, containers, identity; the core unescape rule).  Inert values
        — numbers, strings without ``$``, plain data — then skip the pipeline.

        Called by :class:`~j_perm.builder.EngineBuilder`.  Any later change to
        the value pipeline (a node, stage or middleware) or to the unescape
        rules switches the fast path off by itself."""
        self._fast_signature = self._value_signature()

    def _value_signature(self) -> Any:
        vp = self.value_pipeline
        return (vp.registry._ordered, vp.stages._ordered, len(vp._middlewares),
                tuple(self._unescape_rules))

    def _fast_values(self) -> bool:
        sig = self._fast_signature
        if sig is None:
            return False
        now = self._value_signature()
        return (now[0] is sig[0] and now[1] is sig[1] and now[2] == sig[2]
                and now[3] == sig[3])

    def process_value(self, value: Any, ctx: ExecutionContext, *, _unescape: bool = True,
                      _embed: bool = False) -> Any:
        """Evaluate *value* (a piece of spec) with the value pipeline.

        Two modes (see :meth:`is_literal`):

        * **expand** (default) — the result is evaluated again until it stops
          changing (at most *value_max_depth* rounds, ``RecursionError``
          beyond).  Data read from ``source``/``dest`` that looks like spec
          (``${…}``, ``{"$ref": …}``) is therefore interpreted too.
        * **literal** — one pass: whatever a handler returns is final, data is
          never interpreted (opt back in with ``$expand``).

        In both modes a :class:`DeferredValue` returned by a handler is
        evaluated immediately (that is spec text, e.g. ``${= …}``).

        ``_unescape=True`` (default) – afterwards (in *expand* mode) apply every
        registered ``UnescapeRule`` (``$${`` → ``${``); ``False`` leaves the
        escapes to an outer call, so rules fire once.  In *literal* mode the
        template handler removes escapes from spec strings itself.

        ``_embed=True`` is for containers: the result becomes a part of a value
        that is evaluated again, so it keeps its escapes, and a final result
        (``$raw``, ``$literal``) stays wrapped in :class:`FrozenValue`.

        A final value stays final through the constructs it is an argument of
        (``$if``, ``$add`` …).  Written to a document or passed to a function it
        is data like any other.

        If *value_pipeline* is ``None``, returns *value* unchanged.
        """
        if self.value_pipeline is None:
            return value
        fast = self._fast_values()
        if fast and _inert(value):
            return value
        self._prepare_value_ctx(ctx)
        literal = self.is_literal(ctx)
        current = value
        inert = False
        for n in range(self.value_max_depth):
            result = self._value_pass(current, ctx, n > 0)
            inert = fast and _deep_inert(result)
            if (literal or inert or isinstance(result, FrozenValue)
                    or result == current):
                current = result
                break
            current = result
        else:
            raise LimitRecursionError("value_max_depth exceeded")
        if inert and not ctx.metadata[_FROZEN_KEY][0]:
            return current          # no "$" anywhere: nothing to unescape
        return self._finish_value(current, ctx, literal=literal, unescape=_unescape, embed=_embed)

    async def process_value_async(self, value: Any, ctx: ExecutionContext, *,
                                  _unescape: bool = True, _embed: bool = False) -> Any:
        """Async version of :meth:`process_value`."""
        if self.value_pipeline is None:
            return value
        fast = self._fast_values()
        if fast and _inert(value):
            return value
        self._prepare_value_ctx(ctx)
        literal = self.is_literal(ctx)
        current = value
        inert = False
        for n in range(self.value_max_depth):
            result = await self._value_pass_async(current, ctx, n > 0)
            inert = fast and _deep_inert(result)
            if (literal or inert or isinstance(result, FrozenValue)
                    or result == current):
                current = result
                break
            current = result
        else:
            raise LimitRecursionError("value_max_depth exceeded")
        if inert and not ctx.metadata[_FROZEN_KEY][0]:
            return current          # no "$" anywhere: nothing to unescape
        return self._finish_value(current, ctx, literal=literal, unescape=_unescape, embed=_embed)
