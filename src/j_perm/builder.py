"""Engine assembly: :class:`EngineBuilder`, :class:`Limits` and plugins.

An engine is assembled from *registrations* — operations, ``$``-constructs,
casters, template prefixes, stages, named pipelines and unescape rules.  The
core language is itself just a plugin (:class:`CorePlugin`) installed by
default; every add-on (``j-perm-sql``, ``j-perm-jmespath``, your own) adds its
pieces the same way and :meth:`EngineBuilder.build` merges them all::

    from j_perm import EngineBuilder, Limits
    from j_perm_sql import SqlPlugin
    from j_perm_jmespath import JmesPathPlugin

    engine = (
        EngineBuilder(limits=Limits.strict())
        .use(JmesPathPlugin())
        .use(SqlPlugin(executor, paramstyle="qmark"))
        .build()                       # or .build_async()
    )

Sync vs async
-------------
The same registrations produce a synchronous engine (:meth:`build`) or its
async twin (:meth:`build_async`).  A component that differs between the two is
registered through a *factory* — ``factory(bctx) -> component`` — which receives
a :class:`BuildContext` with ``is_async``, the final :class:`Limits` and the
merged casters.  A component that is the same in both modes is registered as a
plain object.

Writing a plugin
----------------
A plugin is any object with ``install(builder)`` (or a plain callable taking
the builder)::

    class Upper:
        def install(self, b):
            b.add_construct("$shout", lambda node, ctx: str(
                ctx.engine.process_value(node["$shout"], ctx)).upper() + "!")

    EngineBuilder().use(Upper()).build()
"""
from __future__ import annotations

import copy
import dataclasses
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Optional, Protocol, Union, runtime_checkable

from .casters import BUILTIN_CASTERS
from .core import (
    ActionMatcher,
    ActionNode,
    ActionTypeRegistry,
    Engine,
    Pipeline,
    StageMatcher,
    StageNode,
    UnescapeRule,
)
from .matchers import AlwaysMatcher, OpMatcher

__all__ = [
    "Limits",
    "BuildContext",
    "Plugin",
    "EngineBuilder",
    "CorePlugin",
    "build_default_engine",
    "build_default_async_engine",
]


# ─────────────────────────────────────────────────────────────────────────────
# Limits
# ─────────────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Limits:
    """Every resource / DoS limit of an engine, in one immutable value.

    Use :meth:`replace` to tweak a few fields, or the presets
    :meth:`default` / :meth:`strict`.
    """

    # global
    value_max_depth: int = 50
    max_operations: int = 1_000_000
    max_function_recursion_depth: int = 50
    # loops / iteration
    max_loop_iterations: int = 10_000
    max_foreach_items: int = 100_000
    map_filter_max_items: int = 100_000
    # regex
    regex_timeout: float = 2.0
    regex_allowed_flags: Optional[int] = None
    regex_max_matches: int = 100_000
    # math
    pow_max_base: float = 1e6
    pow_max_exponent: float = 1000
    pow_max_result: float = 1e15
    list_max_items: int = 1_000_000
    deserialize_max_nodes: int = 1_000_000
    mul_max_string_result: int = 1_000_000
    mul_max_operand: float = 1e9
    add_max_number_result: float = 1e15
    add_max_string_result: int = 100_000_000
    sub_max_number_result: float = 1e15
    # strings
    str_max_split_results: int = 100_000
    str_max_join_result: int = 10_000_000
    str_max_replace_result: int = 10_000_000
    template_max_result: int = 10_000_000

    def replace(self, **changes: Any) -> "Limits":
        """Return a copy with *changes* applied."""
        return dataclasses.replace(self, **changes)

    @classmethod
    def default(cls) -> "Limits":
        """The defaults: generous, but every unbounded operation is capped."""
        return cls()

    @classmethod
    def strict(cls) -> "Limits":
        """Conservative limits for running specs from untrusted sources."""
        import re
        return cls(
            value_max_depth=20,
            max_operations=10_000,
            max_function_recursion_depth=20,
            max_loop_iterations=1_000,
            max_foreach_items=10_000,
            map_filter_max_items=10_000,
            regex_timeout=0.5,
            regex_allowed_flags=re.IGNORECASE | re.MULTILINE,
            regex_max_matches=10_000,
            pow_max_base=1e4,
            pow_max_exponent=100,
            pow_max_result=1e12,
            list_max_items=100_000,
            deserialize_max_nodes=100_000,
            mul_max_string_result=100_000,
            mul_max_operand=1e6,
            add_max_number_result=1e12,
            add_max_string_result=1_000_000,
            sub_max_number_result=1e12,
            str_max_split_results=10_000,
            str_max_join_result=1_000_000,
            str_max_replace_result=1_000_000,
            template_max_result=1_000_000,
        )


# ─────────────────────────────────────────────────────────────────────────────
# Build context & plugin protocol
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class BuildContext:
    """What a component factory sees while an engine is being built."""

    is_async: bool
    limits: Limits
    casters: Mapping[str, Callable[[Any], Any]]
    shared: dict = field(default_factory=dict)
    """Scratch space shared by all factories of one build (e.g. a handler
    instance reused by several operations)."""

    def once(self, key: str, make: Callable[[], Any]) -> Any:
        """Return ``shared[key]``, creating it with *make()* the first time."""
        if key not in self.shared:
            self.shared[key] = make()
        return self.shared[key]


@runtime_checkable
class Plugin(Protocol):
    """Anything with ``install(builder)``."""

    def install(self, builder: "EngineBuilder", /) -> None: ...  # pragma: no cover


Factory = Callable[[BuildContext], Any]


@dataclass
class _Reg:
    """One registration: a fixed object or a per-build factory."""

    value: Any = None
    factory: Optional[Factory] = None
    extra: dict = field(default_factory=dict)

    def make(self, bctx: BuildContext) -> Any:
        return self.factory(bctx) if self.factory is not None else self.value


def _reg(value: Any, factory: Optional[Factory], what: str) -> _Reg:
    if (value is None) == (factory is None):
        raise TypeError(f"{what}: pass exactly one of the object or factory=")
    return _Reg(value=value, factory=factory)


# ─────────────────────────────────────────────────────────────────────────────
# Builder
# ─────────────────────────────────────────────────────────────────────────────

class EngineBuilder:
    """Collect registrations from plugins, then :meth:`build` an :class:`Engine`.

    Args:
        limits:       a :class:`Limits` (default ``Limits()``).
        casters:      base caster map for ``$cast`` / ``${type:…}``; ``None`` →
                      built-ins (``int``, ``float``, ``bool``, ``str``).
                      Plugins may add more with :meth:`add_caster`.
        core:         install :class:`CorePlugin` (all built-in ops and
                      constructs).  ``False`` gives a bare engine.
        constructs:   if given, the core installs *exactly* these ``$``-constructs
                      instead of the built-in set (e.g. one of the maps from
                      :mod:`j_perm.construct_groups`).
        text_syntax:  register the text-syntax stage (string steps in a spec).
        data:         ``"expand"`` (default) — values read from the data that
                      look like spec (``${…}``, ``{"$ref": …}``) are evaluated
                      too, until the result stops changing; ``"literal"`` —
                      one pass, data is never interpreted (``$expand`` opts in).
                      A region can switch to literal mode with ``$literal``.
        trace_logging, trace_repr_max:  see the Logging docs.

    All ``add_*`` methods and :meth:`use` return the builder, so calls chain.
    A later registration under the same name replaces an earlier one.
    """

    def __init__(
            self,
            *,
            limits: Optional[Limits] = None,
            casters: Optional[Mapping[str, Callable[[Any], Any]]] = None,
            core: bool = True,
            constructs: Optional[Mapping[str, Callable[..., Any]]] = None,
            text_syntax: bool = True,
            data: str = "expand",
            trace_logging: bool = False,
            trace_repr_max: Optional[int] = 200,
    ) -> None:
        if data not in ("expand", "literal"):
            raise ValueError(f'data must be "expand" or "literal", got {data!r}')
        self.data = data
        self.limits = limits if limits is not None else Limits()
        self.text_syntax = text_syntax
        self.trace_logging = trace_logging
        self.trace_repr_max = trace_repr_max
        self._casters: dict[str, Callable[[Any], Any]] = dict(
            casters if casters is not None else BUILTIN_CASTERS)
        self._ops: dict[str, _Reg] = {}
        self._constructs: dict[str, _Reg] = {}
        self._prefixes: dict[str, Callable[..., Any]] = {}
        self._stages: dict[str, _Reg] = {}
        self._pipelines: dict[str, _Reg] = {}
        self._unescape: dict[str, UnescapeRule] = {}
        self._excluded: set[str] = set()
        self._hooks: list[Callable[[Engine, BuildContext], None]] = []
        self._plugins: list[Any] = []
        self._restrictions: dict[str, Any] = {}
        self._groups: list[tuple] = []
        self._namespaces: dict[str, Any] = {}
        self._roles: dict[str, str] = {}
        from .namespaces import BUILTIN_NAMESPACES
        for ns in BUILTIN_NAMESPACES:   # registered like any other namespace
            self.add_namespace(ns)
        if core:
            self.use(CorePlugin(constructs=constructs))

    # -- plugins ------------------------------------------------------------

    def use(self, plugin: Union[Plugin, Callable[["EngineBuilder"], Any]]) -> "EngineBuilder":
        """Install *plugin* (an object with ``install(builder)`` or a callable)."""
        install = getattr(plugin, "install", None)
        if install is None:
            if not callable(plugin):
                raise TypeError(f"not a plugin: {plugin!r} (needs install(builder))")
            install = plugin
        install(self)
        self._plugins.append(plugin)
        return self

    @property
    def plugins(self) -> tuple:
        """Plugins installed so far, in order."""
        return tuple(self._plugins)

    # -- registration API (used by plugins) ----------------------------------

    def add_op(self, name: str, handler: Any = None, *, factory: Optional[Factory] = None,
               matcher: Optional[ActionMatcher] = None, priority: int = 10) -> "EngineBuilder":
        """Register a main-pipeline operation (``{"op": name, …}`` by default).

        *handler* is an ``ActionHandler`` / ``AsyncActionHandler``; or pass
        ``factory=lambda bctx: …`` to build one per engine (sync or async).
        *matcher* defaults to ``OpMatcher(name)``.
        """
        reg = _reg(handler, factory, f"add_op({name!r})")
        reg.extra = {"matcher": matcher, "priority": priority}
        self._ops[name] = reg
        return self

    def add_construct(self, key: str, fn: Any = None, *,
                      factory: Optional[Factory] = None) -> "EngineBuilder":
        """Register a ``$``-construct: ``fn(node, ctx) -> value`` (async on an
        async engine — use ``factory=`` to supply the right one per mode)."""
        if not key.startswith("$"):
            raise ValueError(f"construct keys start with '$', got {key!r}")
        self._constructs[key] = _reg(fn, factory, f"add_construct({key!r})")
        return self

    def add_caster(self, name: str, fn: Callable[[Any], Any]) -> "EngineBuilder":
        """Register a type caster usable as ``${name:…}`` and ``$cast``."""
        self._casters[name] = fn
        return self

    def add_template_prefix(self, prefix: str,
                            resolver: Callable[[str, Any], Any]) -> "EngineBuilder":
        """Register a ``${<prefix>…}`` template language: ``resolver(body, ctx)``."""
        if not prefix or prefix[0] in "/=@&!_" or prefix in self._casters:
            raise ValueError(f"template prefix {prefix!r} clashes with built-in syntax")
        self._prefixes[prefix] = resolver
        return self

    def add_stage(self, name: str, processor: Any = None, *, factory: Optional[Factory] = None,
                  matcher: Optional[StageMatcher] = None, priority: int = 0) -> "EngineBuilder":
        """Register a main-pipeline stage (spec rewriting before execution)."""
        reg = _reg(processor, factory, f"add_stage({name!r})")
        reg.extra = {"matcher": matcher, "priority": priority}
        self._stages[name] = reg
        return self

    def add_pipeline(self, name: str, pipeline: Optional[Pipeline] = None, *,
                     factory: Optional[Factory] = None) -> "EngineBuilder":
        """Register a named pipeline (see ``Engine.run_pipeline``)."""
        self._pipelines[name] = _reg(pipeline, factory, f"add_pipeline({name!r})")
        return self

    def add_unescape_rule(self, name: str, fn: Callable[[Any], Any],
                          priority: int = 0) -> "EngineBuilder":
        """Register a post-stabilisation unescape rule."""
        self._unescape[name] = UnescapeRule(name=name, priority=priority, unescape=fn)
        return self

    def add_restriction(self, restriction: Any) -> "EngineBuilder":
        """Register a sandbox restriction type (a
        :class:`~j_perm.sandbox.Restriction`; its ``kind`` is the key used in
        sandbox specs).  Report subjects of that kind with ``engine.guard``."""
        kind = getattr(restriction, "kind", None)
        if not isinstance(kind, str) or not kind:
            raise TypeError(f"not a restriction (needs a non-empty .kind): {restriction!r}")
        self._restrictions[kind] = restriction
        return self

    def has_restriction(self, kind: str) -> bool:
        """Whether a restriction type *kind* is registered (so far)."""
        return kind in self._restrictions

    def add_restriction_group(self, kind: str, group: str,
                              members: Any) -> "EngineBuilder":
        """Name a set of subjects of *kind* (``ops``: ``loops`` → ``foreach``,
        ``while``) so sandboxes can allow / deny them together.  Members may
        be ``fnmatch`` patterns.  Adding to an existing group extends it."""
        self._groups.append((kind, group, (members,) if isinstance(members, str) else tuple(members)))
        return self

    def add_namespace(self, name: Any, *aliases: str, writable: bool = False,
                      scope: str = "run", initial: Optional[Callable[[], Any]] = None,
                      copy_in: bool = False, prepare: Optional[Callable[[Any], Any]] = None,
                      read: Optional[Callable[[Any], Any]] = None,
                      write: Optional[Callable[[Any], Any]] = None,
                      replace: Optional[Callable[[Any, Any], None]] = None) -> "EngineBuilder":
        """Register a namespace (``secrets:/…``).  The built-ins ``source``,
        ``dest``, ``args`` and ``temp`` are registered the same way; a later
        registration under the same name replaces the earlier one.

        Args:
            name:     the name, or a ready :class:`~j_perm.namespaces.Namespace`
                      (then no other argument is allowed).
            aliases:  other names (``"sec"``, or a symbol such as ``"$"``…
                      only ``@ & ! _`` are valid one-character aliases).
            writable: pointers into it may be written.
            scope:    ``"run"`` (one root per run, default), ``"context"``
                      (follows context copies, like ``dest``) or ``"frame"``
                      (fresh for every function call, like ``args``).
            initial:  factory for a root that was not given (default ``{}``).
            copy_in:  deep-copy the data passed to ``apply(namespaces=…)``.
            prepare:  any other transformation of that data (instead of
                      *copy_in*).
            read, write, replace:  hooks that compute / store the root
                      elsewhere: ``read(ctx) -> root``, ``write(ctx) -> root``
                      to modify in place, ``replace(ctx, value)``.

        Its data is passed per run: ``engine.apply(..., namespaces={name: data})``.
        """
        from .namespaces import Namespace
        if isinstance(name, Namespace):
            if aliases or writable or scope != "run" or initial or copy_in or prepare \
                    or read or write or replace:
                raise TypeError("add_namespace(Namespace(...)) takes no other arguments")
            ns = name
        else:
            if copy_in and prepare is not None:
                raise ValueError("add_namespace: give copy_in or prepare, not both")
            ns = Namespace(name, tuple(aliases), writable=writable, scope=scope,
                           initial=initial,
                           prepare=copy.deepcopy if copy_in else prepare,
                           read=read, write=write, replace=replace)
        self._namespaces[ns.name] = ns
        return self

    def namespace_roles(self, *, default_read: Optional[str] = None,
                        default_write: Optional[str] = None, input: Optional[str] = None,
                        result: Optional[str] = None) -> "EngineBuilder":
        """Choose which namespace plays which part (names, not aliases):

        * ``default_read``  — pointers without prefix (default ``source``);
        * ``default_write`` — writes without prefix (default ``dest``);
        * ``input``         — gets ``apply(source=…)`` (default ``source``);
        * ``result``        — gets ``apply(dest=…)``; ``apply`` returns it
          (default ``dest``).
        """
        for role, value in (("default_read", default_read), ("default_write", default_write),
                            ("input", input), ("result", result)):
            if value is not None:
                self._roles[role] = value
        return self

    def exclude(self, *names: str) -> "EngineBuilder":
        """Leave out operations (``"foreach"``), constructs (``"$regex_match"``),
        stages or namespaces (``"temp"``) by name."""
        self._excluded.update(names)
        return self

    def on_build(self, hook: Callable[[Engine, BuildContext], None]) -> "EngineBuilder":
        """Call ``hook(engine, bctx)`` after the engine is assembled."""
        self._hooks.append(hook)
        return self

    # -- introspection --------------------------------------------------------

    @property
    def ops(self) -> tuple:
        return tuple(n for n in self._ops if n not in self._excluded)

    @property
    def constructs(self) -> tuple:
        return tuple(k for k in self._constructs if k not in self._excluded)

    # -- build --------------------------------------------------------------

    def build(self) -> Engine:
        """Assemble a synchronous engine."""
        return self._build(is_async=False)

    def build_async(self) -> Engine:
        """Assemble the async twin; drive it with ``engine.apply_async`` & co."""
        return self._build(is_async=True)

    def _build(self, *, is_async: bool) -> Engine:
        from .handlers.container import ContainerMatcher, RecursiveDescentHandler
        from .handlers.container_async import AsyncRecursiveDescentHandler
        from .handlers.identity import IdentityHandler
        from .handlers.special import SpecialMatcher, SpecialResolveHandler
        from .handlers.special_async import AsyncSpecialResolveHandler
        from .handlers.template import TemplMatcher, TemplSubstHandler
        from .processors.pointer_processor import PointerProcessor
        from .resolvers.pointer import PointerResolver
        from .stages.shorthands import build_default_shorthand_stages

        bctx = BuildContext(is_async=is_async, limits=self.limits, casters=dict(self._casters))
        excluded = self._excluded

        # -- value pipeline: constructs, templates, containers, scalars ------
        specials = {k: r.make(bctx) for k, r in self._constructs.items() if k not in excluded}
        if "$raw" in specials:   # $raw must lose to any other key in the same dict
            specials["$raw"] = specials.pop("$raw")
        keys = set(specials)
        value_reg = ActionTypeRegistry()
        if specials:
            special_cls = AsyncSpecialResolveHandler if is_async else SpecialResolveHandler
            value_reg.register(ActionNode(name="special", priority=10,
                                          matcher=SpecialMatcher(keys), handler=special_cls(specials)))
        value_reg.register(ActionNode(
            name="template", priority=8, matcher=TemplMatcher(),
            handler=TemplSubstHandler(casters=bctx.casters, expr_resolvers=self._prefixes,
                                      max_result_length=self.limits.template_max_result)))
        container = AsyncRecursiveDescentHandler() if is_async else RecursiveDescentHandler()
        value_reg.register(ActionNode(name="container", priority=5,
                                      matcher=ContainerMatcher(keys), handler=container))
        value_reg.register(ActionNode(name="identity", priority=-999,
                                      matcher=AlwaysMatcher(), handler=IdentityHandler()))

        # -- main pipeline: shorthand stages + operations --------------------
        main_reg = ActionTypeRegistry()
        for name, reg in self._ops.items():
            if name in excluded:
                continue
            main_reg.register(ActionNode(
                name=name, priority=reg.extra["priority"],
                matcher=reg.extra["matcher"] or OpMatcher(name), handler=reg.make(bctx)))
        stages = build_default_shorthand_stages()
        main = Pipeline(stages=stages, registry=main_reg, track_execution=True,
                        guard_kind="ops")

        lim = self.limits
        engine = Engine(
            resolver=PointerResolver(),
            processor=PointerProcessor(),
            main_pipeline=main,
            value_pipeline=Pipeline(registry=value_reg, count_operations=False, builds="value"),
            value_max_depth=lim.value_max_depth,
            unescape_rules=list(self._unescape.values()),
            max_operations=lim.max_operations,
            max_function_recursion_depth=lim.max_function_recursion_depth,
            trace_logging=self.trace_logging,
            trace_repr_max=self.trace_repr_max,
            literal_data=self.data == "literal",
            namespaces=self._namespace_table(),
            restrictions=self._restriction_table(),
        )
        for name, reg in self._stages.items():
            if name in excluded:
                continue
            stages.register(StageNode(name=name, priority=reg.extra["priority"],
                                      matcher=reg.extra["matcher"], processor=reg.make(bctx)))
        for name, reg in self._pipelines.items():
            engine.register_pipeline(name, reg.make(bctx))
        if self.text_syntax and "parse_text" not in excluded:
            from .text import register_text_stage
            register_text_stage(engine)
        for hook in self._hooks:
            hook(engine, bctx)
        return engine


    def _namespace_table(self) -> Any:
        from .namespaces import NamespaceTable
        # a namespace name must not read as a caster (${int:/x}) or template prefix
        reserved = set(self._casters) | set(self._prefixes)
        return NamespaceTable(
            [ns for ns in self._namespaces.values() if ns.name not in self._excluded],
            roles=self._roles, reserved=reserved)

    def _restriction_table(self) -> dict:
        from .sandbox import NameRestriction
        table = dict(self._restrictions)
        for kind, group, members in self._groups:
            restriction = table.get(kind)
            if not isinstance(restriction, NameRestriction):
                raise ValueError(f"restriction group {group!r}: no name-based "
                                 f"restriction {kind!r} is registered")
            restriction.add_group(group, members)
        return table


# ─────────────────────────────────────────────────────────────────────────────
# The core language as a plugin
# ─────────────────────────────────────────────────────────────────────────────

def _mode(bctx: BuildContext, sync: Any, async_: Any) -> Any:
    return async_ if bctx.is_async else sync


class CorePlugin:
    """All built-in operations and ``$``-constructs (installed by default).

    Args:
        constructs: install exactly these constructs instead of the built-in
            set.  ``$func`` is always added (it needs the engine's call handler).
    """

    name = "core"

    def __init__(self, constructs: Optional[Mapping[str, Callable[..., Any]]] = None) -> None:
        self._constructs = constructs

    def install(self, b: EngineBuilder) -> None:
        from .handlers import ops as o, ops_async as oa
        from .handlers import function as f, function_async as fa
        from .handlers.flow import (BreakHandler, BreakMatcher, ContinueHandler,
                                    ContinueMatcher, ExitHandler, ExitMatcher)

        def set_handler(bctx):
            return bctx.once("core.set", lambda: _mode(bctx, o.SetHandler, oa.AsyncSetHandler)())

        def call_handler(bctx):
            return bctx.once("core.call", lambda: _mode(bctx, f.CallHandler, fa.AsyncCallHandler)())

        def simple(sync_cls, async_cls):
            return lambda bctx: _mode(bctx, sync_cls, async_cls)()

        def with_set(sync_cls, async_cls):
            return lambda bctx: _mode(bctx, sync_cls, async_cls)(set_handler=set_handler(bctx))

        b.add_op("set", factory=set_handler)
        b.add_op("copy", factory=lambda bctx: _mode(bctx, o.CopyHandler, oa.AsyncCopyHandler)(
            set_handler(bctx)))
        b.add_op("delete", factory=simple(o.DeleteHandler, oa.AsyncDeleteHandler))
        b.add_op("foreach", factory=lambda bctx: _mode(bctx, o.ForeachHandler, oa.AsyncForeachHandler)(
            max_items=bctx.limits.max_foreach_items))
        b.add_op("while", factory=lambda bctx: _mode(bctx, o.WhileHandler, oa.AsyncWhileHandler)(
            max_iterations=bctx.limits.max_loop_iterations))
        b.add_op("if", factory=simple(o.IfHandler, oa.AsyncIfHandler))
        b.add_op("exec", factory=simple(o.ExecHandler, oa.AsyncExecHandler))
        b.add_op("update", factory=simple(o.UpdateHandler, oa.AsyncUpdateHandler))
        b.add_op("distinct", factory=simple(o.DistinctHandler, oa.AsyncDistinctHandler))
        b.add_op("assert", factory=simple(o.AssertHandler, oa.AsyncAssertHandler))
        b.add_op("try", factory=simple(o.TryHandler, oa.AsyncTryHandler))
        b.add_op("deserialize", factory=lambda bctx: _mode(
            bctx, o.DeserializeHandler, oa.AsyncDeserializeHandler)(
            set_handler=set_handler(bctx), max_nodes=bctx.limits.deserialize_max_nodes))
        b.add_op("serialize", factory=with_set(o.SerializeHandler, oa.AsyncSerializeHandler))
        b.add_op("encode", factory=with_set(o.EncodeHandler, oa.AsyncEncodeHandler))
        b.add_op("decode", factory=with_set(o.DecodeHandler, oa.AsyncDecodeHandler))
        b.add_op("hash", factory=with_set(o.HashHandler, oa.AsyncHashHandler))
        b.add_op("def", factory=simple(f.DefHandler, fa.AsyncDefHandler), matcher=f.DefMatcher())
        b.add_op("func", factory=call_handler, matcher=f.CallMatcher())
        b.add_op("raise", factory=simple(f.RaiseHandler, fa.AsyncRaiseHandler), matcher=f.RaiseMatcher())
        b.add_op("return", factory=simple(f.ReturnHandler, fa.AsyncReturnHandler),
                 matcher=f.ReturnMatcher())
        b.add_op("break", BreakHandler(), matcher=BreakMatcher())
        b.add_op("continue", ContinueHandler(), matcher=ContinueMatcher())
        b.add_op("exit", ExitHandler(), matcher=ExitMatcher())

        if self._constructs is not None:
            for key, fn in self._constructs.items():
                b.add_construct(key, fn)
        else:
            for key in _builtin_construct_keys():
                b.add_construct(key, factory=_builtin_construct(key))
        b.add_construct("$func", factory=lambda bctx: call_handler(bctx).execute)

        # evaluation mode: $literal (step block and value construct) + the
        # escape removal used by *expand* mode
        from .handlers import scope as sc
        from .handlers.template import template_unescape
        from .matchers import KeyMatcher
        b.add_op("$literal", factory=lambda bctx: sc.literal_step_handler(bctx.is_async),
                 matcher=KeyMatcher("$literal"))
        b.add_construct("$literal", factory=lambda bctx: (
            sc.literal_construct_async if bctx.is_async else sc.literal_construct))
        b.add_unescape_rule("template", template_unescape, priority=0)

        # sandboxes and namespaces
        b.add_op("$sandbox", factory=lambda bctx: sc.sandbox_step_handler(bctx.is_async),
                 matcher=KeyMatcher("$sandbox"))
        b.add_construct("$sandbox", factory=lambda bctx: (
            sc.sandbox_construct_async if bctx.is_async else sc.sandbox_construct))
        b.add_op("namespace", factory=simple(sc.NamespaceHandler, sc.AsyncNamespaceHandler))
        _install_restrictions(b)


def _install_restrictions(b: EngineBuilder) -> None:
    """The core restriction types and groups (see :mod:`j_perm.sandbox`)."""
    from .sandbox import NameRestriction, PathRestriction
    b.add_restriction(PathRestriction("read"))
    b.add_restriction(PathRestriction("write", write=True))
    for kind in ("ops", "constructs", "functions", "templates", "namespaces"):
        b.add_restriction(NameRestriction(kind))
    for group, members in {
        "loops": ("foreach", "while"),
        "branches": ("if", "try"),
        "functions": ("def", "func", "return", "raise"),
        "writes": ("set", "copy", "delete", "update", "distinct"),
        "codecs": ("serialize", "deserialize", "encode", "decode", "hash"),
        "flow": ("break", "continue", "exit", "assert"),
        "scopes": ("$literal", "$sandbox", "namespace", "exec"),
    }.items():
        b.add_restriction_group("ops", group, members)
    for group, members in {
        "regex": ("$regex_*",),
        "strings": ("$str_*", "$concat"),
        "math": ("$add", "$sub", "$mul", "$div", "$pow", "$mod", "$round",
                 "$abs", "$floor", "$ceil", "$sum", "$avg", "$min", "$max"),
        "logic": ("$and", "$or", "$not", "$if", "$coalesce", "$gt", "$gte",
                  "$lt", "$lte", "$eq", "$ne", "$in", "$exists"),
        "collections": ("$len", "$keys", "$values", "$items", "$reverse", "$slice",
                        "$flatten", "$sort", "$unique", "$map", "$filter"),
        "eval": ("$expand", "$eval"),
    }.items():
        b.add_restriction_group("constructs", group, members)


# name → (attribute or factory name, {factory kwarg: Limits field})
_CONSTRUCTS: dict[str, tuple[str, dict[str, str]]] = {
    "$ref": ("ref_handler", {}),
    "$eval": ("eval_handler", {}),
    "$and": ("and_handler", {}),
    "$or": ("or_handler", {}),
    "$coalesce": ("coalesce_handler", {}),
    "$not": ("not_handler", {}),
    "$if": ("if_handler", {}),
    "$cast": ("make_cast_handler", {}),
    "$gt": ("gt_handler", {}),
    "$gte": ("gte_handler", {}),
    "$lt": ("lt_handler", {}),
    "$lte": ("lte_handler", {}),
    "$eq": ("eq_handler", {}),
    "$ne": ("ne_handler", {}),
    "$in": ("in_handler", {}),
    "$exists": ("exists_handler", {}),
    "$add": ("make_add_handler", {"max_number_result": "add_max_number_result",
                                  "max_string_result": "add_max_string_result",
                                  "max_list_items": "list_max_items"}),
    "$sub": ("make_sub_handler", {"max_number_result": "sub_max_number_result"}),
    "$mul": ("make_mul_handler", {"max_string_result": "mul_max_string_result",
                                  "max_operand": "mul_max_operand",
                                  "max_list_items": "list_max_items"}),
    "$div": ("div_handler", {}),
    "$pow": ("make_pow_handler", {"max_base": "pow_max_base", "max_exponent": "pow_max_exponent",
                                  "max_number_result": "pow_max_result"}),
    "$mod": ("mod_handler", {}),
    "$round": ("round_handler", {}),
    "$str_split": ("make_str_split_handler", {"max_results": "str_max_split_results"}),
    "$str_join": ("make_str_join_handler", {"max_result_length": "str_max_join_result"}),
    "$str_slice": ("str_slice_handler", {}),
    "$str_upper": ("str_upper_handler", {}),
    "$str_lower": ("str_lower_handler", {}),
    "$str_strip": ("str_strip_handler", {}),
    "$str_lstrip": ("str_lstrip_handler", {}),
    "$str_rstrip": ("str_rstrip_handler", {}),
    "$str_replace": ("make_str_replace_handler", {"max_result_length": "str_max_replace_result"}),
    "$concat": ("make_concat_handler", {"max_result_length": "str_max_join_result"}),
    "$str_contains": ("str_contains_handler", {}),
    "$str_startswith": ("str_startswith_handler", {}),
    "$str_endswith": ("str_endswith_handler", {}),
    "$regex_match": ("make_regex_match_handler", {"timeout": "regex_timeout",
                                                  "allowed_flags": "regex_allowed_flags"}),
    "$regex_search": ("make_regex_search_handler", {"timeout": "regex_timeout",
                                                    "allowed_flags": "regex_allowed_flags"}),
    "$regex_findall": ("make_regex_findall_handler", {"timeout": "regex_timeout",
                                                      "allowed_flags": "regex_allowed_flags",
                                                      "max_matches": "regex_max_matches"}),
    "$regex_replace": ("make_regex_replace_handler", {"timeout": "regex_timeout",
                                                      "allowed_flags": "regex_allowed_flags",
                                                      "max_result_length": "str_max_replace_result"}),
    "$regex_groups": ("make_regex_groups_handler", {"timeout": "regex_timeout",
                                                    "allowed_flags": "regex_allowed_flags"}),
    "$len": ("len_handler", {}),
    "$keys": ("keys_handler", {}),
    "$values": ("values_handler", {}),
    "$items": ("items_handler", {}),
    "$reverse": ("reverse_handler", {}),
    "$slice": ("slice_handler", {}),
    "$flatten": ("flatten_handler", {}),
    "$type": ("type_handler", {}),
    "$sum": ("sum_handler", {}),
    "$avg": ("avg_handler", {}),
    "$min": ("min_handler", {}),
    "$max": ("max_handler", {}),
    "$sort": ("sort_handler", {}),
    "$unique": ("unique_handler", {}),
    "$abs": ("abs_handler", {}),
    "$floor": ("floor_handler", {}),
    "$ceil": ("ceil_handler", {}),
    "$map": ("make_map_handler", {"max_items": "map_filter_max_items"}),
    "$filter": ("make_filter_handler", {"max_items": "map_filter_max_items"}),
    "$expand": ("expand_handler", {}),
    "$raw": ("raw_handler", {}),
}


def _builtin_construct_keys() -> tuple:
    return tuple(_CONSTRUCTS)


def _builtin_construct(key: str) -> Factory:
    attr, limit_args = _CONSTRUCTS[key]

    def factory(bctx: BuildContext) -> Any:
        from .handlers import constructs as c, constructs_async as ca
        obj = getattr(ca if bctx.is_async else c, attr)
        if key == "$cast":
            fn = obj(bctx.casters)
        elif attr.startswith("make_"):
            fn = obj(**{arg: getattr(bctx.limits, f) for arg, f in limit_args.items()})
        else:
            fn = obj
        return c.check_spec_keys(key, fn) if key in c.SPEC_KEYS else fn

    return factory


# ─────────────────────────────────────────────────────────────────────────────
# Shortcuts
# ─────────────────────────────────────────────────────────────────────────────

def build_default_engine(**kwargs: Any) -> Engine:
    """``EngineBuilder(**kwargs).build()`` — the core language, sync."""
    return EngineBuilder(**kwargs).build()


def build_default_async_engine(**kwargs: Any) -> Engine:
    """``EngineBuilder(**kwargs).build_async()`` — the core language, async."""
    return EngineBuilder(**kwargs).build_async()
