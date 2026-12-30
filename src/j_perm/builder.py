"""Engine assembly: :class:`EngineBuilder`, :class:`BuildContext` and plugins.

The builder knows how to assemble an engine, not what language it runs.  It
collects *registrations* — operations, stages, value handlers, named
pipelines, unescape rules, namespaces, sandbox restrictions, limit groups and
engine components — and :meth:`EngineBuilder.build` turns them into an
:class:`~j_perm.core.Engine`.  The j-perm language is a plugin like any other
(:class:`~j_perm.core_plugin.CorePlugin`, installed by default); it adds the
registry kinds of the language (``construct``, ``caster``,
``template_prefix``, ``text_function``) and fills them::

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
a :class:`BuildContext` with ``is_async``, the final :class:`Limits` and every
registration (``bctx.entries(kind)``).  A component that is the same in both
modes is registered as a plain object.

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
from typing import Any, Callable, Iterable, Mapping, Optional, Protocol, Union, runtime_checkable

from .limits import RUN_LIMITS, LimitGroup, Limits, discover_limit_groups
from .core import (
    ActionMatcher,
    ActionNode,
    ActionTypeRegistry,
    Engine,
    Pipeline,
    StageMatcher,
    StageNode,
    StageRegistry,
    UnescapeRule,
)
from .matchers import AlwaysMatcher, OpMatcher
from .registries import ENTRY_POINT_GROUP, RegistryKind, discover_registry_kinds

__all__ = [
    "Limits",
    "BuildContext",
    "Plugin",
    "EngineBuilder",
    "build_default_engine",
    "build_default_async_engine",
]

# ─────────────────────────────────────────────────────────────────────────────
# Build context & plugin protocol
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class BuildContext:
    """What a component factory sees while an engine is being built."""

    is_async: bool
    limits: Limits
    registrations: Mapping[str, Mapping[Any, Any]] = field(default_factory=dict)
    """Every registration of the build, by kind (read them with :meth:`entries`)."""
    shared: dict = field(default_factory=dict)
    """Scratch space shared by all factories of one build (e.g. a handler
    instance reused by several operations)."""

    def once(self, key: str, make: Callable[[], Any]) -> Any:
        """Return ``shared[key]``, creating it with *make()* the first time."""
        if key not in self.shared:
            self.shared[key] = make()
        return self.shared[key]

    def entries(self, kind: str) -> dict:
        """The registrations of *kind* (a copy): ``{key: entry}``."""
        return dict(self.registrations.get(kind, {}))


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
# Registry kinds of the builder
# ─────────────────────────────────────────────────────────────────────────────

def _add_op(b: Any, name: str, handler: Any = None, *, factory: Optional[Factory] = None,
            matcher: Optional[ActionMatcher] = None, priority: int = 10) -> tuple:
    reg = _reg(handler, factory, f"add_op({name!r})")
    reg.extra = {"matcher": matcher, "priority": priority}
    return name, reg


def _add_limit_group(b: Any, group: LimitGroup) -> tuple:
    if not isinstance(group, LimitGroup):
        raise TypeError(f"add_limit_group: expected a LimitGroup, got {type(group).__name__}")
    if group.name == RUN_LIMITS.name:
        raise ValueError(f"limit group name {group.name!r} is reserved")
    known = b._entries["limit_group"].get(group.name)
    if known is not None and known != group:
        # a group is read by the factories of the plugin that declared it:
        # replacing it would break them (remove_limit_group first, deliberately)
        raise ValueError(f"limit group {group.name!r} is already declared, differently")
    return group.name, group


def _add_value_handler(b: Any, name: str, handler: Any = None, *,
                       factory: Optional[Factory] = None, matcher: Optional[ActionMatcher] = None,
                       matcher_factory: Optional[Callable[[Any], ActionMatcher]] = None,
                       priority: int = 0) -> tuple:
    if (matcher is None) == (matcher_factory is None):
        raise TypeError(f"add_value_handler({name!r}): pass exactly one of matcher= "
                        f"or matcher_factory=")
    reg = _reg(handler, factory, f"add_value_handler({name!r})")
    reg.extra = {"matcher": matcher, "matcher_factory": matcher_factory, "priority": priority}
    return name, reg


#: engine components a plugin may replace (``add_component``)
COMPONENTS = ("resolver", "processor")


def _add_component(b: Any, name: str, component: Any = None, *,
                   factory: Optional[Factory] = None) -> tuple:
    if name not in COMPONENTS:
        raise ValueError(f"unknown engine component {name!r} (components: {', '.join(COMPONENTS)})")
    return name, _reg(component, factory, f"add_component({name!r})")


def _add_stage(b: Any, name: str, processor: Any = None, *, factory: Optional[Factory] = None,
               matcher: Optional[StageMatcher] = None, priority: int = 0) -> tuple:
    reg = _reg(processor, factory, f"add_stage({name!r})")
    reg.extra = {"matcher": matcher, "priority": priority}
    return name, reg


def _add_pipeline(b: Any, name: str, pipeline: Any = None, *,
                  factory: Optional[Factory] = None) -> tuple:
    return name, _reg(pipeline, factory, f"add_pipeline({name!r})")


def _add_unescape(b: Any, name: str, fn: Callable[[Any], Any], priority: int = 0) -> tuple:
    return name, UnescapeRule(name=name, priority=priority, unescape=fn)


def _add_restriction(b: Any, restriction: Any) -> tuple:
    kind = getattr(restriction, "kind", None)
    if not isinstance(kind, str) or not kind:
        raise TypeError(f"not a restriction (needs a non-empty .kind): {restriction!r}")
    return kind, restriction


def _add_group(b: Any, kind: str, group: str, members: Any) -> tuple:
    # adding to an existing group extends it
    new = (members,) if isinstance(members, str) else tuple(members)
    old = b._entries["restriction_group"].get((kind, group), ())
    return (kind, group), old + new


def _add_namespace(b: Any, name: Any, *aliases: str, writable: bool = False,
                   scope: str = "run", initial: Optional[Callable[[], Any]] = None,
                   copy_in: bool = False, prepare: Optional[Callable[[Any], Any]] = None,
                   read: Optional[Callable[[Any], Any]] = None,
                   write: Optional[Callable[[Any], Any]] = None,
                   replace: Optional[Callable[[Any, Any], None]] = None) -> tuple:
    from .namespaces import Namespace
    if isinstance(name, Namespace):
        if aliases or writable or scope != "run" or initial or copy_in or prepare \
                or read or write or replace:
            raise TypeError("add_namespace(Namespace(...)) takes no other arguments")
        return name.name, name
    if copy_in and prepare is not None:
        raise ValueError("add_namespace: give copy_in or prepare, not both")
    ns = Namespace(name, tuple(aliases), writable=writable, scope=scope, initial=initial,
                   prepare=copy.deepcopy if copy_in else prepare,
                   read=read, write=write, replace=replace)
    return ns.name, ns


_CORE_KINDS: dict[str, RegistryKind] = {k.name: k for k in (
    RegistryKind("op", _add_op, doc="main-pipeline operations"),
    RegistryKind("stage", _add_stage, doc="spec-rewriting stages of the main pipeline"),
    RegistryKind("value_handler", _add_value_handler,
                 doc="handlers of the value pipeline (how a value is evaluated)"),
    RegistryKind("pipeline", _add_pipeline, doc="named pipelines"),
    RegistryKind("unescape_rule", _add_unescape, doc="post-evaluation unescape rules"),
    RegistryKind("namespace", _add_namespace, doc="pointer namespaces (name:/path)"),
    RegistryKind("restriction", _add_restriction, doc="sandbox restriction kinds"),
    RegistryKind("restriction_group", _add_group, key=lambda kind, group: (kind, group),
                 doc="named groups of sandbox subjects, keyed (kind, group)"),
    RegistryKind("limit_group", _add_limit_group,
                 key=lambda group: group if isinstance(group, str) else group.name,
                 doc="groups of resource limits (Limits(<group>={...}))"),
    RegistryKind("component", _add_component,
                 doc="engine components: the pointer resolver and processor"),
)}


class _KindMethod:
    """``add_<kind>`` / ``remove_<kind>`` of one builder."""

    __slots__ = ("_builder", "_kind", "_spec", "_method")

    def __init__(self, builder: Any, kind: str, spec: RegistryKind, method: str) -> None:
        self._builder, self._kind, self._spec, self._method = builder, kind, spec, method

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        if self._method == "add":
            return self._builder.add(self._kind, *args, **kwargs)
        return self._builder.remove(self._kind, self._spec.key_of(args))


# ─────────────────────────────────────────────────────────────────────────────
# Builder
# ─────────────────────────────────────────────────────────────────────────────

class EngineBuilder:
    """Collect registrations from plugins, then :meth:`build` an :class:`Engine`.

    Args:
        limits:  a :class:`Limits` (default ``Limits()``).
        core:    the language plugin installed first: ``True`` (default) — a
                 :class:`~j_perm.core_plugin.CorePlugin` with its defaults; a
                 plugin object — that one (``CorePlugin(constructs=…,
                 text_values=…)`` or a language of your own); ``False`` /
                 ``None`` — nothing, a bare engine.
        data:    ``"expand"`` (default) — values read from the data that look
                 like spec are evaluated too, until the result stops changing;
                 ``"literal"`` — one pass, data is never interpreted.
        trace_logging, trace_repr_max:  see the Logging docs.

    A bare builder knows the engine-level kinds (operations, stages, value
    handlers, pipelines, unescape rules, namespaces, restrictions, limit
    groups, components), the namespaces ``source`` / ``dest`` / ``args`` /
    ``temp`` and a value handler that returns values as they are; the language
    plugin adds everything else.  All ``add_*`` methods and :meth:`use` return
    the builder, so calls chain.  A later registration under the same name
    replaces an earlier one.
    """

    #: options of the language, now given to CorePlugin
    _CORE_OPTIONS = ("casters", "constructs", "text_syntax", "text_values", "text_containers",
                     "missing_paths")

    def __init__(
            self,
            *,
            limits: Optional[Limits] = None,
            core: Any = True,
            data: str = "expand",
            trace_logging: bool = False,
            trace_repr_max: Optional[int] = 200,
            **options: Any,
    ) -> None:
        for name in options:
            if name in self._CORE_OPTIONS:
                raise TypeError(f"EngineBuilder({name}=...): {name} is an option of the core "
                                f"language: EngineBuilder(core=CorePlugin({name}=...))")
            raise TypeError(f"EngineBuilder() got an unexpected keyword argument {name!r}")
        if data not in ("expand", "literal"):
            raise ValueError(f'data must be "expand" or "literal", got {data!r}')
        self.data = data
        self.limits = limits if limits is not None else Limits()
        self.trace_logging = trace_logging
        self.trace_repr_max = trace_repr_max
        self._kinds: dict[str, RegistryKind] = dict(_CORE_KINDS)
        self._entries: dict[str, dict[Any, Any]] = {k: {} for k in self._kinds}
        self._hooks: list[Callable[[Engine, BuildContext], None]] = []
        self._plugins: list[Any] = []
        self._roles: dict[str, str] = {}
        from .namespaces import BUILTIN_NAMESPACES
        for ns in BUILTIN_NAMESPACES:   # registered like any other namespace
            self.add_namespace(ns)
        from .handlers.identity import IdentityHandler
        # a value no other handler claims is returned as it is
        self.add_value_handler("identity", IdentityHandler(), matcher=AlwaysMatcher(),
                               priority=-999)
        if core is True:
            from .core_plugin import CorePlugin
            core = CorePlugin()
        if core:
            self.use(core)

    # -- registries ---------------------------------------------------------

    # storage of the builder's own kinds (read-only views for the build code)
    _ops = property(lambda self: self._entries["op"])
    _stages = property(lambda self: self._entries["stage"])
    _pipelines = property(lambda self: self._entries["pipeline"])
    _unescape = property(lambda self: self._entries["unescape_rule"])
    _namespaces = property(lambda self: self._entries["namespace"])
    _restrictions = property(lambda self: self._entries["restriction"])

    def _kind(self, kind: str) -> RegistryKind:
        found = self._kinds.get(kind)
        if found is None:
            found = discover_registry_kinds().get(kind)
            if found is None:
                raise AttributeError(
                    f"unknown registry kind {kind!r} (known: {', '.join(self.registry_kinds())}; "
                    f"kinds come from plugins — the language kinds construct, caster, "
                    f"template_prefix, text_function from CorePlugin — from the "
                    f"{ENTRY_POINT_GROUP!r} entry point or EngineBuilder.define)")
            self.define(found)
        return found

    def define(self, kind: RegistryKind) -> "EngineBuilder":
        """Add a registry kind to this builder: ``add_<name>`` / ``remove_<name>``
        become available.  Kinds declared by installed packages (entry points)
        are defined automatically on first use."""
        if not isinstance(kind, RegistryKind):
            raise TypeError(f"not a RegistryKind: {kind!r}")
        other = self._kinds.get(kind.name)
        if other is not None and other is not kind:
            raise ValueError(f"registry kind {kind.name!r} is already defined")
        self._kinds[kind.name] = kind
        self._entries.setdefault(kind.name, {})
        return self

    def registry_kinds(self) -> dict[str, str]:
        """Every kind available to this builder (defined or installed), with its doc."""
        kinds = {**discover_registry_kinds(), **self._kinds}
        return {name: k.doc for name, k in kinds.items()}

    def add(self, kind: str, *args: Any, **kwargs: Any) -> "EngineBuilder":
        """Generic form of ``add_<kind>(…)``.  A later registration under the
        same key replaces the earlier one."""
        k = self._kind(kind)
        key, entry = k.add(self, *args, **kwargs)
        self._entries[kind][key] = entry
        return self

    def remove(self, kind: str, *keys: Any) -> "EngineBuilder":
        """Generic form of ``remove_<kind>(…)``: drop registrations of *kind*.
        Removing something that is not registered is an error (typo guard)."""
        k = self._kind(kind)
        entries = self._entries[kind]
        for key in keys:
            if key not in entries:
                raise KeyError(f"remove_{k.name}: {key!r} is not registered "
                               f"(registered: {', '.join(map(repr, entries)) or 'nothing'})")
        for key in keys:
            del entries[key]
        return self

    def limit_groups(self) -> tuple:
        """Every limit group this builder knows: ``run`` (the engine's own),
        groups declared by installed packages (entry points) and groups added
        with :meth:`add_limit_group` (by plugins in ``install``)."""
        groups = {g.name: g for g in (RUN_LIMITS, *discover_limit_groups())}
        for name, group in self._entries["limit_group"].items():
            # a plugin may declare its group both as an entry point and in install
            if name in groups and groups[name] != group:
                raise ValueError(f"limit group {name!r} is declared twice, differently")
            groups[name] = group
        return tuple(groups.values())

    def entries(self, kind: str) -> dict:
        """The registrations of *kind* so far (a copy): ``{key: entry}``."""
        self._kind(kind)
        return dict(self._entries[kind])

    def registered(self, kind: Optional[str] = None) -> Any:
        """Keys registered so far: for one *kind* (a tuple), or for every kind
        (a dict ``kind -> tuple``)."""
        if kind is not None:
            self._kind(kind)
            return tuple(self._entries[kind])
        return {k: tuple(v) for k, v in self._entries.items()}

    def __getattr__(self, attr: str) -> Any:
        # add_<kind> / remove_<kind> for every kind, including installed ones
        if not attr.startswith("_"):
            for prefix, method in (("add_", "add"), ("remove_", "remove")):
                if attr.startswith(prefix):
                    kind = attr[len(prefix):]
                    k = self._kind(kind)
                    fn = _KindMethod(self, kind, k, method)
                    self.__dict__[attr] = fn    # found directly next time (copy() drops it)
                    return fn
        raise AttributeError(f"{type(self).__name__!r} object has no attribute {attr!r}")

    def copy(self) -> "EngineBuilder":
        """An independent builder with the same registrations, settings,
        plugins and hooks: changes to the copy do not affect this one."""
        new = copy.copy(self)
        for attr in [a for a, v in vars(new).items() if isinstance(v, _KindMethod)]:
            del new.__dict__[attr]      # bound to this builder
        new._kinds = dict(self._kinds)
        new._entries = {k: dict(v) for k, v in self._entries.items()}
        new._hooks = list(self._hooks)
        new._plugins = list(self._plugins)
        new._roles = dict(self._roles)
        return new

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
        return self.add("op", name, handler, factory=factory, matcher=matcher,
                        priority=priority)

    def add_stage(self, name: str, processor: Any = None, *, factory: Optional[Factory] = None,
                  matcher: Optional[StageMatcher] = None, priority: int = 0) -> "EngineBuilder":
        """Register a main-pipeline stage (spec rewriting before execution)."""
        return self.add("stage", name, processor, factory=factory, matcher=matcher,
                        priority=priority)

    def add_value_handler(self, name: str, handler: Any = None, *,
                          factory: Optional[Factory] = None,
                          matcher: Optional[ActionMatcher] = None,
                          matcher_factory: Optional[Callable[[BuildContext], ActionMatcher]] = None,
                          priority: int = 0) -> "EngineBuilder":
        """Register a handler of the value pipeline: how a value is evaluated.

        The highest-priority handler whose matcher accepts a value handles it.
        Give the matcher itself, or ``matcher_factory=lambda bctx: …`` when it
        depends on other registrations (the core's ``$``-construct handler
        matches the keys of the registered constructs).
        """
        return self.add("value_handler", name, handler, factory=factory, matcher=matcher,
                        matcher_factory=matcher_factory, priority=priority)

    def add_component(self, name: str, component: Any = None, *,
                      factory: Optional[Factory] = None) -> "EngineBuilder":
        """Replace an engine component: ``"resolver"`` (reads and writes
        pointers) or ``"processor"`` (normalizes them).  Defaults:
        :class:`~j_perm.resolvers.pointer.PointerResolver` and
        :class:`~j_perm.processors.pointer_processor.PointerProcessor`."""
        return self.add("component", name, component, factory=factory)

    def add_pipeline(self, name: str, pipeline: Optional[Pipeline] = None, *,
                     factory: Optional[Factory] = None) -> "EngineBuilder":
        """Register a named pipeline (see ``Engine.run_pipeline``)."""
        return self.add("pipeline", name, pipeline, factory=factory)

    def add_unescape_rule(self, name: str, fn: Callable[[Any], Any],
                          priority: int = 0) -> "EngineBuilder":
        """Register a post-stabilisation unescape rule."""
        return self.add("unescape_rule", name, fn, priority=priority)

    def add_restriction(self, restriction: Any) -> "EngineBuilder":
        """Register a sandbox restriction type (a
        :class:`~j_perm.sandbox.Restriction`; its ``kind`` is the key used in
        sandbox specs).  Report subjects of that kind with ``engine.guard``."""
        return self.add("restriction", restriction)

    def has_restriction(self, kind: str) -> bool:
        """Whether a restriction type *kind* is registered (so far)."""
        return kind in self._restrictions

    def add_restriction_group(self, kind: str, group: str,
                              members: Any) -> "EngineBuilder":
        """Name a set of subjects of *kind* (``ops``: ``loops`` → ``foreach``,
        ``while``) so sandboxes can allow / deny them together.  Members may
        be ``fnmatch`` patterns.  Adding to an existing group extends it."""
        return self.add("restriction_group", kind, group, members)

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
        return self.add("namespace", name, *aliases, writable=writable, scope=scope,
                        initial=initial, copy_in=copy_in, prepare=prepare, read=read,
                        write=write, replace=replace)

    def namespace_roles(self, *, default_read: Optional[str] = None,
                        default_write: Optional[str] = None, input: Optional[str] = None,
                        result: Optional[str] = None) -> "EngineBuilder":
        """Choose which namespace plays which part (a name or an alias):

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

    def on_build(self, hook: Callable[[Engine, BuildContext], None]) -> "EngineBuilder":
        """Call ``hook(engine, bctx)`` after the engine is assembled."""
        self._hooks.append(hook)
        return self

    # -- build --------------------------------------------------------------

    def build(self) -> Engine:
        """Assemble a synchronous engine."""
        return self._build(is_async=False)

    def build_async(self) -> Engine:
        """Assemble the async twin; drive it with ``engine.apply_async`` & co."""
        return self._build(is_async=True)

    def _build(self, *, is_async: bool) -> Engine:
        from .processors.pointer_processor import PointerProcessor
        from .resolvers.pointer import PointerResolver

        bctx = BuildContext(is_async=is_async, limits=self.limits.bind(self.limit_groups()),
                            registrations={k: dict(v) for k, v in self._entries.items()})

        value_reg = ActionTypeRegistry()
        for name, reg in self._entries["value_handler"].items():
            matcher = reg.extra["matcher"] or reg.extra["matcher_factory"](bctx)
            value_reg.register(ActionNode(name=name, priority=reg.extra["priority"],
                                          matcher=matcher, handler=reg.make(bctx)))

        main_reg = ActionTypeRegistry()
        for name, reg in self._ops.items():
            main_reg.register(ActionNode(
                name=name, priority=reg.extra["priority"],
                matcher=reg.extra["matcher"] or OpMatcher(name), handler=reg.make(bctx)))
        stages = StageRegistry()
        main = Pipeline(stages=stages, registry=main_reg, track_execution=True,
                        guard_kind="ops")

        components = self._entries["component"]
        lim = bctx.limits
        engine = Engine(
            resolver=(components["resolver"].make(bctx) if "resolver" in components
                      else PointerResolver()),
            processor=(components["processor"].make(bctx) if "processor" in components
                       else PointerProcessor()),
            main_pipeline=main,
            value_pipeline=Pipeline(registry=value_reg, count_operations=False, builds="value"),
            value_max_depth=lim.run.value_max_depth,
            unescape_rules=list(self._unescape.values()),
            max_operations=lim.run.max_operations,
            timeout=lim.run.timeout,
            max_function_recursion_depth=lim.run.max_function_recursion_depth,
            trace_logging=self.trace_logging,
            trace_repr_max=self.trace_repr_max,
            literal_data=self.data == "literal",
            namespaces=self._namespace_table(),
            restrictions=self._restriction_table(),
        )
        for name, reg in self._stages.items():
            stages.register(StageNode(name=name, priority=reg.extra["priority"],
                                      matcher=reg.extra["matcher"], processor=reg.make(bctx)))
        for name, reg in self._pipelines.items():
            engine.register_pipeline(name, reg.make(bctx))
        for name, kind in self._kinds.items():   # kinds defined by plugins
            if kind.apply is not None:
                kind.apply(engine, bctx, dict(self._entries[name]))
        for hook in self._hooks:
            hook(engine, bctx)
        return engine

    def _namespace_table(self) -> Any:
        from .namespaces import NamespaceTable
        # a namespace name must not read as another ``word:`` (a caster
        # ``${int:/x}``, a template prefix): kinds declare those words
        reserved: set = set()
        for name, kind in self._kinds.items():
            if kind.claims is not None:
                reserved.update(kind.claims(self._entries[name]))
        return NamespaceTable(
            list(self._namespaces.values()),
            roles=self._roles, reserved=reserved)

    def _restriction_table(self) -> dict:
        from .sandbox import NameRestriction
        table = dict(self._restrictions)
        for (kind, group), members in self._entries["restriction_group"].items():
            restriction = table.get(kind)
            if not isinstance(restriction, NameRestriction):
                raise ValueError(f"restriction group {group!r}: no name-based "
                                 f"restriction {kind!r} is registered")
            restriction.add_group(group, members)
        return table


# ─────────────────────────────────────────────────────────────────────────────
# Shortcuts
# ─────────────────────────────────────────────────────────────────────────────

def build_default_engine(**kwargs: Any) -> Engine:
    """``EngineBuilder(**kwargs).build()`` — the core language, sync."""
    return EngineBuilder(**kwargs).build()


def build_default_async_engine(**kwargs: Any) -> Engine:
    """``EngineBuilder(**kwargs).build_async()`` — the core language, async."""
    return EngineBuilder(**kwargs).build_async()
