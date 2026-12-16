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
from typing import Any, Callable, Iterable, Mapping, Optional, Protocol, Union, runtime_checkable

from .casters import BUILTIN_CASTERS
from .limits import CORE_LIMIT_GROUPS, LimitGroup, Limits, discover_limit_groups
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
    "CorePlugin",
    "build_default_engine",
    "build_default_async_engine",
]


# ─────────────────────────────────────────────────────────────────────────────
# Limits
# ─────────────────────────────────────────────────────────────────────────────

# ─────────────────────────────────────────────────────────────────────────────
# Build context & plugin protocol
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class BuildContext:
    """What a component factory sees while an engine is being built."""

    is_async: bool
    limits: Limits
    casters: Mapping[str, Callable[[Any], Any]]
    text_functions: Any = None
    """The engine's table of text-syntax functions (:class:`~j_perm.text.TextFunctions`):
    the registered ones plus one per caster."""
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
# Core registry kinds
# ─────────────────────────────────────────────────────────────────────────────

def _add_op(b: Any, name: str, handler: Any = None, *, factory: Optional[Factory] = None,
            matcher: Optional[ActionMatcher] = None, priority: int = 10) -> tuple:
    reg = _reg(handler, factory, f"add_op({name!r})")
    reg.extra = {"matcher": matcher, "priority": priority}
    return name, reg


def _add_construct(b: Any, key: str, fn: Any = None, *,
                   factory: Optional[Factory] = None) -> tuple:
    if not key.startswith("$"):
        raise ValueError(f"construct keys start with '$', got {key!r}")
    return key, _reg(fn, factory, f"add_construct({key!r})")


def _add_text_function(b: Any, fn: Any, /, **kw: Any) -> tuple:
    from .text.functions import TextFunction
    if isinstance(fn, str):
        fn = TextFunction(fn, **kw)
    elif kw:
        raise TypeError("add_text_function(TextFunction) takes no keyword arguments")
    if not isinstance(fn, TextFunction):
        raise TypeError(f"add_text_function: expected a TextFunction or a name, "
                        f"got {type(fn).__name__}")
    return fn.name, fn


def _add_limit_group(b: Any, group: LimitGroup) -> tuple:
    if not isinstance(group, LimitGroup):
        raise TypeError(f"add_limit_group: expected a LimitGroup, got {type(group).__name__}")
    if group.name in {g.name for g in CORE_LIMIT_GROUPS}:
        raise ValueError(f"limit group name {group.name!r} is reserved")
    return group.name, group


def _add_caster(b: Any, name: str, fn: Callable[[Any], Any]) -> tuple:
    if not callable(fn):
        raise TypeError(f"add_caster({name!r}): the caster must be callable")
    return name, fn


class TemplatePrefix:
    """A registered ``${<prefix>…}`` language: its resolver and the quote
    characters its literals use (the placeholder scanner skips braces inside
    them)."""

    __slots__ = ("resolver", "quotes")

    def __init__(self, resolver: Callable[[str, Any], Any], quotes: str) -> None:
        self.resolver = resolver
        self.quotes = quotes

    def __call__(self, body: str, ctx: Any) -> Any:
        return self.resolver(body, ctx)

    def __repr__(self) -> str:
        return f"TemplatePrefix({self.resolver!r}, quotes={self.quotes!r})"


def _add_prefix(b: Any, prefix: str, resolver: Callable[[str, Any], Any], *,
                quotes: Optional[str] = None) -> tuple:
    from .handlers.template import DEFAULT_PREFIX_QUOTES
    if not prefix or prefix[0] in "/=@&!_" or prefix in b._casters:
        raise ValueError(f"template prefix {prefix!r} clashes with built-in syntax")
    if quotes is not None and ("{" in quotes or "}" in quotes):
        raise ValueError("template prefix quotes cannot include braces")
    return prefix, TemplatePrefix(resolver, DEFAULT_PREFIX_QUOTES if quotes is None else quotes)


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
    RegistryKind("construct", _add_construct, doc="$-constructs of the value pipeline"),
    RegistryKind("caster", _add_caster, doc="casters for ${type:…} and $cast"),
    RegistryKind("limit_group", _add_limit_group,
                 key=lambda group: group if isinstance(group, str) else group.name,
                 doc="groups of resource limits (Limits(<group>={...}))"),
    RegistryKind("template_prefix", _add_prefix, doc="${<prefix>…} template languages"),
    RegistryKind("text_function", _add_text_function,
                 key=lambda fn: fn if isinstance(fn, str) else fn.name,
                 doc="name(...) functions of the text syntax"),
    RegistryKind("stage", _add_stage, doc="spec-rewriting stages (text syntax, shorthands)"),
    RegistryKind("pipeline", _add_pipeline, doc="named pipelines"),
    RegistryKind("unescape_rule", _add_unescape, doc="post-evaluation unescape rules"),
    RegistryKind("namespace", _add_namespace, doc="pointer namespaces (name:/path)"),
    RegistryKind("restriction", _add_restriction, doc="sandbox restriction kinds"),
    RegistryKind("restriction_group", _add_group, key=lambda kind, group: (kind, group),
                 doc="named groups of sandbox subjects, keyed (kind, group)"),
)}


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
        constructs:   which ``$``-constructs the core installs: ``None`` — all
                      built-ins; a list of group / construct names or patterns
                      (``["refs", "logic", "$str_*"]``, groups in
                      :mod:`j_perm.construct_groups`) — those built-ins; a
                      mapping ``{"$name": fn}`` — exactly these handlers.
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
            constructs: Union[None, Iterable[str], Mapping[str, Callable[..., Any]]] = None,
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
        self._kinds: dict[str, RegistryKind] = dict(_CORE_KINDS)
        self._entries: dict[str, dict[Any, Any]] = {k: {} for k in self._kinds}
        self._hooks: list[Callable[[Engine, BuildContext], None]] = []
        self._plugins: list[Any] = []
        self._roles: dict[str, str] = {}
        for name, fn in (casters if casters is not None else BUILTIN_CASTERS).items():
            self.add_caster(name, fn)
        from .namespaces import BUILTIN_NAMESPACES
        for ns in BUILTIN_NAMESPACES:   # registered like any other namespace
            self.add_namespace(ns)
        if text_syntax:                 # a stage like any other: remove_stage("parse_text")
            from .text.stage import ParseTextStage, TextStageMatcher
            self.add_stage("parse_text", factory=lambda bctx: ParseTextStage(bctx.text_functions),
                           matcher=TextStageMatcher(), priority=1000)
        if core:
            self.use(CorePlugin(constructs=constructs))

    # -- registries ---------------------------------------------------------

    # core storage, by kind (read-only views for the build code)
    _ops = property(lambda self: self._entries["op"])
    _constructs = property(lambda self: self._entries["construct"])
    _casters = property(lambda self: self._entries["caster"])
    _prefixes = property(lambda self: self._entries["template_prefix"])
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
                    f"packages add kinds through the {ENTRY_POINT_GROUP!r} entry point "
                    f"or EngineBuilder.define)")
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
        """Every limit group this builder knows: the core ``run`` / ``ops``,
        groups declared by installed packages (entry points) and groups added
        with :meth:`add_limit_group` (by plugins in ``install``)."""
        groups = {g.name: g for g in (*CORE_LIMIT_GROUPS, *discover_limit_groups())}
        for name, group in self._entries["limit_group"].items():
            # a plugin may declare its group both as an entry point and in install
            if name in groups and groups[name] != group:
                raise ValueError(f"limit group {name!r} is declared twice, differently")
            groups[name] = group
        return tuple(groups.values())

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
                    try:
                        k = self._kind(kind)
                    except AttributeError:
                        break
                    if method == "add":
                        return lambda *a, **kw: self.add(kind, *a, **kw)
                    return lambda *a: self.remove(kind, k.key_of(a))
        raise AttributeError(f"{type(self).__name__!r} object has no attribute {attr!r}")

    def copy(self) -> "EngineBuilder":
        """An independent builder with the same registrations, settings,
        plugins and hooks: changes to the copy do not affect this one."""
        new = copy.copy(self)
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

    def add_construct(self, key: str, fn: Any = None, *,
                      factory: Optional[Factory] = None) -> "EngineBuilder":
        """Register a ``$``-construct: ``fn(node, ctx) -> value`` (async on an
        async engine — use ``factory=`` to supply the right one per mode)."""
        return self.add("construct", key, fn, factory=factory)

    def add_caster(self, name: str, fn: Callable[[Any], Any]) -> "EngineBuilder":
        """Register a type caster usable as ``${name:…}`` and ``$cast``."""
        return self.add("caster", name, fn)

    def add_text_function(self, fn: Any, /, **kw: Any) -> "EngineBuilder":
        """Register a ``name(...)`` function of the text syntax: a
        :class:`~j_perm.text.TextFunction`, or its name and fields
        (``add_text_function("repeat", construct="$repeat", short=True)``).
        A registered name wins over a user function of the same name."""
        return self.add("text_function", fn, **kw)

    def text_functions(self) -> Any:
        """The table of text functions an engine built now would have: one
        ``name(x)`` per caster, then the registered functions (which win)."""
        from .text.functions import TextFunctions, caster_function
        return TextFunctions([*(caster_function(n) for n in self._casters if n.isidentifier()),
                              *self._entries["text_function"].values()])

    def add_template_prefix(self, prefix: str, resolver: Callable[[str, Any], Any], *,
                            quotes: Optional[str] = None) -> "EngineBuilder":
        """Register a ``${<prefix>…}`` template language: ``resolver(body, ctx)``.

        *quotes* are the characters that open and close the language's quoted
        literals (default ``"'`` plus backtick); braces inside them do not end
        the placeholder.  Pass ``""`` for a language without quotes.
        """
        return self.add("template_prefix", prefix, resolver, quotes=quotes)

    def add_stage(self, name: str, processor: Any = None, *, factory: Optional[Factory] = None,
                  matcher: Optional[StageMatcher] = None, priority: int = 0) -> "EngineBuilder":
        """Register a main-pipeline stage (spec rewriting before execution)."""
        return self.add("stage", name, processor, factory=factory, matcher=matcher,
                        priority=priority)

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

    # -- introspection --------------------------------------------------------

    @property
    def ops(self) -> tuple:
        return tuple(self._ops)

    @property
    def constructs(self) -> tuple:
        return tuple(self._constructs)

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

        bctx = BuildContext(is_async=is_async, limits=self.limits.bind(self.limit_groups()),
                            casters=dict(self._casters), text_functions=self.text_functions())

        # -- value pipeline: constructs, templates, containers, scalars ------
        specials = {k: r.make(bctx) for k, r in self._constructs.items()}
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
                                      text_functions=bctx.text_functions,
                                      max_result_length=bctx.limits.ops.template_max_result)))
        container = AsyncRecursiveDescentHandler() if is_async else RecursiveDescentHandler()
        value_reg.register(ActionNode(name="container", priority=5,
                                      matcher=ContainerMatcher(keys), handler=container))
        value_reg.register(ActionNode(name="identity", priority=-999,
                                      matcher=AlwaysMatcher(), handler=IdentityHandler()))

        # -- main pipeline: shorthand stages + operations --------------------
        main_reg = ActionTypeRegistry()
        for name, reg in self._ops.items():
            main_reg.register(ActionNode(
                name=name, priority=reg.extra["priority"],
                matcher=reg.extra["matcher"] or OpMatcher(name), handler=reg.make(bctx)))
        stages = StageRegistry()
        main = Pipeline(stages=stages, registry=main_reg, track_execution=True,
                        guard_kind="ops")

        lim = bctx.limits
        engine = Engine(
            resolver=PointerResolver(max_list_items=lim.ops.list_max_items),
            processor=PointerProcessor(),
            main_pipeline=main,
            value_pipeline=Pipeline(registry=value_reg, count_operations=False, builds="value"),
            value_max_depth=lim.run.value_max_depth,
            unescape_rules=list(self._unescape.values()),
            max_operations=lim.run.max_operations,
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
        # inert values (no "$") skip the value pipeline — only valid while it
        # is the standard one; a hook changing it switches the fast path off
        from .handlers.template import template_unescape
        if all(r.unescape is template_unescape for r in self._unescape.values()):
            engine.enable_value_fast_path()
        for name, kind in self._kinds.items():   # kinds defined by plugins
            if kind.apply is not None:
                kind.apply(engine, bctx, dict(self._entries[name]))
        for hook in self._hooks:
            hook(engine, bctx)
        return engine


    def _namespace_table(self) -> Any:
        from .namespaces import NamespaceTable
        # a namespace name must not read as a caster (${int:/x}) or template prefix
        reserved = set(self._casters) | set(self._prefixes)
        # ...and a template prefix must not start one: the prefix ``sr`` would
        # capture ``${src:/x}``
        words = {n for ns in self._namespaces.values() for n in (ns.name, *ns.aliases)}
        words |= set(self._casters)
        for prefix in self._prefixes:
            shadowed = sorted(w for w in words if w != prefix and w.startswith(prefix))
            if shadowed:
                raise ValueError(f"template prefix {prefix!r} would capture "
                                 f"${{{shadowed[0]}:…}} (names starting with it: "
                                 f"{', '.join(shadowed)})")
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
# The core language as a plugin
# ─────────────────────────────────────────────────────────────────────────────

def _mode(bctx: BuildContext, sync: Any, async_: Any) -> Any:
    return async_ if bctx.is_async else sync


class CorePlugin:
    """All built-in operations and ``$``-constructs (installed by default).

    Args:
        constructs: ``None`` (all built-ins), names / groups / patterns
            selecting built-ins, or a ``{"$name": fn}`` mapping installed as
            is.  ``$func``, ``$literal`` and ``$sandbox`` are always added.
    """

    name = "core"

    def __init__(self, constructs: Union[None, Iterable[str],
                                         Mapping[str, Callable[..., Any]]] = None) -> None:
        self._constructs = constructs

    def install(self, b: EngineBuilder) -> None:
        from .text.functions import CORE_TEXT_FUNCTIONS
        for fn in CORE_TEXT_FUNCTIONS:
            b.add_text_function(fn)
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
            max_items=bctx.limits.ops.max_foreach_items))
        b.add_op("while", factory=lambda bctx: _mode(bctx, o.WhileHandler, oa.AsyncWhileHandler)(
            max_iterations=bctx.limits.ops.max_loop_iterations))
        b.add_op("if", factory=simple(o.IfHandler, oa.AsyncIfHandler))
        b.add_op("exec", factory=simple(o.ExecHandler, oa.AsyncExecHandler))
        b.add_op("update", factory=simple(o.UpdateHandler, oa.AsyncUpdateHandler))
        b.add_op("distinct", factory=simple(o.DistinctHandler, oa.AsyncDistinctHandler))
        b.add_op("assert", factory=simple(o.AssertHandler, oa.AsyncAssertHandler))
        b.add_op("try", factory=simple(o.TryHandler, oa.AsyncTryHandler))
        b.add_op("deserialize", factory=lambda bctx: _mode(
            bctx, o.DeserializeHandler, oa.AsyncDeserializeHandler)(
            set_handler=set_handler(bctx), max_nodes=bctx.limits.ops.deserialize_max_nodes))
        b.add_op("serialize", factory=with_set(o.SerializeHandler, oa.AsyncSerializeHandler))
        b.add_op("encode", factory=with_set(o.EncodeHandler, oa.AsyncEncodeHandler))
        b.add_op("decode", factory=with_set(o.DecodeHandler, oa.AsyncDecodeHandler))
        b.add_op("hash", factory=with_set(o.HashHandler, oa.AsyncHashHandler))
        b.add_op("def", factory=simple(f.DefHandler, fa.AsyncDefHandler), matcher=f.DefMatcher())
        # a call as a step runs for its effects; its value is discarded
        b.add_op("func", factory=lambda bctx: (
            fa.AsyncCallStepHandler if bctx.is_async else f.CallStepHandler)(call_handler(bctx)),
            matcher=f.CallMatcher())
        from .stages import shorthands as sh
        for stage_name, matcher, processor, priority in (
                ("assert_shorthand", sh.AssertShorthandMatcher(), sh.AssertShorthandProcessor(), 100),
                ("delete_shorthand", sh.DeleteShorthandMatcher(), sh.DeleteShorthandProcessor(), 50),
                ("assign_shorthand", sh.AssignShorthandMatcher(), sh.AssignShorthandProcessor(), 0)):
            b.add_stage(stage_name, processor, matcher=matcher, priority=priority)

        b.add_op("raise", factory=simple(f.RaiseHandler, fa.AsyncRaiseHandler), matcher=f.RaiseMatcher())
        b.add_op("return", factory=simple(f.ReturnHandler, fa.AsyncReturnHandler),
                 matcher=f.ReturnMatcher())
        b.add_op("break", BreakHandler(), matcher=BreakMatcher())
        b.add_op("continue", ContinueHandler(), matcher=ContinueMatcher())
        b.add_op("exit", ExitHandler(), matcher=ExitMatcher())

        if isinstance(self._constructs, Mapping):      # exactly these handlers
            for key, fn in self._constructs.items():
                b.add_construct(key, fn)
        else:                                          # built-ins, all or selected
            from .construct_groups import select_constructs
            keys = (_builtin_construct_keys() if self._constructs is None
                    else select_constructs(self._constructs, _builtin_construct_keys()))
            for key in keys:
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
        _declare_core_op_keys(b)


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
    from .construct_groups import CONSTRUCT_GROUPS
    for group, members in CONSTRUCT_GROUPS.items():
        b.add_restriction_group("constructs", group, members)


# name → (attribute or factory name, {factory kwarg: field of Limits().ops})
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


_W = ("path", "create", "extend")           # write options shared by data ops
_SRC = ("from", "value", "default")         # where a data op reads its input
#: the keys every core operation accepts (anything else is an error)
CORE_OP_KEYS: dict[str, tuple[str, ...]] = {
    "set": ("path", "value", "create", "extend"),
    "copy": ("from", "path", "create", "extend", "ignore_missing", "default"),
    "delete": ("path", "ignore_missing"),
    "foreach": ("in", "in_value", "as", "do", "default", "skip_empty", "parallel", "concurrency"),
    "while": ("cond", "path", "equals", "exists", "do", "do_while"),
    "if": ("cond", "path", "equals", "exists", "then", "do", "else"),
    "exec": ("from", "actions", "default", "merge"),
    "update": ("from", "value", "path", "create", "deep", "default"),
    "distinct": ("path", "key"),
    "assert": ("path", "value", "equals", "return", "to_path"),
    "try": ("do", "except", "finally"),
    "serialize": _SRC + _W + ("format",),
    "deserialize": _SRC + _W + ("format",),
    "encode": _SRC + _W + ("codec", "encoding"),
    "decode": _SRC + _W + ("codec", "encoding"),
    "hash": _SRC + _W + ("algo", "encoding", "output"),
    "namespace": ("name", "value", "writable"),
    "def": ("$def", "params", "body", "context", "on_failure", "return"),
    "func": ("$func", "args"),
    "raise": ("$raise",), "return": ("$return",),
    "break": ("$break",), "continue": ("$continue",), "exit": ("$exit",),
    "$literal": ("$literal",), "$sandbox": ("$sandbox", "do"),
}


def _declare_core_op_keys(b: "EngineBuilder") -> None:
    """Make every core operation reject keys it does not know."""
    for name, keys in CORE_OP_KEYS.items():
        original = b._ops[name]
        allowed = frozenset(keys)

        def factory(bctx: BuildContext, original=original, allowed=allowed) -> Any:
            handler = original.make(bctx)
            handler.step_keys = allowed
            return handler
        b._ops[name] = _Reg(factory=factory, extra=dict(original.extra))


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
            fn = obj(**{arg: getattr(bctx.limits.ops, f) for arg, f in limit_args.items()})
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
