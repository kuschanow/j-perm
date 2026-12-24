"""Registry kinds: the things an :class:`~j_perm.builder.EngineBuilder` collects.

Every kind ``k`` gives the builder a pair of methods, ``add_<k>(…)`` and
``remove_<k>(key, …)``, plus the generic ``add(k, …)`` / ``remove(k, …)``.
The core defines ``op``, ``construct``, ``caster``, ``template_prefix``,
``stage``, ``pipeline``, ``unescape_rule``, ``namespace``, ``restriction`` and
``restriction_group``.

A package adds its own kinds by declaring them as an entry point; they become
available on every builder as soon as the package is installed — no ``use()``
needed to get the methods::

    # pyproject.toml of the package
    [project.entry-points."j_perm.registries"]
    my_plugin = "my_plugin:REGISTRIES"      # a RegistryKind or a list of them

    # my_plugin/__init__.py
    REGISTRIES = [RegistryKind("sql_function", apply=install_sql_functions)]

    # user code
    EngineBuilder().add_sql_function("lower", ...).remove_sql_function("lower")

A kind consumes its entries when the engine is built, through its ``apply``
callback (``apply(engine, bctx, entries)``).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Iterable, Mapping, Optional

__all__ = ["RegistryKind", "ENTRY_POINT_GROUP", "discover_registry_kinds"]

ENTRY_POINT_GROUP = "j_perm.registries"


def _store_first(builder: Any, key: str, value: Any = None, **options: Any) -> tuple[str, Any]:
    """Default ``add``: ``add_<kind>(key, value)`` stores *value* (or the
    options dict when no value is given) under *key*."""
    if value is None and options:
        return key, dict(options)
    if options:
        raise TypeError(f"unexpected options {sorted(options)} with a value")
    return key, value


@dataclass(frozen=True)
class RegistryKind:
    """One kind of registration.

    Args:
        name:  the kind; the builder gets ``add_<name>`` / ``remove_<name>``.
               Must be a valid identifier.
        add:   ``add(builder, *args, **kwargs) -> (key, entry)`` — turns the
               arguments of ``add_<name>(…)`` into a stored entry (it may look
               at ``builder.registered(name)`` to merge with an existing one).
               Default: ``add_<name>(key, value)`` stores *value*.
        key:   ``key(*args) -> key`` — turns the arguments of
               ``remove_<name>(…)`` into the stored key (default: the first
               argument).  Needed when keys are composite.
        apply: ``apply(engine, bctx, entries)`` — called by ``build()`` with
               the entries left after all adds and removes.  ``None`` for kinds
               consumed in another way (by the builder, or by factories through
               ``bctx.entries(name)``).
        claims: ``claims(entries) -> names`` — words this kind uses before a
               ``:`` (casters ``${int:…}``, template prefixes): no namespace
               may take them.
        doc:   one line shown by :meth:`EngineBuilder.registry_kinds`.
    """

    name: str
    add: Callable[..., tuple[Any, Any]] = _store_first
    key: Optional[Callable[..., Any]] = None
    apply: Optional[Callable[[Any, Any, Mapping[Any, Any]], None]] = None
    doc: str = ""
    claims: Optional[Callable[[Mapping[Any, Any]], Iterable[str]]] = None

    def __post_init__(self) -> None:
        if not self.name.isidentifier():
            raise ValueError(f"registry kind name must be an identifier, got {self.name!r}")

    def key_of(self, args: tuple) -> Any:
        if self.key is not None:
            return self.key(*args)
        if len(args) != 1:
            raise TypeError(f"remove_{self.name}() takes one key per call, got {len(args)} "
                            f"arguments (use remove({self.name!r}, key1, key2, …) for several)")
        return args[0]


_DISCOVERED: Optional[dict[str, RegistryKind]] = None


def _as_kinds(obj: Any, source: str) -> Iterable[RegistryKind]:
    if callable(obj) and not isinstance(obj, RegistryKind):
        obj = obj()
    items = [obj] if isinstance(obj, RegistryKind) else list(obj)
    for item in items:
        if not isinstance(item, RegistryKind):
            raise TypeError(f"entry point {source!r} must give RegistryKind objects, "
                            f"got {item!r}")
    return items


def discover_registry_kinds(*, refresh: bool = False) -> dict[str, RegistryKind]:
    """Registry kinds declared by installed packages (entry point group
    :data:`ENTRY_POINT_GROUP`).  Loaded once per process; ``refresh=True``
    reloads (after installing a package at run time)."""
    global _DISCOVERED
    if _DISCOVERED is None or refresh:
        from importlib.metadata import entry_points
        found: dict[str, RegistryKind] = {}
        for ep in entry_points(group=ENTRY_POINT_GROUP):
            for kind in _as_kinds(ep.load(), ep.value):
                other = found.get(kind.name)
                if other is not None and other is not kind:
                    raise ValueError(f"registry kind {kind.name!r} is declared twice "
                                     f"(entry point {ep.value!r})")
                found[kind.name] = kind
        _DISCOVERED = found
    return dict(_DISCOVERED)
