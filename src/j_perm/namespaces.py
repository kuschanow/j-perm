"""Namespaces — the named data areas a pointer can address.

A pointer is ``[<namespace>:]<path>``; the namespace is written by name or by
any of its aliases::

    /user/name            source (the default for reading)
    dest:/out  d:/out  @:/out
    args:/x    a:/x    &:/x     (function arguments, loop variables — read-only)
    temp:/x    t:/x    !:/x     (scratch space, not part of the result)
    src:/x     s:/x    _:/x     (source, explicitly)
    secrets:/db/password        (a namespace the host or the script defined)

Every namespace — built-in or not — is a :class:`Namespace` registered in the
same way (``EngineBuilder.add_namespace``) and has the same properties:

* ``writable`` — whether pointers into it may be written;
* ``scope`` — how long a root lives:

  ``"run"``      one root for the whole run (host and script namespaces);
  ``"context"``  the root follows the evaluation context: a context copy may
                 rebind it without affecting its parent (``source``, ``dest``,
                 ``temp``);
  ``"frame"``    a fresh root for every function call (``args``; use it for
                 function-local storage);

* ``initial`` — factory for a root that was not given (default ``{}``);
* ``prepare`` — transforms the data handed in by the host (``dest`` is
  deep-copied, ``source`` normalized; ``copy_in=True`` deep-copies);
* ``read`` / ``write`` / ``replace`` — optional hooks to compute or store the
  root elsewhere (a namespace over environment variables, a lazy loader …).

Which namespace plays which part is a **role**, not a name
(:class:`NamespaceTable`): ``default_read`` (pointers without prefix,
``source``), ``default_write`` (writes without prefix, ``dest``), ``input``
(``apply(source=…)``) and ``result`` (``apply(dest=…)`` and the returned
document).

Script namespaces: ``{"op": "namespace", "name": "cache", "value": {}}``
(text: ``namespace cache = {}``) — ``"run"`` scope, writable by default.
"""
from __future__ import annotations

import copy
import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Callable, Iterable, Optional

from .errors import NamespaceError

if TYPE_CHECKING:  # pragma: no cover
    from .core import ExecutionContext

#: ``name:`` or a one-character alias (``@:``) at the start of a pointer.
PREFIX_RE = re.compile(r"([A-Za-z_][A-Za-z0-9_]*|[@&!_]):")
_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*|[@&!_]")

#: metadata key holding the namespaces a script declared in this run.
SCRIPT_NAMESPACES_KEY = "_script_namespaces"

SCOPES = ("run", "context", "frame")


@dataclass(frozen=True)
class Namespace:
    """A named data area (see the module docs for the fields)."""

    name: str
    aliases: tuple = ()
    writable: bool = False
    scope: str = "run"
    initial: Optional[Callable[[], Any]] = field(default=None, compare=False)
    prepare: Optional[Callable[[Any], Any]] = field(default=None, compare=False)
    read: Optional[Callable[["ExecutionContext"], Any]] = field(default=None, compare=False)
    write: Optional[Callable[["ExecutionContext"], Any]] = field(default=None, compare=False)
    replace: Optional[Callable[["ExecutionContext", Any], None]] = field(default=None, compare=False)

    def __post_init__(self) -> None:
        if self.scope not in SCOPES:
            raise NamespaceError(f"namespace {self.name!r}: scope must be one of "
                                 f"{', '.join(SCOPES)}, got {self.scope!r}")

    @property
    def names(self) -> tuple:
        return (self.name, *self.aliases)

    def fresh(self) -> Any:
        """A new root (``initial()``, default ``{}``)."""
        return self.initial() if self.initial is not None else {}

    def _store(self, ctx: "ExecutionContext") -> dict:
        return ctx.shared if self.scope == "run" else ctx.frame

    def root(self, ctx: "ExecutionContext", *, for_write: bool = False) -> Any:
        """The root to read (or, with *for_write*, to modify in place)."""
        hook = (self.write or self.read) if for_write else self.read
        if hook is not None:
            return hook(ctx)
        store = self._store(ctx)
        if store.get(self.name) is None:
            store[self.name] = self.fresh()
        return store[self.name]

    def set_root(self, ctx: "ExecutionContext", value: Any) -> None:
        """Replace the whole root (a write to ``name:/``)."""
        if self.replace is not None:
            self.replace(ctx, value)
        else:
            self._store(ctx)[self.name] = value

    def load(self, ctx: "ExecutionContext", data: Any) -> None:
        """Install host *data* as the root (through ``prepare``)."""
        self.set_root(ctx, self.prepare(data) if self.prepare is not None else data)


def _normalize_source(data: Any) -> Any:
    from .core import _tuples_to_lists
    return _tuples_to_lists(data)


SOURCE = Namespace("source", ("src", "s", "_"), scope="context", prepare=_normalize_source)
DEST = Namespace("dest", ("d", "@"), writable=True, scope="context", prepare=copy.deepcopy)
ARGS = Namespace("args", ("a", "&"), scope="frame")
TEMP = Namespace("temp", ("t", "!"), writable=True, scope="context")

BUILTIN_NAMESPACES = (SOURCE, DEST, ARGS, TEMP)

#: role → namespace name used when nothing else is configured.
DEFAULT_ROLES = {"default_read": "source", "default_write": "dest",
                 "input": "source", "result": "dest"}


class NamespaceTable:
    """Name / alias → :class:`Namespace`, plus the roles.

    Args:
        namespaces: the namespaces (default: the built-ins).
        roles:      ``default_read`` / ``default_write`` / ``input`` /
                    ``result`` → namespace name (missing roles use
                    :data:`DEFAULT_ROLES`).
        reserved:   names that may not be used (casters, template prefixes).
    """

    def __init__(self, namespaces: Iterable[Namespace] = BUILTIN_NAMESPACES, *,
                 roles: Optional[dict] = None, reserved: Iterable[str] = ()) -> None:
        self._by_name: dict[str, Namespace] = {}
        self._reserved = frozenset(reserved)
        for ns in namespaces:
            self.add(ns)
        roles = {**DEFAULT_ROLES, **(roles or {})}
        unknown = set(roles) - set(DEFAULT_ROLES)
        if unknown:
            raise NamespaceError(f"unknown namespace role(s): {', '.join(sorted(unknown))}")
        for role, name in roles.items():
            ns = self._by_name.get(name)
            if ns is None:
                raise NamespaceError(f"namespace role {role!r}: no namespace {name!r}")
            if role == "default_write" and not ns.writable:
                raise NamespaceError(f"namespace role 'default_write': {name!r} is read-only")
            setattr(self, role, ns)
        self.default_read: Namespace
        self.default_write: Namespace
        self.input: Namespace
        self.result: Namespace

    def add(self, ns: Namespace) -> None:
        for n in ns.names:
            self._check_name(n)
            if n in self._by_name:
                raise NamespaceError(f"namespace name {n!r} is already taken")
        for n in ns.names:
            self._by_name[n] = ns

    def _check_name(self, n: str) -> None:
        if not isinstance(n, str) or not _NAME_RE.fullmatch(n):
            raise NamespaceError(f"invalid namespace name {n!r}")
        if n in self._reserved:
            raise NamespaceError(
                f"namespace name {n!r} clashes with a caster or template prefix")

    @property
    def namespaces(self) -> tuple:
        """Every registered namespace (once each)."""
        return tuple(dict.fromkeys(self._by_name.values()))

    def visible(self, ctx: "ExecutionContext") -> tuple:
        """Canonical names of every namespace usable in *ctx* (host + script)."""
        script = ctx.metadata.get(SCRIPT_NAMESPACES_KEY, {})
        return tuple(dict.fromkeys([*(ns.name for ns in self.namespaces), *script]))

    def lookup(self, name: str, ctx: Optional["ExecutionContext"] = None) -> Optional[Namespace]:
        ns = self._by_name.get(name)
        if ns is None and ctx is not None:
            ns = ctx.metadata.get(SCRIPT_NAMESPACES_KEY, {}).get(name)
        return ns

    def declare(self, ctx: "ExecutionContext", name: str, value: Any, *,
                writable: bool = True) -> Namespace:
        """Create a script namespace *name* (``"run"`` scope) for this run."""
        self._check_name(name)
        if self.lookup(name, ctx) is not None:
            raise NamespaceError(f"namespace {name!r} already exists")
        ns = Namespace(name, writable=writable)
        ctx.metadata.setdefault(SCRIPT_NAMESPACES_KEY, {})[name] = ns
        ns.set_root(ctx, value)
        return ns

    def split(self, pointer: str, ctx: "ExecutionContext", *,
              write: bool = False) -> tuple:
        """``pointer`` → ``(namespace, path)``.

        A prefix must name a known namespace (else :class:`NamespaceError`).
        Without a prefix the ``default_read`` / ``default_write`` namespace is
        used and the path is passed through unchanged.
        """
        if not isinstance(pointer, str):
            raise TypeError(f"a pointer must be a string, got {type(pointer).__name__}")
        m = PREFIX_RE.match(pointer)
        if m is None:
            if write and not pointer.startswith("/") and pointer not in ("", "."):
                pointer = "/" + pointer
            return (self.default_write if write else self.default_read), pointer
        ns = self.lookup(m.group(1), ctx)
        if ns is None:
            raise NamespaceError(f"unknown namespace {m.group(1)!r} in pointer {pointer!r}")
        rest = pointer[m.end():].lstrip("/")
        return ns, "/" + rest if rest else "/"

    def is_pointer(self, value: Any, ctx: Optional["ExecutionContext"] = None) -> bool:
        """``True`` for ``/…`` or ``<known namespace>:…`` strings."""
        if not isinstance(value, str):
            return False
        if value.startswith("/"):
            return True
        m = PREFIX_RE.match(value)
        return m is not None and self.lookup(m.group(1), ctx) is not None
