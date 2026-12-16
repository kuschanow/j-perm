"""Sandboxes — restrict what a region of a script may do.

The engine knows nothing about "operations", "constructs" or "functions" as
such.  Every place that dispatches something reports it with
``engine.guard(ctx, kind, subject)``; a **restriction type** registered under
that *kind* decides whether a sandbox rule permits the subject.

Built-in kinds (registered by :class:`~j_perm.builder.CorePlugin`):

========== ================================ =========================
kind       subject                          reported by
========== ================================ =========================
read       ``(namespace, path)``            pointer reads
write      ``(namespace, path)``            pointer writes / deletes
ops        step handler name (``foreach``)  the main pipeline
constructs ``$``-key (``$regex_match``)     construct dispatch
functions  function name                    ``$func`` calls
templates  template prefix (``?``)          ``${<prefix> …}`` plugins
========== ================================ =========================

Plugins add their own kinds with ``EngineBuilder.add_restriction`` and report
them with ``engine.guard``; a pipeline reports its steps under
``Pipeline(guard_kind=…)``.

A sandbox is a mapping ``kind → rule``; a rule is ``{"allow": [...]}`` (only
these) or ``{"deny": [...]}`` (all but these)::

    {"$sandbox": {"read":  {"deny": ["secrets:", "/internal"]},
                  "ops":   {"deny": ["loops"]},
                  "functions": {"allow": ["fmt_*"]}},
     "do": [...]}

Sandboxes nest: every enclosing sandbox applies too, so an inner one can only
narrow what is allowed.  Calls run with the caller's sandbox.  The host can
impose an outermost sandbox with ``engine.apply(..., policy={...})``.
"""
from __future__ import annotations

import fnmatch
from abc import ABC, abstractmethod
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Callable, Iterable, Optional

from .errors import AccessDeniedError

if TYPE_CHECKING:  # pragma: no cover
    from .core import Engine, ExecutionContext

#: metadata key: tuple of the active (compiled) policies, outermost first.
POLICIES_KEY = "_policies"

#: ``subject -> bool``
Permit = Callable[[Any], bool]


class Restriction(ABC):
    """A restriction type: how rules of one *kind* match its subjects."""

    #: the kind this type handles (``"ops"``, ``"read"`` …).
    kind: str = ""

    @abstractmethod
    def compile(self, rule: Any, engine: "Engine", ctx: "ExecutionContext") -> Permit:
        """Turn a rule (from a sandbox spec) into ``permits(subject)``."""

    def describe(self, subject: Any) -> str:
        """Subject as shown in an :class:`AccessDeniedError`."""
        return repr(subject)


def _rule_parts(kind: str, rule: Any) -> tuple:
    """``{"allow": [...]}`` / ``{"deny": [...]}`` → ``(allow?, entries)``."""
    if not isinstance(rule, Mapping) or len(rule) != 1 or next(iter(rule)) not in ("allow", "deny"):
        raise ValueError(f"sandbox rule for {kind!r} must be {{'allow': [...]}} or "
                         f"{{'deny': [...]}}, got {rule!r}")
    mode, entries = next(iter(rule.items()))
    if isinstance(entries, str):
        entries = [entries]
    if not isinstance(entries, (list, tuple)) or not all(isinstance(e, str) for e in entries):
        raise ValueError(f"sandbox rule for {kind!r}: {mode} needs a list of strings")
    return mode == "allow", list(entries)


class NameRestriction(Restriction):
    """Subjects are names; rule entries are names, ``fnmatch`` patterns
    (``$regex_*``) or group names (``loops``)."""

    def __init__(self, kind: str, groups: Optional[Mapping[str, Iterable[str]]] = None) -> None:
        self.kind = kind
        self.groups: dict[str, frozenset] = {
            k: frozenset(v) for k, v in (groups or {}).items()}

    def add_group(self, name: str, members: Iterable[str]) -> None:
        self.groups[name] = self.groups.get(name, frozenset()) | frozenset(members)

    def compile(self, rule: Any, engine: "Engine", ctx: "ExecutionContext") -> Permit:
        allow, entries = _rule_parts(self.kind, rule)
        patterns: list[str] = []
        for e in entries:
            patterns.extend(sorted(self.groups[e]) if e in self.groups else [e])

        def hit(name: Any) -> bool:
            return isinstance(name, str) and any(fnmatch.fnmatchcase(name, p) for p in patterns)

        return (lambda name: hit(name)) if allow else (lambda name: not hit(name))


def _segments(path: str) -> tuple:
    """``/a/b/../c[1:2]`` → ``("a", "c")`` (``..`` applied, slice dropped)."""
    out: list[str] = []
    for seg in path.strip("/").split("/") if path not in ("", "/", ".") else []:
        if seg == "..":
            if out:
                out.pop()
            continue
        out.append(seg)
    if out and out[-1].endswith("]") and "[" in out[-1]:
        out[-1] = out[-1][:out[-1].index("[")]
        if not out[-1]:
            out.pop()
    return tuple(out)


class PathRestriction(Restriction):
    """Subjects are ``(namespace, path)``; entries are pointers.

    ``secrets:`` / ``secrets:/`` is a whole namespace, ``/internal`` a subtree
    of the default namespace (``source`` for ``read``, ``dest`` for
    ``write``).  ``deny`` also blocks reading a *parent* of a denied path
    (``/`` would include ``/internal``); ``allow`` permits only the listed
    subtrees.
    """

    def __init__(self, kind: str, *, write: bool = False) -> None:
        self.kind = kind
        self._write = write

    def _entry(self, entry: str, engine: "Engine", ctx: "ExecutionContext") -> tuple:
        from .namespaces import PREFIX_RE
        m = PREFIX_RE.match(entry)
        if m and m.end() == len(entry):          # bare "secrets:"
            entry += "/"
        if m:
            ns = engine.namespaces.lookup(m.group(1), ctx)
            name = ns.name if ns is not None else m.group(1)
            return name, _segments(entry[m.end():])
        ns, path = engine.namespaces.split(entry, ctx, write=self._write)
        return ns.name, _segments(path)

    def compile(self, rule: Any, engine: "Engine", ctx: "ExecutionContext") -> Permit:
        allow, entries = _rule_parts(self.kind, rule)
        compiled = [self._entry(e, engine, ctx) for e in entries]

        def under(a: tuple, b: tuple) -> bool:   # a inside (or equal to) b
            return a[:len(b)] == b

        def permits(subject: Any) -> bool:
            ns, path = subject
            segs = _segments(path)
            same = [p for n, p in compiled if n == ns.name]
            if allow:
                return any(under(segs, p) for p in same)
            return not any(under(segs, p) or under(p, segs) for p in same)

        return permits

    def describe(self, subject: Any) -> str:
        ns, path = subject
        return f"{ns.name}:{path}"


class Policy:
    """A compiled sandbox: ``kind → permits``."""

    __slots__ = ("_rules",)

    def __init__(self, rules: Mapping[str, Permit]) -> None:
        self._rules = dict(rules)

    def check(self, engine: "Engine", kind: str, subject: Any) -> None:
        permits = self._rules.get(kind)
        if permits is not None and not permits(subject):
            restriction = engine.restrictions[kind]
            raise AccessDeniedError(kind, restriction.describe(subject))


def compile_policy(spec: Any, engine: "Engine", ctx: "ExecutionContext") -> Policy:
    """Validate and compile a sandbox spec (``{kind: rule, …}``)."""
    if not isinstance(spec, Mapping):
        raise ValueError(f"a sandbox must be a mapping of kind → rule, got {spec!r}")
    rules: dict[str, Permit] = {}
    for kind, rule in spec.items():
        restriction = engine.restrictions.get(kind)
        if restriction is None:
            known = ", ".join(sorted(engine.restrictions)) or "none"
            raise ValueError(f"unknown sandbox restriction {kind!r} (known: {known})")
        rules[kind] = restriction.compile(rule, engine, ctx)
    return Policy(rules)


def push_policy(ctx: "ExecutionContext", policy: Policy) -> Callable[[], None]:
    """Activate *policy* (on top of the active ones); returns the undo."""
    from .handlers.scope import set_flag
    return set_flag(ctx, POLICIES_KEY, ctx.metadata.get(POLICIES_KEY, ()) + (policy,))
