"""Resource limits, in named groups that plugins can extend.

A :class:`Limits` value holds *overrides* on top of a preset (``"default"`` or
``"strict"``), grouped by owner::

    Limits()                                         # the defaults
    Limits.strict()                                  # for untrusted specs
    Limits(run={"max_operations": 50_000})           # one override
    Limits.strict().replace(ops={"regex_timeout": 0.1}, sql={"max_rows": 100})

The core declares two groups (:data:`CORE_LIMIT_GROUPS`):

* ``run`` — limits of a whole run (``max_operations``,
  ``max_function_recursion_depth``, ``value_max_depth``);
* ``ops`` — limits of individual operations and constructs (loops, regex,
  arithmetic, strings, templates, ``deserialize``, list growth).

A plugin declares its own group with a :class:`LimitGroup` —
``builder.add_limit_group(LimitGroup("sql", {"max_rows": LimitField(10_000, strict=1_000)}))``
in its ``install``, or as an entry point in the ``j_perm.limit_groups`` group so
the group is known as soon as the package is installed.

Limits are applied when the engine is **built**: every component reads its
values from ``bctx.limits.<group>.<field>`` in its factory, so a built engine
never consults the :class:`Limits` object again.  An unknown group or field is
rejected at ``build()`` (the groups a plugin declares are only known then).
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Iterable, Mapping, Optional

__all__ = [
    "LimitField",
    "LimitGroup",
    "Limits",
    "CORE_LIMIT_GROUPS",
    "LIMIT_GROUPS_ENTRY_POINT",
    "discover_limit_groups",
]

_SAME = object()


@dataclass(frozen=True)
class LimitField:
    """One limit: its value in the default preset and in the strict one.

    *strict* defaults to *default* (a limit that is not tightened for
    untrusted specs).
    """

    default: Any
    strict: Any = _SAME
    doc: str = ""

    def value(self, preset: str) -> Any:
        if preset == "strict" and self.strict is not _SAME:
            return self.strict
        return self.default


@dataclass(frozen=True)
class LimitGroup:
    """A named set of limits, declared by the core or by a plugin."""

    name: str
    fields: Mapping[str, LimitField]
    doc: str = ""

    def __post_init__(self) -> None:
        if not self.name.isidentifier() or self.name.startswith("_"):
            raise ValueError(f"limit group name must be an identifier: {self.name!r}")
        if self.name in RESERVED_GROUP_NAMES:
            raise ValueError(f"limit group name {self.name!r} is reserved "
                             f"(it is an attribute of Limits)")
        for key, f in self.fields.items():
            if not key.isidentifier() or key.startswith("_"):
                raise ValueError(f"limit field name must be an identifier: {self.name}.{key}")
            if not isinstance(f, LimitField):
                raise TypeError(f"limit field {self.name}.{key} must be a LimitField, "
                                f"got {type(f).__name__}")
        object.__setattr__(self, "fields", MappingProxyType(dict(self.fields)))


class LimitValues:
    """The resolved values of one group: ``limits.ops.regex_timeout``."""

    __slots__ = ("_group", "_values")

    def __init__(self, group: str, values: Mapping[str, Any]) -> None:
        object.__setattr__(self, "_group", group)
        object.__setattr__(self, "_values", dict(values))

    def __getattr__(self, name: str) -> Any:
        try:
            return self._values[name]
        except KeyError:
            raise AttributeError(
                f"limit group {self._group!r} has no field {name!r} "
                f"(fields: {', '.join(sorted(self._values))})") from None

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("limits are immutable: use Limits.replace(...)")

    def as_dict(self) -> dict:
        return dict(self._values)

    def __eq__(self, other: Any) -> bool:
        return (isinstance(other, LimitValues) and self._group == other._group
                and self._values == other._values)

    def __hash__(self) -> int:  # pragma: no cover - defined for completeness
        return hash((self._group, tuple(sorted(self._values.items(), key=lambda kv: kv[0]))))

    def __repr__(self) -> str:
        inner = ", ".join(f"{k}={v!r}" for k, v in self._values.items())
        return f"{self._group}({inner})"


class Limits:
    """Every resource / DoS limit of an engine: a preset plus overrides per group.

    Immutable.  :meth:`replace` returns a copy with more overrides; reading
    ``limits.<group>`` gives the resolved values of that group.
    """

    __slots__ = ("_preset", "_overrides", "_groups", "_resolved")

    def __init__(self, preset: str = "default", **overrides: Mapping[str, Any]) -> None:
        if preset not in ("default", "strict"):
            raise ValueError(f"unknown limits preset {preset!r} (use 'default' or 'strict')")
        clean: dict[str, dict[str, Any]] = {}
        for group, values in overrides.items():
            if not isinstance(values, Mapping):
                hint = _flat_hint(group)
                if hint:
                    raise TypeError(f"Limits({group}=...): {hint[2:]}")
                raise TypeError(
                    f"Limits({group}=...) takes a mapping of fields, e.g. "
                    f"Limits({group}={{'<field>': value}}); got {type(values).__name__}")
            clean[group] = dict(values)
        object.__setattr__(self, "_preset", preset)
        object.__setattr__(self, "_overrides", clean)
        object.__setattr__(self, "_groups", None)
        # resolved groups of a bound instance (its table can no longer change)
        object.__setattr__(self, "_resolved", {})

    # -- presets -----------------------------------------------------------

    @classmethod
    def default(cls) -> "Limits":
        """The defaults: generous, but every unbounded operation is capped."""
        return cls()

    @classmethod
    def strict(cls) -> "Limits":
        """Conservative limits for running specs from untrusted sources."""
        return cls("strict")

    @property
    def preset(self) -> str:
        return self._preset

    def replace(self, **overrides: Mapping[str, Any]) -> "Limits":
        """Return a copy with *overrides* (per group) merged in."""
        merged = {g: dict(v) for g, v in self._overrides.items()}
        for group, values in Limits("default", **overrides)._overrides.items():
            merged.setdefault(group, {}).update(values)
        new = Limits(self._preset, **merged)
        object.__setattr__(new, "_groups", self._groups)
        return new

    def overrides(self) -> dict:
        """The overrides, ``{group: {field: value}}``."""
        return {g: dict(v) for g, v in self._overrides.items()}

    # -- resolution --------------------------------------------------------

    def bind(self, groups: Iterable[LimitGroup]) -> "Limits":
        """Check the overrides against *groups* and return a copy that
        resolves them.  Unknown groups / fields raise ``ValueError``."""
        table = {g.name: g for g in groups}
        for group, values in self._overrides.items():
            if group not in table:
                raise ValueError(
                    f"unknown limit group {group!r} (groups: {', '.join(sorted(table))})"
                    + _flat_hint(group))
            unknown = sorted(set(values) - set(table[group].fields))
            if unknown:
                raise ValueError(
                    f"unknown limit field(s) {', '.join(unknown)} in group {group!r} "
                    f"(fields: {', '.join(sorted(table[group].fields))})")
        new = Limits(self._preset, **self._overrides)
        object.__setattr__(new, "_groups", table)
        return new

    def _table(self) -> dict:
        if self._groups is not None:
            return self._groups
        return {g.name: g for g in (*CORE_LIMIT_GROUPS, *discover_limit_groups())}

    def __getattr__(self, name: str) -> LimitValues:
        if name.startswith("_"):
            raise AttributeError(name)
        cached = self._resolved.get(name)
        if cached is not None:
            return cached
        table = self._table()
        if name not in table:
            raise AttributeError(
                f"unknown limit group {name!r} (groups: {', '.join(sorted(table))})"
                + _flat_hint(name))
        group = table[name]
        values = {k: f.value(self._preset) for k, f in group.fields.items()}
        extra = self._overrides.get(name, {})
        unknown = sorted(set(extra) - set(values))
        if unknown:
            raise AttributeError(f"unknown limit field(s) {', '.join(unknown)} in group {name!r}")
        values.update(extra)
        resolved = LimitValues(name, values)
        if self._groups is not None:      # bound: the group table is fixed
            self._resolved[name] = resolved
        return resolved

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("Limits is immutable: use .replace(...)")

    def __eq__(self, other: Any) -> bool:
        return (isinstance(other, Limits) and self._preset == other._preset
                and self._overrides == other._overrides)

    def __hash__(self) -> int:  # pragma: no cover - defined for completeness
        return hash((self._preset, repr(sorted(self._overrides.items()))))

    def __repr__(self) -> str:
        head = "Limits.strict()" if self._preset == "strict" else "Limits()"
        if not self._overrides:
            return head
        inner = ", ".join(f"{g}={v!r}" for g, v in self._overrides.items())
        return f"{head}.replace({inner})"


#: names a limit group cannot take: the public attributes of :class:`Limits`
#: (a group named ``replace`` would be shadowed by the method)
RESERVED_GROUP_NAMES = frozenset(n for n in dir(Limits) if not n.startswith("_"))


def _flat_hint(name: str) -> str:
    for group in (*CORE_LIMIT_GROUPS, *discover_limit_groups()):
        if name in group.fields:
            return (f"; {name!r} is a field of the group {group.name!r}: "
                    f"Limits({group.name}={{{name!r}: ...}})")
    return ""


# ─────────────────────────────────────────────────────────────────────────────
# Core groups
# ─────────────────────────────────────────────────────────────────────────────

_F = LimitField

RUN_LIMITS = LimitGroup("run", {
    "max_operations": _F(1_000_000, 10_000,
                        "executed steps per run, functions and parallel branches included"),
    "timeout": _F(None, doc="seconds one run may take (None: no limit)"),
    "max_function_recursion_depth": _F(50, 20, "nested function calls"),
    "value_max_depth": _F(50, 20, "rounds of re-evaluation of one value (expand mode)"),
}, doc="limits of a whole run")

OPS_LIMITS = LimitGroup("ops", {
    # loops / iteration
    "max_loop_iterations": _F(10_000, 1_000, "iterations of one while loop"),
    "max_foreach_items": _F(100_000, 10_000, "items of one foreach"),
    "map_filter_max_items": _F(100_000, 10_000, "items of one $map / $filter"),
    # regex
    "regex_timeout": _F(2.0, 0.5, "seconds per regex call"),
    "regex_allowed_flags": _F(None, re.IGNORECASE | re.MULTILINE,
                             "allowed regex flags (None: any)"),
    "regex_max_matches": _F(100_000, 10_000, "matches of one $regex_findall"),
    # math
    "pow_max_base": _F(1e6, 1e4, "|base| of $pow"),
    "pow_max_exponent": _F(1000, 100, "|exponent| of $pow"),
    "pow_max_result": _F(1e15, 1e12, "|result| of $pow"),
    "mul_max_string_result": _F(1_000_000, 100_000, "length of a string repeated by $mul"),
    "mul_max_operand": _F(1e9, 1e6, "|operand| of $mul"),
    "add_max_number_result": _F(1e15, 1e12, "|result| of $add"),
    "add_max_string_result": _F(100_000_000, 1_000_000, "length of a string built by $add"),
    "sub_max_number_result": _F(1e15, 1e12, "|result| of $sub"),
    # sizes
    "list_max_items": _F(1_000_000, 100_000, "items of a list grown by an operation or pointer"),
    "deserialize_max_nodes": _F(1_000_000, 100_000, "nodes of a deserialized document"),
    # strings
    "str_max_split_results": _F(100_000, 10_000, "parts of one $str_split"),
    "str_max_join_result": _F(10_000_000, 1_000_000, "length of one $str_join"),
    "str_max_replace_result": _F(10_000_000, 1_000_000, "length of one replace result"),
    "template_max_result": _F(10_000_000, 1_000_000, "length of one expanded template"),
}, doc="limits of individual operations and constructs")

del _F

#: the groups every engine has
CORE_LIMIT_GROUPS: tuple = (RUN_LIMITS, OPS_LIMITS)

#: entry-point group through which installed packages declare limit groups
LIMIT_GROUPS_ENTRY_POINT = "j_perm.limit_groups"

_DISCOVERED: Optional[tuple] = None


def discover_limit_groups(*, refresh: bool = False) -> tuple:
    """Limit groups declared by installed packages (``j_perm.limit_groups``).

    An entry point may give a :class:`LimitGroup`, a list of them, or a
    callable returning either.  Read once and cached; *refresh* re-reads.
    """
    global _DISCOVERED
    if _DISCOVERED is None or refresh:
        from importlib.metadata import entry_points
        found: list = []
        names = {g.name for g in CORE_LIMIT_GROUPS}
        for ep in entry_points(group=LIMIT_GROUPS_ENTRY_POINT):
            obj = ep.load()
            if callable(obj) and not isinstance(obj, LimitGroup):
                obj = obj()
            items = [obj] if isinstance(obj, LimitGroup) else list(obj)  # type: ignore[arg-type]
            for g in items:
                if not isinstance(g, LimitGroup):
                    raise TypeError(f"entry point {ep.name!r} in {LIMIT_GROUPS_ENTRY_POINT} "
                                    f"must give LimitGroup objects, got {type(g).__name__}")
                if g.name in names:
                    raise ValueError(f"limit group {g.name!r} declared twice "
                                     f"(entry point {ep.name!r})")
                names.add(g.name)
                found.append(g)
        _DISCOVERED = tuple(found)
    return _DISCOVERED
