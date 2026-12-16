"""Functions of the text syntax: ``name(args…)`` in an expression.

A call to a name registered here compiles to a construct (``sort(xs, key: …)``
→ ``{"$sort": {"array": xs, "key": …}}``); any other name is a call of a
user function (``{"$func": name, "args": [...]}``).

The table is built per engine: the core registers its functions, every
registered caster is callable as ``name(x)`` (``int(x)`` → ``$cast``), and a
plugin adds its own with ``builder.add_text_function(...)``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Iterable, Iterator, Mapping, Optional, Tuple

_INF = float("inf")


class TextFunctionError(Exception):
    """Wrong arguments of a call; the parser turns it into a located
    :class:`~j_perm.text.TextSyntaxError`."""


@dataclass(frozen=True)
class TextFunction:
    """One function of the text syntax.

    Declarative form — the call becomes ``{construct: …}``:

    * ``params``: names of the positional arguments in the construct's
      mapping (``split(s, ",")`` → ``{"string": s, "delimiter": ","}``);
    * ``options``: allowed named arguments, copied as keys (``key:``, ``as:``);
    * ``short``: a call with one positional argument and no options gives the
      short form ``{construct: arg}``;
    * ``varargs``: all positional arguments as a list (``concat(a, b)``).

    Or ``build(pos, named) -> spec`` for anything else.  ``min_args`` defaults
    to 1 for ``short`` functions, else to ``len(params)``; ``max_args`` to
    ``len(params)`` (unlimited for ``varargs``); ``options=None`` accepts any
    named argument (``build`` checks them itself).
    """

    name: str
    construct: Optional[str] = None
    params: Tuple[str, ...] = ()
    options: Optional[Tuple[str, ...]] = ()
    short: bool = False
    varargs: bool = False
    build: Optional[Callable[[list, dict], Any]] = None
    min_args: Optional[int] = None
    max_args: Optional[float] = None
    doc: str = ""

    def __post_init__(self) -> None:
        if not self.name.isidentifier():
            raise ValueError(f"text function name must be an identifier, got {self.name!r}")
        if (self.construct is None) == (self.build is None):
            raise ValueError(f"text function {self.name!r}: give exactly one of "
                             f"construct= or build=")
        if self.construct is not None and not self.construct.startswith("$"):
            raise ValueError(f"text function {self.name!r}: construct keys start with '$', "
                             f"got {self.construct!r}")
        object.__setattr__(self, "params", tuple(self.params))
        if self.options is not None:
            object.__setattr__(self, "options", tuple(self.options))

    @property
    def arity(self) -> Tuple[int, float]:
        lo = self.min_args
        if lo is None:
            lo = 1 if self.short else len(self.params)
        hi = self.max_args
        if hi is None:
            hi = _INF if self.varargs else max(len(self.params), lo)
        return lo, hi

    def check(self, pos: list, named: dict) -> None:
        lo, hi = self.arity
        if not lo <= len(pos) <= hi:
            want = (str(lo) if lo == hi else
                    f"at least {lo}" if hi == _INF else f"{lo} to {int(hi)}")
            raise TextFunctionError(
                f"{self.name}() takes {want} positional argument(s), got {len(pos)}")
        if self.options is not None:
            unknown = sorted(set(named) - set(self.options))
            if unknown:
                allowed = ", ".join(self.options) or "none"
                raise TextFunctionError(f"{self.name}(): unknown option(s) "
                                        f"{', '.join(unknown)} (allowed: {allowed})")

    def __call__(self, pos: list, named: dict) -> Any:
        self.check(pos, named)
        if self.build is not None:
            return self.build(pos, named)
        if self.varargs:
            return {self.construct: list(pos)}
        if self.short and len(pos) == 1 and not named:
            return {self.construct: pos[0]}
        return {self.construct: {**dict(zip(self.params, pos)), **named}}


class TextFunctions(Mapping[str, TextFunction]):
    """An immutable table of text functions (hashable by identity, so parse
    caches can key on it)."""

    __slots__ = ("_fns",)

    def __init__(self, fns: Iterable[TextFunction] = ()) -> None:
        table: dict = {}
        for fn in fns:
            if not isinstance(fn, TextFunction):
                raise TypeError(f"expected a TextFunction, got {type(fn).__name__}")
            table[fn.name] = fn
        object.__setattr__(self, "_fns", table)

    def __getitem__(self, name: str) -> TextFunction:
        return self._fns[name]

    def __iter__(self) -> Iterator[str]:
        return iter(self._fns)

    def __len__(self) -> int:
        return len(self._fns)

    __hash__ = object.__hash__  # type: ignore[assignment]

    def __eq__(self, other: object) -> bool:
        return self is other

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("TextFunctions is immutable")

    def __copy__(self) -> "TextFunctions":
        return self

    def __deepcopy__(self, memo: dict) -> "TextFunctions":
        return self

    def __reduce__(self) -> tuple:
        return TextFunctions, (list(self._fns.values()),)

    def __repr__(self) -> str:
        return f"TextFunctions({', '.join(self._fns)})"


def caster_function(name: str) -> TextFunction:
    """``name(x)`` → ``{"$cast": {"value": x, "type": name}}``."""
    return TextFunction(name, params=("value",), min_args=1, max_args=1,
                        build=lambda pos, named: {"$cast": {"value": pos[0], "type": name}},
                        doc=f"cast to {name}")


def _ref(pos: list, named: dict) -> Any:
    d = {"$ref": pos[0]}
    if "default" in named:
        d["$default"] = named["default"]
    return d


def _sandbox(pos: list, named: dict) -> Any:
    from .transform import sandbox_rules
    rules, value = sandbox_rules(pos, named, "sandbox(...)", with_value=True)
    return {"$sandbox": rules, "value": value}


def _fn(name, construct=None, params=(), options=(), **kw) -> TextFunction:
    return TextFunction(name, construct=construct or f"${name}", params=params,
                        options=options, **kw)


#: functions of the core constructs (casters are added per engine)
CORE_TEXT_FUNCTIONS: Tuple[TextFunction, ...] = (
    *(_fn(n, short=True, params=("value",)) for n in (
        "len", "keys", "values", "items", "reverse", "type", "sum", "avg",
        "abs", "floor", "ceil", "expand", "literal")),
    _fn("upper", "$str_upper", ("string",), short=True),
    _fn("lower", "$str_lower", ("string",), short=True),
    _fn("strip", "$str_strip", ("string", "chars"), short=True),
    _fn("lstrip", "$str_lstrip", ("string", "chars"), short=True),
    _fn("rstrip", "$str_rstrip", ("string", "chars"), short=True),
    _fn("split", "$str_split", ("string", "delimiter"), ("maxsplit",)),
    _fn("join", "$str_join", ("array", "separator")),
    _fn("replace", "$str_replace", ("string", "old", "new"), ("count",)),
    _fn("contains", "$str_contains", ("string", "substring")),
    _fn("startswith", "$str_startswith", ("string", "prefix")),
    _fn("endswith", "$str_endswith", ("string", "suffix")),
    _fn("round", params=("value", "ndigits"), options=("mode",), short=True),
    _fn("regex_match", params=("string", "pattern"), options=("flags",)),
    _fn("regex_search", params=("string", "pattern"), options=("flags",)),
    _fn("regex_findall", params=("string", "pattern"), options=("flags",)),
    _fn("regex_groups", params=("string", "pattern"), options=("flags", "named")),
    _fn("regex_replace", params=("string", "pattern", "replacement"),
        options=("count", "flags")),
    _fn("concat", varargs=True, min_args=0),
    _fn("sort", params=("array",), options=("key", "reverse"), short=True),
    _fn("unique", params=("array",), options=("key",), short=True),
    _fn("min", params=("array",), options=("key",), short=True),
    _fn("max", params=("array",), options=("key",), short=True),
    _fn("flatten", params=("array",), options=("depth",), short=True),
    _fn("slice", params=("array", "start", "end", "step"), min_args=1),
    _fn("map", params=("in", "expr"), options=("as",)),
    _fn("filter", params=("in", "cond"), options=("as",)),
    TextFunction("ref", build=_ref, min_args=1, max_args=1, options=("default",)),
    TextFunction("sandbox", build=_sandbox, min_args=0, max_args=_INF, options=None),
)


def default_text_functions() -> TextFunctions:
    """The table of a default engine: core functions plus the built-in casters."""
    global _DEFAULT
    if _DEFAULT is None:
        from ..casters import BUILTIN_CASTERS
        _DEFAULT = TextFunctions([*(caster_function(n) for n in BUILTIN_CASTERS),
                                  *CORE_TEXT_FUNCTIONS])
    return _DEFAULT


_DEFAULT: Optional[TextFunctions] = None
