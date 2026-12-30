"""The core language of j-perm as a plugin: :class:`CorePlugin`.

The :class:`~j_perm.builder.EngineBuilder` itself knows nothing about the
language: it assembles an engine from operations, stages, value handlers,
namespaces, restrictions and limits.  Everything that makes the language —
the ``$``-constructs, ``${…}`` templates, casters, the text syntax, the
built-in operations, the ``ops`` limit group, how values are written into
strings — is registered by :class:`CorePlugin`, installed by default::

    EngineBuilder()                                             # the core language
    EngineBuilder(core=CorePlugin(constructs=["refs", "logic"],
                                  text_values={None: "null"}))  # configured
    EngineBuilder(core=False)                                   # a bare engine

The plugin also defines the registry kinds of the language, so plugins of the
language can call ``add_construct``, ``add_caster``, ``add_template_prefix``
and ``add_text_function`` once it is installed.
"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Callable, Iterable, Optional, Union

from .builder import BuildContext, EngineBuilder, Factory, _reg
from .casters import BUILTIN_CASTERS
from .limits import OPS_LIMITS
from .registries import RegistryKind
from .text_values import DEFAULT_RENDERER, TextRenderer

__all__ = ["CorePlugin", "CORE_CONSTRUCT_KEYS", "CORE_KINDS", "CORE_OP_KEYS", "TemplatePrefix", "text_functions"]


# ─────────────────────────────────────────────────────────────────────────────
# Registry kinds of the language
# ─────────────────────────────────────────────────────────────────────────────

def _add_construct(b: Any, key: str, fn: Any = None, *,
                   factory: Optional[Factory] = None,
                   keys: Optional[Iterable[str]] = None) -> tuple:
    if isinstance(keys, str):
        raise TypeError(f"add_construct({key!r}): keys takes a collection of names, not a string")
    if not key.startswith("$"):
        raise ValueError(f"construct keys start with '$', got {key!r}")
    reg = _reg(fn, factory, f"add_construct({key!r})")
    reg.extra = {"keys": None if keys is None else frozenset(keys)}
    return key, reg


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
    if not prefix or prefix[0] in "/=@&!_" or prefix in b.entries("caster"):
        raise ValueError(f"template prefix {prefix!r} clashes with built-in syntax")
    if quotes is not None and ("{" in quotes or "}" in quotes):
        raise ValueError("template prefix quotes cannot include braces")
    return prefix, TemplatePrefix(resolver, DEFAULT_PREFIX_QUOTES if quotes is None else quotes)



CORE_KINDS: tuple = (
    RegistryKind("construct", _add_construct, doc="$-constructs of the value pipeline"),
    RegistryKind("caster", _add_caster, doc="casters for ${type:…} and $cast",
                 claims=lambda entries: entries.keys()),
    RegistryKind("template_prefix", _add_prefix, doc="${<prefix>…} template languages",
                 claims=lambda entries: entries.keys()),
    RegistryKind("text_function", _add_text_function,
                 key=lambda fn: fn if isinstance(fn, str) else fn.name,
                 doc="name(...) functions of the text syntax"),
)


def text_functions(source: Any) -> Any:
    """The table of text-syntax functions of a builder (as an engine built now
    would have it) or of a :class:`~j_perm.builder.BuildContext`: one
    ``name(x)`` per caster, then the registered functions (which win)."""
    from .text.functions import TextFunctions, caster_function

    def make() -> Any:
        casters = source.entries("caster")
        return TextFunctions([*(caster_function(n) for n in casters if n.isidentifier()),
                              *source.entries("text_function").values()])

    if isinstance(source, BuildContext):
        return source.once("core.text_functions", make)
    return make()


def _constructs(bctx: BuildContext) -> dict:
    """The ``$``-constructs of this build, made once."""
    def make() -> dict:
        specials = {k: r.make(bctx) for k, r in bctx.entries("construct").items()}
        if "$raw" in specials:   # $raw must lose to any other key in the same dict
            specials["$raw"] = specials.pop("$raw")
        return specials
    return bctx.once("core.constructs", make)


def _construct_keys(bctx: BuildContext) -> dict:
    """construct → the keys allowed next to it, for those that declare them."""
    return {k: r.extra["keys"] for k, r in bctx.entries("construct").items()
            if r.extra["keys"] is not None}


def _prefixes(bctx: BuildContext) -> dict:
    """The template prefixes, checked against the names they could capture."""
    prefixes = bctx.entries("template_prefix")
    # a prefix must not start another ``name:`` word: ``sr`` would capture ``${src:/x}``
    words = {n for ns in bctx.entries("namespace").values() for n in (ns.name, *ns.aliases)}
    words |= set(bctx.entries("caster"))
    for prefix in prefixes:
        shadowed = sorted(w for w in words if w != prefix and w.startswith(prefix))
        if shadowed:
            raise ValueError(f"template prefix {prefix!r} would capture "
                             f"${{{shadowed[0]}:…}} (names starting with it: "
                             f"{', '.join(shadowed)})")
    return prefixes


# ─────────────────────────────────────────────────────────────────────────────
# The plugin
# ─────────────────────────────────────────────────────────────────────────────

def _mode(bctx: BuildContext, sync: Any, async_: Any) -> Any:
    return async_ if bctx.is_async else sync


class CorePlugin:
    """The core language (installed by default; ``EngineBuilder(core=…)``).

    Args:
        constructs:   which ``$``-constructs to install: ``None`` — all
                      built-ins; a list of group / construct names or patterns
                      (``["refs", "logic", "$str_*"]``, groups in
                      :mod:`j_perm.construct_groups`) — those built-ins; a
                      mapping ``{"$name": fn}`` — exactly these handlers.
                      ``$func``, ``$literal`` and ``$sandbox`` are always added.
        casters:      the casters for ``${type:…}`` / ``$cast``; ``None`` →
                      built-ins (``int``, ``float``, ``bool``, ``str``).
        text_syntax:  register the text-syntax stage (string steps in a spec).
        text_values:  the text of ``None`` / ``True`` / ``False`` when they
                      become part of a string (``"p, ${/n}"``, ``$concat``,
                      ``$str_join``, the ``str`` cast), e.g. ``{None: "null"}``.
                      Keys left out keep ``"None"`` / ``"True"`` / ``"False"``.
        text_containers:  how lists and dicts are written there: ``"values"``
                      (default; Python-style, singletons from *text_values*),
                      ``"json"`` or ``"python"`` (``repr``).
                      See :mod:`j_perm.text_values`.
        missing_paths:  what reading a path that does not exist gives where the
                      language is lenient — ``${/path}``, the copy shorthands
                      (``{"/a": "/b"}``, ``/a <- /b``), ``foreach`` over ``in``
                      and the ``path`` conditions of ``if`` / ``while``:
                      ``"null"`` (default) — null / skipped / empty / false;
                      ``"error"`` — :class:`~j_perm.errors.PathNotFoundError`
                      unless the spec says otherwise (a default,
                      ``ignore_missing``, ``exists``).
    """

    name = "core"

    def __init__(self, constructs: Union[None, Iterable[str],
                                         Mapping[str, Callable[..., Any]]] = None, *,
                 casters: Optional[Mapping[str, Callable[[Any], Any]]] = None,
                 text_syntax: bool = True,
                 text_values: Optional[Mapping[Any, str]] = None,
                 text_containers: str = "values",
                 missing_paths: str = "null") -> None:
        if missing_paths not in ("null", "error"):
            raise ValueError(f"missing_paths must be 'null' or 'error', got {missing_paths!r}")
        self.missing_paths = missing_paths
        self._constructs = constructs
        self._casters = casters
        self.text_syntax = text_syntax
        self.renderer = TextRenderer(text_values, text_containers)   # checks the options

    def _set_paths_mode(self, engine: Any, bctx: BuildContext) -> None:
        engine.strict_paths = self.missing_paths == "error"

    def install(self, b: EngineBuilder) -> None:
        for kind in CORE_KINDS:
            b.define(kind)
        b.add_limit_group(OPS_LIMITS)
        for name, fn in (self._casters if self._casters is not None else BUILTIN_CASTERS).items():
            # the built-in ``str`` follows this plugin's text_values
            b.add_caster(name, self.renderer if fn is DEFAULT_RENDERER else fn)
        from .resolvers.pointer import PointerResolver
        b.add_component("resolver", factory=lambda bctx: PointerResolver(
            max_list_items=bctx.limits.ops.list_max_items))
        regs = _install_value_handlers(b, self.renderer)
        b.on_build(lambda engine, bctx: _enable_fast_path(engine, bctx, regs))
        b.on_build(self._set_paths_mode)
        if self.text_syntax:     # a stage like any other: remove_stage("parse_text")
            from .text.stage import ParseTextStage, TextStageMatcher
            b.add_stage("parse_text", factory=lambda bctx: ParseTextStage(text_functions(bctx)),
                        matcher=TextStageMatcher(), priority=1000)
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
                b.add_construct(key, factory=_builtin_construct(key, self.renderer),
                                keys=CORE_CONSTRUCT_KEYS.get(key, ()))
        b.add_construct("$func", factory=lambda bctx: call_handler(bctx).execute,
                        keys=CORE_CONSTRUCT_KEYS["$func"])

        # evaluation mode: $literal (step block and value construct) + the
        # escape removal used by *expand* mode
        from .handlers import scope as sc
        from .handlers.template import template_unescape
        from .matchers import KeyMatcher
        b.add_op("$literal", factory=lambda bctx: sc.literal_step_handler(bctx.is_async),
                 matcher=KeyMatcher("$literal"))
        b.add_construct("$literal", factory=lambda bctx: (
            sc.literal_construct_async if bctx.is_async else sc.literal_construct), keys=())
        b.add_unescape_rule("template", template_unescape, priority=0)

        # sandboxes and namespaces
        b.add_op("$sandbox", factory=lambda bctx: sc.sandbox_step_handler(bctx.is_async),
                 matcher=KeyMatcher("$sandbox"))
        b.add_construct("$sandbox", factory=lambda bctx: (
            sc.sandbox_construct_async if bctx.is_async else sc.sandbox_construct),
                        keys=CORE_CONSTRUCT_KEYS["$sandbox"])
        b.add_op("namespace", factory=simple(sc.NamespaceHandler, sc.AsyncNamespaceHandler))
        _install_restrictions(b)
        _declare_core_op_keys(b)



def _install_value_handlers(b: EngineBuilder, renderer: Callable[[Any], str]) -> dict:
    """``$``-constructs, ``${…}`` templates and the walk into containers.
    Returns the registrations (the fast path checks they are still in place)."""
    from .handlers.container import ContainerMatcher, RecursiveDescentHandler
    from .handlers.container_async import AsyncRecursiveDescentHandler
    from .handlers.special import SpecialMatcher, SpecialResolveHandler
    from .handlers.special_async import AsyncSpecialResolveHandler
    from .handlers.template import TemplMatcher, TemplSubstHandler

    b.add_value_handler(
        "special", priority=10,
        factory=lambda bctx: _mode(bctx, SpecialResolveHandler, AsyncSpecialResolveHandler)(
            _constructs(bctx), node_keys=_construct_keys(bctx)),
        matcher_factory=lambda bctx: SpecialMatcher(set(_constructs(bctx))))
    b.add_value_handler(
        "template", priority=8, matcher=TemplMatcher(),
        factory=lambda bctx: TemplSubstHandler(
            casters=dict(bctx.entries("caster")), expr_resolvers=_prefixes(bctx),
            text_functions=text_functions(bctx), renderer=renderer,
            max_result_length=bctx.limits.ops.template_max_result))
    b.add_value_handler(
        "container", priority=5,
        factory=lambda bctx: _mode(bctx, RecursiveDescentHandler, AsyncRecursiveDescentHandler)(
            frozenset(_constructs(bctx))),
        matcher_factory=lambda bctx: ContainerMatcher(set(_constructs(bctx))))
    handlers = b.entries("value_handler")
    return {n: handlers[n] for n in ("special", "template", "container", "identity") if n in handlers}


def _enable_fast_path(engine: Any, bctx: BuildContext, regs: dict) -> None:
    """Values without ``$`` skip the value pipeline — valid only while it is
    exactly the core one (any other value handler or unescape rule could act
    on such values)."""
    from .handlers.template import template_unescape
    handlers = bctx.entries("value_handler")
    if len(regs) == 4 and handlers.keys() == regs.keys() \
            and all(handlers[n] is r for n, r in regs.items()) \
            and all(r.unescape is template_unescape
                    for r in bctx.entries("unescape_rule").values()):
        engine.enable_value_fast_path()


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


#: the keys the core constructs accept next to their own (besides ``$raw``);
#: a construct that is not listed accepts none
CORE_CONSTRUCT_KEYS: dict[str, tuple[str, ...]] = {
    "$ref": ("$default",),
    "$eval": ("$select",),
    "$if": ("$then", "$else"),
    "$func": ("args",),
    "$sandbox": ("value",),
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
    ops = b.entries("op")
    for name, keys in CORE_OP_KEYS.items():
        original = ops[name]
        allowed = frozenset(keys)

        def factory(bctx: BuildContext, original=original, allowed=allowed) -> Any:
            handler = original.make(bctx)
            handler.step_keys = allowed
            return handler
        b.add_op(name, factory=factory, **original.extra)


#: Built-in constructs that write values as text (they take the engine's renderer).
_RENDERING_CONSTRUCTS = frozenset({"$concat", "$str_join"})


def _builtin_construct_keys() -> tuple:
    return tuple(_CONSTRUCTS)


_MODULES: list = []


def _construct_modules() -> tuple:
    """The sync and async construct modules (imported on first use)."""
    if not _MODULES:
        from .handlers import constructs, constructs_async
        _MODULES[:] = (constructs, constructs_async)
    return _MODULES[0], _MODULES[1]


def _builtin_construct(key: str, renderer: Callable[[Any], str] = DEFAULT_RENDERER) -> Factory:
    attr, limit_args = _CONSTRUCTS[key]

    def factory(bctx: BuildContext) -> Any:
        c, ca = _construct_modules()
        obj = getattr(ca if bctx.is_async else c, attr)
        if key == "$cast":
            fn = obj(bctx.entries("caster"))
        elif attr.startswith("make_"):
            ops = bctx.limits.ops
            kw = {arg: getattr(ops, f) for arg, f in limit_args.items()}
            if key in _RENDERING_CONSTRUCTS:
                kw["renderer"] = renderer
            fn = obj(**kw)
        else:
            fn = obj
        return c.check_spec_keys(key, fn) if key in c.SPEC_KEYS else fn

    return factory

