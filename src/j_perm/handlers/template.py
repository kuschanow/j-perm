"""Template substitution — everything that touches ``${…}`` syntax.

Placeholders are expanded **once**: a value read through ``${/path}`` is data
and is never re-templated (use the ``$expand`` construct to opt in).  The
``$${`` / ``$$`` escapes are removed here, from spec literals only.

Exports
-------
TemplMatcher
    The ActionMatcher that fires on strings with unescaped placeholders.

TemplSubstHandler
    The ActionHandler that performs the actual ``${…}`` expansion.

template_unescape
    Converts ``$${`` → ``${`` and ``$$`` → ``$`` throughout a value tree
    (a helper; the handler applies the same rule to spec literals itself).
Built-in casters (imported from ``casters`` module)
----------------------------------------------------
* ``int``   – cast to integer
* ``float`` – cast to float
* ``bool``  – cast to boolean (``"true"``/``"false"``, ``"yes"``/``"no"``,
  ``"on"``/``"off"``, ``"1"``/``"0"`` …; any other string raises)
* ``str``   – cast to string

Expressions (``${= …}``)
------------------------
``${= EXPR}`` embeds an expression in the j-perm text syntax, e.g.
``"${= $(/price) * $(/qty)}"``.  The expression is parsed once (cached) into
the equivalent ``$``-construct tree:

* a string that is *exactly* one ``${= …}`` evaluates to the expression's
  native result;
* inside a larger string the results are rendered into the text, so
  ``"Total: ${= $(/a) + $(/b)} EUR"`` yields a string.

The handler returns a :class:`~j_perm.core.DeferredValue`, which
``process_value`` evaluates with the regular (sync or async) value pipeline, so
``${= …}`` works unchanged on both engines.

Pluggable prefixes
------------------
Other ``${<prefix>…}`` query languages are added by plugins through
*expr_resolvers* (``{"?": fn}`` → ``${? …}``); ``fn(body, ctx)`` returns the
resolved value.  Nested placeholders in *body* are expanded first.
"""

from __future__ import annotations

from ..errors import FATAL_ERRORS, LimitValueError
from ..namespaces import PREFIX_RE as _NS_PREFIX_RE

import copy
import json
import re
from collections.abc import Mapping
from typing import Any, Callable

from ..core import ActionHandler, ActionMatcher, DeferredValue, ExecutionContext
from ..casters import BUILTIN_CASTERS

#: A ``${<prefix>…}`` resolver: ``fn(body, ctx) -> value``.
ExprResolver = Callable[[str, ExecutionContext], Any]


def render_template_value(val: Any) -> str:
    """Render a value spliced into a larger string.

    Strings are kept as they are; everything else is written as JSON, so
    ``None``/``True``/``False`` become ``null``/``true``/``false`` and containers
    become JSON text.  Used by ``${…}`` in mixed strings, ``$concat`` and
    ``$str_join``.
    """
    if isinstance(val, str):
        return val
    if val is None or isinstance(val, (bool, Mapping, list, tuple)):
        return json.dumps(val, ensure_ascii=False)
    return str(val)


#: quote characters of the ``${= …}`` text syntax
TEXT_QUOTES = "\"'"
#: default quote characters of a plugin's template language
DEFAULT_PREFIX_QUOTES = "\"'`"


def _find_close(s: str, i: int, languages: tuple = ()) -> int:
    """Index of the ``}`` closing the placeholder opened by ``${`` at *i*; -1 if none.

    Ordinary placeholders (pointers, casts) nest only through ``${``.  Bodies
    written in a language — ``${= …}`` text syntax, or a plugin's
    ``${<prefix> …}`` (JMESPath ``${? …}``) — balance bare ``{``/``}`` and skip
    the language's quoted literals, so ``${? {a: x, b: y}}`` and
    ``${= {"k": 1}}`` work.  *languages* is a tuple of ``(prefix, quotes)``,
    longest prefix first.
    """
    j = i + 2
    while j < len(s) and s[j] in " \t":
        j += 1
    if j < len(s) and s[j] == "=":
        start, quotes = j + 1, TEXT_QUOTES
    else:
        start, quotes = next(((j + len(p), q) for p, q in languages if s.startswith(p, j)),
                             (None, ""))
    if start is not None:
        depth = 0
        j = start
        while j < len(s):
            ch = s[j]
            if ch in quotes:
                j += 1
                while j < len(s) and s[j] != ch:
                    j += 2 if s[j] == "\\" else 1
            elif ch == "{":
                depth += 1
            elif ch == "}":
                if depth == 0:
                    return j
                depth -= 1
            j += 1
        return -1
    depth = 0
    j = i + 2
    while j < len(s):
        ch = s[j]
        if ch == "{" and s[j - 1] == "$":
            depth += 1
        elif ch == "}":
            if depth == 0:
                return j
            depth -= 1
        j += 1
    return -1


# ─────────────────────────────────────────────────────────────────────────────
# Private helpers
# ─────────────────────────────────────────────────────────────────────────────


def _has_unescaped_placeholder(s: str) -> bool:
    """Return True if *s* contains at least one ``${…}`` that is **not**
    preceded by a ``$`` escape character.
    """
    i = 0
    while True:
        j = s.find("${", i)
        if j == -1:
            return False
        if j > 0 and s[j - 1] == "$":
            i = j + 2
            continue
        return True


# ─────────────────────────────────────────────────────────────────────────────
# Matcher
# ─────────────────────────────────────────────────────────────────────────────


class TemplMatcher(ActionMatcher):
    """Match strings with a ``${…}`` placeholder or a ``$$`` escape."""

    def matches(self, step: Any) -> bool:
        return isinstance(step, str) and "$" in step and (
            "$$" in step or _has_unescaped_placeholder(step))


# ─────────────────────────────────────────────────────────────────────────────
# Handler
# ─────────────────────────────────────────────────────────────────────────────


class TemplSubstHandler(ActionHandler):
    """Expand ``${…}`` placeholders in a single string.

    Expression dispatch order (inside ``${…}``):

    1. **Caster**        ``${int:…}``      – resolve inner, apply type cast.
    2. **Expression**    ``${= expr}``     – j-perm text-syntax expression.
    3. **Plugin prefix** ``${? …}`` etc.   – see *expr_resolvers*.
    4. **Nested**        ``${${…}}``       – inner placeholder first.
    5. **JSON Pointer**  ``${/path}``      – fallback read from source.

    ``$${…}`` is preserved verbatim during substitution; the corresponding
    ``$${`` → ``${`` unescape is handled by ``template_unescape`` *after*
    the stabilisation loop.

    Configuration
    -------------
    casters
        ``None``    → built-in casters (int, float, bool, str).
        ``Mapping`` → explicit ``{name: callable}`` (replaces built-ins).

    expr_resolvers
        ``{prefix: fn}`` for extra ``${<prefix>…}`` languages (e.g. the
        ``j-perm-jmespath`` plugin registers ``"?"``).
    """

    def __init__(
            self,
            *,
            casters: Mapping[str, Callable] | None = None,
            expr_resolvers: Mapping[str, ExprResolver] | None = None,
            max_result_length: int = 10_000_000,
            text_functions: Any = None,
    ) -> None:
        self._text_functions = text_functions
        self._casters = dict(casters) if casters else BUILTIN_CASTERS
        self._resolvers: dict[str, ExprResolver] = dict(expr_resolvers or {})
        # longest first, so "??" wins over "?"
        self._languages = tuple(
            (p, getattr(self._resolvers[p], "quotes", DEFAULT_PREFIX_QUOTES))
            for p in sorted(self._resolvers, key=len, reverse=True))
        self._max_len = max_result_length

    # -- public -------------------------------------------------------------

    def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        if not isinstance(step, str):
            return step

        # If entire string is one template expression, return native type —
        # a copy of a container, never the live data (like ``$ref``)
        if step.startswith("${") and _find_close(step, 0, self._languages) == len(step) - 1:
            value = self._resolve_expr(step[2:-1], ctx)
            return copy.deepcopy(value) if isinstance(value, (dict, list)) else value

        parts = list(self._iter_parts(step, ctx.engine.is_literal(ctx)))
        if any(k == "ph" and b.lstrip().startswith("=") for k, b in parts):
            return self._deferred_join(parts, ctx)
        return self._join(parts, ctx)

    def substitute(self, tmpl: str, ctx: ExecutionContext) -> str:
        """Expand every placeholder in *tmpl* and return a string (for plugins)."""
        return self._join(self._iter_parts(tmpl, ctx.engine.is_literal(ctx)), ctx)

    # -- internal -----------------------------------------------------------

    def _iter_parts(self, tmpl: str, unescape: bool = True):
        """Yield ``("lit", text)`` / ``("ph", body)`` parts.

        With *unescape* (literal mode) the ``$${`` / ``$$`` escapes in literal
        text are removed here; otherwise (expand mode) they are kept and the
        engine removes them once evaluation has settled (``template_unescape``).
        """
        buf: list[str] = []
        i = 0
        while i < len(tmpl):
            if tmpl[i:i + 3] == "$${":  # escaped $${  → literal ${
                buf.append("${" if unescape else "$${")
                i += 3
                continue
            if tmpl[i:i + 2] == "$$":  # escaped $$   → literal $
                buf.append("$" if unescape else "$$")
                i += 2
                continue
            if tmpl[i:i + 2] == "${":
                j = _find_close(tmpl, i, self._languages)
                if j != -1:
                    if buf:
                        yield "lit", "".join(buf)
                        buf = []
                    yield "ph", tmpl[i + 2:j]
                    i = j + 1
                    continue
                # unclosed brace – emit ``$`` as literal, retry from ``{``
            buf.append(tmpl[i])
            i += 1
        if buf:
            yield "lit", "".join(buf)

    def _check_len(self, out: str) -> str:
        if len(out) > self._max_len:
            raise LimitValueError(
                f"template result of length {len(out)} exceeds limit of {self._max_len}")
        return out

    def _join(self, parts, ctx: ExecutionContext) -> str:
        """Expand placeholders now and join everything into one string."""
        out: list[str] = []
        for kind, body in parts:
            if kind == "lit":
                out.append(body)
            elif body.lstrip().startswith("="):
                raise _nested_expression_error(body)
            else:
                out.append(render_template_value(self._resolve_expr(body, ctx)))
        return self._check_len("".join(out))

    def _deferred_join(self, parts, ctx: ExecutionContext) -> DeferredValue:
        """A mixed string with ``${= …}``: evaluate the expressions (deferred),
        expand everything else now, then render the results into the text."""
        fixed: list[Any] = []      # str, or an index into *exprs*
        exprs: list[Any] = []
        for kind, body in parts:
            if kind == "lit":
                fixed.append(body)
            elif body.lstrip().startswith("="):
                fixed.append(len(exprs))
                exprs.append(self._resolve_expr(body, ctx).value)
            else:
                fixed.append(render_template_value(self._resolve_expr(body, ctx)))

        def finish(values: list) -> str:
            return self._check_len("".join(
                p if isinstance(p, str) else render_template_value(values[p]) for p in fixed))

        return DeferredValue(exprs, finish)

    def _resolve_expr(self, expr: str, ctx: ExecutionContext) -> Any:
        """Dispatch a single extracted expression."""
        expr = expr.strip()

        # 1) Casters
        for prefix, fn in self._casters.items():
            tag = f"{prefix}:"
            if expr.startswith(tag):
                inner = expr[len(tag):]
                if inner.lstrip().startswith("="):
                    # deferred expression: cast once the value pipeline evaluated it
                    return DeferredValue(self._resolve_expr(inner, ctx).value, fn)
                # Recursively resolve the inner expression (may be pointer, template, etc.)
                value = self._resolve_expr(inner, ctx)
                return fn(value)

        # 2) j-perm text-syntax expression: a construct tree that the value
        #    pipeline evaluates next (sync or async alike).
        if expr.startswith("="):
            from ..text import parse_expr
            return DeferredValue(parse_expr(expr[1:], self._text_functions))

        # 3) Plugin-provided prefixes (``${? …}`` …)
        for prefix, _ in self._languages:
            resolver = self._resolvers[prefix]
            if expr.startswith(prefix):
                ctx.engine.guard(ctx, "templates", prefix)
                body = expr[len(prefix):].lstrip()
                if _has_unescaped_placeholder(body):
                    body = self.substitute(body, ctx)
                return resolver(body, ctx)

        # ``${? …}`` is the JMESPath plugin's prefix; without the plugin it
        # must not silently read a source key named "?…"
        if expr.startswith("?"):
            raise ValueError(
                "'${? …}' templates need the JMESPath plugin: "
                "pip install j-perm-jmespath; EngineBuilder().use(JmesPathPlugin())")

        # 4) Nested template.
        #    * the whole expression is one placeholder (``${int:${&:/x}}``):
        #      its value, as is;
        #    * placeholders inside a path (``${/user/${/key}}``): expand them,
        #      then read the pointer they spell.  The expanded text is only
        #      ever a pointer — never a caster / prefix / expression.
        if _has_unescaped_placeholder(expr):
            if expr.startswith("${") and _find_close(expr, 0, self._languages) == len(expr) - 1:
                inner = expr[2:-1]
                if inner.lstrip().startswith("="):
                    raise _nested_expression_error(inner)
                return self._resolve_expr(inner, ctx)
            expr = self.substitute(expr, ctx).strip()

        # 5) Pointer: ``/path``, ``<namespace>:/path`` (``dest:/x``, ``@:/x``),
        # or a bare ``path``.  ``word:/…`` always names a namespace, so a typo
        # is an error (NamespaceError) rather than a silent miss.
        m = _NS_PREFIX_RE.match(expr)
        if m and (expr[m.end():m.end() + 1] in ("/", "") or ctx.engine.namespaces.is_pointer(expr, ctx)):
            pointer = expr
        else:
            pointer = "/" + expr.lstrip("/")
        try:
            return ctx.engine.processor.get(pointer, ctx)
        except FATAL_ERRORS:
            raise
        except Exception:
            if _LOOKS_LIKE_EXPRESSION.search(expr):
                raise ValueError(
                    f"'${{{expr}}}' reads the pointer {pointer!r}, which does not exist — "
                    f"it looks like an expression: write ${{= ...}} with $( ) around "
                    f"pointers, e.g. '${{= $({expr.split()[0]}) ...}}'") from None
            return None


# ─────────────────────────────────────────────────────────────────────────────
# Unescape function (registered as UnescapeRule by factory)
# ─────────────────────────────────────────────────────────────────────────────


#: a missing pointer that contains a spaced operator was meant as an
#: expression (``${/age >= 18}``); real keys rarely look like that
_LOOKS_LIKE_EXPRESSION = re.compile(
    r"\s(?:[<>!=]=|[<>+*/%-]|and|or|not|in|\?\?|\*\*)\s")


def _nested_expression_error(body: str) -> ValueError:
    return ValueError(
        f"'${{{body}}}' cannot be nested inside another placeholder; "
        "put the whole computation in one ${= ...} (casts: ${int:= ...})")


def template_unescape(obj: Any) -> Any:
    """Recursively strip the template escape layer: ``$${`` → ``${``, ``$$`` → ``$``.

    Walks lists, tuples, and mappings (keys included).  All other types pass
    through unchanged.

    This is the counterpart of the ``$${`` / ``$$`` literals that
    ``TemplSubstHandler`` preserves during substitution.
    """
    if isinstance(obj, str):
        return obj.replace("$${", "${").replace("$$", "$")
    if isinstance(obj, list):
        return [template_unescape(x) for x in obj]
    if isinstance(obj, tuple):
        return tuple(template_unescape(x) for x in obj)
    if isinstance(obj, Mapping):
        return {
            template_unescape(k) if isinstance(k, str) else k: template_unescape(v)
            for k, v in obj.items()
        }
    return obj
