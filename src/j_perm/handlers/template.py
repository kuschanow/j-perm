"""Template substitution — everything that touches ``${…}`` syntax.

Self-contained implementation with built-in casters and JMESPath extensions.

Exports
-------
TemplMatcher
    The ActionMatcher that fires on strings with unescaped placeholders.

TemplSubstHandler
    The ActionHandler that performs the actual ``${…}`` expansion.

template_unescape
    Post-stabilisation unescape function.  Registered as an ``UnescapeRule``
    by the factory; converts ``$${`` → ``${`` and ``$$`` → ``$`` throughout
    an arbitrary value tree.
Built-in casters (imported from ``casters`` module)
----------------------------------------------------
* ``int``   – cast to integer
* ``float`` – cast to float
* ``bool``  – cast to boolean (``int(x)`` then ``bool``)
* ``str``   – cast to string

Expressions (``${= …}``)
------------------------
``${= EXPR}`` embeds an expression in the j-perm text syntax, e.g.
``"${= $(/price) * $(/qty)}"``.  The expression is parsed once (cached) into
the equivalent ``$``-construct tree:

* a string that is *exactly* one ``${= …}`` is replaced by that construct and
  evaluated by the value pipeline's stabilisation loop (native result type);
* inside a larger string it becomes a ``$concat`` of the literal and dynamic
  parts, so ``"Total: ${= $(/a) + $(/b)} EUR"`` yields a string.

Because evaluation happens in the value pipeline, ``${= …}`` works unchanged
on both the sync and the async engine.

Pluggable prefixes
------------------
Other ``${<prefix>…}`` query languages are added by plugins through
*expr_resolvers* (``{"?": fn}`` → ``${? …}``); ``fn(body, ctx)`` returns the
resolved value.  Nested placeholders in *body* are expanded first.
"""

from __future__ import annotations

import json
from typing import Any, Callable, Mapping

from ..core import ActionHandler, ActionMatcher, ExecutionContext
from ..casters import BUILTIN_CASTERS

#: A ``${<prefix>…}`` resolver: ``fn(body, ctx) -> value``.
ExprResolver = Callable[[str, ExecutionContext], Any]


def render_template_value(val: Any) -> str:
    """Render a value spliced into a larger string (JSON for containers)."""
    if isinstance(val, (Mapping, list)):
        return json.dumps(val, ensure_ascii=False)
    return str(val)


def _expr_body_start(s: str, i: int) -> int | None:
    """If ``s[i:]`` starts with ``${`` + optional spaces + ``=``, return the index
    just after ``=``; else ``None``."""
    j = i + 2
    while j < len(s) and s[j] in " \t":
        j += 1
    return j + 1 if j < len(s) and s[j] == "=" else None


def _find_close(s: str, i: int) -> int:
    """Index of the ``}`` closing the placeholder opened by ``${`` at *i*; -1 if none.

    Ordinary placeholders nest only through ``${``.  ``${= …}`` bodies are text
    syntax, so they also balance bare ``{``/``}`` and skip ``"…"`` literals.
    """
    expr_start = _expr_body_start(s, i)
    if expr_start is not None:
        depth = 0
        j = expr_start
        while j < len(s):
            ch = s[j]
            if ch == '"':
                j += 1
                while j < len(s) and s[j] != '"':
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
    """Match strings that contain at least one unescaped ``${…}`` placeholder."""

    def matches(self, step: Any) -> bool:
        return isinstance(step, str) and _has_unescaped_placeholder(step)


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
    ) -> None:
        self._casters = dict(casters) if casters else BUILTIN_CASTERS
        self._resolvers: dict[str, ExprResolver] = dict(expr_resolvers or {})

    # -- public -------------------------------------------------------------

    def execute(self, step: Any, ctx: ExecutionContext) -> Any:
        if not isinstance(step, str):
            return step

        # If entire string is one template expression, return native type
        if step.startswith("${") and _find_close(step, 0) == len(step) - 1:
            return self._resolve_expr(step[2:-1], ctx)

        if "=" in step and self._has_expr_placeholder(step):
            return self._to_concat(step, ctx)
        return self._flat_substitute(step, ctx)

    def substitute(self, tmpl: str, ctx: ExecutionContext) -> str:
        """Expand every placeholder in *tmpl* and return a string (for plugins)."""
        return self._flat_substitute(tmpl, ctx)

    # -- internal -----------------------------------------------------------

    @staticmethod
    def _iter_parts(tmpl: str):
        """Yield ``("lit", text)`` / ``("ph", body)`` parts of a template string."""
        buf: list[str] = []
        i = 0
        while i < len(tmpl):
            if tmpl[i:i + 3] == "$${":  # escaped $${  – keep literal
                buf.append("$${")
                i += 3
                continue
            if tmpl[i:i + 2] == "$$":  # escaped $$   – keep literal
                buf.append("$$")
                i += 2
                continue
            if tmpl[i:i + 2] == "${":
                j = _find_close(tmpl, i)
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

    def _has_expr_placeholder(self, tmpl: str) -> bool:
        return any(kind == "ph" and body.lstrip().startswith("=")
                   for kind, body in self._iter_parts(tmpl))

    def _to_concat(self, tmpl: str, ctx: ExecutionContext) -> Any:
        """Rewrite a mixed string containing ``${= …}`` into a ``$concat``.

        Expression parts become constructs evaluated by the value pipeline;
        other placeholders are expanded now, so every part is final.
        """
        parts: list[Any] = []
        for kind, body in self._iter_parts(tmpl):
            if kind == "lit":
                parts.append(body)
            elif body.lstrip().startswith("="):
                parts.append(self._resolve_expr(body, ctx))
            else:
                parts.append(render_template_value(self._resolve_expr(body, ctx)))
        return {"$concat": parts}

    def _flat_substitute(self, tmpl: str, ctx: ExecutionContext) -> str:
        """Single-pass expansion.  Always returns a *string*."""
        out: list[str] = []
        for kind, body in self._iter_parts(tmpl):
            if kind == "lit":
                out.append(body)
            elif body.lstrip().startswith("="):
                raise ValueError(
                    f"'${{{body}}}' cannot be nested inside another placeholder; "
                    "put the whole computation in one ${= ...} (casts: ${int:= ...})"
                )
            else:
                out.append(render_template_value(self._resolve_expr(body, ctx)))
        return "".join(out)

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
                    return {"$cast": {"value": self._resolve_expr(inner, ctx), "type": prefix}}
                # Recursively resolve the inner expression (may be pointer, template, etc.)
                value = self._resolve_expr(inner, ctx)
                return fn(value)

        # 2) j-perm text-syntax expression: returns a construct tree that the
        #    value pipeline evaluates (sync or async alike).
        if expr.startswith("="):
            from ..text import parse_expr
            return parse_expr(expr[1:])

        # 3) Plugin-provided prefixes (``${? …}`` …)
        for prefix, resolver in self._resolvers.items():
            if expr.startswith(prefix):
                body = expr[len(prefix):].lstrip()
                if _has_unescaped_placeholder(body):
                    body = self._flat_substitute(body, ctx)
                return resolver(body, ctx)

        # 4) Nested template
        if _has_unescaped_placeholder(expr):
            return self._flat_substitute(expr, ctx)

        # 5) JSON Pointer (with prefix support: @:/, _:/, &:/, !:/, or regular /)
        # Processor handles prefix resolution automatically
        pointer = expr if expr.startswith(("@:", "_:", "&:", "!:")) else ("/" + expr.lstrip("/"))
        try:
            return ctx.engine.processor.get(pointer, ctx)
        except Exception:
            return None


# ─────────────────────────────────────────────────────────────────────────────
# Unescape function (registered as UnescapeRule by factory)
# ─────────────────────────────────────────────────────────────────────────────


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
