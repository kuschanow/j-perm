"""Text syntax for j-perm — a readable surface that compiles to op-dicts.

Public surface:

* :func:`parse_text` — parse a source string into a list of op-dicts.
* :class:`ParseTextStage` — the main-pipeline stage that parses string steps
  (the builder registers it as ``parse_text``).

The runtime depends only on the committed standalone modules in
``_generated/`` (no ``langforge`` import) plus the hand-written
:mod:`~j_perm.text.transform`.  Regenerate ``_generated`` with
``scripts/regen_grammar.py`` after changing the grammar.
"""
from __future__ import annotations

from functools import lru_cache
from typing import Any, List, Optional

from ..errors import JPermError
from . import transform as _t
from .functions import (
    CORE_TEXT_FUNCTIONS, TextFunction, TextFunctions, caster_function, default_text_functions,
)
from ._generated import lexer as _lexer
from ._generated import parser as _parser

__all__ = [
    "parse_text", "parse_expr",
    "TextFunction", "TextFunctions", "CORE_TEXT_FUNCTIONS", "caster_function",
    "default_text_functions",
    "ParseTextStage", "TextStageMatcher", "TextSyntaxError", "tokenize", "parse_tokens",
]


class TextSyntaxError(JPermError, SyntaxError):
    """A text-syntax source could not be tokenized or parsed.

    ``lineno`` / ``offset`` (1-based) point at the offending token, as for a
    Python :class:`SyntaxError`; ``expected`` lists what the grammar would have
    accepted there.
    """

    def __init__(self, message: str, *, line: int | None = None, col: int | None = None,
                 source: str | None = None, expected: tuple = ()) -> None:
        self.expected = tuple(expected)
        text = None
        if source is not None and line is not None:
            lines = source.split("\n")
            text = lines[line - 1] if 0 < line <= len(lines) else None
        loc = f" (line {line}, column {col})" if line is not None else ""
        super().__init__(message + loc, ("<text>", line, col, text))
        self.msg = message + loc

    def __str__(self) -> str:
        return self.msg


_EXPR_START = {"INT", "FLOAT", "STRING", "POINTER", "IDENT", "'$('", "'('", "'['", "'{'",
               "'-'", "'not'", "'exists'", "'true'", "'false'", "'null'", "'raw'", "'eval'",
               "'serialize'", "'deserialize'", "'encode'", "'decode'", "'hash'"}
_STMT_START = {"POINTER", "IDENT", "'if'", "'foreach'", "'while'", "'do'", "'try'", "'def'",
               "'return'", "'raise'", "'break'", "'continue'", "'exit'", "'exec'", "'del'",
               "'assert'", "'raw'", "'{'"}
_OPERATORS = {"'+'", "'-'", "'*'", "'/'", "'%'", "'**'", "'=='", "'!='", "'<'", "'<='",
              "'>'", "'>='", "'and'", "'or'", "'in'", "'?'", "'??'"}


def _summarize(expected) -> str:
    """Render an expected-terminal set compactly ("an expression", "'}'", …)."""
    rest = set(expected) - {"EXPR_MODE"}
    parts = []
    for label, group, probe in (
        ("a statement", _STMT_START, {"'if'", "'foreach'"}),
        ("an expression", _EXPR_START, {"INT", "STRING"}),
        ("an operator", _OPERATORS, {"'+'", "'=='"}),
    ):
        if probe <= rest:
            parts.append(label)
            rest -= group
    rest.discard("NEWLINE")
    parts.extend(sorted(rest))
    return ", ".join(parts)


def _expected_at(parser_mod: Any, tokens: list, k: int) -> tuple:
    """Return ``(i, expected)``: the first token index *i* the grammar rejects
    (``k`` if all were accepted) and the terminals it would accept there.

    Runs a plain Earley recogniser over ``tokens[:k]`` using the generated rule
    tables.  Only called on the error path, so it is kept simple, not fast.
    """
    rules, index = parser_mod._RULES, parser_mod._NT_INDEX
    chart: list[list] = [[] for _ in range(k + 1)]
    seen: list[set] = [set() for _ in range(k + 1)]

    def add(i, item):
        if item not in seen[i]:
            seen[i].add(item)
            chart[i].append(item)

    for ri in index.get(parser_mod._START, []):
        add(0, (ri, 0, 0))
    for i in range(k + 1):
        j = 0
        while j < len(chart[i]):
            ri, dot, origin = chart[i][j]
            j += 1
            head, body = rules[ri]
            if dot == len(body):
                for pri, pdot, porig in list(chart[origin]):
                    pbody = rules[pri][1]
                    if pdot < len(pbody) and pbody[pdot] == ("n", head):
                        add(i, (pri, pdot + 1, porig))
            elif body[dot][0] == "n":
                for nri in index.get(body[dot][1], []):
                    add(i, (nri, 0, i))
                # nullable non-terminal already completed at i: advance over it
                for cri, cdot, corig in list(chart[i]):
                    if corig == i and rules[cri][0] == body[dot][1] and cdot == len(rules[cri][1]):
                        add(i, (ri, dot + 1, origin))
            elif i < k and parser_mod._matches(body[dot], tokens[i].type, tokens[i].value):
                add(i + 1, (ri, dot + 1, origin))
        if i < k and not chart[i + 1]:
            return i, _terminals(chart[i], rules)
    return k, _terminals(chart[k], rules)


def _terminals(items, rules) -> tuple:
    out = set()
    for ri, dot, _ in items:
        body = rules[ri][1]
        if dot < len(body) and body[dot][0] == "t":
            _, _name, tok_t, tok_v = body[dot]
            out.add(repr(tok_v) if tok_v is not None else tok_t)
    return tuple(sorted(out))


def _describe(tok) -> str:
    if tok.type == "NEWLINE":
        return "end of line"
    return repr(tok.value)


def tokenize(lexer_mod: Any, src: str) -> list:
    """Tokenize *src* with a langforge-generated *lexer_mod* (``EOF`` dropped),
    raising :class:`TextSyntaxError` with a location on an invalid character."""
    try:
        return [t for t in lexer_mod.Lexer().tokenize(src) if t.type != "EOF"]
    except ValueError as exc:
        import re
        # the lexer reports the rest of the input as a Python repr: 'x…' or "'…"
        m = re.search(r"""at (\d+):(\d+): (?:'(.)|"(.))""", str(exc))
        if m is None:  # pragma: no cover - the generated lexer always reports a location
            raise TextSyntaxError(f"invalid input: {exc}") from None
        raise TextSyntaxError(
            f"unexpected character {m.group(3) or m.group(4)!r}",
            line=int(m.group(1)), col=int(m.group(2)), source=src,
        ) from None


def parse_tokens(parser_mod: Any, tokens: list, src: str):
    """Parse *tokens* with a langforge-generated Earley *parser_mod*.

    On failure raise :class:`TextSyntaxError` pointing at the first token the
    grammar rejects, with the set of tokens it expected there.  Plugins that
    ship their own sublanguage parser (e.g. ``sql{ … }``) use this to get the
    same error messages as the core text syntax.
    """
    try:
        return parser_mod.parse(tokens)
    except ValueError:
        pass
    k, expected = _expected_at(parser_mod, tokens, len(tokens))
    hint = ""
    if k < len(tokens):
        tok = tokens[k]
        line, col = tok.position.line, tok.position.col
        what = f"unexpected {_describe(tok)}"
        if tok.value == ":" and "'{'" in expected:
            hint = " -- blocks use braces, not indentation: `if cond { ... }`"
    else:
        lines = src.split("\n")
        line, col = len(lines), len(lines[-1]) + 1
        what = "unexpected end of input"
    shown = _summarize(expected)
    msg = what + (f"; expected {shown}" if shown else "") + hint
    raise TextSyntaxError(msg, line=line, col=col, source=src, expected=expected) from None


def _run_transform(fn, tree, src, functions, strict_copy=False):
    token = _t._FUNCTIONS.set(functions)
    strict_token = _t._STRICT_COPY.set(strict_copy)
    try:
        return fn(tree)
    except _t.TransformError as exc:
        raise TextSyntaxError(str(exc), line=exc.line, col=exc.col, source=src) from None
    finally:
        _t._STRICT_COPY.reset(strict_token)
        _t._FUNCTIONS.reset(token)


@lru_cache(maxsize=256)
def _parse_text_cached(src: str, functions: TextFunctions, strict_copy: bool) -> tuple:
    tokens = tokenize(_lexer, src)
    tree = parse_tokens(_parser, tokens, src)
    return tuple(_run_transform(_t.transform, tree, src, functions, strict_copy))


def parse_text(src: str, functions: Optional[TextFunctions] = None, *,
               strict_copy: bool = False) -> List[Any]:
    """Parse *src* (one or more statements) into a list of op-dicts.

    Statements are separated by newlines or ``;``; blocks are ``{ ... }``.
    *functions* is the table of ``name(…)`` functions (default: the core
    functions and casters; an engine passes its own, with those of plugins).
    *strict_copy* makes ``/a <- /b`` as strict as ``/a <-! /b``.
    Raises :class:`TextSyntaxError` with the line/column of the first bad token.
    Results are cached by source and table; a fresh deep copy is returned.
    """
    import copy
    table = functions if functions is not None else default_text_functions()
    return copy.deepcopy(list(_parse_text_cached(src, table, strict_copy)))


@lru_cache(maxsize=1024)
def _parse_expr_cached(src: str, functions: TextFunctions):
    tokens = tokenize(_lexer, src)
    marker = _lexer._Token("EXPR_MODE", "", _lexer._Position(1, 1, 0))
    tree = parse_tokens(_parser, [marker] + tokens, src)
    return _run_transform(_t.transform_expr, tree, src, functions)


def parse_expr(src: str, functions: Optional[TextFunctions] = None) -> Any:
    """Parse a single text-syntax *expression* into a j-perm value.

    ``parse_expr("$(/price) * 2")`` → ``{"$mul": [{"$ref": "/price"}, 2]}``.
    Results are cached by source and table; a fresh deep copy is returned.
    """
    import copy
    return copy.deepcopy(_parse_expr_cached(src, functions if functions is not None else default_text_functions()))


# Re-export for convenience / typing.
from .stage import ParseTextStage, TextStageMatcher  # noqa: E402  (after parse_text to avoid cycle)
