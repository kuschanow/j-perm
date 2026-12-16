"""Text-syntax stages for ``sql{ … }`` / ``sql_write{ … }`` blocks.

Each is an ordinary :class:`~j_perm.core.StageProcessor` registered (by
``SqlPlugin`` / ``SqlWritePlugin``) on the engine's existing
``main_pipeline.stages`` — no new engine API.  It runs at a higher priority than
the core text stage and finds ``[/dest =] <tag>{ … }`` blocks wherever a
statement may start in a string step: at the start, after ``;``, a newline,
``{`` or ``}`` (outside string literals and comments).  The inner SQL is parsed
with this plugin's own standalone parser into an
``{op: "sql"|"sql_write", query: …, to?: …}`` op-dict.

* A string that is exactly one block becomes that op-dict.
* Otherwise each block is replaced, in place, by the op-dict written as a JSON
  statement, and the core text stage parses the rest — so a block can sit next
  to other statements, on one line with ``;`` or inside ``foreach`` / ``if``
  bodies.

Non-matching steps pass through untouched.
"""
from __future__ import annotations

import re
from typing import Any, List

from j_perm.core import ExecutionContext, StageMatcher, StageProcessor

from . import transform as _t
from ._generated import lexer as _lexer
from ._generated import parser as _parser

# [name:]/path, optionally followed by [] (append), as in the core text syntax
_POINTER = r"(?:(?:[A-Za-z_][A-Za-z0-9_]*|[@&!_]):)?/[^\s=\[]*(?:\[\])?"


def _header_re(tag: str) -> "re.Pattern[str]":
    return re.compile(r"(?:(" + _POINTER + r")\s*=\s*)?" + tag + r"\s*\{")


_KEYWORDS = frozenset({
    "select", "from", "where", "and", "or", "not", "in", "as",
    "order", "by", "asc", "desc", "limit", "offset", "group",
    "having", "join", "on", "inner", "left", "right", "full",
    "cross", "insert", "into", "values", "update", "set",
    "delete", "null", "true", "false", "all", "distinct",
})


def parse_sql(text: str) -> Any:
    """Parse inner SQL text into a j_perm_sql query construct (op-dict).

    Keywords are case-insensitive (``SELECT`` == ``select``); a syntax error
    raises :class:`j_perm.text.TextSyntaxError` with line/column.
    """
    from j_perm.text import parse_tokens, tokenize
    tokens = tokenize(_lexer, text)
    for t in tokens:
        if t.type == "IDENT" and t.value.lower() in _KEYWORDS:
            t.type, t.value = "KW", t.value.lower()
    return _t.transform(parse_tokens(_parser, tokens, text))


def _block_end(s: str, open_idx: int, tag: str) -> int:
    """Index of the ``}`` closing the block opened at *open_idx* (SQL quotes skipped)."""
    depth = 0
    i = open_idx
    while i < len(s):
        c = s[i]
        if c in "'\"":                       # SQL string: skip to its closing quote
            i += 1
            while i < len(s) and s[i] != c:
                i += 2 if s[i] == "\\" else 1
        elif c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    raise ValueError(f"unbalanced braces in {tag}{{ … }} block")


def _find_blocks(s: str, header: "re.Pattern[str]", tag: str):
    """Yield ``(start, end, dest_or_None, inner_sql)`` for every block in *s*.

    A block counts only where a statement may start; text in ``"…"`` strings
    and ``# …`` comments is skipped.
    """
    i, n, at_start = 0, len(s), True
    while i < n:
        c = s[i]
        if c in " \t\r":
            i += 1
            continue
        if at_start:
            m = header.match(s, i)
            if m is not None:
                open_idx = m.end() - 1
                end = _block_end(s, open_idx, tag) + 1
                dest = m.group(1)
                if dest is not None and dest.endswith("[]"):   # /rows[] = … appends
                    dest = dest[:-2].rstrip("/") + "/-"
                yield i, end, dest, s[open_idx + 1:end - 1]
                i, at_start = end, False
                continue
        if c == '"':
            i += 1
            while i < n and s[i] != '"':
                i += 2 if s[i] == "\\" else 1
            i += 1
            at_start = False
        elif c == "#":
            nl = s.find("\n", i)
            i = n if nl == -1 else nl
        else:
            at_start = c in ";\n{}"
            i += 1


def _text_literal(value: Any) -> str:
    """*value* (JSON data) as a literal of the core text syntax."""
    if isinstance(value, dict):
        return "{" + ", ".join(f"{_text_literal(k)}: {_text_literal(v)}"
                               for k, v in value.items()) + "}"
    if isinstance(value, list):
        return "[" + ", ".join(_text_literal(v) for v in value) + "]"
    if isinstance(value, str):
        return '"' + (value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
                      .replace("\r", "\\r").replace("\t", "\\t")) + '"'
    if value is None or isinstance(value, bool):
        return {None: "null", True: "true", False: "false"}[value]
    return repr(value)                          # int / float from the SQL lexer


class SqlBlockMatcher(StageMatcher):
    context_aware = False

    def __init__(self, header: "re.Pattern[str]", tag: str) -> None:
        self._header = header
        self._tag = tag

    def matches(self, steps: List[Any], ctx: ExecutionContext) -> bool:
        return any(isinstance(s, str) and self._tag in s
                   and next(_find_blocks(s, self._header, self._tag), None) is not None
                   for s in steps)


class SqlBlockStage(StageProcessor):
    context_aware = False

    def __init__(self, tag: str, op: str, *, read_only: bool) -> None:
        self.tag = tag
        self.op = op
        self.read_only = read_only
        self._header = _header_re(tag)

    def _step(self, dest: Any, inner: str) -> dict:
        query = parse_sql(inner)
        if self.read_only and "$select" not in query:
            raise ValueError(
                "sql{ … } is read-only; use sql_write{ … } for "
                "INSERT/UPDATE/DELETE"
            )
        step: dict = {"op": self.op, "query": query}
        if dest is not None:
            step["to"] = dest
        return step

    def apply(self, steps: List[Any], ctx: ExecutionContext) -> List[Any]:
        out: List[Any] = []
        for s in steps:
            blocks = (list(_find_blocks(s, self._header, self.tag))
                      if isinstance(s, str) and self.tag in s else [])
            if not blocks:
                out.append(s)
            elif len(blocks) == 1 and not (s[:blocks[0][0]] + s[blocks[0][1]:]).strip():
                out.append(self._step(*blocks[0][2:]))      # the whole string is one block
            else:
                parts, pos = [], 0
                for start, end, dest, inner in blocks:
                    parts += [s[pos:start], _text_literal(self._step(dest, inner))]
                    pos = end
                out.append("".join(parts) + s[pos:])
        return out
