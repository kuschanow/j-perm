"""Exception hierarchy of j-perm.

Everything j-perm raises on purpose derives from :class:`JPermError`:

* :class:`JPermError` — the base class; also what ``$raise`` raises.
* :class:`LimitExceededError` — a resource / DoS limit (see ``Limits``) was hit.
  A branch of its own: no limit error is a ``ValueError``, ``RuntimeError``,
  ``RecursionError`` or ``TimeoutError``, so ``except ValueError`` around a run
  never mistakes a hit limit for bad input.  Subclasses name the kind of
  limit: size (:class:`LimitValueError`), count (:class:`LimitRuntimeError`),
  depth (:class:`LimitRecursionError`), time (:class:`LimitTimeoutError`).
* :class:`~j_perm.text.TextSyntaxError` — text syntax that does not parse
  (also a :class:`SyntaxError`).

Errors from a failed step additionally carry ``exc.j_perm_stack``: the
language-level call stack (outermost step first), also shown as a note in the
traceback on Python 3.11+.
"""
from __future__ import annotations

import difflib
from collections.abc import Iterable

__all__ = [
    "JPermError",
    "PathNotFoundError",
    "NamespaceError",
    "UnknownConstructError",
    "AccessDeniedError",
    "FATAL_ERRORS",
    "LimitExceededError",
    "LimitValueError",
    "LimitRuntimeError",
    "LimitRecursionError",
    "LimitTimeoutError",
    "RunTimeoutError",
]


class JPermError(Exception):
    """Base class of every error j-perm raises deliberately."""


class PathNotFoundError(JPermError, KeyError, IndexError):
    """A pointer does not resolve: missing key, index out of range, or a path
    that goes through a scalar.  Also a ``KeyError`` and an ``IndexError``.

    Attributes: ``path`` (the pointer) and ``at`` (the segment that failed).
    """

    def __init__(self, path: str, at: str, reason: str) -> None:
        super().__init__(f"path {path!r} not found: {reason}")
        self.path = path
        self.at = at

    def __str__(self) -> str:  # KeyError would quote the message
        return str(self.args[0])


class NamespaceError(JPermError, ValueError):
    """Unknown namespace in a pointer, a write to a read-only namespace, or a
    bad / clashing namespace name."""


class UnknownConstructError(JPermError, ValueError):
    """A dict in a spec has a ``$name`` key but no known construct — a typo, a
    construct that is not installed, or data that needs ``$raw``.

    Attributes: ``key`` (the unknown key).
    """

    def __init__(self, key: str, known: Iterable[str] = ()) -> None:
        close = difflib.get_close_matches(key, sorted(known), n=1)
        hint = f" (did you mean {close[0]!r}?)" if close else ""
        super().__init__(f"unknown construct {key!r}{hint}; if it is data, "
                         f'wrap the dict: {{"$raw": {{"{key}": …}}}}')
        self.key = key


class AccessDeniedError(JPermError, PermissionError):
    """A sandbox does not allow this access (``kind`` + ``subject``)."""

    def __init__(self, kind: str, subject: str) -> None:
        super().__init__(f"sandbox: {kind} {subject} is not allowed here")
        self.kind = kind
        self.subject = subject


class LimitExceededError(JPermError):
    """A configured resource limit was exceeded (catch this for all limits)."""


class LimitValueError(LimitExceededError):
    """A size / magnitude limit (string length, item count, number size)."""


class LimitRuntimeError(LimitExceededError):
    """An execution-count limit (``max_operations``, loop iterations)."""


class LimitRecursionError(LimitExceededError):
    """A depth limit (function recursion, value evaluation depth)."""


class LimitTimeoutError(LimitExceededError):
    """A time limit (one regex call, a whole run)."""


class RunTimeoutError(LimitTimeoutError):
    """The run exceeded its time limit (``Limits(run={"timeout": …})`` or
    ``apply(…, timeout=…)``).

    Attributes: ``timeout`` (the limit, in seconds).
    """

    def __init__(self, timeout: float) -> None:
        super().__init__(f"the run exceeded its time limit of {timeout}s")
        self.timeout = timeout


def python_stack_exhausted(depth: int) -> LimitRecursionError:
    """The error used when CPython's own stack runs out before j-perm's limit."""
    return LimitRecursionError(
        f"function nesting depth {depth} exhausted the Python stack; lower "
        f"Limits(run={{'max_function_recursion_depth': ...}}) or raise sys.setrecursionlimit()"
    )


#: errors a default / ``ignore_missing`` must never turn into a value: a denied
#: access, an exceeded limit, an unknown namespace.
FATAL_ERRORS = (AccessDeniedError, LimitExceededError, NamespaceError)
