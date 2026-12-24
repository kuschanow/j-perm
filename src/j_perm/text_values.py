"""How values are written when they become part of a string.

A value spliced into a longer string (``"p, ${/n}"``), joined by ``$concat`` /
``$str_join`` or cast with ``str`` (``"${str:/n}"``, ``str(...)`` in text) is
rendered by one :class:`TextRenderer`, configured on the core language::

    EngineBuilder(core=CorePlugin(text_values={None: "null", True: "yes", False: "no"},
                                  text_containers="json"))

* ``text_values`` — the text for ``None``, ``True`` and ``False``; any string.
  Keys left out keep the default (``"None"``, ``"True"``, ``"False"``).
* ``text_containers`` — how lists and dicts are written:

  - ``"values"`` (default): Python-style brackets, strings in quotes, and
    ``None`` / ``True`` / ``False`` from ``text_values`` (with the defaults this
    is exactly ``repr``);
  - ``"json"``: JSON (``null``, ``true``, double quotes), whatever ``text_values`` says;
  - ``"python"``: ``repr``, whatever ``text_values`` says.

Strings are inserted as they are and numbers use ``str()``.
"""
from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any, Optional

__all__ = ["TextRenderer", "DEFAULT_TEXT_VALUES", "TEXT_CONTAINER_STYLES", "DEFAULT_RENDERER"]

#: The text of ``None`` / ``True`` / ``False`` when nothing else is configured.
DEFAULT_TEXT_VALUES = {None: "None", True: "True", False: "False"}

#: Accepted values of ``text_containers``.
TEXT_CONTAINER_STYLES = ("values", "json", "python")

_SINGLETONS = (None, True, False)


class TextRenderer:
    """Renders any value as text; see the module docstring.  Immutable."""

    __slots__ = ("_none", "_true", "_false", "containers")

    def __init__(self, values: Optional[Mapping[Any, str]] = None,
                 containers: str = "values") -> None:
        if containers not in TEXT_CONTAINER_STYLES:
            raise ValueError(f"text_containers must be one of {', '.join(map(repr, TEXT_CONTAINER_STYLES))}, "
                             f"got {containers!r}")
        merged = dict(DEFAULT_TEXT_VALUES)
        for key, text in (values or {}).items():
            # identity, not equality: 1 == True and 0 == False in Python
            if not any(key is s for s in _SINGLETONS):
                raise ValueError(f"text_values keys are None, True and False, got {key!r}")
            if not isinstance(text, str):
                raise TypeError(f"text_values[{key!r}] must be a string, got {type(text).__name__}")
            merged[key] = text
        self._none, self._true, self._false = merged[None], merged[True], merged[False]
        self.containers = containers

    @property
    def values(self) -> dict:
        """The text of ``None`` / ``True`` / ``False``."""
        return {None: self._none, True: self._true, False: self._false}

    def __eq__(self, other: object) -> bool:
        return (isinstance(other, TextRenderer) and self.values == other.values
                and self.containers == other.containers)

    def __hash__(self) -> int:
        return hash((self._none, self._true, self._false, self.containers))

    def __repr__(self) -> str:
        return f"TextRenderer(values={self.values!r}, containers={self.containers!r})"

    def __call__(self, value: Any) -> str:
        if isinstance(value, str):
            return value
        if value is None:
            return self._none
        if value is True:
            return self._true
        if value is False:
            return self._false
        if isinstance(value, (Mapping, list, tuple)):
            if self.containers == "json":
                return json.dumps(value, ensure_ascii=False, default=str)
            if self.containers == "python":
                return repr(value)
            return self._inner(value)
        return str(value)

    def _inner(self, value: Any) -> str:
        """A value inside a container, Python-style with the configured singletons."""
        if value is None:
            return self._none
        if value is True:
            return self._true
        if value is False:
            return self._false
        if isinstance(value, Mapping):
            return "{" + ", ".join(f"{self._inner(k)}: {self._inner(v)}"
                                   for k, v in value.items()) + "}"
        if isinstance(value, list):
            return "[" + ", ".join(self._inner(v) for v in value) + "]"
        if isinstance(value, tuple):
            body = ", ".join(self._inner(v) for v in value)
            return "(" + body + ("," if len(value) == 1 else "") + ")"
        return repr(value)


#: The renderer of an engine built without ``text_values`` / ``text_containers``.
DEFAULT_RENDERER = TextRenderer()
