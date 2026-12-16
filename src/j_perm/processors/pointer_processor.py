"""PointerProcessor — pointers with a namespace prefix, delegated to a ValueResolver.

A pointer is ``[<namespace>:]<path>`` (see :mod:`j_perm.namespaces`)::

    processor.get("/data", ctx)          # source (default for reads)
    processor.get("dest:/user", ctx)     # or d:/user, @:/user
    processor.get("secrets:/key", ctx)   # a host / script namespace
    processor.set("/out", ctx, 1)        # dest (default for writes)
    processor.set("temp:/x", ctx, 1)     # any writable namespace

Every access passes through ``ctx.engine.guard_path`` so a sandbox can allow
or deny it.
"""

from __future__ import annotations

from typing import Any, Tuple

from j_perm.core import ValueProcessor, ExecutionContext
from j_perm.errors import NamespaceError


class PointerProcessor(ValueProcessor):
    """Processes namespace-prefixed pointers and delegates to the ValueResolver."""

    # -- addressing -----------------------------------------------------------

    def split(self, pointer: str, ctx: ExecutionContext, *, write: bool = False) -> tuple:
        """``pointer`` → ``(namespace, path)`` (see :meth:`NamespaceTable.split`)."""
        return ctx.engine.namespaces.split(pointer, ctx, write=write)

    def resolve(self, path: str, ctx: ExecutionContext) -> Tuple[str, Any]:
        """``pointer`` → ``(path, root)`` for reading (checks the sandbox)."""
        ns, p = self.split(path, ctx)
        ctx.engine.guard_path(ctx, "read", ns, p)
        return p, ns.root(ctx)

    def _write_target(self, pointer: str, ctx: ExecutionContext, access: str) -> tuple:
        ns, p = self.split(pointer, ctx, write=True)
        if not ns.writable:
            raise NamespaceError(f"namespace {ns.name!r} is read-only ({pointer!r})")
        ctx.engine.guard_path(ctx, access, ns, p)
        return ns, p

    def read_pointer(self, pointer: str, ctx: ExecutionContext) -> str:
        """The pointer that *reads* the location a write to *pointer* targets
        (a pointer without prefix writes to ``dest``, so it reads ``dest:``)."""
        ns, p = self.split(pointer, ctx, write=True)
        return f"{ns.name}:{p}"

    def check_write(self, pointer: str, ctx: ExecutionContext) -> None:
        """Raise unless *pointer* may be written (used by in-place updates)."""
        self._write_target(pointer, ctx, "write")

    # -- access ---------------------------------------------------------------

    def get(self, pointer: str, ctx: ExecutionContext) -> Any:
        """Value at *pointer* (``PathNotFoundError`` if it does not resolve)."""
        processed_path, data_source = self.resolve(pointer, ctx)
        return ctx.engine.resolver.get(processed_path, data_source)

    def set(self, pointer: str, ctx: ExecutionContext, value: Any) -> None:
        """Write *value* at *pointer* (default namespace: ``dest``)."""
        ns, p = self._write_target(pointer, ctx, "write")
        if p in ("", "/", "."):
            ns.set_root(ctx, value)
            return
        ctx.engine.resolver.set(p, ns.root(ctx, for_write=True), value)

    def delete(self, pointer: str, ctx: ExecutionContext, ignore_missing: bool = False) -> None:
        """Remove the value at *pointer* (default namespace: ``dest``)."""
        ns, p = self._write_target(pointer, ctx, "write")
        root = ns.root(ctx, for_write=True)
        if ignore_missing and not ctx.engine.resolver.exists(p, root):
            return
        ctx.engine.resolver.delete(p, root)

    def exists(self, pointer: str, ctx: ExecutionContext) -> bool:
        """``True`` if *pointer* resolves."""
        processed_path, data_source = self.resolve(pointer, ctx)
        return ctx.engine.resolver.exists(processed_path, data_source)
