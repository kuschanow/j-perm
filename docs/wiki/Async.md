# Async

Every engine has an async twin built from the same registrations: `EngineBuilder().build_async()` (or `build_default_async_engine()`), driven with `await engine.apply_async(...)`. Async handlers and constructs are awaited wherever they appear, whether as a step, inside a loop body or a function, or deep inside a value. `foreach` gains a **parallel** mode that runs iterations concurrently.

- [Building and running](#building-and-running)
- [Async operations and constructs](#async-operations-and-constructs)
- [Parallel `foreach`](#parallel-foreach)
- [Async plugins: SQL with a coroutine executor](#async-plugins-sql-with-a-coroutine-executor)
- [Async API reference](#async-api-reference)
- [Pitfalls](#pitfalls)

## Building and running

```python
import asyncio
from j_perm import build_default_async_engine

engine = build_default_async_engine()
asyncio.run(engine.apply_async("/x = $(/a) + 1", source={"a": 1}, dest={}))
# {'x': 2}
```

The async engine understands exactly the same specs as the sync one, including JSON, text syntax, compilation, sandboxes and namespaces, and gives the same results. Only the entry points are coroutines.

## Async operations and constructs

An operation handler subclasses `AsyncActionHandler`. A construct is an `async def fn(node, ctx)`. Inside them, evaluate values with `await ctx.engine.process_value_async(...)`:

```python
from j_perm import EngineBuilder, AsyncActionHandler

async def fetch_user(uid):          # stands in for an HTTP / DB call
    await asyncio.sleep(0.1)
    return {"id": uid, "name": f"user{uid}"}

class Fetch(AsyncActionHandler):
    async def execute(self, step, ctx):
        uid = await ctx.engine.process_value_async(step["id"], ctx)
        to = await ctx.engine.process_value_async(step["to"], ctx)
        ctx.engine.processor.set(to, ctx, await fetch_user(uid))
        return ctx.dest

async def user_construct(node, ctx):
    return await fetch_user(await ctx.engine.process_value_async(node["$user"], ctx))

engine = (EngineBuilder()
          .add_op("fetch", Fetch())
          .add_construct("$user", user_construct)
          .build_async())
await engine.apply_async([{"op": "fetch", "id": 1, "to": "/a"}, {"/b": {"$user": 2}}],
                         source={}, dest={})
# {'a': {'id': 1, 'name': 'user1'}, 'b': {'id': 2, 'name': 'user2'}}
```

Sync handlers and constructs also work on an async engine: they are called directly, and a construct's result is awaited only if it is awaitable. A component that must behave differently in each mode is registered with a factory, `add_op("x", factory=lambda bctx: AsyncX() if bctx.is_async else X())`, so one plugin serves both engines (see [Engine-and-Builder](Engine-and-Builder#buildcontext-and-factories)).

## Parallel `foreach`

On an async engine, `"parallel": true` runs the iterations of a `foreach` concurrently with `asyncio.gather`. `"concurrency": N` bounds how many run at once (a semaphore). Both are evaluated, so they may be templates.

```python
spec = {"op": "foreach", "in": "/ids", "as": "id", "parallel": True, "concurrency": 10,
        "do": [{"/users[]": {"$user": "${&:/id}"}}]}

await engine.apply_async(spec, source={"ids": list(range(1, 21))}, dest={"users": []})
# 20 users, in input order — about 0.2 s (each fetch sleeps 0.1 s, 10 at a time)
# the same spec with "parallel": false takes about 2.0 s
```

### How results are combined

Each iteration runs on its **own fresh `{}` dest** and its own `args` frame (the loop variable). It does not see the document built so far, nor what other iterations write. When all iterations have finished, their result documents are folded into the real dest **in input order**, using a deep merge:

| Both sides are | Result |
|---|---|
| dicts | merged key by key (recursively) |
| lists | the iteration's list is **appended** |
| anything else | the iteration's value replaces the old one (the last iteration in input order wins) |

```python
spec = {"op": "foreach", "in_value": [1, 2, 3], "as": "n", "parallel": True, "do": [
    {"/count": "${&:/n}"},                         # scalar: last in input order wins
    {"/by_n/${&:/n}": {"$mul": ["${&:/n}", 10]}},  # dicts: merged
    {"/all[]": "${&:/n}"},                         # lists: concatenated in input order
]}
await engine.apply_async(spec, source={}, dest={"all": [0]})
# {'all': [0, 1, 2, 3], 'count': 3, 'by_n': {'1': 10, '2': 20, '3': 30}}

spec = {"op": "foreach", "in_value": [1, 2], "as": "n", "parallel": True,
        "do": [{"/seen": {"$ref": "@:/start", "$default": "not visible"}}]}
await engine.apply_async(spec, source={}, dest={"start": 1})
# {'start': 1, 'seen': 'not visible'}     ← a branch's dest: starts empty
```

So write branch bodies as *deltas*: append with `/list[]`, key results by the loop variable (`/by_id/${&:/id}`), or set scalars that every branch agrees on. To read the document built before the loop, copy what you need into the loop input, or read it from `source`, host namespaces or `temp:`.

### Rules

- **`$break` / `$continue` are not allowed** in a parallel body. They raise `ValueError: $break/$continue is not supported in parallel foreach`, and the dest is restored.
- **Errors:** if any branch fails, the whole `foreach` fails and the dest is restored to its state before the loop. Other branches are not cancelled explicitly; `asyncio.gather` raises the first error.

  ```python
  spec = [{"/before": 1}, {"op": "try", "do": [
      {"op": "foreach", "in_value": [1, 2], "as": "n", "parallel": True,
       "do": [{"/x[]": "${&:/n}"}, {"$raise": "boom"}]}],
      "except": [{"/caught": "${&:/_error_message}"}]}]
  await engine.apply_async(spec, source={}, dest={})
  # {'before': 1, 'caught': 'boom'}       ← no partial /x
  ```

- `$return` and `$exit` inside a branch propagate as usual.
- **Shared state:** branches share the run's limits, so `max_operations` counts every branch's steps towards one total. They also share `run`-scoped namespaces (host and script namespaces) and the `temp:` root object. Writes there from several branches interleave, so avoid them or make them order-independent.
- **Sandboxes and call stacks are per branch.** Each branch has its own sandbox stack and function call stack, so a `$sandbox` opened inside one branch restricts only that branch and never its siblings. A `$sandbox` around the loop (or `apply(policy=…)`) applies to every branch. See [Sandboxes](Sandboxes#async-and-parallel-foreach).
- `foreach` limits (`max_foreach_items`) apply as usual.
- On a **sync** engine, `parallel` and `concurrency` are ignored and the loop runs sequentially. The same spec therefore works on both engines; only the merge semantics above differ from a sequential loop.

## Async plugins: SQL with a coroutine executor

[Plugin-SQL](Plugin-SQL) chooses its handler by the executor: a coroutine function registers the async `op: sql` handler. Combined with a parallel `foreach`, independent queries run concurrently:

```python
from j_perm import EngineBuilder, AccessDeniedError
from j_perm_sql import SqlPlugin

async def run_sql(sql, params):         # e.g. an asyncpg / aiosqlite call
    await asyncio.sleep(0.05)
    return [{"id": params[0], "total": params[0] * 100}]

engine = EngineBuilder().use(SqlPlugin(run_sql, paramstyle="qmark")).build_async()

spec = {"op": "foreach", "in": "/ids", "as": "id", "parallel": True, "concurrency": 4, "do": [
    {"op": "sql", "to": "/orders/${&:/id}", "query": {"$select": {
        "columns": [{"$col": {"name": "id"}}, {"$col": {"name": "total"}}],
        "from": {"table": "orders"},
        "where": {"$eq": [{"$col": {"name": "id"}}, {"$val": "${&:/id}"}]}}}}]}

await engine.apply_async(spec, source={"ids": [1, 2, 3]}, dest={})
# {'orders': {'1': [{'id': 1, 'total': 100}], '2': [{'id': 2, 'total': 200}],
#             '3': [{'id': 3, 'total': 300}]}}
# run_sql received: ('SELECT "id", "total" FROM "orders" WHERE "id" = ?', [1]), …

await engine.apply_async(spec, source={"ids": [1]}, dest={}, policy={"ops": {"deny": ["io"]}})
# AccessDeniedError: sandbox: ops 'sql' is not allowed here
```

A coroutine executor needs an async engine. On a sync engine the run fails with a `TypeError` that tells you to build with `.build_async()` (see [Pitfalls](#pitfalls)).

## Async API reference

| Sync | Async |
|---|---|
| `EngineBuilder.build()` | `EngineBuilder.build_async()` |
| `build_default_engine()` | `build_default_async_engine()` |
| `engine.apply(...)` | `await engine.apply_async(...)` |
| `compiled.apply(...)` | `await compiled.apply_async(...)` (see [Compilation](Compilation)) |
| `engine.process_value(v, ctx)` | `await engine.process_value_async(v, ctx)` |
| `engine.run_script_in_context(spec, ctx)` | `await engine.run_script_in_context_async(spec, ctx)` |
| `engine.apply_to_context(spec, ctx)` | `await engine.apply_to_context_async(spec, ctx)` |
| `engine.run_body(spec, ctx)` | `await engine.run_body_async(spec, ctx)` |
| `engine.run_pipeline(name, spec, ctx)` | `await engine.run_pipeline_async(name, spec, ctx)` |
| `ActionHandler.execute` | `AsyncActionHandler.execute` (`async def`) |
| `Compound.execute_compiled` | `Compound.execute_compiled_async` |
| `StageProcessor` / `Middleware` | `AsyncStageProcessor` / `AsyncMiddleware` |

`apply_async`, `compile` and `make_context` take the same arguments as their sync counterparts (`namespaces=`, `policy=`, `timeout=`). With a time limit an `await` that lasts too long is cancelled and the run raises `RunTimeoutError`.

## Pitfalls

- **Use `process_value_async` in async code.** Calling the sync `process_value` from a handler on an async engine only works as long as nothing in the value needs awaiting.
- **Do not run async handlers on a sync engine.** An `AsyncActionHandler` (for example, `SqlPlugin` with a coroutine executor) on an engine from `build()` raises `TypeError: <Handler> is async (e.g. a plugin built with an async executor): build the engine with .build_async() and call apply_async()`. Do what it says.
- **Parallel branches start from an empty dest.** A branch that reads `@:/…` sees only what it wrote itself. See [How results are combined](#how-results-are-combined).
- **Constructs passed as a mapping are used as is.** `CorePlugin(constructs=["refs", "collections"])` (group or construct names) gets the async twins under `build_async()`, but handlers in a `{"$name": fn}` mapping are installed unchanged, so pass async-capable ones for an async engine (see [Engine-and-Builder](Engine-and-Builder#choosing-the-constructs)).
