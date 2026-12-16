# Plugin: SQL

`j-perm-sql` builds **parameterised SQL** from j-perm specs and runs it through any executor you supply (a DB-API cursor, an ORM's raw-execute, an async driver). Queries are written as `sql{ SELECT … }` / `sql_write{ … }` text blocks or as a JSON tree of `$select`, `$col`, `$val`, … constructs; data always travels as bound parameters, never spliced into the SQL string.

## Install

```bash
pip install j-perm-sql
```

Requires `j-perm >= 2.0`. The text-block parser is generated at development time and shipped as plain Python, so there are no extra runtime dependencies.

## Quick start

```python
import sqlite3
from j_perm import EngineBuilder
from j_perm_sql import SqlPlugin, SqlWritePlugin

conn = sqlite3.connect(":memory:")
conn.row_factory = sqlite3.Row
conn.executescript("""
    CREATE TABLE users (id INTEGER, name TEXT, age INTEGER);
    INSERT INTO users VALUES (1, 'Ann', 31), (2, 'Bob', 17), (3, 'Cid', 45);
""")

def run_sql(sql, params):
    cur = conn.execute(sql, params)
    conn.commit()
    return [dict(r) for r in cur.fetchall()] if cur.description else cur.rowcount

engine = (EngineBuilder()
          .use(SqlPlugin(run_sql, paramstyle="qmark"))       # op "sql" + sql{ … }
          .use(SqlWritePlugin(run_sql, paramstyle="qmark"))  # op "sql_write" + sql_write{ … }
          .build())

engine.apply([
    "/adults = sql{ SELECT id, name FROM users WHERE age >= $(/min) ORDER BY name }",
    "sql_write{ UPDATE users SET age = age + 1 WHERE id = $(/id) }",
    "/bob = sql{ select age from users where id = $(/id) }",
], source={"min": 18, "id": 2}, dest={})
# → {"adults": [{"id": 1, "name": "Ann"}, {"id": 3, "name": "Cid"}], "bob": [{"age": 18}]}
```

The executor receives `('SELECT "id", "name" FROM "users" WHERE "age" >= ? ORDER BY "name"', [18])` for the first query: the value from `/min` is a parameter.

## Installing into an engine

| Entry point | Use |
|---|---|
| `EngineBuilder().use(SqlPlugin(executor, …))` | read-only `SELECT` support: the `sql` operation and the `sql{ … }` block |
| `EngineBuilder().use(SqlWritePlugin(executor, …))` | `INSERT` / `UPDATE` / `DELETE`: the `sql_write` operation and the `sql_write{ … }` block |

Both take the same keyword arguments:

| Argument | Default | Meaning |
|---|---|---|
| `executor` | — | `executor(sql, params) -> result`; the result is written to the step's `to` path |
| `paramstyle` | `"qmark"` | placeholder style: `qmark` (`?`), `format` (`%s`), `numeric` (`$1`), `named` (`:p1`, params become a dict) |
| `dialect` | `None` | a full `RenderOptions` (overrides `paramstyle`) — see [Dialects](#dialects-renderoptions) |
| `op` | `"sql"` / `"sql_write"` | the operation name |
| `text_syntax` | `True` | also register the `sql{ … }` / `sql_write{ … }` text block |

Reading and writing are separate plugins on purpose: with only `SqlPlugin` installed, nothing a spec does can modify the database, and `sql{ … }` rejects DML even when both are installed. Each plugin has its own isolated pipeline; the SQL constructs mean nothing outside the `sql` / `sql_write` operations (`{"$select": …}` used as an ordinary value is just a dict).

More about plugins and builders: [Engine and Builder](Engine-and-Builder), [Extending](Extending).

## Text blocks: `sql{ … }` and `sql_write{ … }`

A `[/dest =] sql{ … }` statement is parsed by the plugin's own SQL parser into an `{"op": "sql", "query": …, "to": "/dest"}` step. Without `/dest =` the result is discarded (typical for writes). A block is a statement like any other: it can share a string with other statements (separated by `;` or a newline) and sit inside `foreach` / `if` / `def` bodies:

```python
engine.apply('/count = len($(/ids)); foreach id in /ids { /rows[] = sql{ select a from t where id = $(&:/id) } }',
             source={"ids": [1, 2]}, dest={})
# two queries: SELECT "a" FROM "t" WHERE "id" = ?  with [1], then with [2]
# → {"count": 2, "rows": [<rows of the 1st query>, <rows of the 2nd query>]}
```

```python
from j_perm import EngineBuilder
from j_perm_sql import SqlPlugin, SqlWritePlugin

calls = []
def record(sql, params):
    calls.append((sql, params))
    return []

engine = EngineBuilder().use(SqlPlugin(record)).use(SqlWritePlugin(record)).build()
engine.apply([
    "/rows = sql{ select u.id, count(*) as n from users u left join orders o on o.user_id = u.id "
    "where u.age >= $(/min) group by u.id having count(*) > 1 order by n desc limit 10 }",
    "sql_write{ insert into audit (event, n) values ($(/event), 1), ('second', 2) }",
    "sql_write{ delete from sessions all }",
], source={"min": 18, "event": "queried"}, dest={})
```

`calls` then holds:

```text
('SELECT "u"."id", count(*) AS "n" FROM "users" AS "u" LEFT JOIN "orders" AS "o" ON "o"."user_id" = "u"."id" WHERE "u"."age" >= ? GROUP BY "u"."id" HAVING count(*) > ? ORDER BY "n" DESC LIMIT 10', [18, 1])
('INSERT INTO "audit" ("event", "n") VALUES (?, ?), (?, ?)', ['queried', 1, 'second', 2])
('DELETE FROM "sessions"', [])
```

What the block grammar covers:

| Statement | Supported |
|---|---|
| `SELECT` | `*` or a column list (`expr [as alias]`, `t.col`, `t.*`, `func(…)`, `count(*)`, `count(distinct x)`), `FROM table [[as] alias]`, `[inner\|left\|right\|full\|cross] JOIN table ON expr`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY expr [asc\|desc]`, `LIMIT n`, `OFFSET n` |
| `INSERT` | `insert into t [(cols)] values (…), (…)` |
| `UPDATE` | `update t set c = expr, … where expr` or `… all` |
| `DELETE` | `delete from t where expr` or `delete from t all` |
| Expressions | `and or not`, `= <> != < <= > >=`, `x in (a, b, …)`, `+ - * / %`, parentheses, numbers, `'strings'` / `"strings"`, `true false null`, `$(/pointer)`, `-- comments` |

Rules:

* **Keywords are case-insensitive** (`SELECT` = `select`, `Left Join` = `left join`); identifiers keep their case. The block tag itself is lowercase: `sql{` / `sql_write{` (spaces before `{` are fine: `sql {`).
* **Values from the document** are written `$(/pointer)` and become bound parameters (`{"$val": {"$ref": …}}`). Literals in the query are bound too (`age >= 18` → `"age" >= ?`, `[18]`). Pointer prefixes inside a block are limited to `@:`, `&:`, `!:` and `_:`.
* **Both quote styles are string values**, not identifiers: `name = "x"` compares with the string `x`. Escape a quote with a backslash (`'it\'s'`); SQL's doubled `''` is not supported.
* **The `WHERE` guard**: `update` / `delete` without a `where` must end in `all`, otherwise it is a syntax error.
* **`sql{ … }` is read-only**: a block that parses to `INSERT`/`UPDATE`/`DELETE` raises `ValueError: sql{ … } is read-only; use sql_write{ … }`.
* **Where a block is recognised**: where a statement may start — at the start of the string, after `;`, a newline, `{` or `}`. `sql{` inside a `"…"` string or a `# …` comment is plain text. A block is a statement, not an expression: `/x = 1 + sql{ … }` is a syntax error.
* **Anything the grammar lacks** — `LIKE`, `IS NULL`, `BETWEEN`, subqueries, `UNION`, CTEs, window functions, schema-qualified tables, a bound `LIMIT` — is available in the [JSON form](#json-query-form). Note that `= null` renders `"x" = ?` with `None`, which never matches in SQL; use `$is_null`.

`text_syntax=False` registers only the operation.

## The `sql` / `sql_write` operations

```json
{"op": "sql",       "query": <SQL construct tree>, "to": "/rows"}
{"op": "sql_write", "query": <DML construct tree>, "to": "/result"}
```

* `query` — the construct tree, rendered to `(sql, params)` by the plugin's isolated pipeline.
* `to` — optional destination pointer (templates allowed); the executor's return value is written there.

## JSON query form

The same query as the first text example, as JSON:

```python
engine.apply({"op": "sql", "to": "/rows", "query": {"$select": {
    "columns": [{"$col": "id"}, {"$col": {"name": "name"}}],
    "from": {"table": "users"},
    "where": {"$gte": [{"$col": "age"}, {"$val": {"$ref": "/min"}}]},
    "order_by": [{"expr": {"$col": "name"}}],
    "limit": 50,
}}}, source={"min": 21}, dest={})
# executor receives: ('SELECT "id", "name" FROM "users" WHERE "age" >= ? ORDER BY "name" LIMIT 50', [21])
```

### Query constructs

| Construct | Form |
|---|---|
| `$select` | `{with?, distinct?, columns?, from?, joins?, where?, group_by?, having?, order_by?, limit?, offset?, fetch?}` |
| `$union` / `$union_all` / `$intersect` / `$except` | `{"$union": [q1, q2, …], order_by?, limit?, …}` |
| `$values` | `{"$values": [[…row…], …]}` — a table source or an `IN` list |

### Expressions

| Construct | Renders |
|---|---|
| `$col` | `{"$col": "id"}` or `{"$col": {"name": "id", "table": "u", "as": "user_id"}}` → `"u"."id" AS "user_id"`; `"*"` for `*` / `"t".*` |
| `$val` | a bound parameter; its content is an ordinary j-perm value (`{"$ref": "/x"}`, `"${/x}"`, `{"$add": […]}`…), evaluated by the normal value pipeline |
| `$func` / `$call` | `{"name": "count", "args": ["*"], "distinct"?, "over"?, "as"?}` → `count(*)` |
| `$cast` | `CAST(expr AS TYPE)` |
| `$case` | searched `CASE WHEN … THEN … [ELSE …] END` |
| `$concat` | `(a \|\| b …)` |
| `$add` `$sub` `$mul` `$div` `$mod` | `(a op b …)` |

A projection item may also be `{"expr": <operand>, "as": "alias"}`.

### Predicates (`where`, `having`, `on`)

`$and` `$or` `$not` · `$eq` `$ne` `$gt` `$gte` `$lt` `$lte` · `$in` / `$not_in` (a list, a pointer to a list, or a subquery) · `$between` / `$not_between` · `$like` / `$not_like` (+ `escape`) · `$is_null` / `$is_not_null` · `$exists` / `$not_exists` · `$any` / `$all` / `$some`.

### FROM, JOIN, GROUP BY, windows, CTEs

* **Table source**: a table name, `{"table", "as"?, "schema"?}`, a nested `$select` / `$values` with `as` (derived table), optionally `"lateral": true`.
* **`joins`**: a list of `{"$join": {"type": "inner|left|right|full|cross", "table", "as"?, "on"? | "using"?, "natural"?}}`.
* **`group_by`**: a list of expressions, or `{"$rollup": […]}`, `{"$cube": […]}`, `{"$grouping_sets": [[…], …]}`.
* **Windows**: `over` on `$func`: `{partition_by?, order_by?, frame?}`, `frame` = `{type: "rows"|"range", start, end?}`, bounds `"unbounded preceding"`, `"current row"`, `{preceding: n}`, ….
* **CTE**: `with: [{name, columns?, recursive?, query}]`.
* **`order_by`** items: `{"expr", "dir"?: "asc"|"desc", "nulls"?: "first"|"last"}`, or a bare operand.
* **`limit` / `offset` / `fetch`** must be integer literals in the spec.

### Write constructs (`sql_write` only)

| Construct | Form | Renders |
|---|---|---|
| `$insert` | `{"into": "users", "columns": ["name", "age"], "values": [[{"$val": "Ann"}, {"$val": 30}]]}` — or `"query": {"$select": …}` instead of `values` | `INSERT INTO "users" ("name", "age") VALUES (?, ?)` |
| `$update` | `{"table": "users", "set": {"visits": {"$add": [{"$col": "visits"}, {"$val": 1}]}}, "where": …}` | `UPDATE "users" SET "visits" = ("visits" + ?) WHERE …` |
| `$delete` | `{"from": "sessions", "where": …}` | `DELETE FROM "sessions" WHERE …` |

`into` / `table` / `from` also accept `{"table": …, "schema": …}`. `$update` / `$delete` without `where` raise unless `"all": true` is given. DDL (`CREATE`/`ALTER`/`DROP`) and non-portable DML (`RETURNING`, upsert, `UPDATE … FROM`) are out of scope.

## Parameters and injection safety

* Data is **always bound**: `$val`, the data side of `$in` / `$between` / `$values`, `$update`'s `set` values and `$insert`'s cells emit a placeholder and append the value to `params`.
* Identifiers (tables, columns, aliases) must match `[A-Za-z_][A-Za-z0-9_]*` and are quoted; anything else raises `ValueError: invalid SQL identifier`.
* Function names, `CAST` types, join types and sort directions are validated against whitelists.
* Parameter values are computed by j-perm itself from the run's data (`$ref`, templates, `dest`/`args`/`temp` pointers) — there is no separate parameter source.

```python
engine.apply({"op": "sql", "query": {"$select": {"from": "t", "where":
    {"$eq": [{"$col": "name"}, {"$val": "x'); DROP TABLE t; --"}]}}}}, source={}, dest={})
# executor receives: ('SELECT * FROM "t" WHERE "name" = ?', ["x'); DROP TABLE t; --"])
```

A list in a JSON `$in` expands to one placeholder per element:

```python
{"$in": [{"$col": "id"}, {"$ref": "/ids"}]}      # source {"ids": [1, 2]} → "id" IN (?, ?)   [1, 2]
```

The text form does the same when the parentheses hold a **single** data expression: `id in ($(/ids))` with `[1, 2, 3]` renders `"id" IN (?, ?, ?)` with `[1, 2, 3]`, and a scalar gives `IN (?)`. Several items, `in (1, $(/x))`, stay a literal list with one placeholder each. An empty list raises `ValueError: $in requires a non-empty value list`.

```python
engine.apply('/r = sql{ select id from t where id in ($(/ids)) }', source={"ids": [1, 2, 3]}, dest={})
# executor receives: ('SELECT "id" FROM "t" WHERE "id" IN (?, ?, ?)', [1, 2, 3])
```

## Dialects (`RenderOptions`)

```python
from j_perm_sql import RenderOptions, SqlPlugin

SqlPlugin(run_sql, dialect=RenderOptions(
    paramstyle="format",       # qmark | format | numeric | named
    identifier_quote="`",      # e.g. MySQL
    pagination="fetch",        # "limit": LIMIT n OFFSET m | "fetch": OFFSET m ROWS FETCH FIRST n ROWS ONLY
    concat_operator="||",      # or "+"
))
```

With that dialect `sql{ select id from t order by id desc limit 10 offset 20 }` renders as

```text
SELECT `id` FROM `t` ORDER BY `id` DESC OFFSET 20 ROWS FETCH FIRST 10 ROWS ONLY
```

and `where a = $(/a) and b = $(/b)` renders per `paramstyle`:

| `paramstyle` | SQL | params |
|---|---|---|
| `qmark` | `WHERE ("a" = ? AND "b" = ?)` | `[1, 2]` |
| `format` | `WHERE ("a" = %s AND "b" = %s)` | `[1, 2]` |
| `numeric` | `WHERE ("a" = $1 AND "b" = $2)` | `[1, 2]` |
| `named` | `WHERE ("a" = :p1 AND "b" = :p2)` | `{"p1": 1, "p2": 2}` |

The renderer emits standard SQL and does not check that the target database supports a feature (`FULL JOIN`, `INTERSECT`, `LATERAL`, `GROUPING SETS`, `NULLS FIRST`, window functions, …).

## Async executors

If the executor is a coroutine function, the plugin registers an async handler. Build the engine with `build_async()` and run it with `apply_async`:

```python
async def run_sql(sql, params):          # e.g. an asyncpg pool
    async with pool.acquire() as conn:
        return await conn.fetch(sql, *params)

engine = EngineBuilder().use(SqlPlugin(run_sql, paramstyle="numeric")).build_async()
rows = await engine.apply_async('/rows = sql{ select id from users }', source={}, dest={})
```

A plain (sync) executor works on an async engine too. An async executor on a sync engine (`build()` + `apply`) does not work: the run raises `TypeError: AsyncSqlHandler is async (e.g. a plugin built with an async executor): build the engine with .build_async() and call apply_async()`. See [Async](Async).

## Compilation

`sql` / `sql_write` steps compile like any other step ([Compilation](Compilation)): the `query` subtree is compiled against the plugin's pipeline, and on each run only the `$val` data is re-read from the context.

```python
compiled = engine.compile(['/rows = sql{ select id from users where id = $(/wanted) }'])
compiled.apply(source={"wanted": 1}, dest={})   # SELECT "id" FROM "users" WHERE "id" = ?   [1]
compiled.apply(source={"wanted": 2}, dest={})   # same SQL, [2]
```

## Sandboxes

* **Operations**: `sql` and `sql_write` (or your custom `op` names) are in the `io` group of the `ops` restriction, so one rule blocks all database access:

  ```python
  engine.apply(spec, source=…, dest=…, policy={"ops": {"deny": ["io"]}})
  # AccessDeniedError: sandbox: ops 'sql' is not allowed here
  ```

  Deny a single operation by name: `{"ops": {"deny": ["sql_write"]}}`. Inside a spec: `sandbox(ops: deny("io")) { … }`.
* **Reads**: values in a query are read through ordinary pointers, so `read` rules apply — `policy={"read": {"deny": ["/age"]}}` makes `where age >= $(/age)` fail with `AccessDeniedError: sandbox: read source:/age is not allowed here`.
* **Constructs**: the SQL constructs (`$select`, `$col`, `$val`, …) are not reported to the `constructs` restriction, so `{"constructs": {"allow": []}}` does not block a query by itself; core constructs used for values inside it (`$ref` from `$(/x)`, `$add`, …) are still checked.

Details in [Sandboxes](Sandboxes) and [Security and Limits](Security-and-Limits).
