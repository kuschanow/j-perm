# j-perm-sql

A [j-perm](https://github.com/kuschanow/j-perm) plugin that builds **parameterised SQL** from j-perm specs and runs it through any executor you supply (a DB-API cursor, an ORM's raw-execute, an async driver). Queries are written as `sql{ … }` / `sql_write{ … }` text blocks or as a JSON tree of `$select`, `$col`, `$val`, … constructs. Data is always bound as parameters, never spliced into the SQL.

## Install

```bash
pip install j-perm-sql
```

Requires `j-perm >= 2.0`. No other runtime dependencies.

## Quick start

```python
from j_perm import EngineBuilder
from j_perm_sql import SqlPlugin, SqlWritePlugin

def run_sql(sql, params):
    # any raw execute: cursor.execute(sql, params); return rows
    ...

engine = (EngineBuilder()
          .use(SqlPlugin(run_sql, paramstyle="qmark"))       # read-only: op "sql", sql{ … }
          .use(SqlWritePlugin(run_sql, paramstyle="qmark"))  # opt-in DML: op "sql_write", sql_write{ … }
          .build())

engine.apply([
    "/rows = sql{ SELECT id, name FROM users WHERE age >= $(/min) ORDER BY name LIMIT 10 }",
    "sql_write{ UPDATE users SET name = $(/name) WHERE id = 1 }",
], source={"min": 18, "name": "Bob"}, dest={})
# run_sql receives:
#   ('SELECT "id", "name" FROM "users" WHERE "age" >= ? ORDER BY "name" LIMIT 10', [18])   → written to /rows
#   ('UPDATE "users" SET "name" = ? WHERE "id" = ?', ['Bob', 1])
```

* **Text blocks**: `[/dest =] sql{ … }` is a statement of the text syntax: it can share a string with other statements (`;` or newline) and sit inside `foreach` / `if` bodies. SQL keywords are case-insensitive; `$(/pointer)` becomes a bound parameter. `sql{ … }` accepts `SELECT` only; `update`/`delete` without `where` must end in `all`.
* **JSON form**: `{"op": "sql", "to": "/rows", "query": {"$select": {…}}}` covers the full `SELECT` surface (joins, subqueries, CTEs, windows, set operations, `LIKE`, `IS NULL`, …) and `$insert` / `$update` / `$delete` for `sql_write`.
* **Dialects**: `paramstyle` (`qmark`, `format`, `numeric`, `named`) or a full `RenderOptions(paramstyle=…, identifier_quote=…, pagination="limit"|"fetch", concat_operator=…)` via `dialect=`.
* **Async**: a coroutine executor registers an async handler — build with `build_async()` and run with `apply_async`.
* **Compilation**: `engine.compile(spec)` compiles SQL steps too; only bound values are re-read per run.
* **Sandboxes**: `sql` and `sql_write` are in the `io` ops group — `policy={"ops": {"deny": ["io"]}}` blocks all database access. Values inside queries are read through pointers, so `read` rules apply.

Full documentation: [Plugin-SQL](https://github.com/kuschanow/j-perm/wiki/Plugin-SQL).

## License

MIT
