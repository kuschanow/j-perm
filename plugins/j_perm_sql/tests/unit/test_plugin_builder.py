"""SqlPlugin / SqlWritePlugin through EngineBuilder."""
from j_perm import EngineBuilder

from j_perm_sql import SqlPlugin, SqlWritePlugin


def _recorder(result):
    calls = []

    def executor(sql, params):
        calls.append((sql, params))
        return result

    return executor, calls


def test_sql_plugin_sync():
    ex, calls = _recorder([{"id": 1}])
    eng = EngineBuilder().use(SqlPlugin(ex)).build()
    out = eng.apply('/rows = sql{ SELECT id FROM users WHERE age >= 18 }', source={}, dest={})
    assert out == {"rows": [{"id": 1}]}
    assert calls[0][0].startswith('SELECT "id" FROM "users"')


def test_both_plugins_and_custom_op_without_text():
    ex, calls = _recorder({"rowcount": 1})
    eng = (EngineBuilder()
           .use(SqlPlugin(ex, paramstyle="format", op="q", text_syntax=False))
           .use(SqlWritePlugin(ex, paramstyle="format"))
           .build())
    eng.apply({"op": "q", "to": "/r", "query": {"$select": {
        "columns": [{"$col": {"name": "id"}}], "from": {"table": "t"}}}}, source={}, dest={})
    eng.apply('sql_write{ DELETE FROM t WHERE id = 1 }', source={}, dest={})
    assert [c[0].split()[0] for c in calls] == ["SELECT", "DELETE"]
    assert "%s" in calls[1][0]


async def test_async_executor_on_async_engine():
    calls = []

    async def ex(sql, params):
        calls.append(sql)
        return [{"n": 1}]

    eng = EngineBuilder().use(SqlPlugin(ex)).build_async()
    out = await eng.apply_async('/rows = sql{ SELECT n FROM t }', source={}, dest={})
    assert out == {"rows": [{"n": 1}]} and len(calls) == 1


def test_sandbox_io_group_and_read_rules():
    import pytest
    from j_perm.errors import AccessDeniedError
    from j_perm_sql import install_sql

    ex, calls = _recorder([{"id": 1}])
    eng = EngineBuilder().use(SqlPlugin(ex)).use(SqlWritePlugin(ex)).build()
    assert eng.restrictions["ops"].groups["io"] == frozenset({"sql", "sql_write"})
    with pytest.raises(AccessDeniedError, match="ops 'sql'"):
        eng.apply('/rows = sql{ SELECT id FROM users }', source={}, dest={},
                  policy={"ops": {"deny": ["io"]}})
    # values in a query are read through pointers: read rules apply
    with pytest.raises(AccessDeniedError, match="read source:/age"):
        eng.apply('/rows = sql{ SELECT id FROM users WHERE age >= $(/age) }',
                  source={"age": 1}, dest={}, policy={"read": {"deny": ["/age"]}})
    # SQL constructs themselves are not reported as constructs
    eng.apply('/rows = sql{ SELECT id FROM users }', source={}, dest={},
              policy={"constructs": {"allow": []}})


    patched = install_sql(EngineBuilder().build(), ex, op="q")
    assert "q" in patched.restrictions["ops"].groups["io"]


def test_plugins_without_core_skip_the_group():
    from j_perm_sql import install_sql
    ex, _ = _recorder([])
    eng = EngineBuilder(core=False).use(SqlPlugin(ex)).build()
    assert "ops" not in eng.restrictions
    install_sql(eng, ex, op="q")  # no restrictions on the engine: nothing to extend
