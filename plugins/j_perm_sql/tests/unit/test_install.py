"""Tests for SqlPlugin / SqlWritePlugin: handler selection, op, dialect."""
import pytest
from j_perm import EngineBuilder, build_default_engine

from j_perm_sql import RenderOptions, SqlPlugin, SqlWritePlugin
from j_perm_sql.handler import AsyncSqlHandler, SqlHandler
from j_perm_sql.pipeline import SQL_WRITE_PIPELINE_NAME


def _registered_handler(engine, op="sql"):
    node = engine.main_pipeline.registry.resolve({"op": op})[0]
    return node


class TestHandlerSelection:
    def test_sync_executor_registers_sync_handler(self):
        engine = EngineBuilder().use(SqlPlugin(lambda sql, params: None)).build()
        assert isinstance(_registered_handler(engine), SqlHandler)

    def test_async_executor_registers_async_handler(self):

        async def executor(sql, params):
            return None

        engine = EngineBuilder().use(SqlPlugin(executor)).build()
        assert isinstance(_registered_handler(engine), AsyncSqlHandler)



class TestEndToEnd:
    def test_sync_apply(self):
        calls = []
        engine = EngineBuilder().use(SqlPlugin(lambda s, p: calls.append((s, p)) or [{"id": 1}])).build()
        out = engine.apply(
            {"op": "sql", "to": "/rows", "query": {"$select": {"from": {"table": "t"}}}},
            source={}, dest={},
        )
        assert out == {"rows": [{"id": 1}]}
        assert calls[0] == ('SELECT * FROM "t"', [])

    @pytest.mark.asyncio
    async def test_async_apply(self):
        calls = []

        async def executor(sql, params):
            calls.append((sql, params))
            return [{"id": 2}]

        engine = EngineBuilder().use(SqlPlugin(executor)).build()
        out = await engine.apply_async(
            {"op": "sql", "to": "/rows", "query": {"$select": {"from": {"table": "t"}}}},
            source={}, dest={},
        )
        assert out == {"rows": [{"id": 2}]}

    def test_custom_op_name(self):
        engine = EngineBuilder().use(SqlPlugin(lambda s, p: "ok", op="query")).build()
        assert isinstance(_registered_handler(engine, "query"), SqlHandler)


class TestDialectAndParamstyle:
    def test_paramstyle(self):
        calls = []
        engine = EngineBuilder().use(SqlPlugin(lambda s, p: calls.append((s, p)), paramstyle="numeric")).build()
        engine.apply(
            {"op": "sql", "query": {"$select": {"from": {"table": "t"},
                                                "where": {"$eq": [{"$col": "id"}, {"$val": 1}]}}}},
            source={}, dest={},
        )
        assert calls[0][0] == 'SELECT * FROM "t" WHERE "id" = $1'

    def test_dialect_overrides_paramstyle(self):
        calls = []
        engine = EngineBuilder().use(SqlPlugin(lambda s, p: calls.append((s, p)), paramstyle="qmark", dialect=RenderOptions(identifier_quote="`"))).build()
        engine.apply(
            {"op": "sql", "query": {"$select": {"columns": ["id"], "from": {"table": "t"}}}},
            source={}, dest={},
        )
        assert calls[0][0] == "SELECT `id` FROM `t`"


class TestInstallSqlWrite:
    def test_sync_executor_registers_sync_handler(self):
        engine = EngineBuilder().use(SqlWritePlugin(lambda sql, params: None)).build()
        assert isinstance(_registered_handler(engine, "sql_write"), SqlHandler)

    def test_async_executor_registers_async_handler(self):

        async def executor(sql, params):
            return None

        engine = EngineBuilder().use(SqlWritePlugin(executor)).build()
        assert isinstance(_registered_handler(engine, "sql_write"), AsyncSqlHandler)

    def test_registers_write_pipeline(self):
        engine = EngineBuilder().use(SqlWritePlugin(lambda s, p: None)).build()
        assert SQL_WRITE_PIPELINE_NAME in engine._pipelines


    def test_custom_op_name(self):
        engine = EngineBuilder().use(SqlWritePlugin(lambda s, p: "ok", op="dml")).build()
        assert isinstance(_registered_handler(engine, "dml"), SqlHandler)

    def test_sync_insert_end_to_end(self):
        calls = []
        engine = EngineBuilder().use(SqlWritePlugin(lambda s, p: calls.append((s, p)) or {"rowcount": 1})).build()
        out = engine.apply(
            {"op": "sql_write", "to": "/res", "query": {"$insert": {
                "into": "users", "columns": ["name"], "values": [[{"$val": "Ann"}]]}}},
            source={}, dest={},
        )
        assert out == {"res": {"rowcount": 1}}
        assert calls[0] == ('INSERT INTO "users" ("name") VALUES (?)', ["Ann"])

    @pytest.mark.asyncio
    async def test_async_update_end_to_end(self):
        calls = []

        async def executor(sql, params):
            calls.append((sql, params))
            return {"rowcount": 2}

        engine = EngineBuilder().use(SqlWritePlugin(executor)).build()
        out = await engine.apply_async(
            {"op": "sql_write", "to": "/res", "query": {"$update": {
                "table": "users", "set": {"active": {"$val": False}}, "all": True}}},
            source={}, dest={},
        )
        assert out == {"res": {"rowcount": 2}}
        assert calls[0] == ('UPDATE "users" SET "active" = ?', [False])

    def test_install_write_only_without_read(self):
        """Write install is self-contained: subqueries resolve without SqlPlugin."""
        calls = []
        engine = EngineBuilder().use(SqlWritePlugin(lambda s, p: calls.append((s, p)))).build()
        engine.apply(
            {"op": "sql_write", "query": {"$insert": {
                "into": "t", "query": {"$select": {"columns": ["id"], "from": {"table": "src"}}}}}},
            source={}, dest={},
        )
        assert calls[0][0] == 'INSERT INTO "t" SELECT "id" FROM "src"'

    def test_paramstyle_applies_to_dml(self):
        calls = []
        engine = EngineBuilder().use(SqlWritePlugin(lambda s, p: calls.append((s, p)), paramstyle="numeric")).build()
        engine.apply(
            {"op": "sql_write", "query": {"$delete": {
                "from": "t", "where": {"$eq": [{"$col": "id"}, {"$val": 7}]}}}},
            source={}, dest={},
        )
        assert calls[0] == ('DELETE FROM "t" WHERE "id" = $1', [7])
