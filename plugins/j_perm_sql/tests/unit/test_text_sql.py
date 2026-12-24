"""Tests for the SQL text syntax (parse_sql + sql{ } / sql_write{ } stages)."""
import pytest

from j_perm import CorePlugin, EngineBuilder, build_default_engine
from j_perm_sql import SqlPlugin, SqlWritePlugin
from j_perm_sql.text import parse_sql


# ───────────────────────── parse_sql: SELECT ───────────────────────────────

def test_select_star():
    assert parse_sql("select * from t") == {"$select": {"from": {"table": "t"}}}


def test_select_columns():
    assert parse_sql("select id, name from t")["$select"]["columns"] == [
        {"$col": {"name": "id"}}, {"$col": {"name": "name"}}]


def test_col_table_qualified():
    assert parse_sql("select u.id from users u")["$select"] == {
        "columns": [{"$col": {"table": "u", "name": "id"}}],
        "from": {"table": "users", "as": "u"}}


def test_col_alias():
    assert parse_sql("select name as nm from t")["$select"]["columns"] == [
        {"$col": {"name": "name", "as": "nm"}}]


def test_func_alias_and_star():
    q = parse_sql("select COUNT(*) as n from t")["$select"]["columns"][0]
    assert q == {"$func": {"name": "COUNT", "args": ["*"], "as": "n"}}


def test_func_args_and_distinct():
    assert parse_sql("select SUM(x) from t")["$select"]["columns"][0] == {
        "$func": {"name": "SUM", "args": [{"$col": {"name": "x"}}]}}
    assert parse_sql("select COUNT(distinct x) from t")["$select"]["columns"][0] == {
        "$func": {"name": "COUNT", "distinct": True, "args": [{"$col": {"name": "x"}}]}}


def test_func_no_args():
    assert parse_sql("select NOW() from t")["$select"]["columns"][0] == {
        "$func": {"name": "NOW", "args": []}}


def test_expr_alias_to_expr_form():
    q = parse_sql("select a + b as s from t")["$select"]["columns"][0]
    assert q == {"expr": {"$add": [{"$col": {"name": "a"}}, {"$col": {"name": "b"}}]}, "as": "s"}


def test_table_ref_as():
    assert parse_sql("select * from users as u")["$select"]["from"] == {"table": "users", "as": "u"}


def test_table_star_select():
    assert parse_sql("select t.* from t")["$select"]["columns"] == [
        {"$col": {"table": "t", "name": "*"}}]


def test_where_predicates():
    q = parse_sql("select * from t where age >= 18 and name = 'x'")["$select"]["where"]
    assert q == {"$and": [
        {"$gte": [{"$col": {"name": "age"}}, {"$val": 18}]},
        {"$eq": [{"$col": {"name": "name"}}, {"$val": "x"}]}]}


def test_all_comparison_ops():
    ops = {"=": "$eq", "<>": "$ne", "!=": "$ne", "<": "$lt", "<=": "$lte", ">": "$gt", ">=": "$gte"}
    for op, key in ops.items():
        w = parse_sql(f"select * from t where a {op} 1")["$select"]["where"]
        assert w == {key: [{"$col": {"name": "a"}}, {"$val": 1}]}


def test_or_not():
    w = parse_sql("select * from t where not a or b")["$select"]["where"]
    assert w == {"$or": [{"$not": {"$col": {"name": "a"}}}, {"$col": {"name": "b"}}]}


def test_in_literals_and_columns():
    w = parse_sql("select * from t where c in ('US', 'GB')")["$select"]["where"]
    assert w == {"$in": [{"$col": {"name": "c"}}, ["US", "GB"]]}
    w2 = parse_sql("select * from t where c in (a, b)")["$select"]["where"]
    assert w2 == {"$in": [{"$col": {"name": "c"}}, [{"$col": {"name": "a"}}, {"$col": {"name": "b"}}]]}


def test_arithmetic():
    assert parse_sql("select a - b from t")["$select"]["columns"][0] == {
        "$sub": [{"$col": {"name": "a"}}, {"$col": {"name": "b"}}]}
    assert parse_sql("select a * b from t")["$select"]["columns"][0] == {
        "$mul": [{"$col": {"name": "a"}}, {"$col": {"name": "b"}}]}
    assert parse_sql("select a / b from t")["$select"]["columns"][0] == {
        "$div": [{"$col": {"name": "a"}}, {"$col": {"name": "b"}}]}
    assert parse_sql("select a % b from t")["$select"]["columns"][0] == {
        "$mod": [{"$col": {"name": "a"}}, {"$col": {"name": "b"}}]}


def test_atom_literals_and_paren():
    assert parse_sql("select 3.14 from t")["$select"]["columns"][0] == {"$val": 3.14}
    assert parse_sql("select null from t")["$select"]["columns"][0] == {"$val": None}
    assert parse_sql("select true from t")["$select"]["columns"][0] == {"$val": True}
    assert parse_sql("select false from t")["$select"]["columns"][0] == {"$val": False}
    assert parse_sql("select (a) from t")["$select"]["columns"][0] == {"$col": {"name": "a"}}


def test_string_escapes():
    # backslash escapes inside SQL string literals are unescaped
    assert parse_sql(r"select 'a\nb\tc\\d' from t")["$select"]["columns"][0] == {
        "$val": "a\nb\tc\\d"}
    # double-quoted string literal form, with an unknown escape kept literal
    assert parse_sql(r'select "x\qy" from t')["$select"]["columns"][0] == {"$val": "x\\qy"}


def test_read_pointer_val():
    w = parse_sql("select * from t where a = $(/x)")["$select"]["where"]
    assert w == {"$eq": [{"$col": {"name": "a"}}, {"$val": {"$ref": "/x"}}]}


def test_joins_all_types():
    for kw, typ in [("inner", "inner"), ("left", "left"), ("right", "right"),
                    ("full", "full"), ("cross", "cross")]:
        q = parse_sql(f"select * from a {kw} join b on a.id = b.id")["$select"]
        assert q["joins"][0]["$join"]["type"] == typ


def test_join_default_inner():
    q = parse_sql("select * from a join b on a.id = b.id")["$select"]
    assert q["joins"][0]["$join"]["type"] == "inner"
    assert q["joins"][0]["$join"]["on"] == {
        "$eq": [{"$col": {"table": "a", "name": "id"}}, {"$col": {"table": "b", "name": "id"}}]}


def test_group_having_order_limit_offset():
    q = parse_sql("select a from t group by a, b having a > 1 "
                  "order by a, b desc limit 5 offset 2")["$select"]
    assert q["group_by"] == [{"$col": {"name": "a"}}, {"$col": {"name": "b"}}]
    assert q["having"] == {"$gt": [{"$col": {"name": "a"}}, {"$val": 1}]}
    assert q["order_by"] == [{"expr": {"$col": {"name": "a"}}},
                             {"expr": {"$col": {"name": "b"}}, "dir": "desc"}]
    assert q["limit"] == 5 and q["offset"] == 2


def test_order_asc():
    q = parse_sql("select a from t order by a asc")["$select"]
    assert q["order_by"] == [{"expr": {"$col": {"name": "a"}}, "dir": "asc"}]


# ───────────────────────── parse_sql: DML ──────────────────────────────────

def test_insert_with_columns():
    assert parse_sql("insert into users (name, age) values ('Ann', 30)") == {
        "$insert": {"into": "users", "columns": ["name", "age"],
                    "values": [[{"$val": "Ann"}, {"$val": 30}]]}}


def test_insert_no_columns_multi_rows():
    assert parse_sql("insert into t values (1), (2)") == {
        "$insert": {"into": "t", "values": [[{"$val": 1}], [{"$val": 2}]]}}


def test_update_where():
    assert parse_sql("update users set name = 'Bob' where id = 5") == {
        "$update": {"table": "users", "set": {"name": {"$val": "Bob"}},
                    "where": {"$eq": [{"$col": {"name": "id"}}, {"$val": 5}]}}}


def test_update_all():
    assert parse_sql("update t set x = 1 all") == {
        "$update": {"table": "t", "set": {"x": {"$val": 1}}, "all": True}}


def test_delete_where_and_all():
    assert parse_sql("delete from s where a < 1") == {
        "$delete": {"from": "s", "where": {"$lt": [{"$col": {"name": "a"}}, {"$val": 1}]}}}
    assert parse_sql("delete from s all") == {"$delete": {"from": "s", "all": True}}


# ───────────────────────── stages / engine integration ─────────────────────

def _sql_engine(**kw):
    calls = []
    eng = EngineBuilder().use(SqlPlugin(lambda sql, params: calls.append((sql, params)) or [{"ok": 1}], **kw)).build()
    return eng, calls


def _write_engine(**kw):
    calls = []
    eng = EngineBuilder().use(SqlWritePlugin(lambda sql, params: calls.append((sql, params)) or [], **kw)).build()
    return eng, calls


def test_engine_sql_block_to_dest():
    eng, calls = _sql_engine()
    r = eng.apply('/rows = sql{ select id from users where age >= $(/min) }',
                  source={"min": 18}, dest={})
    assert calls[0] == ('SELECT "id" FROM "users" WHERE "age" >= ?', [18])
    assert r == {"rows": [{"ok": 1}]}


def test_engine_sql_block_no_dest():
    eng, calls = _sql_engine()
    eng.apply('sql{ select * from t }', source={}, dest={})
    assert calls[0] == ('SELECT * FROM "t"', [])


def test_mixed_sql_core_json():
    eng, calls = _sql_engine()
    spec = [
        '/min = 21',
        {"op": "set", "path": "/tag", "value": "x"},
        '/rows = sql{ select id from u where age > $(@:/min) }',
    ]
    r = eng.apply(spec, source={}, dest={})
    assert calls[0] == ('SELECT "id" FROM "u" WHERE "age" > ?', [21])
    assert r["min"] == 21 and r["tag"] == "x" and r["rows"] == [{"ok": 1}]


def test_sql_write_block():
    eng, calls = _write_engine()
    eng.apply('sql_write{ insert into t (a) values ($(/v)) }', source={"v": 9}, dest={})
    assert calls[0] == ('INSERT INTO "t" ("a") VALUES (?)', [9])


def test_sql_write_update_guard():
    eng, calls = _write_engine()
    with pytest.raises(Exception):
        eng.apply('sql_write{ update t set a = 1 }', source={}, dest={})


def test_read_only_rejects_dml():
    eng, _ = _sql_engine()
    with pytest.raises(ValueError):
        eng.apply('sql{ insert into t values (1) }', source={}, dest={})


def test_unbalanced_braces():
    eng, _ = _sql_engine()
    with pytest.raises(ValueError):
        eng.apply('sql{ select * from t ', source={}, dest={})


def test_trailing_text_after_block_is_parsed_as_text():
    eng, _ = _sql_engine()
    with pytest.raises(SyntaxError):          # `extra` is not a statement
        eng.apply('sql{ select * from t } extra', source={}, dest={})


# ───────────────────────── blocks among other statements ───────────────────

def test_block_with_statements_on_one_line():
    eng, calls = _sql_engine()
    r = eng.apply('/a = 1; /rows = sql{ select id from t where x = $(/x) }; /b = $(/x) + 1',
                  source={"x": 5}, dest={})
    assert r == {"a": 1, "rows": [{"ok": 1}], "b": 6}
    assert calls == [('SELECT "id" FROM "t" WHERE "x" = ?', [5])]


def test_block_between_lines_and_several_blocks():
    eng, calls = _sql_engine()
    r = eng.apply('/a = 1\n/r1 = sql{ select a from t }\n\n  /r2[] = sql{ select b from u }  \n/z = 2',
                  source={}, dest={})
    assert r == {"a": 1, "r1": [{"ok": 1}], "r2": [[{"ok": 1}]], "z": 2}
    assert [c[0] for c in calls] == ['SELECT "a" FROM "t"', 'SELECT "b" FROM "u"']


def test_block_inside_foreach_and_if():
    eng, calls = _sql_engine()
    r = eng.apply('foreach u in /users { if $(&:/u/on) { /r[] = sql{ select id from t where id = $(&:/u/id) } } }',
                  source={"users": [{"id": 1, "on": True}, {"id": 2, "on": False}]}, dest={})
    assert r == {"r": [[{"ok": 1}]]}
    assert calls == [('SELECT "id" FROM "t" WHERE "id" = ?', [1])]


def test_braces_and_semicolons_inside_sql_strings():
    eng, calls = _sql_engine()
    eng.apply("/r = sql{ select id from t where s = 'a;b}{c' and q = \"x}\\\"\" and z = 'q\\'}' }; /k = 1",
              source={}, dest={})
    assert calls[0][1] == ['a;b}{c', 'x}"', "q'}"]


def test_blocks_in_strings_and_comments_are_text():
    eng, calls = _sql_engine()
    r = eng.apply('/s = "sql{ select 1 }"  # sql{ select 2 }\n/k = "\\"sql{"',
                  source={}, dest={})
    assert r == {"s": "sql{ select 1 }", "k": '"sql{'} and calls == []


def test_write_block_with_statements():
    eng, calls = _write_engine()
    r = eng.apply('sql_write{ update t set a = $(/v) where id = 1 }; /done = true',
                  source={"v": 'O"Brien\\n'}, dest={})
    assert r == {"done": True}
    assert calls[0][1] == ['O"Brien\\n', 1]


def test_read_only_checked_in_mixed_text():
    eng, _ = _sql_engine()
    with pytest.raises(ValueError, match="read-only"):
        eng.apply('/a = 1; sql{ delete from t all }', source={}, dest={})


def test_unbalanced_quote_in_block():
    eng, _ = _sql_engine()
    with pytest.raises(ValueError, match="unbalanced"):
        eng.apply("/a = 1; sql{ select * from t where s = 'x }", source={}, dest={})


def test_mixed_block_compiles():
    eng, calls = _sql_engine()
    eng.compile('/a = 1; /rows = sql{ select id from t }').apply(source={}, dest={})
    assert calls == [('SELECT "id" FROM "t"', [])]


def test_text_literal_round_trips_through_the_text_parser():
    from j_perm.text import parse_text
    from j_perm_sql.text.block import _text_literal
    step = {"op": "sql", "to": "/r/-", "query": parse_sql(
        "select a from t where b = 'x\"y\\\\z\n\t\r é' and c > 1.5 and d in (1, 2)")}
    step["query"]["$select"]["flags"] = [True, False, None]
    assert parse_text(_text_literal(step)) == [step]


def test_text_syntax_disabled_on_install():
    eng = EngineBuilder(core=CorePlugin(text_syntax=False)).use(SqlPlugin(lambda sql, params: [], text_syntax=False)).build()
    with pytest.raises(ValueError):
        eng.apply('sql{ select * from t }', source={}, dest={})


def test_sql_block_compiles():
    eng, calls = _sql_engine()
    compiled = eng.compile(['/rows = sql{ select id from t }'])
    assert compiled is not None
    compiled.apply(source={}, dest={})
    assert calls[0] == ('SELECT "id" FROM "t"', [])


def test_no_langforge_at_runtime():
    import sys
    import j_perm_sql.text  # noqa: F401
    assert "langforge" not in sys.modules


def test_keywords_are_case_insensitive():
    lower = parse_sql("select id from t where a >= 1 order by id desc")
    assert parse_sql("SELECT id FROM t WHERE a >= 1 ORDER BY id DESC") == lower
    assert parse_sql("Select id From t Where a >= 1 Order By id Desc") == lower


def test_syntax_error_is_located():
    from j_perm.text import TextSyntaxError
    with pytest.raises(TextSyntaxError) as ei:
        parse_sql("select id\nfrm t")
    assert "unexpected 'frm'" in str(ei.value)
    assert (ei.value.lineno, ei.value.offset) == (2, 1)


# ───────────────────────── namespaces & append in blocks ───────────────────

def _recording_engine():
    from j_perm import EngineBuilder
    from j_perm_sql import SqlPlugin
    log = []

    def ex(sql, params):
        log.append((sql, params))
        return [{"id": 1}]

    return EngineBuilder().use(SqlPlugin(ex)).add_namespace("cfg").build(), log


def test_block_header_named_namespace():
    eng, _ = _recording_engine()
    assert eng.apply("dest:/rows = sql{ select id from t }", source={}, dest={}) == {
        "rows": [{"id": 1}]}


def test_block_header_append():
    eng, _ = _recording_engine()
    out = eng.apply(["/r[] = sql{ select id from t }"] * 2, source={}, dest={})
    assert out == {"r": [[{"id": 1}], [{"id": 1}]]}   # one element per query


def test_named_namespace_pointer_inside_query():
    eng, log = _recording_engine()
    eng.apply("/r = sql{ select id from t where x = $(cfg:/x) }", source={}, dest={},
              namespaces={"cfg": {"x": 7}})
    assert log[-1] == ('SELECT "id" FROM "t" WHERE "x" = ?', [7])


async def test_async_write_result_appends():
    from j_perm import EngineBuilder
    from j_perm_sql import SqlPlugin

    async def ex(sql, params):
        return [{"id": 1}]

    eng = EngineBuilder().use(SqlPlugin(ex)).build_async()
    out = await eng.apply_async(["/r[] = sql{ select id from t }"] * 2, source={}, dest={})
    assert out == {"r": [[{"id": 1}], [{"id": 1}]]}


def test_async_executor_on_sync_engine_is_a_clear_error():
    from j_perm import EngineBuilder
    from j_perm_sql import SqlPlugin

    async def ex(sql, params):  # pragma: no cover - never awaited
        return []

    eng = EngineBuilder().use(SqlPlugin(ex)).build()
    with pytest.raises(TypeError, match="build_async"):
        eng.apply("/r = sql{ select a from t }", source={}, dest={})
    with pytest.raises(TypeError, match="build_async"):
        eng.compile("/r = sql{ select a from t }").apply(source={}, dest={})


@pytest.mark.parametrize("ids, sql, params", [
    ([1, 2, 3], 'SELECT "id" FROM "t" WHERE "id" IN (?, ?, ?)', [1, 2, 3]),
    (7, 'SELECT "id" FROM "t" WHERE "id" IN (?)', [7]),
])
def test_in_with_a_data_list_expands(ids, sql, params):
    from j_perm_sql.text import parse_sql
    spec = parse_sql("select id from t where id in ($(/ids))")
    assert spec["$select"]["where"] == {"$in": [{"$col": {"name": "id"}}, {"$ref": "/ids"}]}
    eng, calls = _sql_engine()
    eng.apply("/r = sql{ select id from t where id in ($(/ids)) }", source={"ids": ids}, dest={})
    assert calls == [(sql, params)]


def test_in_with_several_items_stays_a_list():
    from j_perm_sql.text import parse_sql
    spec = parse_sql("select id from t where id in (1, $(/x))")
    assert spec["$select"]["where"]["$in"][1] == [1, {"$ref": "/x"}]
