"""j_perm_jmespath: the ``${? …}`` template prefix."""
import jmespath
import pytest
from jmespath import functions as jf

from j_perm import EngineBuilder, ExecutionContext
from j_perm_jmespath import BuiltinFunctions, JmesPathPlugin, make_resolver


@pytest.fixture
def eng():
    return EngineBuilder().use(JmesPathPlugin()).build()


def test_query_source(eng):
    src = {"items": [{"name": "a", "price": 5}, {"name": "b", "price": 20}]}
    assert eng.apply({"/n": "${?source.items[?price > `10`].name}"}, source=src, dest={}) == {"n": ["b"]}


def test_dest_namespace(eng):
    res = eng.apply([{"/total": 3}, {"/next": "${?add(dest.total, `1`)}"}], source={}, dest={})
    assert res == {"total": 3, "next": 4}


def test_builtin_functions(eng):
    assert eng.apply({"/r": "${int:${?subtract(`100`, `30`)}}"}, source={}, dest={}) == {"r": 70}


def test_args_in_function(eng):
    spec = [
        {"$def": "double_it", "params": ["n"], "body": [{"/val": "${?add(args.n, args.n)}"}],
         "return": "/val"},
        {"/result": {"$func": "double_it", "args": [6]}},
    ]
    assert eng.apply(spec, source={}, dest={}) == {"result": 12}


def test_args_in_foreach_condition(eng):
    spec = {"op": "foreach", "in": "/users", "as": "item",
            "do": {"op": "if", "cond": "${?args.item.age >= `18`}", "then": {"/adults[]": "&:/item"}}}
    src = {"users": [{"name": "Alice", "age": 17}, {"name": "Bob", "age": 22}]}
    assert eng.apply(spec, source=src, dest={}) == {"adults": [{"name": "Bob", "age": 22}]}


def test_temp_namespace(eng):
    ctx = ExecutionContext(source={}, dest={}, engine=eng, temp={"value": 42})
    eng.apply_to_context([{"/result": "${?temp.value}"}], ctx)
    assert ctx.dest == {"result": 42}


def test_nested_placeholder_expanded_first(eng):
    res = eng.apply({"/r": "${?source.${/key}}"}, source={"key": "x", "x": 9}, dest={})
    assert res == {"r": 9}


def test_mixed_string(eng):
    assert eng.apply({"/r": "n=${?length(source.l)}"}, source={"l": [1, 2]}, dest={}) == {"r": "n=2"}


def test_custom_options_and_prefix():
    class Fns(BuiltinFunctions):
        @jf.signature({"types": ["string"]})
        def _func_shout(self, s):
            return s.upper() + "!"

    eng = (EngineBuilder()
           .use(JmesPathPlugin(jmespath.Options(custom_functions=Fns()), prefix="jp:"))
           .build())
    assert eng.apply({"/r": "${jp: shout(source.w)}"}, source={"w": "hi"}, dest={}) == {"r": "HI!"}


async def test_async_engine():
    eng = EngineBuilder().use(JmesPathPlugin()).build_async()
    assert await eng.apply_async({"/r": "${?source.a}"}, source={"a": 1}, dest={}) == {"r": 1}


def test_resolver_cache_is_bounded():
    resolve = make_resolver()
    ctx = ExecutionContext(source={"a": 1}, dest={}, engine=EngineBuilder().build())
    for i in range(1100):
        assert resolve(f"source.a || `{i}`", ctx) == 1


def test_without_plugin_prefix_is_a_pointer():
    eng = EngineBuilder().build()
    assert eng.apply({"/r": "${?source.a}"}, source={"a": 1}, dest={}) == {"r": None}
