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


def test_without_plugin_the_prefix_is_an_error():
    eng = EngineBuilder().build()
    with pytest.raises(ValueError, match="pip install j-perm-jmespath"):
        eng.apply({"/r": "${?source.a}"}, source={"a": 1}, dest={})


# ---- namespaces & sandboxes --------------------------------------------------

def _ns_engine():
    return EngineBuilder().use(JmesPathPlugin()).add_namespace("secrets").build()


def test_host_and_script_namespaces_are_queryable():
    eng = _ns_engine()
    spec = [{"op": "namespace", "name": "cache", "value": {"n": 2}},
            {"/s": "${?secrets.k}", "/c": "${?cache.n}"}]
    res = eng.apply(spec, source={}, dest={}, namespaces={"secrets": {"k": "K"}})
    assert res == {"s": "K", "c": 2}


def test_root_projection_and_values():
    eng = _ns_engine()
    res = eng.apply({"/p": "${?*}"}, source={"a": 1}, dest={},
                    namespaces={"secrets": {"k": 1}})
    assert res["p"] == [{"a": 1}, {}, {}, {}, {"k": 1}]


def test_roots_mapping_api():
    from j_perm_jmespath import _Roots
    ctx = ExecutionContext(source={"a": 1}, dest={}, engine=_ns_engine())
    roots = _Roots(ctx)
    assert roots["source"] == {"a": 1} and roots.get("nope", 0) == 0
    assert dict(roots.items())["source"] == {"a": 1}
    with pytest.raises(KeyError):
        roots["nope"]


def test_unknown_root_is_null():
    assert _ns_engine().apply({"/x": "${?nope.a}"}, source={}, dest={}) == {"x": None}


def test_sandbox_read_rules_apply_to_queries():
    from j_perm.errors import AccessDeniedError
    eng = _ns_engine()
    deny = {"read": {"deny": ["secrets:"]}}
    with pytest.raises(AccessDeniedError):
        eng.apply({"/x": "${?secrets.k}"}, source={}, dest={}, policy=deny)
    # a query reads whole namespaces: denying part of source denies source
    with pytest.raises(AccessDeniedError):
        eng.apply({"/x": "${?source.a}"}, source={"a": 1}, dest={},
                  policy={"read": {"deny": ["/b"]}})
    assert eng.apply({"/x": "${?source.a}"}, source={"a": 1}, dest={}, policy=deny) == {"x": 1}


def test_template_prefix_restriction():
    from j_perm.errors import AccessDeniedError
    with pytest.raises(AccessDeniedError, match="templates"):
        _ns_engine().apply({"/x": "${?source}"}, source={}, dest={},
                           policy={"templates": {"deny": ["?"]}})


@pytest.mark.parametrize("tmpl, expected", [
    ("${? {n: source.users[0].name, a: source.users[0].age}}", {"n": "Ann", "a": 31}),
    ("${? source.users[].{name: name, adult: age >= `18`}}",
     [{"name": "Ann", "adult": True}, {"name": "Bob", "adult": False}]),
    ("age=${? source.users[?name == 'Ann'] | [0].age}", "age=31"),
    ("${? source.users[?name == '}'] }", []),
    ("${? {k: `{\"lit\": 1}`}}", {"k": {"lit": 1}}),
])
def test_multiselect_hashes_and_braces_in_literals(tmpl, expected):
    eng = EngineBuilder().use(JmesPathPlugin()).build()
    src = {"users": [{"name": "Ann", "age": 31}, {"name": "Bob", "age": 17}]}
    assert eng.apply({"/r": tmpl}, source=src, dest={}) == {"r": expected}


def test_root_in_a_result_is_plain_data():
    import copy

    from j_perm import EngineBuilder
    from j_perm_jmespath import JmesPathPlugin, _Roots

    engine = EngineBuilder().use(JmesPathPlugin()).build()
    out = engine.apply({"/r": "${?@}", "/l": "${?[@]}"}, source={"a": 1}, dest={})
    assert type(out["r"]) is dict and type(out["l"][0]) is dict
    assert out["r"] == {"source": {"a": 1}, "dest": {}, "args": {}, "temp": {}}
    roots = _Roots(engine.make_context(source={"a": 1}, dest={}))
    assert type(copy.copy(roots)) is dict and type(copy.deepcopy(roots)) is dict
