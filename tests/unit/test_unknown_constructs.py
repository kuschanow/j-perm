"""Unknown ``$name`` keys in a spec are errors; in data they are data.
Final values (``$raw``, ``$literal``) stay final at any nesting depth."""
import asyncio

import pytest

from j_perm import EngineBuilder, JPermError, UnknownConstructError
from j_perm.core import ExecutionContext
from j_perm.handlers.container import RecursiveDescentHandler

SRC = {
    "who": "Ann",
    "tmpl": "Hi ${/who}",
    "doc": {"$oid": "abc", "in": [{"$schema": "x"}], "t": "${/who}"},
    "docs": [{"$oid": 1}, {"$oid": 2}],
}


@pytest.fixture(params=["sync", "async", "compiled"])
def run(request):
    def run(spec, data="expand"):
        b = EngineBuilder(data=data)
        if request.param == "async":
            return asyncio.run(b.build_async().apply_async(spec, source=SRC, dest={}))
        eng = b.build()
        if request.param == "compiled":
            return eng.compile(spec).apply(source=SRC, dest={})
        return eng.apply(spec, source=SRC, dest={})
    return run


# -- unknown constructs in the spec ------------------------------------------

@pytest.mark.parametrize("data", ["expand", "literal"])
@pytest.mark.parametrize("spec, key", [
    ({"/a": {"$egq": [1, 1]}}, "$egq"),
    ({"/a": {"x": [{"$egq": [1, 1]}]}}, "$egq"),
    ({"/a": {"$not": {"$egq": [1, 1]}}}, "$egq"),
    ({"op": "if", "cond": {"$egq": [1, 2]}, "then": [{"/a": 1}]}, "$egq"),
    ({"/a": {"$literal": {"$oid": 1}}}, "$oid"),
    ({"/a": {"$default": 1}}, "$default"),
    ({"/a": {"$expand": {"$ref": "/doc"}}}, "$oid"),
])
def test_unknown_construct_in_spec(run, data, spec, key):
    with pytest.raises(UnknownConstructError) as e:
        run(spec, data)
    assert e.value.key == key
    assert isinstance(e.value, JPermError) and isinstance(e.value, ValueError)


def test_message():
    assert str(UnknownConstructError("$egq", {"$eq", "$len"})) == (
        "unknown construct '$egq' (did you mean '$eq'?); "
        'if it is data, wrap the dict: {"$raw": {"$egq": …}}')
    assert "did you mean" not in str(UnknownConstructError("$schema", {"$eq"}))


@pytest.mark.parametrize("data", ["expand", "literal"])
def test_keys_that_are_not_construct_names(run, data):
    spec = {"/a": {"${/who}": 1, "$${x}": 2, "$5": 3, "$": 4, "$a b": 5, "op": "forech"}}
    assert run(spec, data) == {
        "a": {"Ann": 1, "${x}": 2, "$5": 3, "$": 4, "$a b": 5, "op": "forech"}}


@pytest.mark.parametrize("value, expected", [
    ({"$ref": "/doc"}, {"$oid": "abc", "in": [{"$schema": "x"}], "t": "Ann"}),
    ({"d": "${/doc}"}, {"d": {"$oid": "abc", "in": [{"$schema": "x"}], "t": "Ann"}}),
    ({"$map": {"in": {"$ref": "/docs"}, "expr": {"id": {"$ref": "&:/item"}}}},
     [{"id": {"$oid": 1}}, {"id": {"$oid": 2}}]),
    ({"$filter": {"in": {"$ref": "/docs"}, "cond": True}}, SRC["docs"]),
    ({"$if": True, "$then": {"$ref": "/docs"}}, SRC["docs"]),
    ({"$add": [{"$ref": "/docs"}, [1]]}, [*SRC["docs"], 1]),
    ({"$eval": {"/x": "/docs"}, "$select": "/x"}, SRC["docs"]),
    ({"$raw": {"$oid": 1}}, {"$oid": 1}),
])
def test_data_is_not_checked(run, value, expected):
    assert run({"/a": value}) == {"a": expected}


def test_function_arguments_and_results_are_data(run):
    spec = [{"$def": "f", "params": ["x"], "body": [{"$return": {"$ref": "&:/x"}}]},
            {"/a": {"$func": "f", "args": [{"$ref": "/docs"}]}}]
    assert run(spec) == {"a": SRC["docs"]}


def test_handler_without_names_does_not_check():
    eng = EngineBuilder().build()
    ctx = ExecutionContext(source={}, dest={}, engine=eng)
    assert RecursiveDescentHandler().execute({"$egq": 1}, ctx) == {"$egq": 1}


# -- final values ------------------------------------------------------------

@pytest.mark.parametrize("value, expected", [
    ({"m": {"$raw": {"$ref": "/who"}}}, {"m": {"$ref": "/who"}}),
    ([[{"$raw": "${/who}"}], "${/who}"], [["${/who}"], "Ann"]),
    ({"m": {"$ref": "/tmpl", "$raw": True}}, {"m": "Hi ${/who}"}),
    ({"m": {"$literal": {"$ref": "/tmpl"}, "$raw": True}}, {"m": "Hi ${/who}"}),
    ({"m": {"$raw": {"$raw": "${/who}"}}}, {"m": {"$raw": "${/who}"}}),
    ({"m": {"$raw": {"$oid": 1}}, "n": {"$ref": "/tmpl"}}, {"m": {"$oid": 1}, "n": "Hi Ann"}),
])
def test_nested_raw_is_final(run, value, expected):
    assert run({"/a": value}) == {"a": expected}


@pytest.mark.parametrize("data, expected", [("expand", "${x} $5"), ("literal", "$${x} $$5")])
def test_raw_escapes_do_not_depend_on_nesting(run, data, expected):
    raw = {"$raw": "$${x} $$5"}
    assert run({"/a": raw, "/b": {"m": [raw]}}, data) == {"a": expected, "b": {"m": [expected]}}


BOX = {"$sandbox": {"write": {"deny": ["/zz"]}}}


@pytest.mark.parametrize("final", [
    {"$raw": "${/who}"},
    {"$literal": {"$raw": "${/who}"}},
    {"$literal": {"$ref": "/stored"}},
    {**BOX, "value": {"$literal": {"$ref": "/stored"}}},
    {"$ref": "/stored", "$raw": True},
], ids=["raw", "literal-raw", "literal", "sandbox", "flag"])
@pytest.mark.parametrize("wrap, expected", [
    (lambda v: v, "${/who}"),
    (lambda v: {"m": [v]}, {"m": ["${/who}"]}),
    (lambda v: {"$if": True, "$then": v}, "${/who}"),
    (lambda v: {"$if": False, "$else": {"m": v}}, {"m": "${/who}"}),
    (lambda v: {"m": {"$if": True, "$then": {"$if": True, "$then": v}}}, {"m": "${/who}"}),
    (lambda v: {"$ref": "/nope", "$default": v}, "${/who}"),
    (lambda v: {"$coalesce": [None, v]}, "${/who}"),
    (lambda v: {"$or": [0, v]}, "${/who}"),
    (lambda v: {"$and": [1, v]}, "${/who}"),
    (lambda v: {"$add": [[v], [{"$ref": "/tmpl"}]]}, ["${/who}", "Hi Ann"]),
    (lambda v: {"$add": [v, "!"]}, "${/who}!"),
    (lambda v: {"$str_join": {"array": [v, "b"], "separator": "-"}}, "${/who}-b"),
    (lambda v: {"$concat": [v, " ", {"$ref": "/tmpl"}]}, "${/who} Hi Ann"),
    (lambda v: {"$concat": {"$literal": [v, "!"]}}, "${/who}!"),
    (lambda v: {"$map": {"in": [1], "expr": v}}, ["${/who}"]),
    (lambda v: {"$cast": {"value": v, "type": "str"}}, "${/who}"),
])
def test_final_values_stay_final_everywhere(final, wrap, expected):
    src = {**SRC, "stored": "${/who}"}
    spec = {"/a": wrap(final)}
    b = EngineBuilder()
    assert b.build().apply(spec, source=src, dest={}) == {"a": expected}
    assert asyncio.run(b.build_async().apply_async(spec, source=src, dest={})) == {"a": expected}


@pytest.mark.parametrize("spec, expected", [
    # text templates: only the final part is kept
    ("/a = \"${/tmpl} + ${= literal($(/tmpl))}\"", "Hi Ann + Hi ${/who}"),
    ({"/a": "${str:= literal($(/tmpl))}"}, "Hi ${/who}"),
    ({"/a": "${str:= raw($(/tmpl))}"}, "{'$ref': '/tmpl'}"),
    # a final pointer says nothing about the data it reads
    ({"/a": {"$ref": {"$raw": "/tmpl"}}}, "Hi Ann"),
    # escapes are removed exactly once
    ({"/a": {"$if": True, "$then": {"$raw": "$$$$5 $${x}"}}}, "$$5 ${x}"),
    ({"/a": {"$concat": [{"$raw": "$$$$5 $${x}"}, {"$raw": [{"$k": "$"}]}]}}, "$$5 ${x}[{'$k': '$'}]"),
    ({"/a": {"$concat": [{"$raw": "$${who}"}, "!"]}}, "${who}!"),
    ({"/a": {"$concat": [{"$raw": 5}, "!"]}}, "5!"),
])
def test_final_parts_and_escapes(run, spec, expected):
    assert run(spec) == {"a": expected}


@pytest.mark.parametrize("spec", [
    # stored or passed to a function, a value is data again
    [{"/t": {"$raw": "${/who}"}}, {"/a": {"$ref": "@:/t"}}, {"~delete": "/t"}],
    {"/a": {"$eval": [{"/t": {"$raw": "${/who}"}}], "$select": "/t"}},
    [{"$def": "f", "params": ["x"], "body": [{"/r": "&:/x"}], "return": "/r"},
     {"/a": {"$func": "f", "args": [{"$raw": "${/who}"}]}}],
])
def test_documents_and_functions_hold_data(run, spec):
    assert run(spec) == {"a": "Ann"}


# -- keys next to a construct ------------------------------------------------

@pytest.mark.parametrize("data", ["expand", "literal"])
@pytest.mark.parametrize("value, message", [
    ({"$ref": "/who", "$defualt": 1},
     r"\$ref: unknown key '\$defualt' next to it \(allowed: \$default, \$raw\)"),
    ({"$eq": [1, 1], "x": 1}, r"\$eq: unknown key 'x' next to it \(allowed: \$raw\)"),
    ({"$if": True, "then": 1}, r"\$if: unknown key 'then'"),
    ({"$literal": 1, "x": 1}, r"\$literal: unknown key 'x'"),
    ({**BOX, "do": 1}, r"\$sandbox: unknown key 'do'"),
    ({"$func": "f", "arg": []}, r"\$func: unknown key 'arg'"),
    ({"$ref": "/who", "$len": "x"}, r"unknown key"),
])
def test_unknown_key_next_to_a_construct(run, data, value, message):
    with pytest.raises(ValueError, match=message):
        run({"/a": value}, data)


def test_keys_of_constructs_in_data_are_not_checked():
    out = EngineBuilder().build().apply(
        {"/a": {"$ref": "/x"}}, source={"x": {"$len": "abc", "note": 1}}, dest={})
    assert out == {"a": 3}


def test_custom_constructs_declare_their_keys():
    def times(node, ctx):
        return node["$times"] * node.get("by", 2)
    free = EngineBuilder().add_construct("$times", times).build()
    assert free.apply({"/a": {"$times": 2, "yb": 5}}, source={}, dest={}) == {"a": 4}
    strict = EngineBuilder().add_construct("$times", times, keys=["by"]).build()
    assert strict.apply({"/a": {"$times": 2, "by": 5}}, source={}, dest={}) == {"a": 10}
    with pytest.raises(ValueError, match=r"\$times: unknown key 'yb'"):
        strict.apply({"/a": {"$times": 2, "yb": 5}}, source={}, dest={})
    with pytest.raises(TypeError, match="not a string"):
        EngineBuilder().add_construct("$times", times, keys="by")


@pytest.mark.parametrize("value, expected", [
    ("a ${= literal($(/who))}", "a Ann"),
    ({"$concat": ["a ", {"$literal": {"$ref": "/who"}}]}, "a Ann"),
    ({"$ref": {"$literal": "/who"}}, "Ann"),
    ({"$exists": {"$literal": "/who"}}, True),
    ({"$eval": {"/x": 1}, "$select": {"$literal": "/x"}}, 1),
])
def test_the_wrapper_of_final_values_does_not_leak(run, value, expected):
    assert run({"/a": value}) == {"a": expected}
