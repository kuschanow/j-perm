"""``CorePlugin(missing_paths="error")``: reading a missing path raises unless
the spec allows it."""
import asyncio

import pytest

from j_perm import CorePlugin, EngineBuilder, NamespaceError, PathNotFoundError

SRC = {
    "a": {"null": None, "s": "x", "l": [1]},
    "k": "nope",
    "tmpl": "id=${/a/nope}",
}


def builder(data="literal", missing="error"):
    return EngineBuilder(data=data, core=CorePlugin(missing_paths=missing))


@pytest.fixture(params=["sync", "async", "compiled"])
def run(request):
    def run(spec, **kw):
        if request.param == "async":
            return asyncio.run(builder(**kw).build_async().apply_async(spec, source=SRC, dest={}))
        eng = builder(**kw).build()
        if request.param == "compiled":
            return eng.compile(spec).apply(source=SRC, dest={})
        return eng.apply(spec, source=SRC, dest={})
    return run


@pytest.mark.parametrize("data", ["literal", "expand"])
@pytest.mark.parametrize("value", [
    "${/a/nope}", "id=${/a/nope}", "${int:/a/nope}", "${bool:/a/nope}", "${nope}",
    "${/a/l/5}", "${/a/s/x}", "${@:/zz}", "${&:/x}",
    "${/a/${/k}}", "${/a/${/zz}}", "${${/zz}}", "x ${/a/nope} ${= 1 + 1}",
    {"${/a/nope}": 1}, ["${/a/nope}"],
    {"$ne": ["${/a/nope}", 1]}, {"$not": "${/a/nope}"},
    # a broken pointer is an error, whatever the construct does with a missing path
    {"$ref": "/a/${/zz}", "$default": 3}, {"$exists": "/a/${/zz}"},
])
def test_missing_path_raises(run, data, value):
    with pytest.raises(PathNotFoundError):
        run({"/r": value}, data=data)


def test_missing_path_in_a_condition(run):
    spec = {"op": "if", "cond": {"$not": "${/a/nope}"}, "then": [{"/open": True}]}
    assert run(spec, missing="null") == {"open": True}
    with pytest.raises(PathNotFoundError, match="/a/nope"):
        run(spec)


@pytest.mark.parametrize("value, expected", [
    ("${/a/null}", None),
    ("v=${/a/null}", "v=None"),
    ("${/a/s}", "x"),
    ("$${/a/nope}", "${/a/nope}"),
    ({"$exists": "/a/nope"}, False),
    ({"$ref": "/a/nope", "$default": None}, None),
])
def test_what_is_not_an_error(run, value, expected):
    assert run({"/r": value}) == {"r": expected}


@pytest.mark.parametrize("value", [
    {"$ref": "/tmpl"}, "${/tmpl}", {"$expand": {"$ref": "/tmpl"}},
])
def test_evaluated_data_follows_the_same_rule(run, value):
    with pytest.raises(PathNotFoundError):
        run({"/r": value}, data="expand")


def test_data_that_is_not_evaluated_is_data(run):
    assert run({"/r": {"$ref": "/tmpl"}}) == {"r": "id=${/a/nope}"}
    with pytest.raises(PathNotFoundError):
        run({"/r": {"$expand": {"$ref": "/tmpl"}}})


BODY = [{"/r": 1}]


@pytest.mark.parametrize("spec, lenient", [
    ({"/r": "/nope"}, {}),
    ({"/r[]": "/nope"}, {}),
    ("/r <- /nope", {}),
    ("if true { /r <- /nope }", {}),
    ({"op": "foreach", "in": "/nope", "do": BODY}, {}),
    ("foreach x in /nope { /r = 1 }", {}),
    ({"op": "if", "path": "/nope", "then": BODY, "else": [{"/r": 2}]}, {"r": 2}),
    ({"op": "if", "path": "/nope", "equals": 1, "then": BODY}, {}),
    ({"op": "if", "path": "/nope", "exists": False, "then": BODY}, {}),
    ({"op": "while", "path": "/nope", "do": BODY}, {}),
    ({"op": "while", "path": "/nope", "equals": 1, "do": BODY}, {}),
])
def test_operations(run, spec, lenient):
    assert run(spec, missing="null") == lenient
    with pytest.raises(PathNotFoundError, match="/nope"):
        run(spec)


@pytest.mark.parametrize("spec, expected", [
    ({"op": "copy", "from": "/nope", "path": "/r", "ignore_missing": True}, {}),
    ({"op": "copy", "from": "/nope", "path": "/r", "default": 5}, {"r": 5}),
    ("/r <- /nope ?? 5", {"r": 5}),
    ("/r = $(/nope) ?? 5", {"r": 5}),
    ({"op": "foreach", "in": "/nope", "default": [], "do": BODY}, {}),
    ("foreach x in /nope default [7] { /r = $(&:/x) }", {"r": 7}),
    ({"op": "if", "path": "/nope", "exists": True, "then": BODY, "else": [{"/r": 2}]}, {"r": 2}),
    ({"op": "if", "path": "/a/null", "exists": True, "then": BODY}, {"r": 1}),
    ({"op": "if", "path": "/a/null", "equals": None, "then": BODY}, {"r": 1}),
    ({"op": "while", "path": "/nope", "exists": True, "do": BODY}, {}),
    ("if exists /nope { /r = 1 } else { /r = 2 }", {"r": 2}),
    ({"~delete": "/nope"}, {}),
    ("del /nope", {}),
    ({"/r": "/a/s"}, {"r": "x"}),
])
def test_what_the_spec_allows(run, spec, expected):
    assert run(spec) == expected


def test_a_pointer_that_cannot_be_computed_does_not_mean_missing(run):
    spec = {"op": "if", "path": "/a/${/zz}", "exists": True, "then": BODY}
    assert run(spec, missing="null") == {}
    with pytest.raises(PathNotFoundError, match="/zz"):
        run(spec)


def test_engines_do_not_share_parsed_text():
    text = "/r <- /only-here"
    assert builder(missing="null").build().apply(text, source={}, dest={}) == {}
    with pytest.raises(PathNotFoundError):
        builder().build().apply(text, source={}, dest={})
    assert builder(missing="null").build().apply(text, source={}, dest={}) == {}


def test_other_errors_are_the_same(run):
    with pytest.raises(NamespaceError):
        run({"/r": "${zz:/x}"})
    with pytest.raises(ValueError, match="looks like an expression"):
        run({"/r": "${/age >= 18}"})


def test_default_and_validation():
    assert EngineBuilder().build().apply({"/r": "${/x}"}, source={}, dest={}) == {"r": None}
    with pytest.raises(ValueError, match="'null' or 'error', got 'raise'"):
        CorePlugin(missing_paths="raise")
    with pytest.raises(TypeError, match=r"core=CorePlugin\(missing_paths="):
        EngineBuilder(missing_paths="error")
