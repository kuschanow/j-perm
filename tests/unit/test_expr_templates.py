"""``${= …}`` expression templates and the ``$concat`` construct."""

import pytest

from j_perm import EngineBuilder, Limits, build_default_engine
from j_perm.handlers.template import TemplSubstHandler, render_template_value
from j_perm.errors import LimitRecursionError, LimitRuntimeError, LimitTimeoutError, LimitValueError  # noqa: F401


@pytest.fixture
def eng():
    return build_default_engine()


def run(eng, spec, **src):
    return eng.apply(spec, source=src, dest={})


class TestSingleExpression:
    def test_native_type(self, eng):
        assert run(eng, {"/n": "${= $(/a) * 2}"}, a=21) == {"n": 42}

    def test_whitespace_before_equals(self, eng):
        assert run(eng, {"/n": "${   = 1 + 1}"}) == {"n": 2}

    def test_braces_and_strings_inside(self, eng):
        res = run(eng, {"/d": '${= {k: $(/a), s: "}{\\"x"}}'}, a=1)
        assert res == {"d": {"k": 1, "s": '}{"x'}}

    def test_ternary_and_calls(self, eng):
        assert run(eng, {"/x": '${= len($(/l)) > 1 ? "many" : "few"}'}, l=[1, 2]) == {"x": "many"}

    def test_cast_prefix(self, eng):
        assert run(eng, {"/x": "${int:= $(/s)}", "/y": "${str:= 1 + 1}"}, s="7") == {"x": 7, "y": "2"}

    def test_reads_dest_args_temp(self, eng):
        spec = [{"/a": 5}, {"/b": "${= $(@:/a) + 1}"}]
        assert run(eng, spec) == {"a": 5, "b": 6}

    def test_parse_error_is_reported(self, eng):
        from j_perm.text import TextSyntaxError
        with pytest.raises(TextSyntaxError):
            run(eng, {"/x": "${= 1 +}"})


class TestMixedStrings:
    def test_interpolation(self, eng):
        assert run(eng, {"/t": "Total: ${= $(/a) + $(/b)} EUR"}, a=2, b=3) == {"t": "Total: 5 EUR"}

    def test_mixed_with_plain_placeholders_and_escapes(self, eng):
        res = run(eng, {"/t": "$${x} ${/name}: ${= $(/l)} $$5"}, name="n", l=[1, 2])
        assert res == {"t": "${x} n: [1, 2] $5"}

    def test_unclosed_placeholder_stays_literal(self, eng):
        assert run(eng, {"/t": "a ${= 1} ${oops"}) == {"t": "a 1 ${oops"}
        assert run(eng, {"/t": "a ${= 1} ${= {"}) == {"t": "a 1 ${= {"}

    def test_no_expression_when_equals_is_plain_text(self, eng):
        assert run(eng, {"/t": "a=b ${/v}"}, v=1) == {"t": "a=b 1"}

    def test_nested_expression_is_rejected(self, eng):
        with pytest.raises(ValueError, match="cannot be nested"):
            run(eng, {"/t": "${int:${= 1}}"})
        with pytest.raises(ValueError, match="cannot be nested"):
            run(eng, {"/t": "${/a/${= 1}}"})

    async def test_async_engine(self):
        eng = EngineBuilder().build_async()
        res = await eng.apply_async({"/t": "T: ${= $(/a) + 1}!", "/n": "${= $(/a)}"},
                                    source={"a": 1}, dest={})
        assert res == {"t": "T: 2!", "n": 1}


class TestConcat:
    def test_construct(self, eng):
        res = run(eng, {"/x": {"$concat": ["id-", 42, "-", {"a": 1}, None, True]}})
        assert res == {"x": 'id-42-{"a": 1}nulltrue'}

    def test_text_syntax(self, eng):
        assert run(eng, '/x = concat("a", 1, [2])') == {"x": "a1[2]"}

    def test_requires_list(self, eng):
        with pytest.raises(ValueError, match="list"):
            run(eng, {"/x": {"$concat": "abc"}})

    def test_limit(self):
        eng = EngineBuilder(limits=Limits(ops={'str_max_join_result': 3})).build()
        with pytest.raises(LimitValueError, match="exceeding"):
            eng.apply({"/x": {"$concat": ["ab", "cd"]}}, source={}, dest={})

    async def test_async(self):
        eng = EngineBuilder().build_async()
        res = await eng.apply_async({"/x": {"$concat": ["a", 1]}}, source={}, dest={})
        assert res == {"x": "a1"}


def test_handler_public_substitute(eng):
    from j_perm import ExecutionContext
    h = TemplSubstHandler()
    ctx = ExecutionContext(source={"v": 1}, dest={}, engine=eng)
    assert h.substitute("v=${/v}", ctx) == "v=1"
    assert h.execute(5, ctx) == 5
    assert render_template_value([1]) == "[1]"
