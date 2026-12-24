"""One-pass evaluation: data is never interpreted unless ``$expand`` is used."""
import re
import pytest

from j_perm import DeferredValue, EngineBuilder, Limits, build_default_engine
from j_perm.errors import LimitRecursionError, LimitRuntimeError, LimitTimeoutError, LimitValueError  # noqa: F401

SRC = {
    "name": "${/secret}",
    "secret": "TOPSECRET",
    "obj": {"$ref": "/secret"},
    "tmpl": "Hello ${/who}",
    "who": "Ann",
    "price": "cost $$5 and $${x}",
}


@pytest.fixture
def eng():
    return EngineBuilder(data="literal").build()


@pytest.mark.parametrize("spec, expected", [
    ({"/g": "Hello ${/name}"}, "Hello ${/secret}"),
    ({"/g": "${/name}"}, "${/secret}"),
    ({"/g": {"$ref": "/name"}}, "${/secret}"),
    ({"/g": {"$ref": "/obj"}}, {"$ref": "/secret"}),
    ([{"op": "copy", "from": "/obj", "path": "/g"}], {"$ref": "/secret"}),
    ("/g = $(/name)", "${/secret}"),
    ("/g <- /obj", {"$ref": "/secret"}),
    ({"/g": "${/price}"}, "cost $$5 and $${x}"),
    ({"/g": "p: ${/price}"}, "p: cost $$5 and $${x}"),
    ({"/g": "${= $(/price)}"}, "cost $$5 and $${x}"),
])
def test_data_is_returned_verbatim(eng, spec, expected):
    assert eng.apply(spec, source=SRC, dest={})["g"] == expected


def test_spec_escapes_are_removed_once(eng):
    spec = {"op": "set", "path": "/g", "value": {"s": "$${x} costs $$5", "$${k}": 1}}
    assert eng.apply(spec, source={}, dest={}) == {"g": {"s": "${x} costs $5", "${k}": 1}}


def test_foreach_items_and_func_args_are_data(eng):
    spec = [
        {"$def": "echo", "params": ["v"], "body": [{"/r": "&:/v"}], "return": "/r"},
        {"op": "foreach", "in": "/xs", "as": "x", "do": [
            {"/out[]": {"$func": "echo", "args": [{"$ref": "&:/x"}]}}]},
    ]
    assert eng.apply(spec, source={"xs": ["${/secret}"], "secret": 1}, dest={}) == {
        "out": ["${/secret}"]}


def test_deserialize_result_is_data(eng):
    res = eng.apply({"op": "deserialize", "from": "/raw", "path": "/d"},
                    source={**SRC, "raw": '{"a": "${/secret}"}'}, dest={})
    assert res == {"d": {"a": "${/secret}"}}


class TestExpand:
    def test_expand_template_from_data(self, eng):
        assert eng.apply("/g = expand($(/tmpl))", source=SRC, dest={}) == {"g": "Hello Ann"}

    def test_expand_is_bounded(self):
        eng = EngineBuilder(limits=Limits(run={'value_max_depth': 5}), data="literal").build()
        src = {"a": {"$ref": "/b"}, "b": {"$ref": "/a"}}
        with pytest.raises(LimitRecursionError, match=r"\$expand"):
            eng.apply({"/x": {"$expand": {"$ref": "/a"}}}, source=src, dest={})

    async def test_expand_async(self):
        eng = EngineBuilder().build_async()
        res = await eng.apply_async({"/g": {"$expand": {"$ref": "/tmpl"}}}, source=SRC, dest={})
        assert res == {"g": "Hello Ann"}

    async def test_expand_async_is_bounded(self):
        eng = EngineBuilder(limits=Limits(run={'value_max_depth': 5}), data="literal").build_async()
        src = {"a": {"$ref": "/b"}, "b": {"$ref": "/a"}}
        with pytest.raises(LimitRecursionError):
            await eng.apply_async({"/x": {"$expand": {"$ref": "/a"}}}, source=src, dest={})


def test_template_length_limit():
    eng = EngineBuilder(limits=Limits(ops={'template_max_result': 10})).build()
    with pytest.raises(LimitValueError, match="exceeds limit"):
        eng.apply({"/s": "${/a}${/a}"}, source={"a": "x" * 6}, dest={})
    with pytest.raises(LimitValueError, match="exceeds limit"):
        eng.apply({"/s": "${= $(/a)}${= $(/a)}"}, source={"a": "x" * 6}, dest={})


def test_doubling_attack_is_capped():
    eng = EngineBuilder(limits=Limits(ops={'template_max_result': 1000})).build()
    with pytest.raises(LimitValueError, match="exceeds limit"):
        eng.apply([{"/s": "ab"}] + [{"/s": "${@:/s}${@:/s}"}] * 20, source={}, dest={})


def test_deferred_value_repr():
    assert repr(DeferredValue(1)) == "DeferredValue(1)"


def test_escaped_placeholder_inside_placeholder_is_not_nested(eng):
    # "$${x}" inside ${…} is an escape, not a nested template → plain pointer lookup
    assert eng.apply({"/g": "${$${x}}"}, source={}, dest={}) == {"g": None}


@pytest.mark.parametrize("raw, expected", [
    ("true", True), ("TRUE", True), (" yes ", True), ("on", True), ("1", True),
    ("false", False), ("False", False), ("no", False), ("off", False), ("0", False), ("", False),
    (1, True), (0, False), (2.5, True), ([], False), ([0], True), (None, False),
])
def test_bool_caster(eng, raw, expected):
    assert eng.apply({"/b": "${bool:/v}"}, source={"v": raw}, dest={}) == {"b": expected}


def test_bool_caster_rejects_garbage(eng):
    with pytest.raises(ValueError, match="cannot cast"):
        eng.apply({"/b": "${bool:/v}"}, source={"v": "maybe"}, dest={})


class TestConstructArguments:
    @pytest.mark.parametrize("construct, expected", [
        ("$sort", [1, 2, 3]), ("$unique", [3, 1, 2]), ("$min", 1), ("$max", 3),
        ("$slice", [3, 1, 2]), ("$flatten", [3, 1, 2]), ("$str_join", "312"),
    ])
    def test_expression_dict_is_the_primary_argument(self, eng, construct, expected):
        res = eng.apply({"/r": {construct: {"$ref": "/a"}}}, source={"a": [3, 1, 2]}, dest={})
        assert res == {"r": expected}

    def test_round_expression(self, eng):
        assert eng.apply({"/r": {"$round": {"$ref": "/x"}}}, source={"x": 2.6}, dest={}) == {"r": 3}

    def test_unknown_option_is_an_error(self, eng):
        with pytest.raises(ValueError, match=r"\$sort: unknown key 'by'"):
            eng.apply({"/r": {"$sort": {"by": "/x"}}}, source={}, dest={})

    def test_expression_where_options_required(self, eng):
        with pytest.raises(ValueError, match="takes an options dict"):
            eng.apply({"/r": {"$map": {"$ref": "/a"}}}, source={"a": []}, dest={})

    async def test_async(self):
        eng = EngineBuilder().build_async()
        assert await eng.apply_async({"/r": {"$sort": {"$ref": "/a"}}},
                                     source={"a": [2, 1]}, dest={}) == {"r": [1, 2]}
        with pytest.raises(ValueError, match="unknown key"):
            await eng.apply_async({"/r": {"$unique": {"arr": []}}}, source={}, dest={})


def test_string_splicing_uses_python_text(eng):
    src = {"n": None, "t": True, "d": {"k": [1]}, "f": 1.5, "s": "x"}
    res = eng.apply({"/a": "${/n} ${/t} ${/d} ${/f} ${/s}",
                     "/b": {"$str_join": {"array": [None, False, [1], "s", 2], "separator": ","}}},
                    source=src, dest={})
    assert res == {"a": "None True {'k': [1]} 1.5 x", "b": "None,False,[1],s,2"}


class TestErrors:
    @pytest.mark.parametrize("ptr, src, reason", [
        ("/missing", {}, "no key 'missing'"),
        ("/l/5", {"l": [1]}, "index 5 out of range (length 1)"),
        ("/l/x", {"l": [1]}, "'x' is not a list index"),
        ("/n/k", {"n": 1}, "inside a value of type int"),
    ])
    def test_path_not_found(self, eng, ptr, src, reason):
        from j_perm import PathNotFoundError
        with pytest.raises(PathNotFoundError) as ei:
            eng.apply({"/r": {"$ref": ptr}}, source=src, dest={})
        assert reason in str(ei.value) and ei.value.path == ptr
        assert isinstance(ei.value, KeyError) and isinstance(ei.value, IndexError)

    def test_missing_with_default_still_works(self, eng):
        assert eng.apply({"/r": {"$ref": "/n/k", "$default": 0}}, source={"n": 1}, dest={}) == {"r": 0}

    @pytest.mark.parametrize("step, hint", [
        ({"op": "sett", "path": "/a", "value": 1}, "did you mean 'set'?"),
        ({"$fnc": "f"}, "did you mean '$func'?"),
    ])
    def test_unknown_step_suggests(self, eng, step, hint):
        from j_perm import UnknownStepError
        with pytest.raises(UnknownStepError, match=re.escape(hint)):
            eng.apply(step, source={}, dest={})
        with pytest.raises(UnknownStepError, match=re.escape(hint)):
            eng.compile([step])

    def test_unknown_step_without_suggestion(self, eng):
        from j_perm import UnknownStepError
        with pytest.raises(UnknownStepError) as ei:
            eng.apply({"op": "zzzz"}, source={}, dest={})
        assert "did you mean" not in str(ei.value) and ei.value.step == {"op": "zzzz"}
        with pytest.raises(UnknownStepError):
            eng.apply([42], source={}, dest={})

    async def test_unknown_step_async(self):
        from j_perm import UnknownStepError
        eng = EngineBuilder().build_async()
        with pytest.raises(UnknownStepError, match="did you mean"):
            await eng.apply_async({"op": "sett"}, source={}, dest={})

    def test_errors_are_logged_at_debug_only(self, eng, caplog):
        import logging
        with caplog.at_level(logging.INFO, logger="j_perm"):
            with pytest.raises(Exception):
                eng.apply({"/r": {"$ref": "/missing"}}, source={}, dest={})
        assert not caplog.records


class TestEvaluationModes:
    SRC = {"tmpl": "Hello ${/who}", "who": "Ann", "obj": {"$ref": "/who"},
           "cost": "cost $$5"}

    def test_expand_is_default(self):
        e = build_default_engine()
        assert e.apply({"/g": {"$ref": "/tmpl"}, "/o": {"$ref": "/obj"}},
                       source=self.SRC, dest={}) == {"g": "Hello Ann", "o": "Ann"}

    def test_bad_mode(self):
        with pytest.raises(ValueError, match="data must be"):
            EngineBuilder(data="lazy")

    def test_literal_block(self):
        e = build_default_engine()
        spec = [{"$literal": [{"/a": {"$ref": "/tmpl"}}, {"/s": "$${x}"}]},
                {"/b": {"$ref": "/tmpl"}}]
        assert e.apply(spec, source=self.SRC, dest={}) == {
            "a": "Hello ${/who}", "s": "${x}", "b": "Hello Ann"}

    def test_literal_block_compiled_and_empty(self):
        e = build_default_engine()
        c = e.compile([{"$literal": [{"/a": {"$ref": "/obj"}}]}, {"$literal": None}])
        assert c.apply(source=self.SRC, dest={}) == {"a": {"$ref": "/who"}}

    def test_literal_block_restores_mode_on_error(self):
        e = build_default_engine()
        spec = [{"op": "try", "do": [{"$literal": [{"$raise": "x"}]}], "except": []},
                {"/b": {"$ref": "/tmpl"}}]
        assert e.apply(spec, source=self.SRC, dest={}) == {"b": "Hello Ann"}

    def test_literal_construct_is_final(self):
        e = build_default_engine()
        res = e.apply({"/r": {"a": {"$literal": {"$ref": "/tmpl"}},
                              "b": {"$ref": "/tmpl"},
                              "c": [{"$literal": {"$ref": "/obj"}}],
                              "d": {"$literal": {"$ref": "/cost"}},
                              "e": "$${y}"}},
                      source=self.SRC, dest={})
        assert res == {"r": {"a": "Hello ${/who}", "b": "Hello Ann", "c": [{"$ref": "/who"}],
                             "d": "cost $$5", "e": "${y}"}}

    def test_literal_construct_in_literal_engine(self):
        e = EngineBuilder(data="literal").build()
        assert e.apply({"/r": {"$literal": {"$ref": "/obj"}}}, source=self.SRC,
                       dest={}) == {"r": {"$ref": "/who"}}

    def test_text_literal(self):
        e = build_default_engine()
        res = e.apply('literal { /a = $(/tmpl) }; /b = literal($(/tmpl)); /c = $(/tmpl)',
                      source=self.SRC, dest={})
        assert res == {"a": "Hello ${/who}", "b": "Hello ${/who}", "c": "Hello Ann"}

    async def test_async(self):
        e = EngineBuilder().build_async()
        spec = [{"$literal": [{"/a": {"$ref": "/tmpl"}}]},
                {"/b": {"$literal": {"$ref": "/tmpl"}}}, {"/c": {"$ref": "/tmpl"}}]
        assert await e.apply_async(spec, source=self.SRC, dest={}) == {
            "a": "Hello ${/who}", "b": "Hello ${/who}", "c": "Hello Ann"}
        c = e.compile([{"$literal": [{"/a": {"$ref": "/obj"}}]}, {"$literal": None}])
        assert await c.apply_async(source=self.SRC, dest={}) == {"a": {"$ref": "/who"}}
        e2 = EngineBuilder(data="literal").build_async()
        assert await e2.apply_async({"/r": {"$literal": {"$ref": "/obj"}}},
                                    source=self.SRC, dest={}) == {"r": {"$ref": "/who"}}


def test_frozen_value_repr():
    from j_perm.core import FrozenValue
    assert repr(FrozenValue(1)) == "FrozenValue(1)"
    assert FrozenValue([1]) == FrozenValue([1]) and FrozenValue(1) != 1


def test_nested_literal_blocks():
    e = build_default_engine()
    spec = [{"$literal": [{"$literal": [{"/a": {"$ref": "/t"}}]}, {"/b": {"$ref": "/t"}}]},
            {"/c": {"$ref": "/t"}}]
    assert e.apply(spec, source={"t": "${/x}", "x": 1}, dest={}) == {
        "a": "${/x}", "b": "${/x}", "c": 1}


class _Forever:
    """A value handler that always defers (endless DeferredValue chain)."""

    def matches(self, step):
        return True


def _deferring_engine(is_async):
    from j_perm import ActionNode, ActionTypeRegistry, Engine, Pipeline, PointerProcessor
    from j_perm.core import ActionHandler, AsyncActionHandler
    from j_perm.resolvers.pointer import PointerResolver
    if is_async:
        class H(AsyncActionHandler):
            async def execute(self, step, ctx):
                return DeferredValue(1)
    else:
        class H(ActionHandler):
            def execute(self, step, ctx):
                return DeferredValue(1)
    reg = ActionTypeRegistry()
    reg.register(ActionNode("v", 10, _Forever(), handler=H()))
    return Engine(resolver=PointerResolver(), processor=PointerProcessor(),
                  main_pipeline=Pipeline(), value_pipeline=Pipeline(registry=reg),
                  value_max_depth=4)


def test_endless_deferral_is_bounded():
    from j_perm import ExecutionContext
    e = _deferring_engine(False)
    with pytest.raises(LimitRecursionError, match="value_max_depth"):
        e.process_value(0, ExecutionContext(source={}, dest={}, engine=e))


async def test_endless_deferral_is_bounded_async():
    from j_perm import ExecutionContext
    e = _deferring_engine(True)
    with pytest.raises(LimitRecursionError, match="value_max_depth"):
        await e.process_value_async(0, ExecutionContext(source={}, dest={}, engine=e))
