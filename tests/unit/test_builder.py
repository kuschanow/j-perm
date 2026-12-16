"""EngineBuilder, Limits, plugins and the CorePlugin wiring."""
import re

import pytest

from j_perm import (
    ActionHandler,
    BuildContext,
    CorePlugin,
    Engine,
    EngineBuilder,
    Limits,
    OpMatcher,
    Pipeline,
    StageMatcher,
    StageProcessor,
    build_default_async_engine,
    build_default_engine,
)
from j_perm.builder import _builtin_construct_keys


class _Tag(ActionHandler):
    def execute(self, step, ctx):
        ctx.dest["tag"] = step.get("value")
        return ctx.dest


class TestLimits:
    def test_defaults_and_replace(self):
        lim = Limits()
        assert lim == Limits.default()
        lim2 = lim.replace(max_operations=5)
        assert lim2.max_operations == 5 and lim.max_operations == 1_000_000

    def test_strict_is_tighter(self):
        strict, default = Limits.strict(), Limits()
        assert strict.max_operations < default.max_operations
        assert strict.regex_allowed_flags == re.IGNORECASE | re.MULTILINE

    def test_limits_reach_handlers(self):
        eng = EngineBuilder(limits=Limits(max_foreach_items=2)).build()
        with pytest.raises(Exception, match="2"):
            eng.apply({"op": "foreach", "in": "/xs", "do": []}, source={"xs": [1, 2, 3]}, dest={})

    def test_frozen(self):
        with pytest.raises(Exception):
            Limits().max_operations = 1  # type: ignore[misc]


class TestBuilderBasics:
    async def test_build_and_build_async(self):
        b = EngineBuilder()
        assert isinstance(b.build(), Engine)
        eng = b.build_async()
        assert await eng.apply_async({"/a": 1}, source={}, dest={}) == {"a": 1}

    async def test_shortcuts(self):
        assert build_default_engine().apply({"/a": 1}, source={}, dest={}) == {"a": 1}
        eng = build_default_async_engine(limits=Limits())
        assert await eng.apply_async({"/a": 2}, source={}, dest={}) == {"a": 2}

    def test_introspection(self):
        b = EngineBuilder()
        assert "foreach" in b.ops and "$ref" in b.constructs and "$func" in b.constructs
        assert set(_builtin_construct_keys()) <= set(b.constructs)
        assert len(b.plugins) == 1 and isinstance(b.plugins[0], CorePlugin)

    def test_bare_engine_has_no_ops(self):
        b = EngineBuilder(core=False, text_syntax=False)
        assert b.ops == () and b.constructs == ()
        eng = b.build()
        with pytest.raises(Exception):
            eng.apply({"op": "set", "path": "/a", "value": 1}, source={}, dest={})

    def test_constructs_override(self):
        eng = EngineBuilder(constructs={"$shout": lambda n, c: "HI"}).build()
        assert eng.apply({"/a": {"$shout": 1}}, source={}, dest={}) == {"a": "HI"}
        # built-in constructs are gone, $func is always present
        assert eng.apply({"/a": {"$len": [1]}}, source={}, dest={}) == {"a": {"$len": [1]}}


class TestRegistration:
    def test_add_op_instance_and_custom_matcher(self):
        eng = (EngineBuilder()
               .add_op("tag", _Tag())
               .add_op("tag2", _Tag(), matcher=OpMatcher("other"), priority=5)
               .build())
        assert eng.apply({"op": "tag", "value": 1}, source={}, dest={}) == {"tag": 1}
        assert eng.apply({"op": "other", "value": 2}, source={}, dest={}) == {"tag": 2}

    def test_add_op_factory_sees_mode(self):
        seen = []

        def factory(bctx: BuildContext):
            seen.append(bctx.is_async)
            return _Tag()

        b = EngineBuilder().add_op("tag", factory=factory)
        b.build()
        b.build_async()
        assert seen == [False, True]

    def test_object_or_factory_exactly_one(self):
        with pytest.raises(TypeError):
            EngineBuilder().add_op("x")
        with pytest.raises(TypeError):
            EngineBuilder().add_op("x", _Tag(), factory=lambda b: _Tag())

    def test_add_construct_validates_key(self):
        with pytest.raises(ValueError):
            EngineBuilder().add_construct("nope", lambda n, c: 1)

    async def test_add_construct_sync_and_async(self):
        def sync_fn(node, ctx):
            return "s"

        async def async_fn(node, ctx):
            return "a"

        b = EngineBuilder().add_construct(
            "$m", factory=lambda bctx: async_fn if bctx.is_async else sync_fn)
        assert b.build().apply({"/x": {"$m": 0}}, source={}, dest={}) == {"x": "s"}
        res = await b.build_async().apply_async({"/x": {"$m": 0}}, source={}, dest={})
        assert res == {"x": "a"}

    def test_raw_always_dispatches_last(self):
        eng = EngineBuilder().add_construct("$z", lambda n, c: "z").build()
        assert eng.apply({"/x": {"$z": 1, "$raw": True}}, source={}, dest={}) == {"x": "z"}

    def test_add_caster(self):
        eng = EngineBuilder().add_caster("up", lambda v: str(v).upper()).build()
        res = eng.apply({"/a": "${up:/n}", "/b": {"$cast": {"value": "x", "type": "up"}}},
                        source={"n": "hi"}, dest={})
        assert res == {"a": "HI", "b": "X"}

    def test_add_template_prefix(self):
        eng = EngineBuilder().add_template_prefix("~", lambda body, ctx: body[::-1]).build()
        assert eng.apply({"/a": "${~abc}", "/b": "x${~${/v}}"},
                         source={"v": "12"}, dest={}) == {"a": "cba", "b": "x21"}

    @pytest.mark.parametrize("prefix", ["", "/", "=", "@", "int"])
    def test_add_template_prefix_rejects_clashes(self, prefix):
        with pytest.raises(ValueError):
            EngineBuilder().add_template_prefix(prefix, lambda b, c: b)

    def test_add_stage_and_pipeline_and_unescape(self):
        class Upper(StageMatcher):
            def matches(self, steps, ctx):
                return True

        class AddStep(StageProcessor):
            def apply(self, steps, ctx):
                return list(steps) + [{"op": "set", "path": "/staged", "value": True}]

        b = (EngineBuilder()
             .add_stage("extra", AddStep(), matcher=Upper(), priority=-10)
             .add_pipeline("p", factory=lambda bctx: Pipeline())
             .add_unescape_rule("bang", lambda v: v.replace("!!", "!") if isinstance(v, str) else v,
                                priority=-1))
        eng = b.build()
        assert eng.apply({"/a": "x!!"}, source={}, dest={}) == {"a": "x!", "staged": True}
        assert isinstance(eng.get_pipeline("p"), Pipeline)

    def test_exclude(self):
        eng = EngineBuilder().exclude("foreach", "$regex_match", "parse_text", "missing").build()
        with pytest.raises(Exception):
            eng.apply({"op": "foreach", "in": "/x", "do": []}, source={"x": []}, dest={})
        out = eng.apply({"/a": {"$regex_match": {"pattern": "a", "string": "a"}}}, source={}, dest={})
        assert out == {"a": {"$regex_match": {"pattern": "a", "string": "a"}}}
        with pytest.raises(Exception):
            eng.apply("/a = 1", source={}, dest={})
        b = EngineBuilder().add_stage("s", factory=lambda bctx: None).exclude("s")
        b.build()

    def test_on_build_hook(self):
        calls = []
        EngineBuilder().on_build(lambda eng, bctx: calls.append((type(eng), bctx.is_async))).build()
        assert calls == [(Engine, False)]

    def test_build_context_once(self):
        bctx = BuildContext(is_async=False, limits=Limits(), casters={})
        a = bctx.once("k", object)
        assert bctx.once("k", object) is a


class TestPlugins:
    def test_object_plugin(self):
        class P:
            def install(self, b):
                b.add_op("tag", _Tag())

        p = P()
        b = EngineBuilder().use(p)
        assert p in b.plugins
        assert b.build().apply({"op": "tag", "value": 3}, source={}, dest={}) == {"tag": 3}

    def test_callable_plugin(self):
        b = EngineBuilder().use(lambda b: b.add_caster("x", str))
        assert b.build().apply({"/a": "${x:/n}"}, source={"n": 1}, dest={}) == {"a": "1"}

    def test_not_a_plugin(self):
        with pytest.raises(TypeError):
            EngineBuilder().use(42)  # type: ignore[arg-type]

    async def test_sync_async_engines_equivalent(self):
        spec = ('/out = []; foreach x in /xs { if $(&:/x) % 2 == 0 { /out[] = $(&:/x) * 10 } }; '
                '/s = "n=${= len($(@:/out))}"')
        src = {"xs": [1, 2, 3, 4]}
        b = EngineBuilder()
        sync = b.build().apply(spec, source=src, dest={})
        asy = await b.build_async().apply_async(spec, source=src, dest={})
        assert sync == asy == {"out": [20, 40], "s": "n=2"}
