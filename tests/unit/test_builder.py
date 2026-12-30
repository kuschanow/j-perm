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
from j_perm.core import ExecutionContext, UnknownStepError
from j_perm.errors import UnknownConstructError
from j_perm.errors import LimitValueError
from j_perm.handlers.ops import SetHandler
from j_perm.resolvers.pointer import PointerResolver
from j_perm.registries import RegistryKind
from j_perm.core_plugin import _builtin_construct_keys, text_functions


class _Tag(ActionHandler):
    def execute(self, step, ctx):
        ctx.dest["tag"] = step.get("value")
        return ctx.dest


class TestLimits:
    def test_defaults_and_replace(self):
        lim = Limits()
        assert lim == Limits.default() and lim.preset == "default"
        lim2 = lim.replace(run={'max_operations': 5})
        assert lim2.run.max_operations == 5 and lim.run.max_operations == 1_000_000
        lim3 = lim2.replace(run={'value_max_depth': 3}, ops={'regex_timeout': 0.1})
        assert lim3.overrides() == {"run": {"max_operations": 5, "value_max_depth": 3},
                                    "ops": {"regex_timeout": 0.1}}
        assert lim3.run.max_operations == 5 and lim3.ops.regex_timeout == 0.1

    def test_strict_is_tighter(self):
        strict, default = Limits.strict(), Limits()
        assert strict.preset == "strict"
        assert strict.run.max_operations < default.run.max_operations
        assert strict.ops.regex_allowed_flags == re.IGNORECASE | re.MULTILINE
        assert default.ops.regex_allowed_flags is None

    def test_limits_reach_handlers(self):
        eng = EngineBuilder(limits=Limits(ops={'max_foreach_items': 2})).build()
        with pytest.raises(LimitValueError, match=r"exceeds maximum \(2\)"):
            eng.apply({"op": "foreach", "in": "/xs", "do": []}, source={"xs": [1, 2, 3]}, dest={})

    def test_frozen(self):
        with pytest.raises(AttributeError, match="immutable"):
            Limits().run.max_operations = 1  # type: ignore[misc]
        with pytest.raises(AttributeError, match="immutable"):
            Limits().x = 1  # type: ignore[attr-defined]

    def test_repr_and_values(self):
        assert repr(Limits()) == "Limits()"
        assert repr(Limits.strict().replace(ops={"regex_timeout": 0.1})) == \
            "Limits.strict().replace(ops={'regex_timeout': 0.1})"
        assert repr(Limits().run).startswith("run(max_operations=1000000")
        assert Limits().run.as_dict()["value_max_depth"] == 50
        assert Limits().run == Limits().run and Limits().run != Limits.strict().run
        assert Limits() != "x"

    def test_flat_fields_are_rejected_with_a_hint(self):
        with pytest.raises(TypeError, match=r"'max_operations' is a field of the group 'run': Limits\(run=\{'max_operations'"):
            Limits(max_operations=5)  # type: ignore[arg-type]
        with pytest.raises(AttributeError, match=r"field of the group 'ops': Limits\(ops="):
            Limits().regex_timeout  # noqa: B018
        with pytest.raises(TypeError, match="takes a mapping"):
            Limits(sql=3)  # type: ignore[arg-type]

    def test_unknown_preset_group_or_field(self):
        with pytest.raises(ValueError, match="preset"):
            Limits("lax")
        with pytest.raises(AttributeError, match="unknown limit group 'nope'"):
            Limits().nope  # noqa: B018
        with pytest.raises(AttributeError, match="no field 'bogus'"):
            Limits().run.bogus  # noqa: B018
        with pytest.raises(AttributeError, match="unknown limit field"):
            Limits(run={"bogus": 1}).run  # noqa: B018
        with pytest.raises(AttributeError):
            Limits()._private  # noqa: B018
        with pytest.raises(ValueError, match="unknown limit field.*bogus.*'run'"):
            EngineBuilder(limits=Limits(run={"bogus": 1})).build()
        with pytest.raises(ValueError, match="unknown limit group 'sql'"):
            EngineBuilder(limits=Limits(sql={"max_rows": 1})).build()


class TestLimitGroups:
    @staticmethod
    def _group():
        from j_perm import LimitField, LimitGroup
        return LimitGroup("demo", {"max_rows": LimitField(100, strict=10, doc="rows"),
                                   "flag": LimitField(True)})

    def _builder(self, limits=None):
        seen = {}
        b = (EngineBuilder(limits=limits)
             .add_limit_group(self._group())
             .on_build(lambda engine, bctx: seen.update(bctx.limits.demo.as_dict())))
        return b, seen

    def test_plugin_group_defaults_strict_and_overrides(self):
        b, seen = self._builder()
        b.build()
        assert seen == {"max_rows": 100, "flag": True}
        b, seen = self._builder(Limits.strict())
        b.build()
        assert seen == {"max_rows": 10, "flag": True}       # strict falls back to default
        b, seen = self._builder(Limits.strict().replace(demo={"max_rows": 3}))
        b.build()
        assert seen["max_rows"] == 3

    def test_unknown_field_of_a_plugin_group(self):
        b, _ = self._builder(Limits(demo={"max_row": 3}))
        with pytest.raises(ValueError, match="max_row.*'demo'.*fields: flag, max_rows"):
            b.build()

    def test_group_validation(self):
        from j_perm import LimitField, LimitGroup
        with pytest.raises(ValueError, match="identifier"):
            LimitGroup("bad name", {})
        with pytest.raises(ValueError, match="identifier"):
            LimitGroup("g", {"_x": LimitField(1)})
        with pytest.raises(TypeError, match="LimitField"):
            LimitGroup("g", {"x": 1})  # type: ignore[dict-item]
        with pytest.raises(TypeError, match="LimitGroup"):
            EngineBuilder().add_limit_group("demo")
        for reserved in ("run", "preset"):
            with pytest.raises(ValueError, match="reserved"):
                EngineBuilder().add_limit_group(LimitGroup(reserved, {}))
        # "ops" belongs to the core language: not replaced by accident...
        with pytest.raises(ValueError, match="already declared"):
            EngineBuilder().add_limit_group(LimitGroup("ops", {}))
        # ...but a bare engine has no "ops", and the core's can be swapped on purpose
        assert [g.name for g in EngineBuilder(core=False).limit_groups()] == ["run"]
        b = EngineBuilder(core=False).add_limit_group(LimitGroup("ops", {}))
        assert [g.name for g in b.limit_groups()] == ["run", "ops"]

    def test_remove_and_list(self):
        b = EngineBuilder().add_limit_group(self._group())
        assert [g.name for g in b.limit_groups()] == ["run", "ops", "demo"]
        b.remove_limit_group("demo")
        assert [g.name for g in b.limit_groups()] == ["run", "ops"]
        g = self._group()
        assert [x.name for x in EngineBuilder().add_limit_group(g).remove_limit_group(g)
                .limit_groups()] == ["run", "ops"]

    def test_entry_point_groups(self, monkeypatch):
        import j_perm.limits as lm
        from j_perm import LimitField, LimitGroup

        class EP:
            def __init__(self, name, obj):
                self.name, self._obj = name, obj

            def load(self):
                return self._obj

        g1 = LimitGroup("ep_one", {"a": LimitField(1, strict=0)})
        g2 = LimitGroup("ep_two", {"b": LimitField(2)})
        eps = [EP("one", g1), EP("two", lambda: [g2])]
        monkeypatch.setattr("importlib.metadata.entry_points", lambda group: eps)
        try:
            assert lm.discover_limit_groups(refresh=True) == (g1, g2)
            assert Limits.strict().ep_one.a == 0            # known without a builder
            seen = {}
            EngineBuilder(limits=Limits(ep_two={"b": 5})).on_build(
                lambda e, bctx: seen.update(b=bctx.limits.ep_two.b)).build()
            assert seen == {"b": 5}
            with pytest.raises(ValueError, match="declared twice"):
                EngineBuilder().add_limit_group(LimitGroup("ep_one", {})).build()

            eps[:] = [EP("bad", [3])]
            with pytest.raises(TypeError, match="must give LimitGroup"):
                lm.discover_limit_groups(refresh=True)
            eps[:] = [EP("x", g1), EP("y", g1)]
            with pytest.raises(ValueError, match="declared twice"):
                lm.discover_limit_groups(refresh=True)
            eps[:] = [EP("x", LimitGroup("run", {}))]
            with pytest.raises(ValueError, match="declared twice"):
                lm.discover_limit_groups(refresh=True)
        finally:
            monkeypatch.undo()
            lm.discover_limit_groups(refresh=True)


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
        ops, constructs = b.registered("op"), b.registered("construct")
        assert "foreach" in ops and "$ref" in constructs and "$func" in constructs
        assert set(_builtin_construct_keys()) <= set(constructs)
        assert b.entries("op").keys() == set(ops)
        assert len(b.plugins) == 1 and isinstance(b.plugins[0], CorePlugin)

    def test_bare_engine_has_no_ops(self):
        b = EngineBuilder(core=False)
        assert b.registered("op") == () and b.registered("stage") == ()
        # the language's kinds do not exist without the language
        assert "construct" not in b.registry_kinds() and not hasattr(b, "add_caster")
        eng = b.build()
        with pytest.raises(UnknownStepError):
            eng.apply({"op": "set", "path": "/a", "value": 1}, source={}, dest={})
        # values are returned as they are: no constructs, no templates
        ctx = ExecutionContext(source={"x": 1}, dest={}, engine=eng)
        assert eng.process_value({"$ref": "/x", "t": "${/x}"}, ctx) == {"$ref": "/x", "t": "${/x}"}

    def test_constructs_override(self):
        eng = EngineBuilder(core=CorePlugin(constructs={"$shout": lambda n, c: "HI"})).build()
        assert eng.apply({"/a": {"$shout": 1}}, source={}, dest={}) == {"a": "HI"}
        # built-in constructs are gone, $func is always present
        with pytest.raises(UnknownConstructError, match=r"\$len"):
            eng.apply({"/a": {"$len": [1]}}, source={}, dest={})


class TestEngineLevel:
    """The builder's own kinds: value handlers and components."""

    def test_options_of_the_language_point_to_the_core_plugin(self):
        with pytest.raises(TypeError, match=r"core=CorePlugin\(casters=\.\.\.\)"):
            EngineBuilder(casters={})
        with pytest.raises(TypeError, match="unexpected keyword argument 'bogus'"):
            EngineBuilder(bogus=1)

    def test_value_handler(self):
        class Upper:
            def matches(self, step):
                return isinstance(step, str)

        class Up:
            def execute(self, step, ctx):
                return step.upper()

        upper = Up()

        eng = EngineBuilder(core=False).add_op(
            "set", factory=lambda bctx: SetHandler()).add_value_handler(
            "upper", upper, matcher=Upper(), priority=1).build()
        # every string the op evaluates goes through it — the path too
        assert eng.apply({"op": "set", "path": "/a", "value": "hi"}, source={}, dest={}) == {"A": "HI"}
        # the matcher may depend on other registrations
        seen = []
        EngineBuilder(core=False).add_value_handler(
            "x", upper, matcher_factory=lambda bctx: seen.append(bctx.entries("op")) or Upper()).build()
        assert seen == [{}]
        for kw in ({}, {"matcher": Upper(), "matcher_factory": lambda bctx: Upper()}):
            with pytest.raises(TypeError, match="exactly one of matcher"):
                EngineBuilder().add_value_handler("x", upper, **kw)

    def test_components(self):
        class Resolver(PointerResolver):
            pass

        eng = EngineBuilder().add_component("resolver", factory=lambda bctx: Resolver()).build()
        assert type(eng.resolver) is Resolver
        assert eng.apply("/a = 1", source={}, dest={}) == {"a": 1}
        # the core resolver follows the ops limits; a bare engine gets the plain one
        assert type(EngineBuilder(core=False).build().resolver) is PointerResolver
        with pytest.raises(ValueError, match="unknown engine component 'parser'"):
            EngineBuilder().add_component("parser", object())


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

    def test_remove_pairs(self):
        eng = (EngineBuilder()
               .remove_op("foreach")
               .remove_construct("$regex_match")
               .remove_stage("parse_text")
               .build())
        with pytest.raises(UnknownStepError, match="foreach"):
            eng.apply({"op": "foreach", "in": "/x", "do": []}, source={"x": []}, dest={})
        with pytest.raises(UnknownConstructError, match=r"\$regex_match"):
            eng.apply({"/a": {"$regex_match": {"pattern": "a", "string": "a"}}}, source={}, dest={})
        with pytest.raises(UnknownStepError, match="'/a = 1'"):
            eng.apply("/a = 1", source={}, dest={})

    def test_remove_unknown_is_an_error(self):
        with pytest.raises(KeyError, match="remove_op: 'forech' is not registered"):
            EngineBuilder().remove_op("forech")
        with pytest.raises(KeyError, match="nothing"):
            EngineBuilder(core=False).remove("pipeline", "p")

    def test_remove_several_with_the_generic_form(self):
        b = EngineBuilder().remove("op", "foreach", "while")
        assert "foreach" not in b.registered("op") and "while" not in b.registered("op")
        with pytest.raises(TypeError, match="one key per call"):
            EngineBuilder().remove_op("foreach", "while")

    def test_remove_after_use_and_re_add(self):
        b = EngineBuilder().remove_construct("$len")
        b.add_construct("$len", lambda node, ctx: 42)
        assert b.build().apply({"/n": {"$len": [1]}}, source={}, dest={}) == {"n": 42}

    def test_every_core_kind_has_add_and_remove(self):
        b = EngineBuilder()
        for kind in ("op", "construct", "caster", "template_prefix", "stage", "pipeline",
                     "unescape_rule", "namespace", "restriction", "restriction_group"):
            assert callable(getattr(b, f"add_{kind}")) and callable(getattr(b, f"remove_{kind}"))
        b.remove_caster("int").remove_namespace("temp").remove_restriction("ops")
        b.remove_restriction_group("constructs", "regex")
        assert ("constructs", "regex") not in b.registered("restriction_group")
        b.add_template_prefix("up", lambda body, ctx: body.upper()).remove_template_prefix("up")
        b.add_unescape_rule("u", lambda v: v).remove_unescape_rule("u")
        b.add_pipeline("p", factory=lambda bctx: None).remove_pipeline("p")
        assert set(b.registered()) >= {"op", "namespace", "restriction_group"}

    def test_restriction_group_add_extends(self):
        b = EngineBuilder().add_restriction_group("ops", "mine", "set")
        b.add_restriction_group("ops", "mine", ["delete"])
        assert b._entries["restriction_group"][("ops", "mine")] == ("set", "delete")

    def test_unknown_attribute(self):
        # add_<kind> of an unknown kind says where kinds come from
        with pytest.raises(AttributeError, match="unknown registry kind 'nothing'.*CorePlugin"):
            EngineBuilder().add_nothing
        assert not hasattr(EngineBuilder(core=False), "add_caster")
        with pytest.raises(AttributeError, match="no attribute 'frobnicate'"):
            EngineBuilder().frobnicate
        with pytest.raises(AttributeError, match="unknown registry kind 'nothing'"):
            EngineBuilder().add("nothing", "x", 1)

    def test_copy_is_independent(self):
        base = EngineBuilder().add_namespace("secrets")
        variant = base.copy().remove_op("foreach").add_caster("up", str.upper)
        assert "foreach" in base.registered("op") and "foreach" not in variant.registered("op")
        assert "up" not in base.registered("caster")
        assert base.registered("namespace") == variant.registered("namespace")
        variant.namespace_roles(default_read="secrets")
        assert base._roles == {}
        base.build(); variant.build()

    def test_define_a_kind(self):
        seen = {}
        kind = RegistryKind("color", apply=lambda eng, bctx, entries: seen.update(entries))
        b = EngineBuilder().define(kind).add_color("red", "#f00").add_color("blue", "#00f")
        b.remove_color("blue")
        assert b.registered("color") == ("red",)
        b.build()
        assert seen == {"red": "#f00"}
        assert "color" in b.registry_kinds()
        b.define(kind)   # the same kind again is fine
        with pytest.raises(ValueError, match="already defined"):
            b.define(RegistryKind("color"))
        with pytest.raises(TypeError, match="not a RegistryKind"):
            b.define("color")
        with pytest.raises(ValueError, match="identifier"):
            RegistryKind("no-dash")

    def test_default_kind_add_stores_value_or_options(self):
        b = EngineBuilder().define(RegistryKind("thing"))
        b.add_thing("a", 1).add_thing("b", size=2)
        assert b._entries["thing"] == {"a": 1, "b": {"size": 2}}
        with pytest.raises(TypeError, match="unexpected options"):
            b.add_thing("c", 1, size=2)

    def test_kinds_from_installed_packages(self, monkeypatch):
        import importlib.metadata as md
        from j_perm import registries

        seen = {}
        kinds = [RegistryKind("sql_dialect", apply=lambda e, bctx, ent: seen.update(ent))]

        class EP:
            value = "fake_pkg:REGISTRIES"

            def load(self):
                return lambda: kinds          # a callable returning the kinds is fine

        monkeypatch.setattr(md, "entry_points", lambda group: [EP()] if group ==
                            registries.ENTRY_POINT_GROUP else [])
        registries.discover_registry_kinds(refresh=True)
        try:
            b = EngineBuilder().add_sql_dialect("pg", {"quote": '"'})   # no use() needed
            b.build()
            assert seen == {"pg": {"quote": '"'}}
            assert "sql_dialect" in EngineBuilder().registry_kinds()
        finally:
            monkeypatch.undo()
            registries.discover_registry_kinds(refresh=True)

    def test_bad_entry_points(self, monkeypatch):
        import importlib.metadata as md
        from j_perm import registries

        def with_eps(*objs):
            eps = []
            for obj in objs:
                ep = type("EP", (), {"value": "pkg:X", "load": lambda self, o=obj: o})()
                eps.append(ep)
            monkeypatch.setattr(md, "entry_points", lambda group: eps)
            return registries.discover_registry_kinds(refresh=True)

        try:
            with pytest.raises(TypeError, match="must give RegistryKind"):
                with_eps(["nope"])
            with pytest.raises(ValueError, match="declared twice"):
                with_eps(RegistryKind("x"), RegistryKind("x"))
            same = RegistryKind("y")
            assert list(with_eps(same, [same])) == ["y"]
        finally:
            monkeypatch.undo()
            registries.discover_registry_kinds(refresh=True)

    def test_on_build_hook(self):
        calls = []
        EngineBuilder().on_build(lambda eng, bctx: calls.append((type(eng), bctx.is_async))).build()
        assert calls == [(Engine, False)]

    def test_build_context_once(self):
        bctx = BuildContext(is_async=False, limits=Limits(), registrations={"op": {"x": 1}})
        a = bctx.once("k", object)
        assert bctx.once("k", object) is a
        assert bctx.entries("op") == {"x": 1} and bctx.entries("nothing") == {}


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


class TestEngineWithoutBuilder:
    def test_assembled_from_parts(self):
        from j_perm import (ActionNode, ActionTypeRegistry, AssignShorthandMatcher,
                            AssignShorthandProcessor, Engine, OpMatcher, Pipeline,
                            PointerProcessor, PointerResolver, SetHandler, StageNode,
                            StageRegistry, UnknownStepError)
        from j_perm.text import ParseTextStage, TextStageMatcher
        ops = ActionTypeRegistry()
        ops.register(ActionNode("set", 10, OpMatcher("set"), SetHandler()))
        stages = StageRegistry()
        stages.register(StageNode("parse_text", 1000, ParseTextStage(), TextStageMatcher()))
        stages.register(StageNode("assign_shorthand", 0, AssignShorthandProcessor(),
                                  AssignShorthandMatcher()))
        eng = Engine(resolver=PointerResolver(), processor=PointerProcessor(),
                     main_pipeline=Pipeline(registry=ops, stages=stages))
        assert eng.apply("/a = 1", source={}, dest={}) == {"a": 1}
        with pytest.raises(UnknownStepError):
            eng.apply({"op": "copy", "from": "/x", "path": "/y"}, source={"x": 1}, dest={})


class TestBuilderChecks:
    def test_caster_must_be_callable(self):
        with pytest.raises(TypeError, match="must be callable"):
            EngineBuilder().add_caster("x", 1)


class TestValueFastPath:
    def test_on_for_builder_engines(self):
        eng = EngineBuilder().build()
        assert eng._fast_values()
        assert eng.process_value("plain", eng.make_context(source={}, dest={})) == "plain"

    def test_off_when_a_hook_changes_the_value_pipeline(self):
        from j_perm.core import ActionNode
        from j_perm.matchers import AlwaysMatcher
        from j_perm import ActionHandler

        class Upper(ActionHandler):
            def execute(self, step, ctx):
                return step.upper() if isinstance(step, str) else step

        def hook(engine, bctx):
            engine.value_pipeline.registry.register(
                ActionNode(name="upper", priority=100, matcher=AlwaysMatcher(), handler=Upper()))

        eng = EngineBuilder().on_build(hook).build()
        assert not eng._fast_values()
        # the hook sees every value — paths too
        assert eng.apply({"/a": "plain"}, source={}, dest={}) == {"A": "PLAIN"}

    def test_off_with_a_custom_unescape_rule(self):
        eng = EngineBuilder().add_unescape_rule("bang", lambda v: v).build()
        assert not eng._fast_values()

    def test_hand_built_engine_has_no_fast_path(self):
        eng = EngineBuilder().build()
        eng._fast_signature = None        # as for an Engine(...) assembled by hand
        assert not eng._fast_values()

    @pytest.mark.parametrize("data", [
        {"a": [1, 2.5, True, None, "x"]},
        {"a": "${/b}", "b": 1},            # data that is spec: still expanded
        {"a": {"$ref": "/b"}, "b": 2},
        {"a": ("t",)},
    ])
    def test_results_unchanged(self, data):
        fast = EngineBuilder().build()
        slow = EngineBuilder().build()
        slow._fast_signature = None
        spec = [{"/copy": {"$ref": "/a"}}, {"/s": "lit"}, {"/n": 3}]
        assert fast.apply(spec, source=data, dest={}) == slow.apply(spec, source=data, dest={})


class TestTextFunctions:
    @staticmethod
    def _repeat(n, ctx):
        return ["x"] * ctx.engine.process_value(n["$repeat"], ctx)

    def test_plugin_function_in_statements_and_templates(self):
        b = (EngineBuilder().add_construct("$repeat", self._repeat)
             .add_text_function("repeat", construct="$repeat", short=True, params=("n",)))
        for eng in (b.build(), b.build_async()):
            spec = '/a = repeat(2); /b = "${= len(repeat(3))}"'
            if hasattr(eng, "apply_async"):
                continue
            assert eng.apply(spec, source={}, dest={}) == {"a": ["x", "x"], "b": 3}

    async def test_async_engine_uses_the_table(self):
        eng = (EngineBuilder().add_construct("$repeat", self._repeat)
               .add_text_function("repeat", construct="$repeat", short=True)
               .build_async())
        assert await eng.apply_async("/a = repeat(1)", source={}, dest={}) == {"a": ["x"]}

    def test_declarative_forms_and_build(self):
        from j_perm.text import TextFunction, TextFunctions, parse_expr
        table = TextFunctions([
            TextFunction("pick", construct="$pick", params=("in", "at"), options=("default",)),
            TextFunction("both", construct="$both", varargs=True, min_args=0),
            TextFunction("twice", build=lambda pos, nm: {"$mul": [pos[0], 2]}, min_args=1),
        ])
        assert parse_expr("pick($(/a), 1, default: 0)", table) == \
            {"$pick": {"in": {"$ref": "/a"}, "at": 1, "default": 0}}
        assert parse_expr("both()", table) == {"$both": []}
        assert parse_expr("twice(3)", table) == {"$mul": [3, 2]}
        assert parse_expr("len(1)", table) == {"$func": "len", "args": [1]}   # not in this table
        assert set(table) == {"pick", "both", "twice"} and len(table) == 3
        assert repr(table) == "TextFunctions(pick, both, twice)"
        assert table == table and table != TextFunctions(table.values())
        with pytest.raises(AttributeError, match="immutable"):
            table.x = 1  # type: ignore[attr-defined]
        import copy
        import pickle
        assert copy.copy(table) is table and copy.deepcopy(table) is table
        assert list(pickle.loads(pickle.dumps(TextFunctions(
            [TextFunction("p", construct="$p")])))) == ["p"]

    def test_argument_errors_are_located(self):
        from j_perm.text import TextFunction, TextFunctions, TextSyntaxError, parse_expr
        table = TextFunctions([
            TextFunction("one", construct="$one", params=("a",)),
            TextFunction("many", construct="$many", params=("a", "b", "c"), min_args=1),
            TextFunction("any", construct="$any", varargs=True, min_args=2),
        ])
        with pytest.raises(TextSyntaxError, match=r"one\(\) takes 1 positional argument\(s\), got 2"):
            parse_expr("one(1, 2)", table)
        with pytest.raises(TextSyntaxError, match=r"many\(\) takes 1 to 3"):
            parse_expr("many()", table)
        with pytest.raises(TextSyntaxError, match=r"any\(\) takes at least 2"):
            parse_expr("any(1)", table)
        with pytest.raises(TextSyntaxError, match=r"unknown option\(s\) x \(allowed: none\)"):
            parse_expr("one(1, x: 2)", table)

    def test_function_validation(self):
        from j_perm.text import TextFunction, TextFunctions
        with pytest.raises(ValueError, match="identifier"):
            TextFunction("a-b", construct="$x")
        with pytest.raises(ValueError, match="exactly one"):
            TextFunction("f")
        with pytest.raises(ValueError, match="exactly one"):
            TextFunction("f", construct="$f", build=lambda p, n: 1)
        with pytest.raises(ValueError, match="start with"):
            TextFunction("f", construct="f")
        with pytest.raises(TypeError, match="TextFunction"):
            TextFunctions(["f"])  # type: ignore[list-item]
        with pytest.raises(TypeError, match="TextFunction or a name"):
            EngineBuilder().add_text_function(3)
        with pytest.raises(TypeError, match="no keyword"):
            EngineBuilder().add_text_function(TextFunction("f", construct="$f"), short=True)

    def test_casters_are_functions(self):
        eng = EngineBuilder().add_caster("half", lambda v: v / 2).add_caster("not-ident", str).build()
        assert eng.apply("/a = half(9)", source={}, dest={}) == {"a": 4.5}
        names = text_functions(EngineBuilder().add_caster("not-ident", str))
        assert "not-ident" not in names and "int" in names
        assert "int" not in text_functions(EngineBuilder().remove_caster("int"))

    def test_registered_function_wins_and_removal_restores_user_function(self):
        spec = 'def len(x) { return "mine" }; /a = len([1, 2])'
        assert build_default_engine().apply(spec, source={}, dest={}) == {"a": 2}
        eng = EngineBuilder().remove_text_function("len").build()
        assert eng.apply(spec, source={}, dest={}) == {"a": "mine"}

    def test_engines_do_not_share_parses(self):
        plain = EngineBuilder().build()
        custom = (EngineBuilder().add_construct("$repeat", self._repeat)
                  .add_text_function("repeat", construct="$repeat", short=True).build())
        spec = "/a = repeat(1)"
        assert custom.apply(spec, source={}, dest={}) == {"a": ["x"]}
        with pytest.raises(ValueError, match="Function 'repeat' is not defined"):
            plain.apply(spec, source={}, dest={})


class TestTemplatePrefixes:
    def test_quotes_per_prefix(self):
        seen = []
        eng = (EngineBuilder()
               .add_template_prefix("%", lambda body, ctx: seen.append(body) or 1, quotes="|")
               .add_template_prefix("^", lambda body, ctx: seen.append(body) or 2, quotes="")
               .build())
        out = eng.apply({"/a": "${% |}| }", "/b": "${^ '}'}"}, source={}, dest={})
        # "|" quotes the brace for "%"; "^" has no quotes, so its brace closes
        assert seen == ["|}|", "'"] and out == {"a": 1, "b": "2'}"}
        assert "quotes='|'" in repr(EngineBuilder().add_template_prefix(
            "%", print, quotes="|").entries("template_prefix")["%"])

    def test_prefix_validation(self):
        with pytest.raises(ValueError, match="braces"):
            EngineBuilder().add_template_prefix("%", print, quotes="{")
        with pytest.raises(ValueError, match=r"would capture \$\{src:…\}"):
            EngineBuilder().add_template_prefix("sr", print).build()
        with pytest.raises(ValueError, match="would capture"):
            EngineBuilder().add_caster("money", float).add_template_prefix("mo", print).build()


class TestLimitGroupNames:
    def test_reserved_names_follow_the_class(self):
        from j_perm import LimitGroup
        import j_perm.limits as lm
        assert "replace" in lm.RESERVED_GROUP_NAMES and "strict" in lm.RESERVED_GROUP_NAMES
        with pytest.raises(ValueError, match="attribute of Limits"):
            LimitGroup("replace", {})

    def test_same_group_from_entry_point_and_install(self, monkeypatch):
        import j_perm.limits as lm
        from j_perm import LimitField, LimitGroup
        g = LimitGroup("demo_ep", {"a": LimitField(1)})

        class EP:
            name = "demo"

            def load(self):
                return g

        monkeypatch.setattr("importlib.metadata.entry_points", lambda group: [EP()])
        try:
            lm.discover_limit_groups(refresh=True)
            EngineBuilder().add_limit_group(g).build()               # same group: fine
            with pytest.raises(ValueError, match="differently"):
                EngineBuilder().add_limit_group(
                    LimitGroup("demo_ep", {"a": LimitField(2)})).build()
            with pytest.raises(TypeError, match=r"Limits\(a=\.\.\.\): 'a' is a field of the "
                                                r"group 'demo_ep'"):
                Limits(a=1)  # type: ignore[arg-type]
        finally:
            monkeypatch.undo()
            lm.discover_limit_groups(refresh=True)
