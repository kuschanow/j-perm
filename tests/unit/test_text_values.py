"""How values are written when they become part of a string (text_values / text_containers)."""
import pytest

from j_perm import CorePlugin, EngineBuilder, TextRenderer
from j_perm.casters import BUILTIN_CASTERS
from j_perm.text_values import DEFAULT_RENDERER, DEFAULT_TEXT_VALUES

SRC = {"n": None, "t": True, "f": False, "l": [1, None, "a"], "d": {"a": True}, "x": 1.5}


def run(engine, spec):
    return engine.apply(spec, source=SRC, dest={})["a"]


class TestRenderer:
    def test_defaults_are_python(self):
        r = TextRenderer()
        assert [r(None), r(True), r(False)] == ["None", "True", "False"]
        assert r("s") == "s" and r(1.5) == "1.5" and r(10) == "10"
        assert r([1, None, "a", {"k": (1,)}, ()]) == repr([1, None, "a", {"k": (1,)}, ()])
        assert r((1, 2)) == "(1, 2)"
        assert DEFAULT_RENDERER == r and r.values == DEFAULT_TEXT_VALUES

    def test_values_style_uses_configured_singletons_inside_containers(self):
        r = TextRenderer({None: "_", True: "+", False: "-"})
        assert r({"k": [None, True, False, "s", 2.5]}) == "{'k': [_, +, -, 's', 2.5]}"
        assert r((None,)) == "(_,)"

    def test_json_and_python_styles(self):
        j = TextRenderer({None: "_"}, "json")
        assert j(None) == "_" and j([None, True, "é"]) == '[null, true, "é"]'
        assert j({"o": object}).startswith('{"o": "<class')     # default=str
        p = TextRenderer({True: "+"}, "python")
        assert p(True) == "+" and p([True]) == "[True]"

    def test_partial_values_keep_defaults(self):
        assert TextRenderer({None: ""}).values == {None: "", True: "True", False: "False"}

    def test_keys_are_compared_by_identity(self):
        r = TextRenderer({True: "yes"})
        assert r(1) == "1" and r(0) == "0" and r(True) == "yes"
        with pytest.raises(ValueError, match="None, True and False"):
            TextRenderer({1: "one"})
        with pytest.raises(ValueError, match="None, True and False"):
            TextRenderer({"null": "x"})

    def test_bad_text_and_style(self):
        with pytest.raises(TypeError, match="must be a string"):
            TextRenderer({None: 0})
        with pytest.raises(ValueError, match="text_containers must be one of"):
            TextRenderer(containers="yaml")

    def test_value_semantics(self):
        a, b = TextRenderer({None: "_"}, "json"), TextRenderer({None: "_"}, "json")
        assert a == b and hash(a) == hash(b) and a != TextRenderer() and a != "x"
        assert repr(a) == "TextRenderer(values={None: '_', True: 'True', False: 'False'}, containers='json')"


class TestEngine:
    SPECS = {
        "splice": '/a = "p, ${/n} ${/t} ${/l}"',
        "whole": '/a = "${/n}"',
        "cast": '/a = "${str:/n}"',
        "text_str": "/a = str($(/f))",
        "concat": {"/a": {"$concat": ["x", {"$ref": "/n"}, {"$ref": "/d"}]}},
        "join": {"/a": {"$str_join": {"array": [None, True, [False]], "separator": ","}}},
        "expr": '/a = "v=${= $(/t)}"',
        "cast_construct": {"/a": {"$cast": {"value": {"$ref": "/t"}, "type": "str"}}},
    }

    def results(self, engine):
        return {k: run(engine, s) for k, s in self.SPECS.items()}

    def test_default(self):
        assert self.results(EngineBuilder().build()) == {
            "splice": "p, None True [1, None, 'a']", "whole": None, "cast": "None",
            "text_str": "False", "concat": "xNone{'a': True}", "join": "None,True,[False]",
            "expr": "v=True", "cast_construct": "True"}

    def test_custom_values(self):
        e = EngineBuilder(core=CorePlugin(text_values={None: "_", True: "+", False: "-"})).build()
        assert self.results(e) == {
            "splice": "p, _ + [1, _, 'a']", "whole": None, "cast": "_", "text_str": "-",
            "concat": "x_{'a': +}", "join": "_,+,[-]", "expr": "v=+", "cast_construct": "+"}

    def test_json_containers(self):
        e = EngineBuilder(core=CorePlugin(text_values={None: "null"}, text_containers="json")).build()
        r = self.results(e)
        assert r["splice"] == 'p, null True [1, null, "a"]' and r["concat"] == 'xnull{"a": true}'

    async def test_async_and_compiled_match(self):
        kw = {"text_values": {None: "~", True: "y"}, "text_containers": "python"}
        sync = self.results(EngineBuilder(core=CorePlugin(**kw)).build())
        ea = EngineBuilder(core=CorePlugin(**kw)).build_async()
        assert {k: (await ea.apply_async(s, source=SRC, dest={}))["a"]
                for k, s in self.SPECS.items()} == sync
        e = EngineBuilder(core=CorePlugin(**kw)).build()
        assert {k: e.compile(s).apply(source=SRC, dest={})["a"] for k, s in self.SPECS.items()} == sync

    def test_own_str_caster_is_kept(self):
        casters = dict(BUILTIN_CASTERS, str=lambda v: f"<{v}>")
        e = EngineBuilder(core=CorePlugin(casters=casters, text_values={None: "_"})).build()
        assert run(e, '/a = "${str:/n}"') == "<None>"
        assert run(e, '/a = "p ${/n}"') == "p _"
        e2 = EngineBuilder(core=CorePlugin(text_values={None: "_"})).add_caster("str", repr).build()
        assert run(e2, '/a = "${str:/n}"') == "None"

    def test_copy_keeps_renderer(self):
        b = EngineBuilder(core=CorePlugin(text_values={None: "_"}))
        assert run(b.copy().build(), '/a = "p ${/n}"') == "p _"

    def test_bad_options_fail_at_builder(self):
        with pytest.raises(ValueError, match="text_containers"):
            CorePlugin(text_containers="xml")
        with pytest.raises(TypeError, match=r"core=CorePlugin\(text_values=\.\.\.\)"):
            EngineBuilder(text_values={None: "_"})
