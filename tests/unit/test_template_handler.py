"""Tests for template substitution handlers."""

import pytest
from j_perm import (
    CorePlugin,
    EngineBuilder,
    TemplMatcher,
    TemplSubstHandler,
    template_unescape,
    build_default_engine,
)


class TestTemplMatcher:
    """Test TemplMatcher."""

    def test_matches_strings_with_placeholders(self):
        """TemplMatcher matches strings with ${...}."""
        matcher = TemplMatcher()

        assert matcher.matches("${/path}") is True
        assert matcher.matches("prefix ${/x} suffix") is True
        assert matcher.matches("${int:/age}") is True

    def test_rejects_strings_without_placeholders(self):
        """TemplMatcher rejects plain strings."""
        matcher = TemplMatcher()

        assert matcher.matches("plain text") is False
        assert matcher.matches("") is False
        assert matcher.matches("/path") is False

    def test_rejects_escaped_placeholders(self):
        """TemplMatcher also takes escape-only strings (literal mode unescapes
        them inline; in expand mode the handler leaves them unchanged)."""
        matcher = TemplMatcher()

        assert matcher.matches("$${escaped}") is True
        assert matcher.matches("$$not a placeholder") is True
        assert matcher.matches("$ plain") is False

    def test_rejects_non_strings(self):
        """TemplMatcher rejects non-string values."""
        matcher = TemplMatcher()

        assert matcher.matches(123) is False
        assert matcher.matches(None) is False
        assert matcher.matches({"key": "value"}) is False
        assert matcher.matches([1, 2, 3]) is False


class TestTemplSubstHandler:
    """Test TemplSubstHandler."""

    def test_simple_pointer_substitution(self):
        """Substitute simple JSON pointer."""
        engine = build_default_engine()
        handler = TemplSubstHandler()

        from j_perm import ExecutionContext, PointerResolver

        ctx = ExecutionContext(
            source={"user": {"name": "Alice"}},
            dest={},
            engine=engine,
        )

        result = handler.execute("${/user/name}", ctx)
        assert result == "Alice"

    def test_caster_int(self):
        """Caster prefix int:."""
        engine = build_default_engine()
        handler = TemplSubstHandler()

        from j_perm import ExecutionContext, PointerResolver

        ctx = ExecutionContext(
            source={"age": "30"},
            dest={},
            engine=engine,
        )

        # Note: single expression returns native type
        result = handler.execute("${int:/age}", ctx)
        assert result == 30  # Native type (int)

    def test_multiple_placeholders(self):
        """Multiple ${...} in one string."""
        engine = build_default_engine()
        handler = TemplSubstHandler()

        from j_perm import ExecutionContext, PointerResolver

        ctx = ExecutionContext(
            source={"first": "Alice", "last": "Smith"},
            dest={},
            engine=engine,
        )

        result = handler.execute("${/first} ${/last}", ctx)
        assert result == "Alice Smith"

    def test_escaped_placeholders_preserved(self):
        """Escaped $${...} should be preserved."""
        engine = build_default_engine()
        handler = TemplSubstHandler()

        from j_perm import ExecutionContext, PointerResolver

        ctx = ExecutionContext(source={}, dest={}, engine=engine)

        result = handler.execute("$${literal}", ctx)
        assert result == "$${literal}"


class TestTemplateUnescape:
    """Test template_unescape function."""

    def test_unescape_double_dollar_brace(self):
        """$${ → ${."""
        assert template_unescape("$${test}") == "${test}"
        assert template_unescape("prefix $${x} suffix") == "prefix ${x} suffix"

    def test_unescape_double_dollar(self):
        """$$ → $."""
        assert template_unescape("$$test") == "$test"
        assert template_unescape("price: $$100") == "price: $100"

    def test_unescape_in_lists(self):
        """Recursively unescape lists."""
        result = template_unescape(["$${a}", "$$b"])
        assert result == ["${a}", "$b"]

    def test_unescape_in_dicts(self):
        """Recursively unescape dicts."""
        result = template_unescape({"key": "$${val}", "k2": "$$v2"})
        assert result == {"key": "${val}", "k2": "$v2"}

    def test_unescape_dict_keys(self):
        """Unescape dict keys too."""
        result = template_unescape({"$${key}": "value"})
        assert result == {"${key}": "value"}

    def test_unescape_non_strings_unchanged(self):
        """Non-strings pass through."""
        assert template_unescape(123) == 123
        assert template_unescape(None) is None
        assert template_unescape(True) is True


class TestTemplateHandlerEdgeCases:
    """Additional edge case tests for template handler."""

    def test_non_string_value_passthrough_direct(self):
        """TemplSubstHandler.execute returns non-string values unchanged (line 148)."""
        from j_perm import TemplSubstHandler

        handler = TemplSubstHandler()
        result = handler.execute(42, None)
        assert result == 42

    def test_non_string_value_passthrough_dict(self):
        """TemplSubstHandler.execute returns dict values unchanged (line 148)."""
        from j_perm import TemplSubstHandler

        handler = TemplSubstHandler()
        result = handler.execute({"key": "val"}, None)
        assert result == {"key": "val"}

    def test_unclosed_brace_treated_as_literal(self):
        """Unclosed '${' is treated as literal text (lines 222-223)."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": "hello ${unclosed"},
            source={},
            dest={},
        )

        assert result["result"] == "hello ${unclosed"

    def test_single_expression_loop_exhausted_returns_false(self):
        """_is_single_expression returns False when outer brace consumed by inner (line 177)."""
        engine = build_default_engine()

        # "${a${/x}" starts+ends with "${"/"}": inner ${/x} consumes the only "}"
        # _is_single_expression loops through and returns False at line 177
        result = engine.apply(
            {"/result": "${a${/x}"},
            source={"x": "!"},
            dest={},
        )

        # The template is processed via _flat_substitute since _is_single_expression=False
        assert isinstance(result["result"], str)

    def test_dollar_dollar_escape_in_flat_substitute(self):
        """'$$' in flat template is kept as '$$' before unescape (lines 193-195)."""
        engine = build_default_engine()

        # "${/v}$$rest" — after substitution gives "hello$$rest",
        # then unescape converts $$ → $
        result = engine.apply(
            {"/result": "${/v}$$rest"},
            source={"v": "hello"},
            dest={},
        )

        assert result["result"] == "hello$rest"

    def test_single_expression_not_matched_when_extra_text_after(self):
        """_is_single_expression falls through when extra text follows (via flat_substitute)."""
        engine = build_default_engine()

        # "${/val}extra" is NOT a single expression (ends with "a" not "}")
        result = engine.apply(
            {"/result": "${/val}extra"},
            source={"val": "hello"},
            dest={},
        )

        assert result["result"] == "helloextra"

    def test_template_with_dict_value_renders_as_json(self):
        """With text_containers="json" a dict in a flat template is JSON text."""
        engine = EngineBuilder(core=CorePlugin(text_containers="json")).build()

        result = engine.apply(
            {"/result": "data: ${/obj}"},
            source={"obj": {"key": "value"}},
            dest={},
        )

        import json
        assert json.loads(result["result"][len("data: "):]) == {"key": "value"}

    def test_nested_template_depth_tracking(self):
        """Nested '${' inside flat template increments depth correctly (lines 204, 218)."""
        engine = build_default_engine()

        # "prefix ${foo${/sep}bar} suffix" - the inner ${/sep} triggers depth++ (204),
        # its closing } triggers depth-- (218), then outer } terminates the outer expression
        result = engine.apply(
            {"/result": "prefix ${foo${/sep}bar} suffix"},
            source={"sep": "_", "foo_bar": "FB"},
            dest={},
        )

        # the inner placeholder builds the pointer /foo_bar, which is then read
        assert result["result"] == "prefix FB suffix"

    @pytest.mark.parametrize("tmpl, expected", [
        ("${/user/${/key}}", "Ann"),
        ("x ${/user/${/key}} y", "x Ann y"),
        ("${int:/l/${/i}}", 10),
        ("${${/ns}:/q}", 5),
        ("${int:${/i}}", 0),               # whole-placeholder nesting: its value
        ("${/user/${/missing}}", None),
    ])
    def test_nested_placeholders_compose_a_pointer(self, tmpl, expected):
        engine = build_default_engine()
        src = {"user": {"name": "Ann"}, "key": "name", "ns": "dest", "i": "0", "l": [10]}
        assert engine.apply({"/r": tmpl}, source=src, dest={"q": 5})["r"] == expected


class TestTemplateUnescapeEdgeCases:
    """Additional edge case tests for template_unescape."""

    def test_tuple_unescape(self):
        """template_unescape processes tuples (line 285)."""
        from j_perm import template_unescape

        result = template_unescape(("$$hello", "$$world"))
        assert result == ("$hello", "$world")
        assert isinstance(result, tuple)


def test_jmespath_template_without_plugin_is_an_error():
    with pytest.raises(ValueError, match="j-perm-jmespath"):
        build_default_engine().apply({"/r": "${? items[0]}"}, source={}, dest={})


class TestExpressionLookingPointers:
    @pytest.mark.parametrize("tmpl", ["${/r/age >= 18}", "${&:/x + 1}", "${/a and /b}",
                                      "${/v ?? 0}"])
    def test_missing_pointer_that_looks_like_an_expression(self, tmpl):
        from j_perm import build_default_engine
        with pytest.raises(ValueError, match=r"looks like an expression: write \$\{= \.\.\.\}"):
            build_default_engine().apply([{"/x": 1}, {"/a": tmpl}], source={"r": {}}, dest={})

    def test_existing_key_with_operators_still_reads(self):
        from j_perm import build_default_engine
        out = build_default_engine().apply({"/a": "${/a >= b}"}, source={"a >= b": 5}, dest={})
        assert out == {"a": 5}

    def test_plain_missing_pointer_is_still_none(self):
        from j_perm import build_default_engine
        out = build_default_engine().apply({"/a": "${/no such}"}, source={}, dest={})
        assert out == {"a": None}


class TestLanguageBodiesBalanceBraces:
    def test_text_expression_with_a_dict(self):
        from j_perm import build_default_engine
        out = build_default_engine().apply({"/a": "${= {\"k\": $(/x)}}"}, source={"x": 1}, dest={})
        assert out == {"a": {"k": 1}}

    @pytest.mark.parametrize("tmpl, expected", [
        ("${@ {a: x}}", "{a: x}"),
        ("<${@ '}' }>", "<'}'>"),
        ("${@ `}`}", "`}`"),
        ('${@ "}"}', '"}"'),
        ("${@ ${/v}}", "7"),
        ("${@@ x}", "long:x"),        # the longest prefix wins
    ])
    def test_plugin_prefix_bodies(self, tmpl, expected):
        from j_perm import EngineBuilder
        eng = (EngineBuilder()
               .add_template_prefix("%", lambda body, ctx: body)
               .add_template_prefix("%%", lambda body, ctx: "long:" + body)
               .build())
        out = eng.apply({"/a": tmpl.replace("@", "%")}, source={"v": 7}, dest={})
        assert out == {"a": expected}

    def test_unclosed_language_body_is_literal(self):
        from j_perm import EngineBuilder
        eng = EngineBuilder().add_template_prefix("%", lambda body, ctx: body).build()
        assert eng.apply({"/a": "${% {x}"}, source={}, dest={}) == {"a": "${% {x}"}


class TestPlaceholdersCopyContainers:
    """A whole-value placeholder gives a copy, never the live data it read."""

    @pytest.mark.parametrize("data", ["expand", "literal"])
    @pytest.mark.parametrize("spec, expected", [
        ([{"/b": {"k": 1}}, {"/a": "${@:/b}"}, {"/a/x": 1}],
         {"b": {"k": 1}, "a": {"k": 1, "x": 1}}),
        ([{"/b": [1]}, {"/a": "${@:/b}"}, {"/a/-": 2}],
         {"b": [1], "a": [1, 2]}),
        ([{"/b": {"k": 1}}, {"/a": "${@:/}"}, {"/a/x": 1}],
         {"b": {"k": 1}, "a": {"b": {"k": 1}, "x": 1}}),
        ([{"/b": {"k": 1}}, {"/a": "${int:${@:/b/k}}"}],
         {"b": {"k": 1}, "a": 1}),
    ])
    def test_no_aliasing(self, data, spec, expected):
        from j_perm import EngineBuilder
        assert EngineBuilder(data=data).build().apply(spec, source={}, dest={}) == expected

    def test_plugin_prefix_result_is_copied(self):
        from j_perm import EngineBuilder
        shared = {"k": 1}
        eng = EngineBuilder().add_template_prefix("%", lambda body, ctx: shared).build()
        out = eng.apply([{"/a": "${% x}"}, {"/a/x": 1}], source={}, dest={})
        assert out == {"a": {"k": 1, "x": 1}} and shared == {"k": 1}
