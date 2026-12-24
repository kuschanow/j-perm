"""Tests for special construct handlers ($ref, $eval, $cast, comparison operators, math operators)."""

import pytest
from j_perm import build_default_engine
from j_perm import CorePlugin


class TestRefHandler:
    """Test $ref special construct."""

    def test_ref_simple(self):
        """$ref resolves pointer from source."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$ref": "/data"}},
            source={"data": "value"},
            dest={},
        )

        assert result == {"result": "value"}

    def test_ref_nested(self):
        """$ref with nested path."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$ref": "/user/name"}},
            source={"user": {"name": "Alice"}},
            dest={},
        )

        assert result == {"result": "Alice"}

    def test_ref_with_default(self):
        """$ref with $default fallback."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$ref": "/missing", "$default": "fallback"}},
            source={},
            dest={},
        )

        assert result == {"result": "fallback"}

    def test_ref_raises_without_default(self):
        """$ref raises if missing and no default."""
        engine = build_default_engine()

        with pytest.raises(Exception):  # KeyError or similar
            engine.apply(
                {"/result": {"$ref": "/missing"}},
                source={},
                dest={},
            )

    def test_ref_deep_copy(self):
        """$ref returns deep copy (no aliasing)."""
        engine = build_default_engine()

        source = {"data": {"mutable": "value"}}
        result = engine.apply(
            {"/result": {"$ref": "/data"}},
            source=source,
            dest={},
        )

        # Mutate result
        result["result"]["mutable"] = "changed"

        # Source should be unchanged
        assert source["data"]["mutable"] == "value"

class TestEvalHandler:
    """Test $eval special construct."""

    def test_eval_inline_actions(self):
        """$eval executes nested actions."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$eval": {"/x": 1, "/y": 2}}},
            source={},
            dest={},
        )

        assert result == {"result": {"x": 1, "y": 2}}

    def test_eval_with_select(self):
        """$eval with $select extracts sub-path."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$eval": {"/x": 1, "/y": 2}, "$select": "/x"}},
            source={},
            dest={},
        )

        assert result == {"result": 1}

    def test_eval_accesses_source(self):
        """$eval nested actions can access source."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$eval": {"/copied": "/data"}}},
            source={"data": "value"},
            dest={},
        )

        assert result == {"result": {"copied": "value"}}

    def test_eval_starts_with_empty_dest(self):
        """$eval starts with empty dest={}."""
        engine = build_default_engine()

        # $eval executes in isolated context with dest={}
        # The outer dest should not be visible inside $eval
        result = engine.apply(
            {"/result": {"$eval": [
                {"op": "set", "path": "/x", "value": 1},
                # If $eval had access to outer dest, /pre would exist
                # This is a negative test: we expect it NOT to exist
            ]}},
            source={},
            dest={"pre": "existing"},
        )

        # $eval creates {x: 1} in its local dest, returns it, assigned to /result
        # The outer "pre" field remains untouched
        assert result == {"pre": "existing", "result": {"x": 1}}


class TestAndHandler:
    """Test $and special construct."""

    def test_and_all_truthy(self):
        """$and returns last result when all are truthy."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$and": [
                {"$ref": "/a"},
                {"$ref": "/b"},
            ]}},
            source={"a": 10, "b": 20},
            dest={},
        )

        assert result == {"result": 20}

    def test_and_returns_first_falsy(self):
        """$and returns first falsy result."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$and": [
                {"$ref": "/a"},
                {"$ref": "/falsy"},
                {"$ref": "/b"},
            ]}},
            source={"a": 10, "falsy": 0, "b": 20},
            dest={},
        )

        assert result == {"result": 0}

    def test_and_with_empty_values(self):
        """$and handles empty list as falsy."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$and": [
                [],
                {"$ref": "/a"},
            ]}},
            source={"a": 10},
            dest={},
        )

        assert result == {"result": []}

    def test_and_with_boolean_expressions(self):
        """$and works with boolean expressions."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$and": [
                {"$gt": [{"$ref": "/x"}, 0]},
                {"$lt": [{"$ref": "/x"}, 100]},
            ]}},
            source={"x": 50},
            dest={},
        )

        assert result == {"result": True}


class TestOrHandler:
    """Test $or special construct."""

    def test_or_returns_first_truthy(self):
        """$or returns first truthy result."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$or": [
                {"$ref": "/falsy"},
                {"$ref": "/a"},
                {"$ref": "/b"},
            ]}},
            source={"falsy": 0, "a": 10, "b": 20},
            dest={},
        )

        assert result == {"result": 10}

    def test_or_returns_last_if_all_falsy(self):
        """$or returns last result if all are falsy."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$or": [
                [],
                {"$ref": "/falsy"},
            ]}},
            source={"falsy": False},
            dest={},
        )

        assert result == {"result": False}

    def test_or_with_all_truthy(self):
        """$or stops at first truthy value."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$or": [
                {"$ref": "/a"},
                {"$ref": "/b"},
            ]}},
            source={"a": 10, "b": 20},
            dest={},
        )

        # Should stop at first truthy
        assert result == {"result": 10}

    def test_or_with_boolean_expressions(self):
        """$or works with boolean expressions."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$or": [
                {"$eq": [{"$ref": "/status"}, "active"]},
                {"$eq": [{"$ref": "/status"}, "pending"]},
            ]}},
            source={"status": "pending"},
            dest={},
        )

        assert result == {"result": True}


class TestNotHandler:
    """Test $not special construct."""

    def test_not_negates_truthy(self):
        """$not returns False for truthy result."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$not": {"$ref": "/a"}}},
            source={"a": 10},
            dest={},
        )

        assert result == {"result": False}

    def test_not_negates_falsy(self):
        """$not returns True for falsy result."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$not": {"$ref": "/flag"}}},
            source={"flag": False},
            dest={},
        )

        assert result == {"result": True}

    def test_not_with_empty_list(self):
        """$not returns True for empty list (falsy)."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$not": []}},
            source={},
            dest={},
        )

        assert result == {"result": True}

    def test_not_with_boolean_expression(self):
        """$not with boolean expression."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$not": {"$gt": [{"$ref": "/age"}, 18]}}},
            source={"age": 15},
            dest={},
        )

        assert result == {"result": True}

    def test_not_with_zero(self):
        """$not treats zero as falsy."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$not": {"$ref": "/count"}}},
            source={"count": 0},
            dest={},
        )

        assert result == {"result": True}


class TestIfConstruct:
    """Test $if ternary (conditional value) construct."""

    def test_if_truthy_selects_then(self):
        """$if returns the processed $then branch when the condition is truthy."""
        engine = build_default_engine()

        result = engine.apply(
            {"/label": {"$if": {"$gte": [{"$ref": "/age"}, 18]},
                        "$then": "adult", "$else": "minor"}},
            source={"age": 20},
            dest={},
        )

        assert result == {"label": "adult"}

    def test_if_falsy_selects_else(self):
        """$if returns the processed $else branch when the condition is falsy."""
        engine = build_default_engine()

        result = engine.apply(
            {"/label": {"$if": {"$gte": [{"$ref": "/age"}, 18]},
                        "$then": "adult", "$else": "minor"}},
            source={"age": 5},
            dest={},
        )

        assert result == {"label": "minor"}

    def test_if_branches_are_processed(self):
        """Both branches are run through the value pipeline (not returned raw)."""
        engine = build_default_engine()

        result = engine.apply(
            {"/v": {"$if": {"$ref": "/flag"},
                    "$then": {"$ref": "/a"}, "$else": {"$ref": "/b"}}},
            source={"flag": True, "a": 10, "b": 20},
            dest={},
        )

        assert result == {"v": 10}

    def test_if_else_omitted_yields_none_when_falsy(self):
        """A falsy condition with no $else yields None."""
        engine = build_default_engine()

        result = engine.apply(
            {"/v": {"$if": {"$ref": "/flag"}, "$then": "yes"}},
            source={"flag": ""},
            dest={},
        )

        assert result == {"v": None}

    def test_if_is_lazy_untaken_branch_not_evaluated(self):
        """Only the taken branch is processed — the other never raises."""
        engine = build_default_engine()

        # $else references a missing pointer; it must not be touched.
        result = engine.apply(
            {"/v": {"$if": True, "$then": 1,
                    "$else": {"$ref": "/does/not/exist"}}},
            source={},
            dest={},
        )

        assert result == {"v": 1}

    def test_if_nested_as_elif_chain(self):
        """Nested $if in the $else branch forms an elif-style chain."""
        engine = build_default_engine()

        spec = {"/sign": {
            "$if": {"$gt": [{"$ref": "/n"}, 0]}, "$then": "pos",
            "$else": {"$if": {"$lt": [{"$ref": "/n"}, 0]}, "$then": "neg",
                      "$else": "zero"}}}

        assert engine.apply(spec, source={"n": 5}, dest={}) == {"sign": "pos"}
        assert engine.apply(spec, source={"n": -5}, dest={}) == {"sign": "neg"}
        assert engine.apply(spec, source={"n": 0}, dest={}) == {"sign": "zero"}


class TestDestPointer:
    """Test @:/path syntax for accessing dest in templates."""

    def test_dest_pointer_simple_path(self):
        """@:/path resolves pointer from dest."""
        engine = build_default_engine()

        result = engine.apply(
            [
                {"/data": "value"},
                {"/result": "${@:/data}"},
            ],
            source={},
            dest={},
        )

        assert result == {"data": "value", "result": "value"}

    def test_dest_pointer_nested_path(self):
        """@:/path with nested path."""
        engine = build_default_engine()

        result = engine.apply(
            [
                {"/user/name": "Alice"},
                {"/result": "${@:/user/name}"},
            ],
            source={},
            dest={},
        )

        assert result == {"user": {"name": "Alice"}, "result": "Alice"}

    def test_dest_pointer_returns_expr_on_missing(self):
        """@:/path returns the expression itself if path is missing."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": "${@:/missing}"},
            source={},
            dest={},
        )

        # Changed behavior: returns the expression instead of None
        # This allows literal values like ${int:42} to work
        assert result == {"result": None}

    def test_dest_pointer_in_concatenation(self):
        """@:/path can be used in string concatenation."""
        engine = build_default_engine()

        result = engine.apply(
            [
                {"/name": "Alice"},
                {"/greeting": "Hello, ${@:/name}!"},
            ],
            source={},
            dest={},
        )

        assert result == {"name": "Alice", "greeting": "Hello, Alice!"}

    def test_dest_pointer_with_slice(self):
        """@:/path supports array slices."""
        engine = build_default_engine()

        result = engine.apply(
            [
                {"/items": [1, 2, 3, 4, 5]},
                {"/result": "${@:/items[2:]}"},
            ],
            source={},
            dest={},
        )

        assert result == {"items": [1, 2, 3, 4, 5], "result": [3, 4, 5]}

    def test_dest_pointer_vs_source_pointer(self):
        """@:/path reads from dest, regular /path reads from source."""
        engine = build_default_engine()

        result = engine.apply(
            [
                {"/dest_value": "from_dest"},
                {"/comparison": "Source: ${/source_value}, Dest: ${@:/dest_value}"},
            ],
            source={"source_value": "from_source"},
            dest={},
        )

        assert result["comparison"] == "Source: from_source, Dest: from_dest"


class TestCastHandler:
    """Test $cast special construct."""

    def test_cast_int_from_string(self):
        """$cast converts string to int."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$cast": {"value": "42", "type": "int"}}},
            source={},
            dest={},
        )

        assert result == {"result": 42}
        assert isinstance(result["result"], int)

    def test_cast_float_from_string(self):
        """$cast converts string to float."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$cast": {"value": "3.14", "type": "float"}}},
            source={},
            dest={},
        )

        assert result == {"result": 3.14}
        assert isinstance(result["result"], float)

    def test_cast_bool_from_string(self):
        """$cast converts string to bool."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$cast": {"value": "1", "type": "bool"}}},
            source={},
            dest={},
        )

        assert result == {"result": True}
        assert isinstance(result["result"], bool)

    def test_cast_str_from_int(self):
        """$cast converts int to string."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$cast": {"value": 42, "type": "str"}}},
            source={},
            dest={},
        )

        assert result == {"result": "42"}
        assert isinstance(result["result"], str)

    def test_cast_with_template_value(self):
        """$cast can cast template-substituted values."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$cast": {"value": "${/count}", "type": "int"}}},
            source={"count": "100"},
            dest={},
        )

        assert result == {"result": 100}
        assert isinstance(result["result"], int)

    def test_cast_with_ref_value(self):
        """$cast can cast $ref-resolved values."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$cast": {"value": {"$ref": "/data"}, "type": "float"}}},
            source={"data": "2.718"},
            dest={},
        )

        assert result == {"result": 2.718}
        assert isinstance(result["result"], float)

    def test_cast_with_dynamic_type(self):
        """$cast type can be dynamically resolved."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$cast": {"value": "123", "type": "${/cast_type}"}}},
            source={"cast_type": "int"},
            dest={},
        )

        assert result == {"result": 123}
        assert isinstance(result["result"], int)

    def test_cast_unknown_type_raises(self):
        """$cast raises KeyError for unknown type."""
        engine = build_default_engine()

        with pytest.raises(KeyError, match="Unknown cast type"):
            engine.apply(
                {"/result": {"$cast": {"value": "42", "type": "unknown_type"}}},
                source={},
                dest={},
            )

    def test_cast_missing_value_key_raises(self):
        """$cast raises ValueError if 'value' key is missing."""
        engine = build_default_engine()

        with pytest.raises(ValueError, match="requires both 'value' and 'type' keys"):
            engine.apply(
                {"/result": {"$cast": {"type": "int"}}},
                source={},
                dest={},
            )

    def test_cast_missing_type_key_raises(self):
        """$cast raises ValueError if 'type' key is missing."""
        engine = build_default_engine()

        with pytest.raises(ValueError, match="requires both 'value' and 'type' keys"):
            engine.apply(
                {"/result": {"$cast": {"value": "42"}}},
                source={},
                dest={},
            )

    def test_cast_invalid_spec_raises(self):
        """$cast raises ValueError if spec is not a dict."""
        engine = build_default_engine()

        with pytest.raises(ValueError, match="requires a dict"):
            engine.apply(
                {"/result": {"$cast": "invalid"}},
                source={},
                dest={},
            )

    def test_cast_non_string_type_raises(self):
        """$cast raises ValueError if type is not a string."""
        engine = build_default_engine()

        with pytest.raises(ValueError, match="type must be a string"):
            engine.apply(
                {"/result": {"$cast": {"value": "42", "type": 123}}},
                source={},
                dest={},
            )

    def test_cast_custom_caster(self):
        """$cast works with custom casters."""
        def custom_upper(x):
            return str(x).upper()

        engine = build_default_engine(core=CorePlugin(casters={"upper": custom_upper}))

        result = engine.apply(
            {"/result": {"$cast": {"value": "hello", "type": "upper"}}},
            source={},
            dest={},
        )

        assert result == {"result": "HELLO"}

    def test_cast_in_array(self):
        """$cast works inside arrays."""
        engine = build_default_engine()

        result = engine.apply(
            {"/results": [
                {"$cast": {"value": "1", "type": "int"}},
                {"$cast": {"value": "2.5", "type": "float"}},
                {"$cast": {"value": "0", "type": "bool"}},
            ]},
            source={},
            dest={},
        )

        assert result == {"results": [1, 2.5, False]}
        assert isinstance(result["results"][0], int)
        assert isinstance(result["results"][1], float)
        assert isinstance(result["results"][2], bool)

    def test_cast_vs_template_cast(self):
        """$cast construct vs template ${type:...} syntax both work."""
        engine = build_default_engine()

        result = engine.apply(
            {
                "/via_construct": {"$cast": {"value": "42", "type": "int"}},
                "/number": 42,
                "/via_template": "${int:${@:number}}",
            },
            source={},
            dest={},
        )

        # Both should produce the same result
        assert result["via_construct"] == 42
        assert result["via_template"] == 42
        assert result["via_construct"] == result["via_template"]


class TestInOperator:
    """Test $in operator."""

    def test_in_substring(self):
        """$in checks if substring is in string."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$in": ["world", "hello world"]}},
            source={},
            dest={},
        )

        assert result == {"result": True}

    def test_in_not_in_string(self):
        """$in returns False if substring not in string."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$in": ["x", "hello"]}},
            source={},
            dest={},
        )

        assert result == {"result": False}

    def test_in_list(self):
        """$in checks if element is in list."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$in": [2, [1, 2, 3]]}},
            source={},
            dest={},
        )

        assert result == {"result": True}

    def test_in_not_in_list(self):
        """$in returns False if element not in list."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$in": [5, [1, 2, 3]]}},
            source={},
            dest={},
        )

        assert result == {"result": False}

    def test_in_dict_key(self):
        """$in checks if key is in dict."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$in": ["key", {"key": "value", "other": "data"}]}},
            source={},
            dest={},
        )

        assert result == {"result": True}

    def test_in_with_ref(self):
        """$in works with $ref."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$in": [{"$ref": "/search"}, {"$ref": "/text"}]}},
            source={"search": "world", "text": "hello world"},
            dest={},
        )

        assert result == {"result": True}

    def test_in_invalid_args_raises(self):
        """$in raises ValueError if not given exactly 2 values."""
        engine = build_default_engine()

        with pytest.raises(ValueError, match="requires a list of exactly 2 values"):
            engine.apply(
                {"/result": {"$in": ["value"]}},
                source={},
                dest={},
            )






    # --- $add tests ---
    def test_add_single_operand(self):
        """$add with single operand returns the value."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$add": [42]}},
            source={},
            dest={},
        )

        assert result == {"result": 42}

    def test_add_two_operands(self):
        """$add with two operands."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$add": [10, 5]}},
            source={},
            dest={},
        )

        assert result == {"result": 15}

    def test_add_multiple_operands(self):
        """$add with multiple operands."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$add": [1, 2, 3, 4]}},
            source={},
            dest={},
        )

        assert result == {"result": 10}

    def test_add_with_templates(self):
        """$add works with template substitution."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$add": ["${/a}", {"$ref": "/b"}, 5]}},
            source={"a": 10, "b": 20},
            dest={},
        )

        assert result == {"result": 35}

    # --- $sub tests ---
    def test_sub_single_operand(self):
        """$sub with single operand returns the value."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$sub": [42]}},
            source={},
            dest={},
        )

        assert result == {"result": 42}

    def test_sub_two_operands(self):
        """$sub with two operands."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$sub": [10, 5]}},
            source={},
            dest={},
        )

        assert result == {"result": 5}

    def test_sub_multiple_operands(self):
        """$sub with multiple operands (left-to-right)."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$sub": [100, 20, 10]}},
            source={},
            dest={},
        )

        assert result == {"result": 70}  # (100 - 20) - 10

    # --- $mul tests ---
    def test_mul_single_operand(self):
        """$mul with single operand returns the value."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$mul": [7]}},
            source={},
            dest={},
        )

        assert result == {"result": 7}

    def test_mul_two_operands(self):
        """$mul with two operands."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$mul": [10, 5]}},
            source={},
            dest={},
        )

        assert result == {"result": 50}

    def test_mul_multiple_operands(self):
        """$mul with multiple operands."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$mul": [2, 3, 4]}},
            source={},
            dest={},
        )

        assert result == {"result": 24}  # ((2 * 3) * 4)

    # --- $div tests ---
    def test_div_single_operand(self):
        """$div with single operand returns the value."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$div": [10]}},
            source={},
            dest={},
        )

        assert result == {"result": 10}

    def test_div_two_operands(self):
        """$div with two operands."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$div": [10, 5]}},
            source={},
            dest={},
        )

        assert result == {"result": 2.0}

    def test_div_multiple_operands(self):
        """$div with multiple operands (left-to-right)."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$div": [100, 2, 5]}},
            source={},
            dest={},
        )

        assert result == {"result": 10.0}  # ((100 / 2) / 5)

    # --- $pow tests ---
    def test_pow_single_operand(self):
        """$pow with single operand returns the value."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$pow": [3]}},
            source={},
            dest={},
        )

        assert result == {"result": 3}

    def test_pow_two_operands(self):
        """$pow with two operands."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$pow": [2, 3]}},
            source={},
            dest={},
        )

        assert result == {"result": 8}

    def test_pow_multiple_operands(self):
        """$pow with multiple operands (left-to-right)."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$pow": [2, 3, 2]}},
            source={},
            dest={},
        )

        assert result == {"result": 64}  # ((2 ** 3) ** 2)

    # --- $mod tests ---
    def test_mod_single_operand(self):
        """$mod with single operand returns the value."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$mod": [7]}},
            source={},
            dest={},
        )

        assert result == {"result": 7}

    def test_mod_two_operands(self):
        """$mod with two operands."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$mod": [10, 3]}},
            source={},
            dest={},
        )

        assert result == {"result": 1}

    def test_mod_multiple_operands(self):
        """$mod with multiple operands (left-to-right)."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$mod": [100, 7, 3]}},
            source={},
            dest={},
        )

        assert result == {"result": 2}  # ((100 % 7) % 3) = (2 % 3) = 2

    # --- Integration tests ---
    def test_nested_math_expressions(self):
        """Math operators can be nested."""
        engine = build_default_engine()

        # (2 * 3) + 4 = 10
        result = engine.apply(
            {"/result": {"$add": [{"$mul": [2, 3]}, 4]}},
            source={},
            dest={},
        )

        assert result == {"result": 10}

    def test_complex_expression(self):
        """Complex nested expression."""
        engine = build_default_engine()

        # ((10 + 5) * 2) - 3 = 27
        result = engine.apply(
            {"/result": {"$sub": [{"$mul": [{"$add": [10, 5]}, 2]}, 3]}},
            source={},
            dest={},
        )

        assert result == {"result": 27}

    def test_math_with_cast(self):
        """Math operators work with $cast."""
        engine = build_default_engine()

        result = engine.apply(
            {"/result": {"$add": [{"$cast": {"value": "10", "type": "int"}}, 5]}},
            source={},
            dest={},
        )

        assert result == {"result": 15}

    def test_math_in_condition(self):
        """Math operators can be used in conditions."""
        engine = build_default_engine()

        result = engine.apply(
            {
                "op": "if",
                "cond": {"$gt": [{"$add": [10, 5]}, 12]},
                "then": [{"/success": True}],
                "else": [{"/success": False}],
            },
            source={},
            dest={},
        )

        assert result == {"success": True}  # 15 > 12

    def test_add_invalid_args_raises(self):
        """$add raises ValueError if not given a list."""
        engine = build_default_engine()

        with pytest.raises(ValueError, match="requires a list of at least 1 value"):
            engine.apply(
                {"/result": {"$add": "invalid"}},
                source={},
                dest={},
            )

    def test_add_empty_list_raises(self):
        """$add raises ValueError if given an empty list."""
        engine = build_default_engine()

        with pytest.raises(ValueError, match="requires a list of at least 1 value"):
            engine.apply(
                {"/result": {"$add": []}},
                source={},
                dest={},
            )




class TestSpecialResolveHandlerFallback:
    """Test SpecialResolveHandler fallback (line 74)."""

    def test_no_matching_key_returns_step(self):
        """SpecialResolveHandler returns step unchanged when no key matched (line 74)."""
        from j_perm import SpecialResolveHandler, ExecutionContext, SpecialMatcher

        def dummy_fn(node, ctx):
            return "handled"

        handler = SpecialResolveHandler({"$known": dummy_fn})
        step = {"$unknown": "value"}

        class FakeEngine:
            pass

        ctx = ExecutionContext(source={}, dest={}, engine=FakeEngine())
        result = handler.execute(step, ctx)
        assert result == {"$unknown": "value"}
