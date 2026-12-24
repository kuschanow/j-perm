"""Tests for the j-perm text syntax (parse_text + ParseTextStage + engine)."""
import pytest

from j_perm import build_default_engine, build_default_async_engine
from j_perm import CorePlugin
from j_perm.text import parse_text


def steps(src):
    return parse_text(src)


def one(src):
    s = parse_text(src)
    assert len(s) == 1, s
    return s[0]


# ───────────────────────── statements ──────────────────────────────────────

def test_set_literal():
    assert one('/a = 1') == {"op": "set", "path": "/a", "value": 1}


def test_set_append():
    assert one('/a[] = 1') == {"op": "set", "path": "/a/-", "value": 1}


def test_copy():
    assert one('/a <- /b') == {"op": "copy", "from": "/b", "path": "/a", "ignore_missing": True}


def test_copy_default():
    assert one('/a <- /b ?? 5') == {
        "op": "copy", "from": "/b", "path": "/a", "ignore_missing": True, "default": 5}


def test_copy_strict():
    assert one('/a <-! /b') == {"op": "copy", "from": "/b", "path": "/a", "ignore_missing": False}


def test_del():
    assert steps('del /a, /b') == [
        {"op": "delete", "path": "/a", "ignore_missing": True},
        {"op": "delete", "path": "/b", "ignore_missing": True},
    ]


def test_del_strict():
    assert one('del! /a') == {"op": "delete", "path": "/a", "ignore_missing": False}


def test_assert_exists():
    assert one('assert /a') == {"op": "assert", "path": "/a"}


def test_assert_equals():
    assert one('assert /a == 10') == {"op": "assert", "path": "/a", "equals": 10}


def test_if_only():
    assert one('if $(/x) { /a = 1 }') == {
        "op": "if", "cond": {"$ref": "/x"}, "then": [{"op": "set", "path": "/a", "value": 1}]}


def test_if_else():
    d = one('if $(/x) { /a = 1 }\nelse { /a = 2 }')
    assert d["else"] == [{"op": "set", "path": "/a", "value": 2}]


def test_if_elif_else():
    src = 'if $(/x) == 1 { /a = 1 } elif $(/x) == 2 { /a = 2 } else { /a = 3 }'
    d = one(src)
    assert d["cond"] == {"$eq": [{"$ref": "/x"}, 1]}
    inner = d["else"][0]
    assert inner["op"] == "if"
    assert inner["cond"] == {"$eq": [{"$ref": "/x"}, 2]}
    assert inner["else"] == [{"op": "set", "path": "/a", "value": 3}]


def test_nested_block_then_sibling():
    """A nested block may be followed by a sibling stmt in the outer block."""
    d = one('if $(/x) {\n    if $(/y) {\n        /a = 1\n    }\n    /b = 2\n}')
    assert d["op"] == "if"
    assert d["then"] == [
        {"op": "if", "cond": {"$ref": "/y"}, "then": [{"op": "set", "path": "/a", "value": 1}]},
        {"op": "set", "path": "/b", "value": 2},
    ]


def test_if_else_block_form():
    """elif/else on their own lines after a closing brace."""
    src = ('if $(/x) == 1 {\n    /a = 1\n}\n'
           'elif $(/x) == 2 {\n    /a = 2\n}\n'
           'else {\n    /a = 3\n}')
    d = one(src)
    inner = d["else"][0]
    assert inner["op"] == "if"
    assert inner["cond"] == {"$eq": [{"$ref": "/x"}, 2]}
    assert inner["else"] == [{"op": "set", "path": "/a", "value": 3}]


def test_indentation_is_insignificant():
    """Whitespace/indentation carries no meaning; only braces delimit blocks."""
    d = one('if $(/x) {\n/a = 1\n        }')
    assert d == {"op": "if", "cond": {"$ref": "/x"},
                 "then": [{"op": "set", "path": "/a", "value": 1}]}
    # two nested levels, closing braces on one line
    d2 = one('foreach it in /xs {\n    if $(&:/it) {\n        /o[] = $(&:/it) }}')
    assert d2["op"] == "foreach"
    assert d2["do"][0]["op"] == "if"


def test_engine_nested_blocks():
    """End-to-end: nested brace blocks execute correctly through the engine."""
    eng = build_default_engine()
    prog = ('/out = []\n'
            'foreach x in [1, 2, 3] {\n'
            '    if $(&:/x) == 2 {\n'
            '        /hit = true\n'
            '    }\n'
            '    /out[] = $(&:/x)\n'
            '}')
    assert eng.apply(prog, source={}, dest={}) == {"out": [1, 2, 3], "hit": True}


def test_foreach_in_pointer():
    d = one('foreach it in /xs {\n    /o[] = $(&:/it)\n}')
    assert d == {"op": "foreach", "as": "it", "in": "/xs",
                 "do": [{"op": "set", "path": "/o/-", "value": {"$ref": "&:/it"}}]}


def test_foreach_in_value():
    d = one('foreach it in [1, 2] { /o[] = $(&:/it) }')
    assert d["in_value"] == [1, 2]
    assert "in" not in d


def test_foreach_default():
    d = one('foreach it in /xs default [] { /o[] = $(&:/it) }')
    assert d["in"] == "/xs"
    assert d["default"] == []


def test_while():
    d = one('while $(@:/n) < 3 { /n = $(@:/n) + 1 }')
    assert d["op"] == "while"
    assert d["cond"] == {"$lt": [{"$ref": "@:/n"}, 3]}


def test_do_while():
    d = one('do {\n    /n = 1\n}\nwhile $(@:/n) < 3')
    assert d["op"] == "while" and d["do_while"] is True


def test_try_except_finally():
    d = one('try {\n    /a = 1\n}\nexcept {\n    /b = 2\n} finally { /c = 3 }')
    assert d["do"] == [{"op": "set", "path": "/a", "value": 1}]
    assert d["except"] == [{"op": "set", "path": "/b", "value": 2}]
    assert d["finally"] == [{"op": "set", "path": "/c", "value": 3}]


def test_try_only():
    d = one('try { /a = 1 }')
    assert "except" not in d and "finally" not in d


def test_def_basic():
    d = one('def f() { /a = 1 }')
    assert d == {"$def": "f", "params": [], "body": [{"op": "set", "path": "/a", "value": 1}]}


def test_def_params_context_failure():
    src = ('def f(x, y) context=new {\n    /a = $(&:/x)\n}\n'
           'on_failure {\n    /err = true\n}')
    d = one(src)
    assert d["params"] == ["x", "y"]
    assert d["context"] == "new"
    assert d["on_failure"] == [{"op": "set", "path": "/err", "value": True}]


def test_return_bare():
    assert one('return') == {"$return": None}


def test_return_value():
    assert one('return $(@:/x)') == {"$return": {"$ref": "@:/x"}}


def test_raise():
    assert one('raise "boom"') == {"$raise": "boom"}


def test_break_continue():
    assert one('break') == {"$break": None}
    assert one('continue') == {"$continue": None}


def test_exit():
    assert one('exit') == {"$exit": None}


def test_exec_from():
    assert one('exec /script') == {"op": "exec", "from": "/script"}


def test_exec_from_merge():
    assert one('exec /script merge') == {"op": "exec", "from": "/script", "merge": True}


def test_exec_suite():
    d = one('exec { /a = 1 }')
    assert d == {"op": "exec", "actions": [{"op": "set", "path": "/a", "value": 1}]}


def test_custom_op_as_json_step():
    assert one('{"op": "custom", "x": 1, "do": ["/a = 2"]}') == {
        "op": "custom", "x": 1, "do": ["/a = 2"]}


def test_op_is_not_a_keyword():
    assert one('/a = op(1)') == {"op": "set", "path": "/a", "value": {"$func": "op", "args": [1]}}


def test_serialize_from_pointer():
    assert one('/payload = serialize(/data, format: "json")') == {
        "op": "serialize", "path": "/payload", "from": "/data", "format": "json"}


def test_serialize_inline_value():
    assert one('/s = serialize({"a": 1}, format: "yaml")') == {
        "op": "serialize", "path": "/s", "value": {"a": 1}, "format": "yaml"}


def test_deserialize_from_pointer():
    assert one('/data = deserialize(/payload, format: "json")') == {
        "op": "deserialize", "path": "/data", "from": "/payload", "format": "json"}


def test_encode_from_pointer():
    assert one('/b64 = encode(/text, codec: "base64")') == {
        "op": "encode", "path": "/b64", "from": "/text", "codec": "base64"}


def test_decode_from_pointer():
    assert one('/text = decode(/b64, codec: "base64")') == {
        "op": "decode", "path": "/text", "from": "/b64", "codec": "base64"}


def test_hash_from_pointer():
    assert one('/sum = hash(/obj, algo: "sha256", output: "hex")') == {
        "op": "hash", "path": "/sum", "from": "/obj", "algo": "sha256", "output": "hex"}


def test_hash_inline_string_value():
    assert one('/h = hash("abc")') == {"op": "hash", "path": "/h", "value": "abc"}


def test_opfn_explicit_named_from():
    """No positional arg — named 'from'/'value' pass straight through."""
    assert one('/o = encode(from: /t, codec: "hex")') == {
        "op": "encode", "path": "/o", "from": "/t", "codec": "hex"}


def test_opfn_context_prefix_source():
    """A prefixed pointer source is routed to 'from'."""
    assert one('/back = deserialize(@:/raw, format: "json")') == {
        "op": "deserialize", "path": "/back", "from": "@:/raw", "format": "json"}


def test_callstmt():
    assert one('f("x", 2)') == {"$func": "f", "args": ["x", 2]}


# ───────────────────────── expressions ─────────────────────────────────────

def test_arithmetic_precedence():
    assert one('/r = 1 + 2 * 3')["value"] == {"$add": [1, {"$mul": [2, 3]}]}


def test_sub_div_mod_pow():
    assert one('/r = 10 - 2')["value"] == {"$sub": [10, 2]}
    assert one('/r = 10 / 2')["value"] == {"$div": [10, 2]}
    assert one('/r = 10 % 3')["value"] == {"$mod": [10, 3]}
    assert one('/r = 2 ** 3')["value"] == {"$pow": [2, 3]}


def test_comparisons():
    cases = {"==": "$eq", "!=": "$ne", "<": "$lt", "<=": "$lte", ">": "$gt", ">=": "$gte"}
    for op, key in cases.items():
        assert one(f'/r = 1 {op} 2')["value"] == {key: [1, 2]}


def test_in_operator():
    assert one('/r = 1 in [1, 2]')["value"] == {"$in": [1, [1, 2]]}


def test_logical_and_or_not_coalesce():
    assert one('/r = $(/a) and $(/b)')["value"] == {"$and": [{"$ref": "/a"}, {"$ref": "/b"}]}
    assert one('/r = $(/a) or $(/b)')["value"] == {"$or": [{"$ref": "/a"}, {"$ref": "/b"}]}
    assert one('/r = not $(/a)')["value"] == {"$not": {"$ref": "/a"}}
    assert one('/r = $(/a) ?? 1')["value"] == {
        "$coalesce": [{"$ref": "/a", "$default": None}, 1]}
    assert one('/r = $(/a ?? 0) ?? $(/b) ?? 2')["value"] == {"$coalesce": [
        {"$ref": "/a", "$default": 0}, {"$ref": "/b", "$default": None}, 2]}
    assert one('/r = 1 ?? $(/b) raw')["value"] == {
        "$coalesce": [1, {"$ref": "/b", "$raw": True}]}


def test_coalesce_is_null_only():
    eng = build_default_engine()
    res = eng.apply('/a = $(/z) ?? 5; /b = $(/missing) ?? "d"; /c = $(/n) ?? 1; '
                    '/d = "" ?? "x"; /e = false ?? true; /f = $(/n) ?? $(/n)',
                    source={"z": 0, "n": None}, dest={})
    assert res == {"a": 0, "b": "d", "c": 1, "d": "", "e": False, "f": None}


async def test_coalesce_async():
    eng = build_default_async_engine()
    res = await eng.apply_async('/a = $(/z) ?? 5; /b = $(/n) ?? 1; /c = $(/n) ?? $(/n)',
                                source={"z": 0, "n": None}, dest={})
    assert res == {"a": 0, "b": 1, "c": None}


def test_ternary():
    assert one('/r = $(/a) ? 1 : 2')["value"] == {
        "$if": {"$ref": "/a"}, "$then": 1, "$else": 2}


def test_ternary_right_associative():
    # a ? 1 : b ? 2 : 3  →  a ? 1 : (b ? 2 : 3)
    assert one('/r = $(/a) ? 1 : $(/b) ? 2 : 3')["value"] == {
        "$if": {"$ref": "/a"}, "$then": 1,
        "$else": {"$if": {"$ref": "/b"}, "$then": 2, "$else": 3}}


def test_ternary_with_comparison_condition():
    assert one('/r = $(/n) > 0 ? "pos" : "neg"')["value"] == {
        "$if": {"$gt": [{"$ref": "/n"}, 0]}, "$then": "pos", "$else": "neg"}


def test_unary_minus_number_and_expr():
    assert one('/r = -5')["value"] == -5
    assert one('/r = -$(/a)')["value"] == {"$sub": [0, {"$ref": "/a"}]}


def test_exists():
    assert one('/r = exists /a')["value"] == {"$exists": "/a"}


def test_atoms():
    assert one('/r = 3.14')["value"] == 3.14
    assert one('/r = true')["value"] is True
    assert one('/r = false')["value"] is False
    assert one('/r = null')["value"] is None
    assert one('/r = /ptr')["value"] == "/ptr"  # bare pointer = string literal
    assert one('/r = (1 + 2)')["value"] == {"$add": [1, 2]}


def test_read_variants():
    assert one('/r = $(/p)')["value"] == {"$ref": "/p"}
    assert one('/r = $(/p) raw')["value"] == {"$ref": "/p", "$raw": True}
    assert one('/r = $(/p ?? 9)')["value"] == {"$ref": "/p", "$default": 9}


def test_string_unescape():
    assert one(r'/r = "a\nb\tc\"d\\e\x"')["value"] == 'a\nb\tc"d\\e\\x'


def test_casts():
    assert one('/r = int("42")')["value"] == {"$cast": {"value": "42", "type": "int"}}
    assert one('/r = float("1.5")')["value"] == {"$cast": {"value": "1.5", "type": "float"}}
    assert one('/r = bool("1")')["value"] == {"$cast": {"value": "1", "type": "bool"}}
    assert one('/r = str(5)')["value"] == {"$cast": {"value": 5, "type": "str"}}


def test_str_funcs():
    assert one('/r = upper("a")')["value"] == {"$str_upper": "a"}
    assert one('/r = lower("A")')["value"] == {"$str_lower": "A"}
    assert one('/r = strip("  a  ")')["value"] == {"$str_strip": "  a  "}
    assert one('/r = strip("xax", "x")')["value"] == {"$str_strip": {"string": "xax", "chars": "x"}}
    assert one('/r = lstrip("xa", "x")')["value"] == {"$str_lstrip": {"string": "xa", "chars": "x"}}
    assert one('/r = rstrip("ax", "x")')["value"] == {"$str_rstrip": {"string": "ax", "chars": "x"}}
    assert one('/r = split("a,b", ",")')["value"] == {"$str_split": {"string": "a,b", "delimiter": ","}}
    assert one('/r = split("a,b,c", ",", maxsplit: 1)')["value"] == {
        "$str_split": {"string": "a,b,c", "delimiter": ",", "maxsplit": 1}}
    assert one('/r = join([1, 2], "-")')["value"] == {"$str_join": {"array": [1, 2], "separator": "-"}}
    assert one('/r = replace("aa", "a", "b")')["value"] == {
        "$str_replace": {"string": "aa", "old": "a", "new": "b"}}
    assert one('/r = replace("aa", "a", "b", count: 1)')["value"] == {
        "$str_replace": {"string": "aa", "old": "a", "new": "b", "count": 1}}
    assert one('/r = contains("ab", "b")')["value"] == {"$str_contains": {"string": "ab", "substring": "b"}}
    assert one('/r = startswith("ab", "a")')["value"] == {"$str_startswith": {"string": "ab", "prefix": "a"}}
    assert one('/r = endswith("ab", "b")')["value"] == {"$str_endswith": {"string": "ab", "suffix": "b"}}


def test_slice():
    assert one('/r = slice("hello")')["value"] == {"$slice": {"array": "hello"}}
    assert one('/r = slice("hello", 1)')["value"] == {"$slice": {"array": "hello", "start": 1}}
    assert one('/r = slice("hello", 1, 4)')["value"] == {
        "$slice": {"array": "hello", "start": 1, "end": 4}}


def test_slice_works_on_strings_and_lists():
    eng = build_default_engine()
    out = eng.apply('/s = slice("hello", 1, 4)\n/l = slice([1, 2, 3, 4, 5], null, null, 2)\n'
                    '/r = slice("abc", null, null, -1)', source={}, dest={})
    assert out == {"s": "ell", "l": [1, 3, 5], "r": "cba"}



def test_round():
    assert one('/r = round(3.7)')["value"] == {"$round": 3.7}
    assert one('/r = round(3.14159, 2)')["value"] == {"$round": {"value": 3.14159, "ndigits": 2}}
    assert one('/r = round(3.1, 2, mode: "ceil")')["value"] == {
        "$round": {"value": 3.1, "ndigits": 2, "mode": "ceil"}}


def test_regex():
    # the string comes first, as in replace / split / contains
    assert one('/r = regex_match("abc", "a")')["value"] == {
        "$regex_match": {"string": "abc", "pattern": "a"}}
    assert one('/r = regex_search("abc", "a", flags: 2)')["value"] == {
        "$regex_search": {"string": "abc", "pattern": "a", "flags": 2}}
    assert one('/r = regex_findall("aa", "a")')["value"] == {
        "$regex_findall": {"string": "aa", "pattern": "a"}}
    assert one('/r = regex_groups("a", "(a)")')["value"] == {
        "$regex_groups": {"string": "a", "pattern": "(a)"}}
    assert one('/r = regex_replace("aa", "a", "b")')["value"] == {
        "$regex_replace": {"string": "aa", "pattern": "a", "replacement": "b"}}
    assert one('/r = regex_replace("aa", "a", "b", count: 1, flags: 2)')["value"] == {
        "$regex_replace": {"string": "aa", "pattern": "a", "replacement": "b", "count": 1, "flags": 2}}
    out = build_default_engine().apply(
        r'/r = regex_replace("ann@host", "(\w+)@(\w+)", "\2 at \1")', source={}, dest={})
    assert out == {"r": "host at ann"}


def test_ref_and_raw_calls():
    assert one('/r = ref(/p)')["value"] == {"$ref": "/p"}
    assert one('/r = ref(/p, default: 9)')["value"] == {"$ref": "/p", "$default": 9}
    assert one('/r = raw($(/p))')["value"] == {"$raw": {"$ref": "/p"}}


def test_user_func_fallback():
    assert one('/r = myfunc(1, 2)')["value"] == {"$func": "myfunc", "args": [1, 2]}


def test_no_arg_call():
    assert one('/r = myfunc()')["value"] == {"$func": "myfunc", "args": []}
    assert one('thing()') == {"$func": "thing", "args": []}


def test_list_and_dict():
    assert one('/r = []')["value"] == []
    assert one('/r = {}')["value"] == {}
    assert one('/r = [1, "x", true]')["value"] == [1, "x", True]
    assert one('/r = {"k": 1, ident: 2}')["value"] == {"k": 1, "ident": 2}


def test_eval():
    assert one('/r = eval { /x = 1 }')["value"] == {
        "$eval": [{"op": "set", "path": "/x", "value": 1}]}
    assert one('/r = eval { /x = 1 } select /x')["value"] == {
        "$eval": [{"op": "set", "path": "/x", "value": 1}], "$select": "/x"}


# ───────────────────────── block styles & mixing ───────────────────────────

def test_brace_block():
    d = one('if $(/x) > 0 { /a = 1 } else { /a = 2 }')
    assert d["then"] == [{"op": "set", "path": "/a", "value": 1}]
    assert d["else"] == [{"op": "set", "path": "/a", "value": 2}]


def test_semicolon_separator():
    assert steps('/a = 1; /b = 2') == [
        {"op": "set", "path": "/a", "value": 1},
        {"op": "set", "path": "/b", "value": 2},
    ]


def test_blank_lines_and_comments():
    src = '\n# comment\n/a = 1\n\n# another\n/b = 2\n'
    assert steps(src) == [
        {"op": "set", "path": "/a", "value": 1},
        {"op": "set", "path": "/b", "value": 2},
    ]


def test_empty_program():
    assert steps('\n\n') == []


# ───────────────────────── engine round-trips ──────────────────────────────

def test_engine_text():
    eng = build_default_engine()
    r = eng.apply('/total = $(/price) * $(/qty) + 10', source={"price": 5, "qty": 3}, dest={})
    assert r == {"total": 25}


def test_engine_mixed_list():
    eng = build_default_engine()
    spec = ['/a = 1', {"op": "set", "path": "/b", "value": 2}, '/c = $(@:/a) + $(@:/b)']
    assert eng.apply(spec, source={}, dest={}) == {"a": 1, "b": 2, "c": 3}


def test_engine_block_and_func():
    eng = build_default_engine()
    prog = ('def greet(name) {\n    /msg = "Hi ${&:/name}"\n    return $(@:/msg)\n}\n'
            '/r = greet("Bob")')
    assert eng.apply(prog, source={}, dest={}) == {"r": "Hi Bob"}


def test_engine_exit():
    eng = build_default_engine()
    prog = ('/a = 1\n'
            'foreach x in [1, 2, 3, 4] { if $(&:/x) == 3 { /aborted = true; exit }; /seen[] = $(&:/x) }\n'
            '/after = true')
    assert eng.apply(prog, source={}, dest={}) == {"a": 1, "seen": [1, 2], "aborted": True}


def test_compile_mixed():
    eng = build_default_engine()
    spec = ['/a = 1', '/b = $(@:/a) + 1']
    compiled = eng.compile(spec)
    assert compiled is not None
    assert compiled.apply(source={}, dest={}) == {"a": 1, "b": 2}


async def test_async_text():
    aeng = build_default_async_engine()
    r = await aeng.apply_async('/x = $(/y) + 1', source={"y": 9}, dest={})
    assert r == {"x": 10}


def test_text_syntax_disabled():
    eng = build_default_engine(core=CorePlugin(text_syntax=False))
    with pytest.raises(ValueError):
        eng.apply('/a = 1', source={}, dest={})


def test_no_langforge_import_at_runtime():
    import sys
    # importing the text package must not pull in langforge
    import j_perm.text  # noqa: F401
    assert "langforge" not in sys.modules


# ---- 2.0: brace-only blocks, one-liners, multi-line literals, errors --------

def test_one_liner_with_semicolons():
    out = steps('/a = 1; if $(@:/a) == 1 { /b = 2; /c = 3 } else { /b = 0 }; /d = 4')
    assert [s.get("op") for s in out] == ["set", "if", "set"]
    assert out[1]["then"] == [{"op": "set", "path": "/b", "value": 2},
                              {"op": "set", "path": "/c", "value": 3}]


def test_multiline_dict_and_trailing_commas():
    d = one('/cfg = {\n  name: "x",\n  tags: [1, 2,],\n}')
    assert d["value"] == {"name": "x", "tags": [1, 2]}
    assert one('/e = {\n}')["value"] == {}
    assert one('/f = {a: 1}')["value"] == {"a": 1}
    assert one("/g = sort([1, 2], reverse: true,)")["value"] == one("/g = sort([1, 2], reverse: true)")["value"]


def test_crlf_line_endings():
    assert steps('/a = 1\r\n/b = 2\r\n') == [
        {"op": "set", "path": "/a", "value": 1},
        {"op": "set", "path": "/b", "value": 2}]


def test_parse_expr_and_cache_returns_copies():
    from j_perm.text import parse_expr
    v = parse_expr("$(/price) * 2")
    assert v == {"$mul": [{"$ref": "/price"}, 2]}
    v["$mul"].append(3)
    assert parse_expr("$(/price) * 2") == {"$mul": [{"$ref": "/price"}, 2]}
    assert parse_expr("\n  1 + 1\n") == {"$add": [1, 1]}


@pytest.mark.parametrize("src, fragment, line, col", [
    ("/a = ", "unexpected end of input; expected an expression", 1, 6),
    ("/a = 1 +* 2", "unexpected '*'; expected an expression", 1, 9),
    ("/a = 1\n/b = @", "unexpected character '@'", 2, 6),
    ("foreach x /items { }", "unexpected '/items'; expected 'in'", 1, 11),
    ("if $(/x):\n    /a = 1", "blocks use braces", 1, 9),
    ("if $(/x) { /a = 1", "unexpected end of input; expected an operator, ';', '}'", 1, 18),
    ("/a = 1 /b = 2", "unexpected '/b'; expected an operator, ';'", 1, 8),
    ("/a = 1 }", "unexpected '}'", 1, 8),
    ("/a =\n/b = 1", "unexpected end of line", 1, 5),
])
def test_syntax_errors_are_located(src, fragment, line, col):
    from j_perm.text import TextSyntaxError
    with pytest.raises(TextSyntaxError) as ei:
        parse_text(src)
    assert fragment in str(ei.value)
    assert (ei.value.lineno, ei.value.offset) == (line, col)
    assert isinstance(ei.value, SyntaxError)


# -- JSON steps inline -----------------------------------------------------

def test_json_step_inline():
    assert steps('{"op": "set", "path": "/y", "value": 1}') == [
        {"op": "set", "path": "/y", "value": 1}]


def test_json_step_mixed_with_text():
    src = '/x = 1\n{"/y": $(/a) + 1}; /z = $(@:/y)'
    assert steps(src)[1] == {"/y": {"$add": [{"$ref": "/a"}, 1]}}
    eng = build_default_engine()
    assert eng.apply(src, source={"a": 5}, dest={}) == {"x": 1, "y": 6, "z": 6}


def test_json_step_multiline_in_block():
    src = '''foreach i in /items {
        {
            "op": "set",
            "path": "/out/-",
            "value": {"$mul": [$(&:/i), 10]}
        }
    }'''
    eng = build_default_engine()
    assert eng.apply(src, source={"items": [3, 1]}, dest={}) == {"out": [30, 10]}


def test_json_step_shorthand_template():
    eng = build_default_engine()
    assert eng.apply('{"/z": "${/a}"}', source={"a": 5}, dest={}) == {"z": 5}


# -- statement separators --------------------------------------------------

@pytest.mark.parametrize("src, ret", [
    ('def g() { return f(1) }', {"$func": "f", "args": [1]}),
    ('def g() { return {"a": 1} }', {"a": 1}),
    ('def g() { return }', None),
])
def test_return_takes_the_following_expression(src, ret):
    assert one(src)["body"] == [{"$return": ret}]


def test_block_statements_need_no_separator():
    assert steps('if true { /a = 1 } /b = 2; exec { /c = 3 } {"/d": 4}') == [
        {"op": "if", "cond": True, "then": [{"op": "set", "path": "/a", "value": 1}]},
        {"op": "set", "path": "/b", "value": 2},
        {"op": "exec", "actions": [{"op": "set", "path": "/c", "value": 3}]},
        {"/d": 4},
    ]


def test_return_call_in_try():
    src = ('def to_int(v) { try { return int($(&:/v)) } except { return 0 } }\n'
           '/a = to_int("42"); /b = to_int("x")')
    assert build_default_engine().apply(src, source={}, dest={}) == {"a": 42, "b": 0}


# -- call validation -------------------------------------------------------

@pytest.mark.parametrize("src, fragment", [
    ("/r = f(by: 3)", "f(): function calls take positional arguments only (got by:)"),
    ('/x = upper("a", "b")', "upper() takes 1 positional argument(s), got 2"),
    ('/x = upper()', "upper() takes 1 positional argument(s), got 0"),
    ('/x = round(1, 2, 3)', "round() takes 1 to 2 positional argument(s), got 3"),
    ('/x = split("a", ",", foo: 1)', "split(): unknown option(s) foo (allowed: maxsplit)"),
    ('/x = len([1], by: 1)', "len(): unknown option(s) by (allowed: none)"),
])
def test_call_arguments_are_validated(src, fragment):
    from j_perm.text import TextSyntaxError
    with pytest.raises(TextSyntaxError) as ei:
        parse_text(src)
    assert fragment in str(ei.value) and ei.value.lineno == 1


def test_call_validation_in_expressions():
    from j_perm.text import TextSyntaxError, parse_expr
    with pytest.raises(TextSyntaxError, match="takes 1 positional"):
        parse_expr("upper()")
    assert parse_expr("concat()") == {"$concat": []}


def test_single_quote_is_located():
    from j_perm.text import TextSyntaxError
    with pytest.raises(TextSyntaxError) as ei:
        parse_text("/r = 'x'")
    assert "unexpected character \"'\"" in str(ei.value) and ei.value.offset == 6
