"""Namespaces (``name:/path``) and sandboxes (``$sandbox`` / ``policy=``)."""
from __future__ import annotations

import pytest

from j_perm import EngineBuilder, ExecutionContext
from j_perm.errors import AccessDeniedError, FATAL_ERRORS, NamespaceError
from j_perm.namespaces import Namespace, NamespaceTable
from j_perm.sandbox import NameRestriction, PathRestriction, Restriction, _segments

SECRETS = {"secrets": {"key": "K", "db": {"password": "pw"}}}


def _engine(**kw):
    return EngineBuilder(**kw).add_namespace("secrets", "sec").build()


def _async_engine(**kw):
    return EngineBuilder(**kw).add_namespace("secrets", "sec").build_async()


@pytest.fixture
def eng():
    return _engine()


def run(eng, spec, source=None, **kw):
    kw.setdefault("namespaces", SECRETS)
    return eng.apply(spec, source=source or {}, dest={}, **kw)


DENY_SECRETS = {"read": {"deny": ["secrets:"]}}


def sandboxed(*steps, rules=None):
    return {"$sandbox": rules or DENY_SECRETS, "do": list(steps)}


# ─────────────────────────────────────────────────────────────────────────────
# Namespaces
# ─────────────────────────────────────────────────────────────────────────────

class TestNamespaces:
    def test_host_namespace_by_name_and_alias(self, eng):
        assert run(eng, {"/a": "${secrets:/key}", "/b": {"$ref": "sec:/db/password"}}) == \
            {"a": "K", "b": "pw"}

    def test_builtin_word_prefixes(self, eng):
        spec = [{"/x": 1},
                {"/d": "${dest:/x}", "/d2": {"$ref": "d:/x"}, "/s": "${source:/v}",
                 "/s2": "${src:/v}", "/s3": "${s:/v}", "/s4": "${_:/v}"},
                {"temp:/t": 5}, {"/t": "${t:/t}"}]
        assert run(eng, spec, {"v": 2}) == {"x": 1, "d": 1, "d2": 1, "s": 2, "s2": 2,
                                            "s3": 2, "s4": 2, "t": 5}

    def test_args_by_word(self, eng):
        spec = [{"$def": "f", "params": ["n"], "body": [{"$return": "${args:/n}"}]},
                {"/r": {"$func": "f", "args": [3]}}]
        assert run(eng, spec) == {"r": 3}

    def test_unknown_namespace_is_an_error(self, eng):
        with pytest.raises(NamespaceError, match="unknown namespace 'nope'"):
            run(eng, {"/x": "${nope:/a}"})
        with pytest.raises(NamespaceError):
            run(eng, {"/x": {"$ref": "nope:/a", "$default": 1}})

    def test_read_only_namespace(self, eng):
        with pytest.raises(NamespaceError, match="read-only"):
            run(eng, {"secrets:/key": "X"})
        with pytest.raises(NamespaceError, match="read-only"):
            run(eng, {"op": "delete", "path": "source:/a"}, {"a": 1})

    def test_writable_host_namespace_root_and_initial(self):
        eng = (EngineBuilder().add_namespace("out", writable=True)
               .add_namespace("cfg", initial=lambda: {"v": 1}).build())
        store = {}
        res = eng.apply([{"out:/a": 1}, {"/v": "${cfg:/v}"}], source={}, dest={},
                        namespaces={"out": store})
        assert store == {"a": 1} and res == {"v": 1}
        res = eng.apply([{"out:/": {"z": 2}}, {"/z": "${out:/z}"}], source={}, dest={})
        assert res == {"z": 2}

    def test_namespace_starts_empty_without_data(self, eng):
        assert run(eng, {"/x": {"$ref": "secrets:/k", "$default": 0}}, namespaces=None) == {"x": 0}

    def test_namespaces_argument_errors(self, eng):
        with pytest.raises(NamespaceError, match="gets its data from dest="):
            run(eng, {}, namespaces={"dest": {}})
        with pytest.raises(NamespaceError, match="gets its data from source="):
            run(eng, {}, namespaces={"src": {}})
        with pytest.raises(NamespaceError, match="unknown namespace 'other'"):
            run(eng, {}, namespaces={"other": {}})

    def test_builtin_temp_can_get_host_data(self, eng):
        assert run(eng, {"/x": "${temp:/a}"}, namespaces={"temp": {"a": 1}}) == {"x": 1}

    def test_alias_in_namespaces_argument(self, eng):
        assert run(eng, {"/x": "${secrets:/k}"}, namespaces={"sec": {"k": 1}}) == {"x": 1}

    def test_replace_temp_and_dest_roots(self, eng):
        assert run(eng, [{"temp:/": {"a": 1}}, {"dest:/": {"b": "${t:/a}"}}]) == {"b": 1}

    def test_script_namespace(self, eng):
        spec = [{"op": "namespace", "name": "cache", "value": {"a": 1}},
                {"cache:/b": 2}, {"/c": "${cache:/}"}]
        assert run(eng, spec) == {"c": {"a": 1, "b": 2}}

    def test_script_namespace_defaults_to_empty_and_can_be_read_only(self, eng):
        assert run(eng, [{"op": "namespace", "name": "c"}, {"/x": "${c:/}"}]) == {"x": {}}
        with pytest.raises(NamespaceError, match="read-only"):
            run(eng, [{"op": "namespace", "name": "c", "value": {}, "writable": False},
                      {"c:/x": 1}])

    @pytest.mark.parametrize("step, match", [
        ({"op": "namespace", "name": 1}, "'name' must be a string"),
        ({"op": "namespace", "name": "c", "writable": "yes"}, "'writable'"),
        ({"op": "namespace", "name": "dest"}, "already exists"),
        ({"op": "namespace", "name": "int"}, "clashes"),
        ({"op": "namespace", "name": "bad-name"}, "invalid namespace name"),
    ])
    def test_script_namespace_errors(self, eng, step, match):
        with pytest.raises(ValueError, match=match):
            run(eng, step)

    def test_namespace_name_clashes_at_build(self):
        with pytest.raises(NamespaceError, match="clashes"):
            EngineBuilder().add_namespace("int").build()
        with pytest.raises(NamespaceError, match="already taken"):
            EngineBuilder().add_namespace("data", "d").build()

    def test_table_api(self):
        table = NamespaceTable()
        assert [ns.name for ns in table.namespaces] == ["source", "dest", "args", "temp"]
        assert table.is_pointer("/x") and table.is_pointer("dest:/x")
        assert not table.is_pointer("nope:/x") and not table.is_pointer(3)
        ctx = ExecutionContext(source={}, dest={}, engine=_engine())
        with pytest.raises(TypeError, match="must be a string"):
            table.split(5, ctx)
        assert table.split("x", ctx, write=True)[1] == "/x"
        assert table.split("dest:", ctx)[1] == "/"

    def test_custom_namespace_object(self):
        ns = Namespace("env", read=lambda ctx: {"HOME": "/h"})
        assert ns.names == ("env",)
        table = NamespaceTable((*NamespaceTable().namespaces, ns))
        eng = _engine()
        eng.namespaces = table
        assert eng.apply({"/h": "${env:/HOME}"}, source={}, dest={}) == {"h": "/h"}

    def test_text_syntax(self, eng):
        spec = "namespace cache = {}; cache:/a = 1; /b = $(cache:/a); /c = $(sec:/key); /d = $(d:/b)"
        assert run(eng, spec) == {"b": 1, "c": "K", "d": 1}
        assert run(eng, "namespace c\n/x = $(c:/)") == {"x": {}}

    def test_foreach_over_namespace_pointer_in_text(self, eng):
        assert run(eng, "foreach x in d:/items { /o[] = $(&:/x) }") == {}
        src_spec = "/items = [1, 2]; foreach x in dest:/items { /o[] = $(args:/x) }"
        assert run(eng, src_spec) == {"items": [1, 2], "o": [1, 2]}


class TestNamespaceModel:
    """Built-ins and custom namespaces are the same kind of object."""

    def test_builtins_are_ordinary_registrations(self):
        eng = EngineBuilder().exclude("temp").build()
        with pytest.raises(NamespaceError, match="unknown namespace 'temp'"):
            eng.apply({"temp:/x": 1}, source={}, dest={})
        # re-register a built-in with other aliases
        from j_perm.namespaces import TEMP
        import dataclasses
        eng = EngineBuilder().add_namespace(dataclasses.replace(TEMP, aliases=("scratch",))).build()
        assert eng.apply([{"scratch:/x": 1}, {"/x": "${temp:/x}"}], source={}, dest={}) == {"x": 1}
        with pytest.raises(NamespaceError):
            eng.apply({"t:/x": 1}, source={}, dest={})

    def test_roles(self):
        eng = (EngineBuilder()
               .add_namespace("inp", copy_in=True)
               .add_namespace("out", writable=True)
               .namespace_roles(default_read="dest", input="inp", result="out", default_write="out")
               .build())
        res = eng.apply([{"dest:/a": 1}, {"/r": "${/a}"}, {"/i": "${inp:/v}"}],
                        source={"v": 2}, dest={"start": True})
        assert res == {"start": True, "r": 1, "i": 2}

    def test_role_errors(self):
        with pytest.raises(NamespaceError, match="role 'result': no namespace 'nope'"):
            EngineBuilder().namespace_roles(result="nope").build()
        with pytest.raises(NamespaceError, match="'default_write': 'source' is read-only"):
            EngineBuilder().namespace_roles(default_write="source").build()
        with pytest.raises(NamespaceError, match="unknown namespace role"):
            NamespaceTable(roles={"bogus": "dest"})

    def test_frame_scope_is_fresh_per_call(self):
        eng = EngineBuilder().add_namespace("loc", writable=True, scope="frame").build()
        spec = [{"loc:/x": "outer"},
                {"$def": "f", "params": [], "body": [
                    {"/seen": {"$ref": "loc:/x", "$default": "none"}},
                    {"loc:/x": "inner"}]},
                {"/r": {"$func": "f"}},
                {"/after": "${loc:/x}"}]
        res = eng.apply(spec, source={}, dest={})
        assert res["r"]["seen"] == "none" and res["after"] == "outer"

    def test_context_scope_follows_copies(self):
        eng = EngineBuilder().add_namespace("acc", writable=True, scope="context").build()
        assert eng.apply([{"acc:/n": 1}, {"/n": "${acc:/n}"}], source={}, dest={}) == {"n": 1}

    def test_run_scope_is_shared_with_calls(self):
        eng = EngineBuilder().add_namespace("acc", writable=True).build()
        spec = [{"$def": "f", "params": [], "body": [{"acc:/": {"hit": True}}]},
                {"/r": {"$func": "f"}}, {"/hit": "${acc:/hit}"}]
        assert eng.apply(spec, source={}, dest={})["hit"] is True

    def test_copy_in_and_prepare(self):
        data = {"a": 1}
        eng = (EngineBuilder().add_namespace("c", writable=True, copy_in=True)
               .add_namespace("r", writable=True).add_namespace("u", prepare=lambda d: d["x"])
               .build())
        eng.apply([{"c:/a": 2}, {"r:/a": 2}], source={}, dest={},
                  namespaces={"c": data, "r": (shared := {"a": 1})})
        assert data == {"a": 1} and shared == {"a": 2}
        assert eng.apply({"/v": "${u:/}"}, source={}, dest={}, namespaces={"u": {"x": 5}}) == {"v": 5}

    def test_hooks(self):
        store = {"HOME": "/h"}
        written = {}
        eng = (EngineBuilder()
               .add_namespace("env", read=lambda ctx: store)
               .add_namespace("sink", writable=True, read=lambda ctx: written,
                              replace=lambda ctx, v: written.update(v))
               .build())
        res = eng.apply([{"/h": "${env:/HOME}"}, {"sink:/a": 1}, {"sink:/": {"b": 2}}],
                        source={}, dest={})
        assert res == {"h": "/h"} and written == {"a": 1, "b": 2}

    @pytest.mark.parametrize("call, exc, match", [
        (lambda b: b.add_namespace("x", scope="forever"), NamespaceError, "scope must be"),
        (lambda b: b.add_namespace("x", copy_in=True, prepare=list), ValueError, "not both"),
        (lambda b: b.add_namespace(Namespace("x"), writable=True), TypeError, "no other"),
    ])
    def test_add_namespace_errors(self, call, exc, match):
        with pytest.raises(exc, match=match):
            call(EngineBuilder())

    def test_context_accessors_and_copy(self):
        eng = _engine()
        ctx = ExecutionContext(source={"s": 1}, dest={"d": 1}, engine=eng,
                               temp={"t": 1}, temp_read_only={"a": 1})
        assert (ctx.source, ctx.dest, ctx.temp, ctx.temp_read_only) == \
            ({"s": 1}, {"d": 1}, {"t": 1}, {"a": 1})
        ctx.source, ctx.temp, ctx.temp_read_only = {"s": 2}, {"t": 2}, {"a": 2}
        assert ctx.frame["source"] == {"s": 2} and ctx.frame["args"] == {"a": 2}
        deep = ctx.copy(deepcopy_source=True, deepcopy_temp=True, deepcopy_metadata=True)
        assert deep.source == ctx.source and deep.source is not ctx.source
        assert deep.shared is ctx.shared and deep.frame is not ctx.frame
        assert "frame=" in repr(ctx)
        bare = ExecutionContext(source=1, dest=2).copy(new_call=True)
        assert bare.source == 1

    def test_value_evaluation_does_not_borrow_dest(self):
        """Constructs see the real document in ctx.dest and build ctx.value."""
        seen = []

        def probe(node, ctx):
            seen.append(dict(ctx.dest))
            return node["$probe"]

        eng = EngineBuilder().add_construct("$probe", probe).build()
        res = eng.apply([{"/a": 1}, {"/b": {"$probe": 2}}], source={}, dest={})
        assert res == {"a": 1, "b": 2} and seen == [{"a": 1}]

    def test_eval_has_its_own_dest(self, eng):
        spec = [{"/a": 1}, {"/r": {"$eval": [{"/x": "${dest:/a}"}], "$default": 0}},
                {"/s": {"$eval": [{"/y": 5}, {"/z": "${@:/y}"}], "$select": "/z"}}]
        res = run(eng, spec)
        assert res["r"] == {"x": None} and res["s"] == 5

    def test_pipeline_builds_validation(self):
        from j_perm import Pipeline
        with pytest.raises(ValueError, match="must be"):
            Pipeline(builds="other")

    def test_result_of(self, eng):
        ctx = eng.make_context(source={}, dest={"a": 1})
        out = eng.result_of(ctx)
        assert out == {"a": 1} and out is not ctx.dest


# ─────────────────────────────────────────────────────────────────────────────
# Sandboxes
# ─────────────────────────────────────────────────────────────────────────────

class TestReadWrite:
    def test_deny_namespace(self, eng):
        with pytest.raises(AccessDeniedError, match=r"read secrets:/key"):
            run(eng, sandboxed({"/x": "${secrets:/key}"}))

    def test_allowed_outside_the_sandbox(self, eng):
        assert run(eng, [sandboxed({"/a": 1}), {"/x": "${secrets:/key}"}]) == {"a": 1, "x": "K"}

    def test_data_cannot_reach_denied_namespace(self, eng):
        """Re-processing of data still happens inside the sandbox."""
        with pytest.raises(AccessDeniedError):
            run(eng, sandboxed({"/u": {"$ref": "/user"}}), {"user": "${secrets:/key}"})

    def test_denial_is_not_a_missing_value(self, eng):
        for spec in ({"/x": "${secrets:/key}"},
                     {"/x": {"$ref": "secrets:/key", "$default": 0}},
                     {"op": "copy", "from": "secrets:/key", "path": "/x", "ignore_missing": True}):
            with pytest.raises(AccessDeniedError):
                run(eng, sandboxed(spec))

    def test_deny_path_covers_children_and_parents(self, eng):
        rules = {"read": {"deny": ["/a/b"]}}
        src = {"a": {"b": 1, "c": 2}}
        assert run(eng, sandboxed({"/x": "${/a/c}"}, rules=rules), src) == {"x": 2}
        for p in ("/a/b/z", "/a", "/", "/a/c/../b", "/a/b[0:1]"):
            with pytest.raises(AccessDeniedError):
                run(eng, sandboxed({"/x": "${%s}" % p}, rules=rules), src)

    def test_allow_list(self, eng):
        rules = {"read": {"allow": ["/public", "dest:/"]}}
        src = {"public": {"a": 1}, "private": 2}
        assert run(eng, sandboxed({"/x": "${/public/a}"}, {"/y": "${dest:/x}"}, rules=rules),
                   src) == {"x": 1, "y": 1}
        with pytest.raises(AccessDeniedError):
            run(eng, sandboxed({"/x": "${/private}"}, rules=rules), src)

    def test_write_rules(self, eng):
        rules = {"write": {"allow": ["/out"]}}
        assert run(eng, sandboxed({"/out/x": 1}, rules=rules)) == {"out": {"x": 1}}
        with pytest.raises(AccessDeniedError, match="write dest:/y"):
            run(eng, sandboxed({"/y": 1}, rules=rules))
        with pytest.raises(AccessDeniedError):
            run(eng, sandboxed({"op": "delete", "path": "/y"}, rules=rules))

    def test_in_place_updates_need_write_access(self, eng):
        rules = {"write": {"deny": ["/a"]}}
        for spec in ({"op": "update", "path": "/a", "value": {"x": 1}},
                     {"op": "distinct", "path": "/a"},
                     {"/a[]": 1}):
            with pytest.raises(AccessDeniedError):
                eng.apply(sandboxed(spec, rules=rules), source={}, dest={"a": []})

    def test_in_place_updates_need_read_access(self, eng):
        rules = {"read": {"deny": ["dest:/a"]}}
        for spec in ({"op": "update", "path": "/a", "value": {"x": 1}, "create": True},
                     {"/a[]": 1}):
            with pytest.raises(AccessDeniedError):
                eng.apply(sandboxed(spec, rules=rules), source={}, dest={"a": {}})

    def test_bare_namespace_entry_and_unknown_namespace_entry(self, eng):
        assert run(eng, sandboxed({"/x": 1}, rules={"read": {"deny": ["nope:", "secrets:/"]}})) \
            == {"x": 1}


@pytest.mark.parametrize("step", [
    {"op": "copy", "from": "secrets:/key", "path": "/a", "default": 0},
    {"op": "foreach", "in": "secrets:/key", "as": "i", "default": [], "do": []},
    {"op": "while", "path": "secrets:/key", "equals": 1, "do": []},
    {"op": "if", "path": "secrets:/key", "then": [{"/a": 1}]},
    {"op": "exec", "from": "secrets:/key", "default": []},
    {"op": "update", "from": "secrets:/key", "path": "/a", "default": {}},
    {"op": "assert", "path": "secrets:/key", "return": True},
    {"op": "deserialize", "from": "secrets:/key", "path": "/a", "default": 0},
    {"op": "serialize", "from": "secrets:/key", "path": "/a", "default": 0},
    {"op": "encode", "from": "secrets:/key", "path": "/a", "default": 0},
    {"op": "decode", "from": "secrets:/key", "path": "/a", "default": 0},
    {"op": "hash", "from": "secrets:/key", "path": "/a", "default": 0},
])
class TestDefaultsNeverHideDenial:
    def test_sync(self, step):
        with pytest.raises(AccessDeniedError):
            run(_engine(), sandboxed(step))

    async def test_async(self, step):
        with pytest.raises(AccessDeniedError):
            await _async_engine().apply_async(sandboxed(step), source={}, dest={},
                                              namespaces=SECRETS)


class TestKinds:
    def test_ops_group(self, eng):
        rules = {"ops": {"deny": ["loops"]}}
        with pytest.raises(AccessDeniedError, match="ops 'foreach'"):
            run(eng, sandboxed({"op": "foreach", "in": "/a", "as": "x", "do": []}, rules=rules),
                {"a": [1]})
        assert run(eng, sandboxed({"/x": 1}, rules=rules)) == {"x": 1}

    def test_ops_allow_list(self, eng):
        rules = {"ops": {"allow": ["set"]}}
        assert run(eng, sandboxed({"/x": 1}, rules=rules)) == {"x": 1}
        with pytest.raises(AccessDeniedError):
            run(eng, sandboxed({"op": "copy", "from": "/a", "path": "/b"}, rules=rules))

    def test_constructs_patterns_and_groups(self, eng):
        for rules in ({"constructs": {"deny": ["regex"]}},
                      {"constructs": {"deny": "$regex_*"}}):
            with pytest.raises(AccessDeniedError, match="constructs '\\$regex_match'"):
                run(eng, sandboxed({"/x": {"$regex_match": ["a", "a"]}}, rules=rules))

    def test_deny_expand(self, eng):
        with pytest.raises(AccessDeniedError):
            run(eng, sandboxed({"/x": {"$expand": "${/a}"}},
                               rules={"constructs": {"deny": ["eval"]}}))

    def test_functions(self, eng):
        spec = [{"$def": "f", "params": [], "body": [{"$return": 1}]},
                sandboxed({"/x": {"$func": "f"}}, rules={"functions": {"deny": ["f"]}})]
        with pytest.raises(AccessDeniedError, match="functions 'f'"):
            run(eng, spec)

    def test_functions_run_with_the_callers_sandbox(self, eng):
        define = {"$def": "f", "params": [], "body": [{"$return": "${secrets:/key}"}]}
        assert run(eng, [define, {"/x": {"$func": "f"}}]) == {"x": "K"}
        with pytest.raises(AccessDeniedError):
            run(eng, [define, sandboxed({"/x": {"$func": "f"}})])
        # defined inside, called outside: no sandbox
        inside = sandboxed({"$def": "g", "params": [], "body": [{"$return": "${secrets:/key}"}]})
        assert run(eng, [inside, {"/x": {"$func": "g"}}]) == {"x": "K"}

    def test_namespace_declaration_kind(self, eng):
        with pytest.raises(AccessDeniedError, match="namespaces 'c'"):
            run(eng, sandboxed({"op": "namespace", "name": "c"},
                               rules={"namespaces": {"deny": ["*"]}}))

    def test_template_prefix_kind(self):
        eng = (EngineBuilder().add_template_prefix("?", lambda body, ctx: body.upper()).build())
        assert eng.apply({"/x": "${? ab}"}, source={}, dest={}) == {"x": "AB"}
        with pytest.raises(AccessDeniedError, match="templates '\\?'"):
            eng.apply(sandboxed({"/x": "${? ab}"}, rules={"templates": {"deny": ["?"]}}),
                      source={}, dest={})

    def test_nested_sandboxes_only_narrow(self, eng):
        inner = sandboxed({"/x": "${/a}"}, rules={"read": {"allow": ["/"]}})
        with pytest.raises(AccessDeniedError):
            run(eng, sandboxed(inner, rules={"read": {"deny": ["/a"]}}), {"a": 1})

    def test_rules_may_be_computed(self, eng):
        spec = {"$sandbox": {"$ref": "/rules"}, "do": [{"/x": "${secrets:/key}"}]}
        with pytest.raises(AccessDeniedError):
            run(eng, spec, {"rules": DENY_SECRETS})

    def test_empty_body(self, eng):
        assert run(eng, {"$sandbox": DENY_SECRETS}) == {}

    def test_restored_after_error(self, eng):
        spec = [{"op": "try", "do": [sandboxed({"/x": "${secrets:/key}"})],
                 "except": [{"/caught": True}]},
                {"/y": "${secrets:/key}"}]
        assert run(eng, spec) == {"caught": True, "y": "K"}

    @pytest.mark.parametrize("rules, match", [
        ([], "must be a mapping"),
        ({"bogus": {"deny": []}}, "unknown sandbox restriction 'bogus'"),
        ({"read": ["x"]}, "must be"),
        ({"read": {"deny": [1]}}, "list of strings"),
        ({"read": {"maybe": []}}, "must be"),
    ])
    def test_bad_rules(self, eng, rules, match):
        with pytest.raises(ValueError, match=match):
            run(eng, sandboxed(rules=rules) | {"$sandbox": rules})


class TestValueForm:
    def test_construct(self, eng):
        spec = {"/x": {"$sandbox": {"read": {"deny": ["/b"]}}, "value": "${/a}"}}
        assert run(eng, spec, {"a": 1, "b": 2}) == {"x": 1}
        with pytest.raises(AccessDeniedError):
            run(eng, {"/x": {"$sandbox": DENY_SECRETS, "value": "${secrets:/key}"}})

    def test_result_is_final(self, eng):
        """The outer expand loop must not evaluate what the sandbox returned."""
        spec = {"/s": {"$sandbox": DENY_SECRETS, "value": "${/u}"}}
        assert run(eng, spec, {"u": "$${secrets:/key}"}) == {"s": "${secrets:/key}"}

    def test_literal_engine(self):
        eng = _engine(data="literal")
        assert run(eng, {"/s": {"$sandbox": DENY_SECRETS, "value": {"$ref": "/u"}}},
                   {"u": "${x}"}) == {"s": "${x}"}

    def test_text_forms(self, eng):
        assert run(eng, '/x = sandbox(read: deny("/b"), $(/a))', {"a": 1}) == {"x": 1}
        with pytest.raises(AccessDeniedError):
            run(eng, 'sandbox(read: deny("secrets:/"), ops: allow("set")) { /x = $(sec:/key) }')
        with pytest.raises(AccessDeniedError):
            run(eng, 'sandbox($(/rules)) { /x = $(sec:/key) }', {"rules": DENY_SECRETS})
        with pytest.raises(AccessDeniedError):
            run(eng, 'sandbox(read: {"deny": ["secrets:"]}) { /x = $(sec:/key) }')

    @pytest.mark.parametrize("text, match", [
        ("/x = sandbox()", "missing the value"),
        ('/x = sandbox($(/r), read: deny("/a"), 1)', "not both"),
        ("sandbox(1, 2) { }", "too many"),
    ])
    def test_text_errors(self, eng, text, match):
        with pytest.raises(Exception, match=match):
            run(eng, text)

    def test_text_named_argument_after_a_space(self, eng):
        """``name:/x`` is a pointer; ``name: /x`` a named argument."""
        from j_perm.text import parse_text
        assert parse_text("/x = sandbox(read: allow(\"/a\"), /a)")[0]["value"]["value"] == "/a"


class TestHostPolicy:
    def test_policy_applies_to_the_whole_run(self, eng):
        with pytest.raises(AccessDeniedError):
            run(eng, {"/x": "${secrets:/key}"}, policy=DENY_SECRETS)
        assert run(eng, {"/x": "${/a}"}, {"a": 1}, policy=DENY_SECRETS) == {"x": 1}

    def test_script_cannot_lift_it(self, eng):
        with pytest.raises(AccessDeniedError):
            run(eng, sandboxed({"/x": "${secrets:/key}"}, rules={"read": {"allow": ["secrets:"]}}),
                policy=DENY_SECRETS)

    def test_compiled_and_async(self, eng):
        compiled = eng.compile(sandboxed({"/x": "${secrets:/key}"}))
        with pytest.raises(AccessDeniedError):
            compiled.apply(source={}, dest={}, namespaces=SECRETS)
        ok = eng.compile({"/x": "${/a}"})
        assert ok.apply(source={"a": 1}, dest={}, policy=DENY_SECRETS) == {"x": 1}

    async def test_async_apply(self):
        eng = _async_engine()
        with pytest.raises(AccessDeniedError):
            await eng.apply_async({"/x": "${secrets:/key}"}, source={}, dest={},
                                  namespaces=SECRETS, policy=DENY_SECRETS)
        compiled = eng.compile(sandboxed({"/x": "${secrets:/key}"}))
        with pytest.raises(AccessDeniedError):
            await compiled.apply_async(source={}, dest={}, namespaces=SECRETS)
        assert await eng.apply_async({"/x": {"$sandbox": {"ops": {"deny": []}}, "value": 1}},
                                     source={}, dest={}) == {"x": 1}

    async def test_async_parallel_foreach_keeps_sandbox_per_branch(self):
        eng = _async_engine()
        spec = {"op": "foreach", "in": "/items", "as": "i", "parallel": True,
                "do": [sandboxed({"/n[]": "${&:/i}"})]}
        assert await eng.apply_async(spec, source={"items": [1, 2, 3]}, dest={},
                                     namespaces=SECRETS) == {"n": [1, 2, 3]}

    async def test_async_ref_default_does_not_hide_denial(self):
        with pytest.raises(AccessDeniedError):
            await _async_engine().apply_async(
                {"/x": {"$ref": "secrets:/key", "$default": 0}}, source={}, dest={},
                namespaces=SECRETS, policy=DENY_SECRETS)

    async def test_async_sandbox_steps(self):
        eng = _async_engine()
        with pytest.raises(AccessDeniedError):
            await eng.apply_async(sandboxed({"/x": "${secrets:/key}"}), source={}, dest={},
                                  namespaces=SECRETS)
        assert await eng.apply_async({"$sandbox": DENY_SECRETS}, source={}, dest={}) == {}
        compiled = eng.compile([sandboxed({"/x": 1})])
        assert await compiled.apply_async(source={}, dest={}) == {"x": 1}
        with pytest.raises(AccessDeniedError):
            await eng.apply_async({"op": "namespace", "name": "c"}, source={}, dest={},
                                  policy={"namespaces": {"deny": ["c"]}})
        with pytest.raises(ValueError, match="must be a string"):
            await eng.apply_async({"op": "namespace", "name": 1}, source={}, dest={})


# ─────────────────────────────────────────────────────────────────────────────
# Extensibility
# ─────────────────────────────────────────────────────────────────────────────

class TestCustomRestrictions:
    def test_plugin_kind_reported_by_a_construct(self):
        class TagRestriction(Restriction):
            kind = "tags"

            def compile(self, rule, engine, ctx):
                banned = set(rule["deny"])
                return lambda tag: tag not in banned

        def tagged(node, ctx):
            ctx.engine.guard(ctx, "tags", node["$tag"])
            return node["$tag"]

        eng = EngineBuilder().add_restriction(TagRestriction()).add_construct("$tag", tagged).build()
        assert eng.apply({"/x": {"$tag": "a"}}, source={}, dest={}) == {"x": "a"}
        with pytest.raises(AccessDeniedError, match="tags 'b'"):
            eng.apply({"/x": {"$tag": "b"}}, source={}, dest={}, policy={"tags": {"deny": ["b"]}})

    def test_groups_for_plugin_ops(self):
        eng = (EngineBuilder().add_restriction_group("ops", "loops", "my_loop")
               .add_restriction_group("ops", "mine", ["my_*"]).build())
        assert "my_loop" in eng.restrictions["ops"].groups["loops"]
        assert eng.restrictions["ops"].groups["mine"] == frozenset({"my_*"})

    def test_has_restriction_and_visible_namespaces(self):
        b = EngineBuilder()
        assert b.has_restriction("ops") and not EngineBuilder(core=False).has_restriction("ops")
        eng = _engine()
        ctx = ExecutionContext(source={}, dest={}, engine=eng)
        eng.namespaces.declare(ctx, "c", {})
        assert eng.namespaces.visible(ctx) == ("source", "dest", "args", "temp", "secrets", "c")

    def test_bad_registrations(self):
        with pytest.raises(TypeError, match="not a restriction"):
            EngineBuilder().add_restriction(object())
        with pytest.raises(ValueError, match="no name-based restriction 'read'"):
            EngineBuilder().add_restriction_group("read", "g", ["x"]).build()
        with pytest.raises(ValueError, match="no name-based restriction 'nope'"):
            EngineBuilder().add_restriction_group("nope", "g", ["x"]).build()

    def test_restriction_describe_default(self):
        class R(Restriction):
            kind = "r"

            def compile(self, rule, engine, ctx):  # pragma: no cover - not called
                return lambda s: True
        assert R().describe("x") == "'x'"

    def test_name_restriction_ignores_non_strings(self):
        permits = NameRestriction("k").compile({"allow": ["*"]}, None, None)
        assert permits("a") and not permits(1)

    def test_path_restriction_describe(self):
        ns = NamespaceTable().default_read
        assert PathRestriction("read").describe((ns, "/a")) == "source:/a"

    def test_segments(self):
        assert _segments("/") == ()
        assert _segments("/a/../../b") == ("b",)
        assert _segments("/[1:2]") == ()
        assert _segments("/a/b[0]") == ("a", "b")


def test_fatal_errors_tuple():
    assert AccessDeniedError in FATAL_ERRORS and NamespaceError in FATAL_ERRORS
    err = AccessDeniedError("read", "x")
    assert isinstance(err, PermissionError) and err.kind == "read" and err.subject == "x"


def test_no_policy_no_cost(eng):
    """guard() without an active sandbox is a no-op."""
    ctx = ExecutionContext(source={}, dest={}, engine=eng)
    eng.guard(ctx, "anything", object())
    eng.guard_path(ctx, "read", None, "/")
