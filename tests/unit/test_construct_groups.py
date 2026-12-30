"""Construct groups: selecting built-ins and sandbox groups from one table."""
import pytest

from j_perm.errors import UnknownConstructError
from j_perm import CONSTRUCT_GROUPS, EngineBuilder, Limits, select_constructs
from j_perm import CorePlugin
from j_perm.core_plugin import _builtin_construct_keys
from j_perm.errors import AccessDeniedError, LimitValueError


def test_every_builtin_is_in_a_group():
    covered = select_constructs(CONSTRUCT_GROUPS, _builtin_construct_keys())
    assert covered == list(_builtin_construct_keys())


def test_select_mixes_groups_names_and_patterns():
    keys = select_constructs(["logic", "$len", "$str_up*"], _builtin_construct_keys())
    assert "$coalesce" in keys and "$len" in keys and "$str_upper" in keys
    assert "$str_split" not in keys and "$add" not in keys


def test_select_rejects_typos():
    with pytest.raises(ValueError, match="matches no built-in"):
        select_constructs(["strngs"], _builtin_construct_keys())


def test_builder_with_selected_constructs():
    eng = EngineBuilder(core=CorePlugin(constructs=["refs", "logic"])).build()
    assert eng.apply({"/r": {"$coalesce": [None, 2]}}, source={}, dest={}) == {"r": 2}
    with pytest.raises(UnknownConstructError, match=r"\$len"):      # not installed
        eng.apply({"/r": {"$len": [1]}}, source={}, dest={})


async def test_selected_constructs_are_async_and_use_builder_limits():
    eng = EngineBuilder(limits=Limits(ops={'pow_max_result': 10}), core=CorePlugin(constructs=["math"])).build_async()
    assert await eng.apply_async({"/r": {"$add": [1, 2]}}, source={}, dest={}) == {"r": 3}
    with pytest.raises(LimitValueError, match="limit of 10"):
        await eng.apply_async({"/r": {"$pow": [10, 3]}}, source={}, dest={})


def test_mapping_installs_exact_handlers():
    eng = EngineBuilder(core=CorePlugin(constructs={"$twice": lambda node, ctx: node["$twice"] * 2})).build()
    assert eng.apply({"/r": {"$twice": 4}}, source={}, dest={}) == {"r": 8}


def test_groups_are_sandbox_groups():
    eng = EngineBuilder().build()
    with pytest.raises(AccessDeniedError):
        eng.apply({"/r": {"$str_upper": "a"}}, source={}, dest={},
                  policy={"constructs": {"deny": ["strings"]}})
