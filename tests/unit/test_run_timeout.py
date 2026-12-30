"""The time limit of a run: ``Limits(run={"timeout": …})`` / ``apply(timeout=…)``."""
import asyncio
import inspect
import time

import pytest

from j_perm import (
    ActionHandler, AsyncActionHandler, EngineBuilder, ExecutionContext, LimitTimeoutError, Limits, RunTimeoutError,
)

SLOW_REGEX = {"pattern": r"(a|aa)+$", "string": "a" * 60 + "!"}
#: one step that would take minutes
NESTED_MAP = {"/r": {"$map": {"in": {"$ref": "/l"}, "as": "a", "expr": {
    "$map": {"in": {"$ref": "/l"}, "as": "b", "expr": {"$add": [1, 1]}}}}}}
SRC = {"l": list(range(5000))}
#: upper bound for a run stopped after LIMIT seconds (slow CI included)
LIMIT, SOON = 0.1, 5.0


class Nap(ActionHandler):
    def execute(self, step, ctx):
        time.sleep(step["s"])
        return ctx.dest


def make(is_async=False, timeout=None):
    b = EngineBuilder(limits=Limits(run={"timeout": timeout, "max_operations": 10 ** 9},
                                    ops={"max_loop_iterations": 10 ** 9, "regex_timeout": 60.0}))
    b.add_op("nap", Nap())
    return b.build_async() if is_async else b.build()


@pytest.fixture(params=["sync", "async", "compiled", "compiled_async"])
def run(request):
    mode = request.param

    def go(spec, *, limit=None, source=None, **kw):
        engine = make("async" in mode, limit)
        kw = {"source": source or {}, "dest": {}, **kw}
        target = engine.compile(spec) if "compiled" in mode else engine
        args = () if "compiled" in mode else (spec,)
        if "async" in mode:
            return asyncio.run(target.apply_async(*args, **kw))
        return target.apply(*args, **kw)
    return go


@pytest.mark.parametrize("spec", [
    NESTED_MAP,
    {"op": "while", "cond": True, "do": [{"/n": 1}]},
    {"op": "while", "cond": True, "do": []},
    [{"$def": "f", "params": [], "body": [{"op": "while", "cond": True, "do": [{"/n": 1}]}]},
     {"/r": {"$func": "f"}}],
    *({"/r": {name: SLOW_REGEX}} for name in (
        "$regex_match", "$regex_search", "$regex_findall", "$regex_groups")),
    {"/r": {"$regex_replace": {**SLOW_REGEX, "replacement": ""}}},
])
@pytest.mark.parametrize("where", ["engine", "call"])
def test_stops_the_run(run, spec, where):
    began = time.monotonic()
    with pytest.raises(RunTimeoutError, match="time limit of 0.1s") as err:
        if where == "engine":
            run(spec, limit=LIMIT, source=SRC)
        else:
            run(spec, source=SRC, timeout=LIMIT)
    assert time.monotonic() - began < SOON
    assert err.value.timeout == LIMIT
    assert isinstance(err.value, LimitTimeoutError)


def test_no_limit_by_default():
    assert Limits().run.timeout is None
    assert Limits.strict().run.timeout is None
    engine = EngineBuilder().build()
    assert engine.timeout is None
    assert engine.time_left(engine.make_context(source={}, dest={})) is None


def test_enough_time(run):
    assert run([{"/a": 1}, {"/m": {"$regex_match": {"pattern": "a", "string": "a"}}}],
               limit=60, timeout=30) == {"a": 1, "m": True}


@pytest.mark.parametrize("engine_limit, call, expected", [
    (10, 1, 1), (1, 10, 1), (None, 5, 5), (5, None, 5),
])
def test_the_smaller_limit_counts(engine_limit, call, expected):
    engine = make(timeout=engine_limit)
    left = engine.time_left(engine.make_context(source={}, dest={}, timeout=call))
    assert expected - 1 < left <= expected


@pytest.mark.parametrize("bad", [0, -1, True, "1", float("nan")])
def test_bad_values(bad):
    with pytest.raises(ValueError, match="timeout must be a positive number"):
        make(timeout=bad)
    with pytest.raises(ValueError, match="timeout must be a positive number"):
        make().apply({"/a": 1}, source={}, dest={}, timeout=bad)


def test_the_regex_limit_still_applies():
    engine = EngineBuilder(limits=Limits(ops={"regex_timeout": 0.05})).build()
    with pytest.raises(LimitTimeoutError) as err:
        engine.apply({"/r": {"$regex_match": SLOW_REGEX}}, source={}, dest={}, timeout=60)
    assert not isinstance(err.value, RunTimeoutError)


def test_the_spec_cannot_handle_it(run):
    nap = {"op": "nap", "s": 0.15}
    ran = [{"op": "try", "do": [nap, {"/a": 1}], "except": [{"/caught": 1}],
            "finally": [{"op": "nap", "s": 60}]}, {"/b": 1}]
    began = time.monotonic()
    with pytest.raises(RunTimeoutError):
        run(ran, timeout=LIMIT)
    assert time.monotonic() - began < SOON     # ``finally`` got no more time


def test_the_last_step_took_too_long(run):
    with pytest.raises(RunTimeoutError):
        run({"op": "nap", "s": 0.15}, timeout=LIMIT)


def test_context_built_by_hand():
    engine = make(timeout=LIMIT)
    ctx = ExecutionContext(source=SRC, dest={}, engine=engine)
    with pytest.raises(RunTimeoutError):
        engine.run_script_in_context(NESTED_MAP, ctx)
    ctx = ExecutionContext(source=SRC, dest={}, engine=engine)
    with pytest.raises(RunTimeoutError):
        engine.process_value(NESTED_MAP["/r"], ctx)


def test_check_time_for_handlers():
    engine = make()
    ctx = engine.make_context(source={}, dest={}, timeout=0.01)
    engine.check_time(ctx)
    time.sleep(0.02)
    assert engine.time_left(ctx) == 0.0
    with pytest.raises(RunTimeoutError):
        engine.check_time(ctx)


# -- async: an await is interrupted -------------------------------------------

class Wait(AsyncActionHandler):
    def __init__(self, events, exc):
        self.events, self.exc = events, exc

    async def execute(self, step, ctx):
        if self.exc is not None:
            raise self.exc
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            self.events.append("cancelled")
            raise


def waiting_engine(events, timeout=None, exc=None):
    return (EngineBuilder(limits=Limits(run={"timeout": timeout}))
            .add_op("wait", Wait(events, exc)).build_async())


@pytest.mark.parametrize("spec, n", [
    ({"op": "wait"}, 1),
    ({"op": "foreach", "in_value": [1, 2, 3], "parallel": True, "do": [{"op": "wait"}]}, 3),
])
async def test_await_is_cancelled(spec, n):
    events = []
    began = time.monotonic()
    with pytest.raises(RunTimeoutError):
        await waiting_engine(events).apply_async(spec, source={}, dest={}, timeout=LIMIT)
    assert time.monotonic() - began < SOON
    assert events == ["cancelled"] * n


async def test_await_is_cancelled_in_own_context():
    for compiled in (False, True):
        events = []
        engine = waiting_engine(events, timeout=LIMIT)
        ctx = ExecutionContext(source={}, dest={}, engine=engine)
        with pytest.raises(RunTimeoutError):
            if compiled:
                await engine.run_compiled_in_context_async(engine.compile({"op": "wait"}), ctx)
            else:
                await engine.run_script_in_context_async({"op": "wait"}, ctx)
        assert events == ["cancelled"]


async def test_a_timeout_error_of_a_handler_is_its_own():
    engine = waiting_engine([], exc=asyncio.TimeoutError("db"))
    with pytest.raises(asyncio.TimeoutError, match="db"):
        await engine.apply_async({"op": "wait"}, source={}, dest={}, timeout=30)


async def test_cancelling_from_outside_still_works():
    events = []
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(
            waiting_engine(events).apply_async({"op": "wait"}, source={}, dest={}, timeout=30), LIMIT)
    assert events == ["cancelled"]


def test_every_entry_point_takes_it():
    engine = make()
    compiled = engine.compile({"/a": 1})
    for fn in (engine.apply, engine.apply_async, engine.apply_compiled, engine.apply_compiled_async,
               engine.make_context, compiled.apply, compiled.apply_async):
        assert inspect.signature(fn).parameters["timeout"].default is None
