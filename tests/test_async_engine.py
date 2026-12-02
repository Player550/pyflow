import asyncio
import functools
import threading

import pytest

from pyflow import (
    Task, Workflow, WorkflowValidationError, TaskExecutionError, TaskStatus,
    async_run, format_report,
)


def build(*tasks):
    workflow = Workflow()
    for task in tasks:
        workflow.add_task(task)
    return workflow


def test_empty():
    result = asyncio.run(async_run(Workflow()))
    assert result.succeeded and result.outputs == result.task_states == {}


@pytest.mark.parametrize("limit", [0, -1, 1.5, True])
def test_invalid_limit(limit):
    with pytest.raises(ValueError):
        asyncio.run(async_run(Workflow(), max_concurrency=limit))


@pytest.mark.parametrize("kwargs", [
    {"retries": -1}, {"retries": 1.5}, {"retries": True},
    {"timeout": 0}, {"timeout": -1}, {"timeout": float("inf")},
    {"timeout": float("nan")}, {"timeout": True},
])
def test_invalid_task_options(kwargs):
    with pytest.raises(WorkflowValidationError):
        Task("a", lambda i, p: None, **kwargs)


@pytest.mark.parametrize("kwargs", [
    {"base_delay": -1}, {"base_delay": float("nan")}, {"retry_policy": "unknown"},
])
def test_invalid_retry_options(kwargs):
    with pytest.raises(ValueError):
        asyncio.run(async_run(Workflow(), **kwargs))


def test_concurrency_limit():
    async def scenario():
        active = maximum = 0
        full = asyncio.Event()
        release = asyncio.Event()

        async def task(inputs, params):
            nonlocal active, maximum
            active += 1
            maximum = max(active, maximum)
            if active == 3:
                full.set()
            await release.wait()
            active -= 1
            return params["value"]

        workflow = build(*(Task(str(i), task, params={"value": i}) for i in range(7)))
        execution = asyncio.create_task(async_run(workflow, max_concurrency=3))
        await asyncio.wait_for(full.wait(), 2)
        assert active == maximum == 3
        release.set()
        result = await asyncio.wait_for(execution, 2)
        assert maximum == 3 and active == 0
        assert result.outputs == {str(i): i for i in range(7)}
    asyncio.run(scenario())


def test_layer_barrier_and_direct_inputs():
    async def scenario():
        slow_started, release = asyncio.Event(), asyncio.Event()
        child_started = False

        async def slow(inputs, params):
            slow_started.set()
            await release.wait()
            return 99

        async def child(inputs, params):
            nonlocal child_started
            child_started = True
            assert inputs == {"a_source": 5}
            return inputs["a_source"] * params["factor"]

        workflow = build(Task("a_source", lambda i, p: 5), Task("z_slow", slow),
                         Task("child", child, frozenset({"a_source"}), {"factor": 2}))
        execution = asyncio.create_task(async_run(workflow))
        await asyncio.wait_for(slow_started.wait(), 2)
        assert not child_started
        release.set()
        result = await execution
        assert result.outputs["child"] == 10
    asyncio.run(scenario())


def test_sync_function_runs_outside_event_loop():
    async def scenario():
        release = threading.Event()
        started = asyncio.Event()
        loop = asyncio.get_running_loop()

        def sync(inputs, params):
            loop.call_soon_threadsafe(started.set)
            assert release.wait(2), "Event loop został zablokowany"
            return threading.get_ident()

        execution = asyncio.create_task(async_run(build(Task("sync", sync))))
        try:
            await asyncio.wait_for(started.wait(), 1)
        finally:
            release.set()
        result = await execution
        assert result.outputs["sync"] != threading.get_ident()
    asyncio.run(scenario())


def test_async_callable_partial_and_decorated_function():
    async def original(inputs, params):
        await asyncio.sleep(0)
        return params["value"]

    @functools.wraps(original)
    def decorated(*args, **kwargs):
        return original(*args, **kwargs)

    class AsyncCallable:
        async def __call__(self, inputs, params):
            return await original(inputs, params)

    tasks = [Task(name, function, params={"value": index}) for index, (name, function)
             in enumerate([("decorated", decorated), ("object", AsyncCallable()),
                           ("partial", functools.partial(original))])]
    result = asyncio.run(async_run(build(*tasks)))
    assert result.outputs == {"decorated": 0, "object": 1, "partial": 2}


@pytest.mark.parametrize("policy,expected", [("exponential", [0.25, 0.5]), ("fixed", [0.25, 0.25])])
def test_retry_success_and_backoff(policy, expected):
    calls = 0
    delays = []

    async def sleep(delay):
        delays.append(delay)

    async def flaky(inputs, params):
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ValueError("Spróbuj ponownie")
        return 17

    result = asyncio.run(async_run(build(Task("a", flaky, retries=2)),
                                   base_delay=0.25, retry_policy=policy, sleep=sleep))
    state = result.task_states["a"]
    assert result.outputs == {"a": 17}
    assert state.attempts == calls == 3 and len(state.attempt_errors) == 2
    assert state.error is None and state.status == TaskStatus.SUCCEEDED
    assert delays == expected
    assert "| 3 |" in format_report(result)


def test_exhaustion_and_skipped_dependents():
    original = ValueError("Awaria")

    def fail(inputs, params):
        raise original

    workflow = build(Task("a", fail, retries=2),
                     Task("child", lambda i, p: pytest.fail("Nie uruchamiać"), frozenset({"a"})),
                     Task("free", lambda i, p: 9))
    with pytest.raises(TaskExecutionError) as caught:
        asyncio.run(async_run(workflow, base_delay=0))
    error, result = caught.value, caught.value.result
    assert error.__cause__ is error.original_error is original
    assert result.task_states["a"].attempts == 3
    assert result.task_states["a"].attempt_errors == [original] * 3
    assert result.task_states["child"].status == TaskStatus.SKIPPED
    assert result.task_states["child"].attempts == 0
    assert result.outputs == {"free": 9} and not result.succeeded


def test_timeout_per_attempt():
    calls = cancelled = 0

    async def blocked(inputs, params):
        nonlocal calls, cancelled
        calls += 1
        try:
            await asyncio.Event().wait()
        finally:
            cancelled += 1

    with pytest.raises(TaskExecutionError) as caught:
        asyncio.run(async_run(build(Task("blocked", blocked, retries=1, timeout=0.01)),
                              base_delay=0))
    state = caught.value.result.task_states["blocked"]
    assert calls == cancelled == state.attempts == 2
    assert all(isinstance(error, TimeoutError) for error in state.attempt_errors)
    assert isinstance(caught.value.__cause__, TimeoutError)


def test_timeout_then_retry_success():
    calls = 0

    async def flaky(inputs, params):
        nonlocal calls
        calls += 1
        if calls == 1:
            await asyncio.Event().wait()
        return "ok"

    result = asyncio.run(async_run(build(Task("a", flaky, retries=1, timeout=0.01)), base_delay=0))
    assert result.outputs == {"a": "ok"} and result.task_states["a"].attempts == 2


def test_cancellation_cleans_up_siblings_without_retry():
    async def scenario():
        ready = asyncio.Event()
        active = calls = 0

        async def blocked(inputs, params):
            nonlocal active, calls
            active += 1
            calls += 1
            if active == 2:
                ready.set()
            try:
                await asyncio.Event().wait()
            finally:
                active -= 1

        execution = asyncio.create_task(async_run(build(
            Task("a", blocked, retries=3), Task("b", blocked, retries=3))))
        await asyncio.wait_for(ready.wait(), 2)
        execution.cancel()
        with pytest.raises(asyncio.CancelledError):
            await execution
        assert active == 0 and calls == 2
    asyncio.run(scenario())


def test_task_cancellation_is_propagated():
    async def cancelled(inputs, params):
        raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(async_run(build(Task("a", cancelled, retries=2))))


def test_definition_errors_are_not_retried():
    def forbidden(inputs, params):
        pytest.fail("Nie wolno wykonywać błędnego grafu")

    with pytest.raises(WorkflowValidationError):
        asyncio.run(async_run(build(Task("a", forbidden, retries=3),
                                   Task("b", forbidden, frozenset({"missing"}))), base_delay=0))


def test_semaphore_is_held_during_retry_backoff():
    async def scenario():
        in_backoff, release = asyncio.Event(), asyncio.Event()
        calls = []

        async def sleep(delay):
            in_backoff.set()
            await release.wait()

        async def first(inputs, params):
            calls.append("a")
            if calls == ["a"]:
                raise ValueError("retry")

        async def second(inputs, params):
            calls.append("b")

        execution = asyncio.create_task(async_run(build(Task("a", first, retries=1),
                                                        Task("b", second)), 1, sleep=sleep))
        await asyncio.wait_for(in_backoff.wait(), 2)
        assert calls == ["a"]
        release.set()
        await execution
        assert calls == ["a", "a", "b"]
    asyncio.run(scenario())


def test_sync_timeout_keeps_slot_until_thread_finishes():
    async def scenario():
        started = asyncio.Event()
        release = threading.Event()
        loop = asyncio.get_running_loop()
        second_started = False

        def blocking(inputs, params):
            loop.call_soon_threadsafe(started.set)
            assert release.wait(2)

        async def second(inputs, params):
            nonlocal second_started
            second_started = True

        execution = asyncio.create_task(async_run(build(Task("a", blocking, timeout=0.01),
                                                        Task("b", second)), 1))
        try:
            await asyncio.wait_for(started.wait(), 1)
            await asyncio.sleep(0.03)
            assert not execution.done() and not second_started
        finally:
            release.set()
        with pytest.raises(TaskExecutionError) as caught:
            await execution
        assert isinstance(caught.value.__cause__, TimeoutError)
        assert second_started
    asyncio.run(scenario())


def test_sync_cancellation_waits_for_thread_cleanup():
    async def scenario():
        started = asyncio.Event()
        release = threading.Event()
        finished = threading.Event()
        loop = asyncio.get_running_loop()

        def blocking(inputs, params):
            loop.call_soon_threadsafe(started.set)
            try:
                assert release.wait(2)
            finally:
                finished.set()

        execution = asyncio.create_task(async_run(build(Task("a", blocking, retries=2))))
        try:
            await asyncio.wait_for(started.wait(), 1)
            execution.cancel()
            await asyncio.sleep(0)
            assert not finished.is_set()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await execution
        assert finished.is_set()
    asyncio.run(scenario())
