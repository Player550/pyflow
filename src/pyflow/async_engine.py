"""Warstwowy silnik asynchroniczny z retry i limitem aktywnych zadań."""

import asyncio
import inspect
from collections.abc import Awaitable, Callable, Mapping
from math import isfinite
from time import perf_counter
from typing import Any, Literal

from .execution import RunResult, TaskExecutionError, TaskState, TaskStatus
from .graph import execution_layers
from .models import Task, TaskFunction, Workflow


async def _invoke(function: TaskFunction, inputs: Mapping[str, Any],
                  params: Mapping[str, Any]) -> Any:
    is_async = inspect.iscoroutinefunction(function) or inspect.iscoroutinefunction(
        getattr(function, "__call__", None)
    )
    if is_async:
        output = function(inputs, params)
    else:
        worker = asyncio.create_task(asyncio.to_thread(function, inputs, params))
        try:
            output = await asyncio.shield(worker)
        except asyncio.CancelledError:
            # Wątku Pythona nie da się bezpiecznie zatrzymać. Przed zwolnieniem
            # semafora czekamy na koniec wywołania, również po timeout/cancellation.
            while not worker.done():
                try:
                    await asyncio.shield(worker)
                except asyncio.CancelledError:
                    continue
                except Exception:
                    break
            try:
                abandoned = worker.result()
            except Exception:
                pass
            else:
                if inspect.iscoroutine(abandoned):
                    abandoned.close()
            raise
    # Dekorator lub callable synchroniczny może zwrócić awaitable.
    if inspect.isawaitable(output):
        return await output
    return output


async def _execute(task: Task, inputs: Mapping[str, Any], semaphore: asyncio.Semaphore,
                   base_delay: float, retry_policy: str,
                   sleep: Callable[[float], Awaitable[None]]) -> TaskState:
    async with semaphore:
        state = TaskState(status=TaskStatus.RUNNING, started_at=perf_counter())
        try:
            for attempt in range(task.retries + 1):
                state.attempts += 1
                try:
                    call = _invoke(task.function, inputs, task.params)
                    output = await asyncio.wait_for(call, task.timeout)
                except Exception as exc:
                    state.attempt_errors.append(exc)
                    if attempt == task.retries:
                        state.status = TaskStatus.FAILED
                        state.error = exc
                        break
                    delay = base_delay if retry_policy == "fixed" else base_delay * 2 ** attempt
                    await sleep(delay)
                else:
                    state.output = output
                    state.status = TaskStatus.SUCCEEDED
                    break
        finally:
            state.finished_at = perf_counter()
        return state


async def async_run(
    workflow: Workflow,
    max_concurrency: int = 4,
    *,
    base_delay: float = 0.1,
    retry_policy: Literal["exponential", "fixed"] = "exponential",
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> RunResult:
    """Wykonaj kolejne warstwy; niezależne zadania kontynuują pracę po awarii."""
    if (isinstance(max_concurrency, bool) or not isinstance(max_concurrency, int)
            or max_concurrency < 1):
        raise ValueError("max_concurrency musi być dodatnią liczbą całkowitą.")
    if (isinstance(base_delay, bool) or not isinstance(base_delay, (int, float))
            or not isfinite(base_delay) or base_delay < 0):
        raise ValueError("base_delay musi być nieujemną, skończoną liczbą.")
    if retry_policy not in ("exponential", "fixed"):
        raise ValueError("retry_policy: dozwolone wartości to exponential i fixed.")
    started_at = perf_counter()
    layers = execution_layers(workflow)
    tasks = dict(workflow.tasks)
    result = RunResult(started_at=started_at, task_states={
        name: TaskState() for layer in layers for name in layer
    })
    semaphore = asyncio.Semaphore(max_concurrency)
    for layer in layers:
        running: list[tuple[str, asyncio.Task[TaskState]]] = []
        for name in layer:
            task = tasks[name]
            blocked = tuple(sorted(
                dep for dep in task.dependencies
                if result.task_states[dep].status != TaskStatus.SUCCEEDED
            ))
            if blocked:
                result.task_states[name] = TaskState(
                    status=TaskStatus.SKIPPED, skipped_dependencies=blocked
                )
                continue
            inputs = {dep: result.outputs[dep] for dep in sorted(task.dependencies)}
            running.append((name, asyncio.create_task(
                _execute(task, inputs, semaphore, base_delay, retry_policy, sleep)
            )))
        workers = [worker for _, worker in running]
        try:
            states = await asyncio.gather(*workers)
        except BaseException:
            # Anulowanie jednego zadania lub całego przebiegu nie zostawia
            # działających zadań asyncio z bieżącej warstwy.
            for worker in workers:
                if not worker.done() and not worker.cancelling():
                    worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            raise
        for (name, _), state in zip(running, states):
            result.task_states[name] = state
            if state.status == TaskStatus.SUCCEEDED:
                result.outputs[name] = state.output
    result.finished_at = perf_counter()
    for name, state in result.task_states.items():
        if state.status == TaskStatus.FAILED:
            assert state.error is not None
            raise TaskExecutionError(name, state.error, result) from state.error
    return result
