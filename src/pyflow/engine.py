"""Synchroniczne wykonanie planu z kontynuowaniem niezależnych zadań."""

from time import perf_counter

from .execution import RunResult, TaskExecutionError, TaskState, TaskStatus
from .graph import topological_order
from .models import Workflow


def run(workflow: Workflow) -> RunResult:
    """Wykonaj DAG; w razie awarii zgłoś wyjątek z pełnym wynikiem przebiegu."""
    started_at = perf_counter()
    # Publiczny planer waliduje wszystkie zależności i cykle przed uruchomieniem zadań.
    order = topological_order(workflow)
    tasks = dict(workflow.tasks)
    result = RunResult(
        task_states={name: TaskState() for name in order}, started_at=started_at
    )
    failures: list[tuple[str, Exception]] = []
    for name in order:
        task = tasks[name]
        state = result.task_states[name]
        blocked = tuple(sorted(
            dep for dep in task.dependencies
            if result.task_states[dep].status != TaskStatus.SUCCEEDED
        ))
        if blocked:
            state.status = TaskStatus.SKIPPED
            state.skipped_dependencies = blocked
            continue
        inputs = {dep: result.outputs[dep] for dep in sorted(task.dependencies)}
        state.status = TaskStatus.RUNNING
        state.started_at = perf_counter()
        state.attempts = 1
        try:
            output = task.function(inputs, task.params)
        except Exception as exc:
            # Funkcje użytkownika mogą zgłaszać dowolne zwykłe wyjątki.
            # KeyboardInterrupt i SystemExit pozostają nieprzechwycone.
            state.status = TaskStatus.FAILED
            state.error = exc
            state.attempt_errors.append(exc)
            failures.append((name, exc))
        else:
            state.status = TaskStatus.SUCCEEDED
            state.output = output
            result.outputs[name] = output
        finally:
            state.finished_at = perf_counter()
    result.finished_at = perf_counter()
    if failures:
        name, original = failures[0]
        raise TaskExecutionError(name, original, result) from original
    return result
