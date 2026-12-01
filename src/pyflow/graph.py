"""Planowanie algorytmem Kahna bez wykonywania funkcji zadań."""

import heapq

from .models import Workflow, WorkflowValidationError


def _graph(workflow: Workflow) -> tuple[dict[str, int], dict[str, list[str]]]:
    tasks = workflow.tasks
    degree = {name: len(task.dependencies) for name, task in tasks.items()}
    children: dict[str, list[str]] = {name: [] for name in tasks}
    for name in sorted(tasks):
        for dependency in sorted(tasks[name].dependencies):
            if dependency not in tasks:
                raise WorkflowValidationError(
                    f"Zadanie {name!r}: brak zależności {dependency!r}."
                )
            children[dependency].append(name)
    return degree, children


def _check_cycle(degree: dict[str, int]) -> None:
    remaining = sorted(name for name, count in degree.items() if count)
    if remaining:
        raise WorkflowValidationError(
            "Cykl w grafie; zadania zablokowane przez cykl: " + ", ".join(remaining)
        )


def topological_order(workflow: Workflow) -> list[str]:
    """Wybieraj alfabetycznie najmniejsze spośród aktualnie gotowych zadań."""
    degree, children = _graph(workflow)
    ready = [name for name, count in degree.items() if count == 0]
    heapq.heapify(ready)
    result: list[str] = []
    while ready:
        name = heapq.heappop(ready)
        result.append(name)
        for child in children[name]:
            degree[child] -= 1
            if degree[child] == 0:
                heapq.heappush(ready, child)
    _check_cycle(degree)
    return result


def execution_layers(workflow: Workflow) -> list[list[str]]:
    """Zwróć alfabetycznie uporządkowane warstwy gotowości."""
    degree, children = _graph(workflow)
    ready = sorted(name for name, count in degree.items() if count == 0)
    result: list[list[str]] = []
    while ready:
        result.append(ready)
        following: list[str] = []
        for name in ready:
            for child in children[name]:
                degree[child] -= 1
                if degree[child] == 0:
                    following.append(child)
        ready = sorted(following)
    _check_cycle(degree)
    return result
