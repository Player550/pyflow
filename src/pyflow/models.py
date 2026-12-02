"""Definicje zadań i workflowów."""

from collections.abc import Callable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from math import isfinite
from types import MappingProxyType
from typing import Any

TaskFunction = Callable[[Mapping[str, Any], Mapping[str, Any]], Any]


class WorkflowValidationError(ValueError):
    """Niepoprawna definicja zadania lub grafu."""


@dataclass(frozen=True, init=False)
class Task:
    name: str
    function: TaskFunction
    dependencies: frozenset[str]
    _params: Mapping[str, Any] = field(repr=False)
    description: str | None
    retries: int
    timeout: float | None

    def __init__(
        self,
        name: str,
        function: TaskFunction,
        dependencies: frozenset[str] = frozenset(),
        params: Mapping[str, Any] | None = None,
        description: str | None = None,
        retries: int = 0,
        timeout: float | None = None,
    ) -> None:
        if not isinstance(name, str) or not name.strip():
            raise WorkflowValidationError("Nazwa zadania musi być niepustym napisem.")
        if not callable(function):
            raise WorkflowValidationError(f"Zadanie {name!r}: function musi być wywoływalna.")
        if isinstance(dependencies, str):
            raise WorkflowValidationError("dependencies musi być kolekcją nazw, nie napisem.")
        deps = frozenset(dependencies)
        if any(not isinstance(dep, str) or not dep.strip() for dep in deps):
            raise WorkflowValidationError("Zależności muszą być niepustymi nazwami.")
        if name in deps:
            raise WorkflowValidationError(f"Zadanie {name!r} zależy od samego siebie.")
        if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0:
            raise WorkflowValidationError("retries musi być nieujemną liczbą całkowitą.")
        if timeout is not None and (
            isinstance(timeout, bool) or not isinstance(timeout, (int, float))
            or not isfinite(timeout) or timeout <= 0
        ):
            raise WorkflowValidationError("timeout musi być dodatnią, skończoną liczbą lub None.")
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "function", function)
        object.__setattr__(self, "dependencies", deps)
        object.__setattr__(self, "_params", deepcopy(dict(params) if params is not None else {}))
        object.__setattr__(self, "description", description)
        object.__setattr__(self, "retries", retries)
        object.__setattr__(self, "timeout", timeout)

    @property
    def params(self) -> Mapping[str, Any]:
        """Osobna kopia chroni również zagnieżdżone mutowalne wartości."""
        return MappingProxyType(deepcopy(dict(self._params)))


class Workflow:
    def __init__(self) -> None:
        self._tasks: dict[str, Task] = {}

    @property
    def tasks(self) -> Mapping[str, Task]:
        return MappingProxyType(self._tasks)

    def add_task(self, task: Task) -> None:
        if task.name in self._tasks:
            raise WorkflowValidationError(f"Duplikat zadania: {task.name!r}.")
        self._tasks[task.name] = task

    def validate(self) -> None:
        from .graph import topological_order

        topological_order(self)
