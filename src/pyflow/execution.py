"""Modele raportu wykonania, niezależne od silnika i grafu."""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class TaskStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


@dataclass
class TaskState:
    status: TaskStatus = TaskStatus.PENDING
    started_at: float | None = None
    finished_at: float | None = None
    output: Any = None
    error: Exception | None = None
    skipped_dependencies: tuple[str, ...] = ()
    attempts: int = 0
    attempt_errors: list[Exception] = field(default_factory=list)

    @property
    def duration(self) -> float | None:
        if self.started_at is None or self.finished_at is None:
            return None
        return self.finished_at - self.started_at


@dataclass
class RunResult:
    outputs: dict[str, Any] = field(default_factory=dict)
    task_states: dict[str, TaskState] = field(default_factory=dict)
    started_at: float = 0.0
    finished_at: float = 0.0

    @property
    def succeeded(self) -> bool:
        return all(state.status == TaskStatus.SUCCEEDED for state in self.task_states.values())

    @property
    def duration(self) -> float:
        return self.finished_at - self.started_at


class TaskExecutionError(RuntimeError):
    """Awaria zadania; result zawiera kompletny raport zakończonego przebiegu."""

    def __init__(self, task_name: str, original_error: Exception, result: RunResult) -> None:
        self.task_name = task_name
        self.original_error = original_error
        self.result = result
        super().__init__(f"Zadanie {task_name!r}: {type(original_error).__name__}: {original_error}")
