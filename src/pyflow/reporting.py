"""Raport tekstowy bez zmieniania wartości wyników zadań."""

from .execution import RunResult


def format_report(result: RunResult) -> str:
    lines = ["Raport wykonania PyFlow", "Zadanie | Status | Czas [s] | Próby | Diagnostyka"]
    for name, state in result.task_states.items():
        duration = "-" if state.duration is None else f"{state.duration:.6f}"
        diagnostic = ""
        if state.error is not None:
            diagnostic = f"{type(state.error).__name__}: {state.error}"
        elif state.skipped_dependencies:
            diagnostic = "Niespełnione zależności: " + ", ".join(state.skipped_dependencies)
        diagnostic = diagnostic.replace("\r", " ").replace("\n", " ")
        lines.append(f"{name} | {state.status.value} | {duration} | {state.attempts} | {diagnostic}")
    lines.append(f"Cały przebieg: {result.duration:.6f} s")
    lines.append(f"Sukces: {'tak' if result.succeeded else 'nie'}")
    return "\n".join(lines) + "\n"
