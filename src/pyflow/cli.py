"""Interfejs wiersza poleceń: walidacja, plan i wykonanie workflowu."""

import argparse
import asyncio
import logging
from pathlib import Path
import runpy
import sys
from collections.abc import Sequence

from .async_engine import async_run
from .execution import TaskExecutionError
from .graph import execution_layers, topological_order
from .models import Workflow, WorkflowValidationError
from .reporting import format_report

logger = logging.getLogger(__name__)


class WorkflowLoadError(ValueError):
    """Nie można załadować pliku definicji lub jego funkcji budującej."""


def load_workflow(path: Path) -> Workflow:
    """Załaduj zaufany plik Pythona i wywołaj jego build_workflow()."""
    path = path.resolve()
    if not path.is_file():
        raise WorkflowLoadError(f"Nie znaleziono pliku workflowu: {path}")
    previous_path = sys.path[:]
    try:
        sys.path.insert(0, str(path.parent))
        namespace = runpy.run_path(str(path))
        builder = namespace.get("build_workflow")
        if not callable(builder):
            raise WorkflowLoadError("Plik musi udostępniać funkcję build_workflow().")
        workflow = builder()
    except (WorkflowLoadError, WorkflowValidationError):
        raise
    except Exception as exc:
        raise WorkflowLoadError(
            f"Nie można załadować workflowu: {type(exc).__name__}: {exc}"
        ) from exc
    finally:
        sys.path[:] = previous_path
    if not isinstance(workflow, Workflow):
        raise WorkflowValidationError("build_workflow() musi zwracać obiekt Workflow.")
    logger.debug("Załadowano %s; liczba zadań: %d", path, len(workflow.tasks))
    return workflow


def _positive_int(value: str) -> int:
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("limit musi być liczbą całkowitą") from exc
    if number < 1:
        raise argparse.ArgumentTypeError("limit musi być większy od zera")
    return number


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="pyflow", description="Waliduj, planuj i uruchamiaj workflowy DAG.")
    parser.add_argument("--verbose", action="store_true", help="pokaż szczegóły diagnostyczne")
    commands = parser.add_subparsers(dest="command", required=True)
    for name, description in [
        ("validate", "sprawdź definicję workflowu"),
        ("plan", "pokaż kolejność i warstwy wykonania"),
        ("run", "uruchom workflow i pokaż raport"),
    ]:
        command = commands.add_parser(name, help=description)
        command.add_argument("workflow", type=Path, help="plik .py z funkcją build_workflow()")
        command.add_argument("--verbose", action="store_true", default=argparse.SUPPRESS,
                             help="pokaż szczegóły diagnostyczne")
        if name == "run":
            command.add_argument("--max-concurrency", type=_positive_int, default=4,
                                 help="limit aktywnych zadań (domyślnie: 4)")
    return parser


def _short_error(error: BaseException) -> str:
    return str(error).replace("\r", " ").replace("\n", " ")


def main(argv: Sequence[str] | None = None) -> int:
    """Zwróć kod: 0 sukces, 2 konfiguracja, 3 walidacja, 4 wykonanie, 130 przerwanie."""
    args = _parser().parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.WARNING,
                        format="%(levelname)s %(name)s: %(message)s", force=True)
    try:
        workflow = load_workflow(args.workflow)
        if args.command == "validate":
            workflow.validate()
            print(f"Workflow poprawny: {len(workflow.tasks)} zadań.")
        elif args.command == "plan":
            order = topological_order(workflow)
            layers = execution_layers(workflow)
            print("Kolejność: " + (" -> ".join(order) or "(pusty workflow)"))
            print("Warstwy:")
            for index, layer in enumerate(layers, 1):
                print(f"  {index}: {', '.join(layer)}")
        else:
            logger.debug("Uruchomienie z max_concurrency=%d", args.max_concurrency)
            result = asyncio.run(async_run(workflow, max_concurrency=args.max_concurrency))
            print(format_report(result), end="")
        return 0
    except WorkflowLoadError as exc:
        logger.debug("Błąd ładowania", exc_info=True)
        print(f"Błąd konfiguracji: {_short_error(exc)}", file=sys.stderr)
        return 2
    except WorkflowValidationError as exc:
        logger.debug("Błąd definicji", exc_info=True)
        print(f"Błąd walidacji: {_short_error(exc)}", file=sys.stderr)
        return 3
    except TaskExecutionError as exc:
        logger.debug("Błąd wykonania", exc_info=True)
        print(format_report(exc.result), end="")
        print(f"Błąd wykonania: {_short_error(exc)}", file=sys.stderr)
        return 4
    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.debug("Przerwano wykonanie", exc_info=True)
        print("Przerwano wykonanie.", file=sys.stderr)
        return 130
