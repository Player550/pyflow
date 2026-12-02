import json
from pathlib import Path
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / "examples" / "sales_workflow.py"


def invoke(tmp_path, *arguments):
    return subprocess.run([sys.executable, "-X", "utf8", "-m", "pyflow", *map(str, arguments)],
                          cwd=tmp_path, capture_output=True, text=True, encoding="utf-8",
                          timeout=15)


def definition(tmp_path, content):
    path = tmp_path / "workflow.py"
    path.write_text(content, encoding="utf-8")
    return path


def test_help(tmp_path):
    result = invoke(tmp_path, "--help")
    assert result.returncode == 0
    assert all(command in result.stdout for command in ["validate", "plan", "run", "--verbose"])


def test_validate(tmp_path):
    result = invoke(tmp_path, "validate", EXAMPLE)
    assert result.returncode == 0
    assert "Workflow poprawny: 4" in result.stdout
    assert result.stderr == ""
    assert not (tmp_path / "report.json").exists()


def test_plan(tmp_path):
    result = invoke(tmp_path, "plan", EXAMPLE)
    assert result.returncode == 0
    assert "Kolejność: read -> clean -> aggregate -> report" in result.stdout
    for layer in ["1: read", "2: clean", "3: aggregate", "4: report"]:
        assert layer in result.stdout
    assert not (tmp_path / "report.json").exists()


def test_run(tmp_path):
    result = invoke(tmp_path, "run", EXAMPLE, "--max-concurrency", "2")
    assert result.returncode == 0 and result.stderr == ""
    for name in ["read", "clean", "aggregate", "report"]:
        assert f"{name} | SUCCEEDED" in result.stdout
    assert "Sukces: tak" in result.stdout and "Próby" in result.stdout
    actual = json.loads((tmp_path / "report.json").read_text(encoding="utf-8"))
    expected = json.loads((ROOT / "examples" / "expected_report.json").read_text(encoding="utf-8"))
    assert actual == expected


def test_missing_module(tmp_path):
    result = invoke(tmp_path, "validate", tmp_path / "missing.py")
    assert result.returncode == 2
    assert "Nie znaleziono pliku" in result.stderr
    assert "Traceback" not in result.stderr


@pytest.mark.parametrize("content", [
    "answer = 42\n",
    "def build_workflow():\n    raise RuntimeError('problem budowania')\n",
    "def broken(:\n",
])
def test_bad_module(tmp_path, content):
    result = invoke(tmp_path, "validate", definition(tmp_path, content))
    assert result.returncode == 2 and "Błąd konfiguracji" in result.stderr
    assert "Traceback" not in result.stderr


@pytest.mark.parametrize("command", ["validate", "plan", "run"])
def test_invalid_graph(tmp_path, command):
    path = definition(tmp_path, "from pyflow import Task, Workflow\n"
                      "def build_workflow():\n"
                      "    w = Workflow()\n"
                      "    w.add_task(Task('a', lambda i,p: None, frozenset({'missing'})))\n"
                      "    return w\n")
    result = invoke(tmp_path, command, path)
    assert result.returncode == 3
    assert "Błąd walidacji" in result.stderr and "missing" in result.stderr
    assert "Traceback" not in result.stderr


def test_wrong_builder_return_type(tmp_path):
    result = invoke(tmp_path, "validate", definition(tmp_path, "def build_workflow():\n    return {}\n"))
    assert result.returncode == 3 and "Workflow" in result.stderr


def test_runtime_failure_and_independent_task(tmp_path):
    path = definition(tmp_path, "from pyflow import Task, Workflow\n"
                      "def fail(inputs, params):\n    raise ValueError('awaria testowa')\n"
                      "def build_workflow():\n"
                      "    w = Workflow()\n"
                      "    w.add_task(Task('bad', fail))\n"
                      "    w.add_task(Task('child', lambda i,p: None, frozenset({'bad'})))\n"
                      "    w.add_task(Task('free', lambda i,p: 1))\n"
                      "    return w\n")
    result = invoke(tmp_path, "run", path)
    assert result.returncode == 4
    assert "bad | FAILED" in result.stdout and "child | SKIPPED" in result.stdout
    assert "free | SUCCEEDED" in result.stdout and "Sukces: nie" in result.stdout
    assert "bad" in result.stderr and "awaria testowa" in result.stderr
    assert "Traceback" not in result.stderr


@pytest.mark.parametrize("arguments", [["--verbose", "validate"], ["validate", "--verbose"]])
def test_verbose_before_or_after_subcommand(tmp_path, arguments):
    result = invoke(tmp_path, *arguments, EXAMPLE)
    assert result.returncode == 0
    assert "DEBUG pyflow.cli" in result.stderr


def test_verbose_error_includes_diagnostics(tmp_path):
    path = definition(tmp_path, "def build_workflow():\n    raise RuntimeError('details')\n")
    result = invoke(tmp_path, "validate", path, "--verbose")
    assert result.returncode == 2 and "Traceback" in result.stderr
    assert "RuntimeError: details" in result.stderr


@pytest.mark.parametrize("limit", ["0", "-1", "abc"])
def test_bad_concurrency(tmp_path, limit):
    result = invoke(tmp_path, "run", EXAMPLE, "--max-concurrency", limit)
    assert result.returncode == 2 and "error:" in result.stderr
    assert not (tmp_path / "report.json").exists()


def test_empty_workflow(tmp_path):
    path = definition(tmp_path, "from pyflow import Workflow\ndef build_workflow():\n    return Workflow()\n")
    result = invoke(tmp_path, "run", path)
    assert result.returncode == 0 and "Sukces: tak" in result.stdout


def test_task_cancellation_exit_code(tmp_path):
    path = definition(tmp_path, "import asyncio\nfrom pyflow import Task, Workflow\n"
                      "async def cancel(inputs, params):\n    raise asyncio.CancelledError()\n"
                      "def build_workflow():\n"
                      "    w = Workflow()\n"
                      "    w.add_task(Task('cancel', cancel))\n"
                      "    return w\n")
    result = invoke(tmp_path, "run", path)
    assert result.returncode == 130 and "Przerwano wykonanie" in result.stderr
    assert "Traceback" not in result.stderr
