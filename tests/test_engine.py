import json
import runpy
import subprocess
import sys
from pathlib import Path

import pytest

from pyflow import (
    Task, Workflow, WorkflowValidationError, TaskExecutionError,
    TaskState, TaskStatus, format_report, run,
)


def test_empty_workflow():
    result = run(Workflow())
    assert result.succeeded
    assert result.outputs == result.task_states == {}
    assert result.duration >= 0


def test_flow_order_direct_inputs_and_params():
    calls = []

    def source(inputs, params):
        calls.append("source")
        assert inputs == {}
        return params["value"]

    def middle(inputs, params):
        calls.append("middle")
        assert inputs == {"source": 3}
        return inputs["source"] * params["factor"]

    def end(inputs, params):
        calls.append("end")
        assert inputs == {"middle": 12}
        return None

    workflow = Workflow()
    workflow.add_task(Task("end", end, frozenset({"middle"})))
    workflow.add_task(Task("middle", middle, frozenset({"source"}), {"factor": 4}))
    workflow.add_task(Task("source", source, params={"value": 3}))
    result = run(workflow)
    assert calls == ["source", "middle", "end"]
    assert result.outputs == {"source": 3, "middle": 12, "end": None}
    assert result.succeeded
    for name, state in result.task_states.items():
        assert state.status == TaskStatus.SUCCEEDED
        assert state.output == result.outputs[name]
        assert result.started_at <= state.started_at <= state.finished_at <= result.finished_at
        assert state.duration >= 0


def test_failure_skips_descendants_and_continues_independent_tasks():
    calls = []
    original = ValueError("Niepoprawne dane")

    def fail(inputs, params):
        calls.append("a_fail")
        raise original

    def forbidden(inputs, params):
        pytest.fail("Pominięte zadanie zostało uruchomione")

    def independent(inputs, params):
        calls.append("z_free")
        assert inputs == {}
        return 42

    workflow = Workflow()
    workflow.add_task(Task("a_fail", fail))
    workflow.add_task(Task("b_child", forbidden, frozenset({"a_fail"})))
    workflow.add_task(Task("c_grandchild", forbidden, frozenset({"b_child"})))
    workflow.add_task(Task("z_free", independent))
    with pytest.raises(TaskExecutionError, match="a_fail") as caught:
        run(workflow)
    error = caught.value
    result = error.result
    assert error.task_name == "a_fail"
    assert error.original_error is error.__cause__ is original
    assert calls == ["a_fail", "z_free"]
    assert result.outputs == {"z_free": 42}
    assert not result.succeeded
    assert result.task_states["a_fail"].status == TaskStatus.FAILED
    assert result.task_states["a_fail"].error is original
    assert result.task_states["a_fail"].duration >= 0
    assert result.task_states["z_free"].status == TaskStatus.SUCCEEDED
    for name, dependency in [("b_child", "a_fail"), ("c_grandchild", "b_child")]:
        state = result.task_states[name]
        assert state.status == TaskStatus.SKIPPED
        assert state.started_at is state.finished_at is state.duration is None
        assert state.skipped_dependencies == (dependency,)
    text = format_report(result)
    assert "FAILED" in text and "SKIPPED" in text and "ValueError" in text
    assert "Cały przebieg:" in text and "Sukces: nie" in text


def test_multiple_errors_are_preserved():
    workflow = Workflow()

    def fail(inputs, params):
        raise RuntimeError(params["message"])

    for name in ["b", "a"]:
        workflow.add_task(Task(name, fail, params={"message": name}))
    with pytest.raises(TaskExecutionError) as caught:
        run(workflow)
    assert caught.value.task_name == "a"
    assert str(caught.value.result.task_states["b"].error) == "b"


@pytest.mark.parametrize("cyclic", [False, True])
def test_validation_precedes_all_task_calls(cyclic):
    workflow = Workflow()

    def forbidden(inputs, params):
        pytest.fail("Walidacja powinna zatrzymać wykonanie")

    workflow.add_task(Task("a_free", forbidden))
    workflow.add_task(Task("b", forbidden, frozenset({"c"})))
    if cyclic:
        workflow.add_task(Task("c", forbidden, frozenset({"b"})))
    with pytest.raises(WorkflowValidationError):
        run(workflow)


def test_monotonic_timings_and_report_do_not_change_outputs(monkeypatch):
    clock = iter([10.0, 11.0, 14.0, 15.0])
    monkeypatch.setattr("pyflow.engine.perf_counter", lambda: next(clock))
    workflow = Workflow()
    output = {"values": [1, 2]}
    workflow.add_task(Task("one", lambda inputs, params: output))
    result = run(workflow)
    assert result.duration == 5
    assert result.task_states["one"].duration == 3
    assert "one | SUCCEEDED | 3.000000" in format_report(result)
    assert "Cały przebieg: 5.000000 s" in format_report(result)
    assert result.outputs["one"] is output
    assert output == {"values": [1, 2]}


def test_repeated_runs_do_not_share_states():
    workflow = Workflow()
    workflow.add_task(Task("a", lambda inputs, params: params["items"].append(1),
                           params={"items": []}))
    first, second = run(workflow), run(workflow)
    assert first.task_states["a"] is not second.task_states["a"]
    assert workflow.tasks["a"].params["items"] == []
    assert TaskState().status == TaskStatus.PENDING


def test_keyboard_interrupt_is_not_wrapped():
    def interrupt(inputs, params):
        raise KeyboardInterrupt()
    workflow = Workflow()
    workflow.add_task(Task("interrupt", interrupt))
    with pytest.raises(KeyboardInterrupt):
        run(workflow)


def test_csv_json_integration_and_cli(tmp_path):
    root = Path(__file__).resolve().parents[1]
    script = root / "examples" / "csv_report.py"
    module = runpy.run_path(str(script))
    output = tmp_path / "data" / "report.json"
    workflow = module["build_workflow"](root / "examples" / "sales.csv", output)
    result = run(workflow)
    expected = {
        "accepted_records": 3, "rejected_records": 2,
        "by_product": {"Herbata": "24.00", "Kawa": "37.50"}, "total": "61.50",
    }
    assert result.succeeded
    assert json.loads(output.read_text(encoding="utf-8")) == expected
    assert result.outputs["report"] == expected
    first_content = output.read_bytes()
    timings = tmp_path / "times.txt"
    process = subprocess.run(
        [sys.executable, str(script), "--output", str(output), "--timings", str(timings)],
        cwd=tmp_path, capture_output=True, check=True,
    )
    assert process.stdout
    assert output.read_bytes() == first_content
    text = timings.read_text(encoding="utf-8")
    for name in ["read", "clean", "aggregate", "report"]:
        assert f"{name} | SUCCEEDED" in text
    assert "Cały przebieg:" in text
