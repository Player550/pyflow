from dataclasses import FrozenInstanceError

import pytest

from pyflow import Task, Workflow, WorkflowValidationError


def noop(inputs, params):
    return None


@pytest.mark.parametrize("name", ["", "   "])
def test_empty_name(name):
    with pytest.raises(WorkflowValidationError):
        Task(name, noop)


def test_self_dependency():
    with pytest.raises(WorkflowValidationError, match="samego siebie"):
        Task("a", noop, frozenset({"a"}))


def test_duplicate():
    workflow = Workflow()
    workflow.add_task(Task("a", noop))
    with pytest.raises(WorkflowValidationError, match="Duplikat"):
        workflow.add_task(Task("a", noop))


def test_defensive_copies():
    dependencies = {"a"}
    params = {"nested": {"values": [1]}}
    task = Task("b", noop, dependencies, params)
    dependencies.add("c")
    params["nested"]["values"].append(2)
    assert task.dependencies == frozenset({"a"})
    assert task.params["nested"]["values"] == [1]
    task.params["nested"]["values"].append(3)
    assert task.params["nested"]["values"] == [1]
    with pytest.raises(TypeError):
        task.params["new"] = 1
    with pytest.raises(FrozenInstanceError):
        task.name = "changed"


def test_tasks_read_only():
    workflow = Workflow()
    with pytest.raises(TypeError):
        workflow.tasks["a"] = Task("a", noop)


def test_invalid_function():
    with pytest.raises(WorkflowValidationError):
        Task("a", None)
