from itertools import permutations

import pytest

from pyflow import Task, Workflow, WorkflowValidationError, execution_layers, topological_order


def build(definitions):
    workflow = Workflow()
    for name, dependencies in definitions:
        workflow.add_task(Task(name, lambda inputs, params: None, frozenset(dependencies)))
    return workflow


@pytest.mark.parametrize("definitions,order,layers", [
    ([], [], []),
    ([("a", [])], ["a"], [["a"]]),
    ([("c", ["b"]), ("b", ["a"]), ("a", [])], ["a", "b", "c"], [["a"], ["b"], ["c"]]),
    ([("z", []), ("a", []), ("m", [])], ["a", "m", "z"], [["a", "m", "z"]]),
    ([("extract", []), ("clean_a", ["extract"]), ("clean_b", ["extract"]),
      ("report", ["clean_a", "clean_b"])],
     ["extract", "clean_a", "clean_b", "report"],
     [["extract"], ["clean_a", "clean_b"], ["report"]]),
])
def test_plans(definitions, order, layers):
    workflow = build(definitions)
    assert workflow.validate() is None
    assert topological_order(workflow) == order
    assert execution_layers(workflow) == layers


@pytest.mark.parametrize("planner", [topological_order, execution_layers, Workflow.validate])
def test_missing_dependency(planner):
    with pytest.raises(WorkflowValidationError, match="missing"):
        planner(build([("a", ["missing"])]))


@pytest.mark.parametrize("planner", [topological_order, execution_layers, Workflow.validate])
def test_cycle(planner):
    with pytest.raises(WorkflowValidationError, match="Cykl"):
        planner(build([("a", ["b"]), ("b", ["a"]), ("c", ["b"]), ("free", [])]))


def test_determinism_and_dependency_order():
    definitions = [("a", []), ("b", ["a"]), ("z", []), ("end", ["b", "z"])]
    for sequence in permutations(definitions):
        workflow = build(sequence)
        order = topological_order(workflow)
        assert order == ["a", "b", "z", "end"]
        assert execution_layers(workflow) == [["a", "z"], ["b"], ["end"]]
        assert len(order) == len(set(order)) == len(definitions)
        positions = {name: index for index, name in enumerate(order)}
        for name, dependencies in definitions:
            assert all(positions[dep] < positions[name] for dep in dependencies)


def test_planning_does_not_execute_functions():
    def forbidden(inputs, params):
        raise AssertionError("Planowanie nie uruchamia zadań")
    workflow = Workflow()
    workflow.add_task(Task("a", forbidden))
    assert topological_order(workflow) == ["a"]
    assert execution_layers(workflow) == [["a"]]
