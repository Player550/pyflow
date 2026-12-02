"""Definicja dla CLI: pyflow run examples/sales_workflow.py."""

from pathlib import Path

from csv_report import build_workflow as build_sales_workflow
from pyflow import Workflow


def build_workflow() -> Workflow:
    return build_sales_workflow(Path(__file__).with_name("sales.csv"), Path.cwd() / "report.json")
