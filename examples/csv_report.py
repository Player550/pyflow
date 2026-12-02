"""Przykład offline: CSV -> walidacja -> agregacja -> JSON."""

import argparse
import csv
import json
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from pyflow import Task, Workflow, format_report, run


def read_csv(inputs: Mapping[str, Any], params: Mapping[str, Any]) -> list[dict[str, str]]:
    with Path(params["path"]).open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != ["product", "quantity", "unit_price"]:
            raise ValueError("Niepoprawny nagłówek CSV")
        return list(reader)


def clean_records(inputs: Mapping[str, Any], params: Mapping[str, Any]) -> dict[str, Any]:
    records = []
    rejected = 0
    for row in inputs["read"]:
        try:
            product = (row["product"] or "").strip()
            quantity = int(row["quantity"])
            price = Decimal(row["unit_price"])
        except (ValueError, TypeError, InvalidOperation):
            rejected += 1
            continue
        if (None in row or not product or quantity <= 0 or not price.is_finite()
                or price < 0 or price.as_tuple().exponent < -2):
            rejected += 1
            continue
        records.append((product, quantity, price))
    return {"records": records, "rejected": rejected}


def aggregate(inputs: Mapping[str, Any], params: Mapping[str, Any]) -> dict[str, Any]:
    cleaned = inputs["clean"]
    totals: dict[str, Decimal] = {}
    for product, quantity, price in cleaned["records"]:
        totals[product] = totals.get(product, Decimal("0")) + quantity * price
    return {
        "accepted_records": len(cleaned["records"]),
        "rejected_records": cleaned["rejected"],
        "by_product": {key: f"{totals[key]:.2f}" for key in sorted(totals)},
        "total": f"{sum(totals.values(), Decimal('0')):.2f}",
    }


def write_json(inputs: Mapping[str, Any], params: Mapping[str, Any]) -> dict[str, Any]:
    report = inputs["aggregate"]
    path = Path(params["path"])
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
                    encoding="utf-8")
    return report


def build_workflow(csv_path: Path, json_path: Path) -> Workflow:
    workflow = Workflow()
    workflow.add_task(Task("read", read_csv, params={"path": csv_path}))
    workflow.add_task(Task("clean", clean_records, frozenset({"read"})))
    workflow.add_task(Task("aggregate", aggregate, frozenset({"clean"})))
    workflow.add_task(Task("report", write_json, frozenset({"aggregate"}), {"path": json_path}))
    return workflow


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path(__file__).with_name("sales.csv"))
    parser.add_argument("--output", type=Path, default=Path("report.json"))
    parser.add_argument("--timings", type=Path, default=Path("run_report.txt"))
    args = parser.parse_args()
    result = run(build_workflow(args.input, args.output))
    text = format_report(result)
    args.timings.parent.mkdir(parents=True, exist_ok=True)
    args.timings.write_text(text, encoding="utf-8")
    print(text, end="")


if __name__ == "__main__":
    main()
