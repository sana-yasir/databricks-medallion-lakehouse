"""Data contracts: one JSON file per dataset, read by the pipeline and the tests.

I keep the contract out of the transformation code on purpose. When a source
team adds a status value, the fix should be a one-line change that a reviewer
can read in a pull request, not a hunt through PySpark.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Contract:
    dataset: str
    version: int
    primary_key: tuple[str, ...]
    columns: dict[str, dict]
    rules: tuple[dict, ...]
    freshness: dict | None

    @property
    def required_columns(self) -> list[str]:
        return [c for c, spec in self.columns.items() if not spec.get("nullable", True)]

    def missing_columns(self, incoming: list[str]) -> list[str]:
        """Columns the contract promises that the incoming file doesn't have.

        Extra columns are fine and don't show up here. Sources add columns
        all the time; breaking the pipeline over a new one just teaches
        people to stop telling you about changes.
        """
        return [c for c in self.columns if c not in incoming]

    def unknown_columns(self, incoming: list[str]) -> list[str]:
        return [c for c in incoming if c not in self.columns]

    def row_violations(self, row: dict) -> list[str]:
        """Pure-Python version of the checks, for tests and small files.

        The Spark path in transforms.py builds the same checks as column
        expressions. Two implementations of one contract is a real risk, so
        test_contract.py pins the behavior here and I keep the Spark side
        deliberately short.
        """
        problems = []
        for name, spec in self.columns.items():
            value = row.get(name)
            if value is None or value == "":
                if not spec.get("nullable", True):
                    problems.append(f"{name} is null")
                continue
            allowed = spec.get("allowed")
            if allowed and value not in allowed:
                problems.append(f"{name}={value!r} not in {allowed}")
            if "min" in spec and _as_number(value) is not None and _as_number(value) < spec["min"]:
                problems.append(f"{name}={value} below minimum {spec['min']}")
            if spec.get("type") in {"decimal", "int"} and _as_number(value) is None:
                problems.append(f"{name}={value!r} is not a number")
        return problems


def _as_number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def load_contract(path: str | Path) -> Contract:
    raw = json.loads(Path(path).read_text())
    return Contract(
        dataset=raw["dataset"],
        version=raw["version"],
        primary_key=tuple(raw["primary_key"]),
        columns=raw["columns"],
        rules=tuple(raw.get("rules", [])),
        freshness=raw.get("freshness"),
    )
