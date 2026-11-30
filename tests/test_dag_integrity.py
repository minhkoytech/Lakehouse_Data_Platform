"""Every DAG file must import cleanly and define at least one DAG.

Catches syntax errors, broken top-level imports and duplicate dag_ids before they
reach the scheduler.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest
from airflow.sdk import DAG

DAGS_DIR = Path(__file__).resolve().parents[1] / "airflow" / "dags"
DAG_FILES = sorted(DAGS_DIR.glob("*.py"))


def load_module(path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"dag_file_{path.stem}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def dags_in(path: Path) -> list[DAG]:
    return [obj for obj in vars(load_module(path)).values() if isinstance(obj, DAG)]


def test_dags_folder_is_not_empty() -> None:
    assert DAG_FILES, f"no DAG files found in {DAGS_DIR}"


@pytest.mark.parametrize("path", DAG_FILES, ids=lambda p: p.name)
def test_file_defines_a_tagged_dag(path: Path) -> None:
    dags = dags_in(path)
    assert dags, f"{path.name} defines no DAG (assign the @dag call to a module-level name)"
    for dag in dags:
        assert dag.tags, f"{dag.dag_id} has no tags"


def test_dag_ids_are_unique() -> None:
    dag_ids = [dag.dag_id for path in DAG_FILES for dag in dags_in(path)]
    duplicates = {dag_id for dag_id in dag_ids if dag_ids.count(dag_id) > 1}
    assert not duplicates, f"duplicate dag_ids: {sorted(duplicates)}"
