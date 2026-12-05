"""Static checks for the streaming configuration (no Flink, ClickHouse or Grafana needed)."""

from __future__ import annotations

import json
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
FLINK_SQL = sorted((ROOT / "infra" / "flink" / "sql").glob("*.sql"))
DASHBOARDS = sorted((ROOT / "infra" / "grafana" / "dashboards").glob("*.json"))
PIPELINE_NAME = re.compile(r"^SET 'pipeline\.name' = '([^']+)';$", re.MULTILINE)


def test_every_flink_job_has_a_unique_pipeline_name() -> None:
    # submit.sh uses the name to skip jobs that already run; a missing or shared name
    # would submit a second copy that writes every change twice.
    names = []
    for path in FLINK_SQL:
        found = PIPELINE_NAME.findall(path.read_text(encoding="utf-8"))
        assert len(found) == 1, f"{path.name}: expected one SET 'pipeline.name'"
        names.append(found[0])
    assert FLINK_SQL and len(names) == len(set(names))


def test_dashboards_only_use_provisioned_datasources() -> None:
    # A panel pointing at a datasource uid that provisioning does not create shows
    # "datasource not found" only when someone opens the dashboard.
    provisioned = {}
    for path in (ROOT / "infra" / "grafana" / "provisioning" / "datasources").glob("*.yml"):
        for datasource in yaml.safe_load(path.read_text(encoding="utf-8"))["datasources"]:
            provisioned[datasource["uid"]] = datasource["type"]
    query_field = {"grafana-clickhouse-datasource": "rawSql", "prometheus": "expr"}

    assert DASHBOARDS
    for path in DASHBOARDS:
        dashboard = json.loads(path.read_text(encoding="utf-8"))
        for panel in dashboard["panels"]:
            for target in panel.get("targets", []):  # rows have none
                datasource_type = provisioned.get(target["datasource"]["uid"])
                assert datasource_type in query_field, (path.name, panel["title"])
                assert target[query_field[datasource_type]].strip(), (path.name, panel["title"])
