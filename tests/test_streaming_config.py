"""Static checks for the streaming configuration (no Flink, ClickHouse or Grafana needed)."""

from __future__ import annotations

import json
import re
from pathlib import Path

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


def test_dashboards_only_use_the_provisioned_clickhouse_datasource() -> None:
    assert DASHBOARDS
    for path in DASHBOARDS:
        dashboard = json.loads(path.read_text(encoding="utf-8"))
        for panel in dashboard["panels"]:
            for target in panel["targets"]:
                assert target["datasource"]["uid"] == "clickhouse", panel["title"]
                assert target["rawSql"].strip(), panel["title"]
