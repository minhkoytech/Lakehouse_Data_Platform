"""Every alert is routable, tested and has a runbook; inhibition only names real alerts.

promtool checks what the rules compute (infra/prometheus/tests); these check that every
alert has such a test, and what a person gets when one fires.
"""

from __future__ import annotations

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
RUNBOOKS = ROOT / "docs" / "runbooks.md"
RUNBOOK_URL = "https://github.com/minhkoytech/Lakehouse_Data_Platform/blob/main/docs/runbooks.md"


def alerts() -> list[dict]:
    rules = []
    for path in sorted((ROOT / "infra" / "prometheus" / "rules").glob("*.yml")):
        for group in yaml.safe_load(path.read_text())["groups"]:
            rules += [r for r in group["rules"] if "alert" in r]
    return rules


def test_every_alert_is_routable() -> None:
    for rule in alerts():
        labels = rule.get("labels", {})
        assert labels.get("severity") in {"page", "ticket"}, rule["alert"]
        assert labels.get("pipeline"), rule["alert"]
        assert rule.get("annotations", {}).get("summary"), rule["alert"]


def test_every_alert_links_to_its_runbook_section() -> None:
    sections = set(re.findall(r"^## (\w+)$", RUNBOOKS.read_text(), flags=re.MULTILINE))
    names = {rule["alert"] for rule in alerts()}
    for rule in alerts():
        url = rule["annotations"].get("runbook_url")
        assert url == f"{RUNBOOK_URL}#{rule['alert'].lower()}", rule["alert"]
    assert names <= sections, f"alerts without a runbook: {sorted(names - sections)}"
    assert sections <= names, f"runbooks without an alert: {sorted(sections - names)}"


def test_inhibition_names_existing_alerts() -> None:
    config = yaml.safe_load((ROOT / "infra" / "alertmanager" / "alertmanager.yml").read_text())
    names = {rule["alert"] for rule in alerts()}
    for rule in config["inhibit_rules"]:
        for matcher in rule["source_matchers"] + rule["target_matchers"]:
            label, value = re.fullmatch(r'(\w+)=~?"?([^"]*)"?', matcher).groups()
            if label == "alertname":
                assert set(value.split("|")) <= names, matcher


def test_every_alert_has_a_promtool_test() -> None:
    tests = ROOT / "infra" / "prometheus" / "tests"
    tested = set()
    for path in tests.glob("*.yml"):
        tested |= set(re.findall(r"alertname: (\w+)", path.read_text()))
    untested = {rule["alert"] for rule in alerts()} - tested
    assert not untested, f"alerts without a promtool test: {sorted(untested)}"
