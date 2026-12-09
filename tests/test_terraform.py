"""Terraform (terraform/) deploys exactly what k8s/ describes, and keeps secrets out of its state.

`terraform test` checks the configurations themselves with mocked providers, and the kind
smoke test in CI applies them for real; these check how they fit the rest of the repository,
without Terraform installed.
"""

from __future__ import annotations

import re
import subprocess
from collections.abc import Iterator
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
TF = ROOT / "terraform"
K8S = ROOT / "k8s"


def walk(node: object) -> Iterator[tuple[str, object]]:
    """Every (key, value) pair in a parsed YAML document, at any depth."""
    if isinstance(node, dict):
        for key, value in node.items():
            yield key, value
            yield from walk(value)
    elif isinstance(node, list):
        for item in node:
            yield from walk(item)


def referenced_secrets() -> set[str]:
    """Names of the secrets that the manifests, the chart values and Spark read."""
    documents = []
    for path in sorted((K8S / "base").glob("*.yaml")) + sorted((K8S / "helm").glob("*.yaml")):
        documents += [doc for doc in yaml.safe_load_all(path.read_text()) if doc]
    names = set()
    for document in documents:
        for key, value in walk(document):
            if key in {"secretKeyRef", "secretRef"} and isinstance(value, dict):
                names.add(value["name"])
            elif key.endswith("SecretName") and isinstance(value, str):
                names.add(value)
            elif key == "extraEnvFrom" and isinstance(value, str):  # a YAML string in the chart
                names |= {v["name"] for k, v in walk(yaml.safe_load(value)) if k == "secretRef"}
    spark_conf = (K8S / "base" / "spark-defaults.conf").read_text()
    names |= set(
        re.findall(r"^spark\.kubernetes\.executor\.secretKeyRef\.\S+\s+([\w-]+):", spark_conf, re.M)
    )
    return names


def terraform_secrets() -> set[str]:
    main = (TF / "platform" / "main.tf").read_text()
    block = re.search(r'resource "kubernetes_secret_v1" "this" \{.*?toset\(\[(.*?)\]\)', main, re.S)
    assert block, "kubernetes_secret_v1.this with a for_each list not found in main.tf"
    return set(re.findall(r'"([\w-]+)"', block.group(1)))


def test_terraform_creates_every_secret_the_workloads_read() -> None:
    referenced = referenced_secrets()
    assert {"lakehouse-s3", "airflow-admin", "airflow-metadata"} <= referenced  # the walk works
    assert referenced == terraform_secrets()


def test_secret_values_go_only_to_write_only_arguments() -> None:
    main = (TF / "platform" / "main.tf").read_text()
    charts = (TF / "platform" / "charts.tf").read_text()
    # `data`, `set_sensitive` and `set_wo` would all store or re-send values through Helm or
    # the state; `data_wo` does neither.
    assert not re.search(r"^\s*(data|binary_data)\s*=", main, re.M)
    assert "set_sensitive" not in charts and "set_wo" not in charts
    variables = (TF / "platform" / "variables.tf").read_text()
    for name, body in re.findall(r'variable "(\w+)" \{(.*?)\n\}', variables, re.S):
        if "sensitive   = true" in body or "sensitive = true" in body:
            assert re.search(r"ephemeral\s*=\s*true", body), (
                f"{name} is sensitive but not ephemeral"
            )


def test_up_sh_passes_every_secret_variable() -> None:
    variables = (TF / "platform" / "variables.tf").read_text()
    ephemeral = {
        name
        for name, body in re.findall(r'variable "(\w+)" \{(.*?)\n\}', variables, re.S)
        if re.search(r"ephemeral\s*=\s*true", body)
    }
    up = (K8S / "up.sh").read_text()
    assert ephemeral == set(re.findall(r"export TF_VAR_(\w+)=", up)) - {"airflow_admin_user"}


def test_only_terraform_changes_the_cluster() -> None:
    # One way in: up.sh builds and loads images, Terraform applies everything else.
    up = (K8S / "up.sh").read_text()
    assert not re.search(r"kubectl (apply|create|delete)|helm (upgrade|install)|kind create", up)


def test_providers_are_pinned_and_locked_for_ci_and_laptops() -> None:
    for config in ("cluster", "platform"):
        versions = (TF / config / "versions.tf").read_text()
        pinned = re.findall(r'\bversion\s*=\s*"([^"]+)"', versions)  # not required_version
        assert pinned and all(re.fullmatch(r"\d+\.\d+\.\d+", v) for v in pinned), config
        lock = (TF / config / ".terraform.lock.hcl").read_text()
        providers = re.findall(r'^provider "registry\.terraform\.io/([\w-]+/[\w-]+)"', lock, re.M)
        assert len(providers) == len(pinned), config
        # One h1: hash per platform: Linux (CI), Windows and macOS (laptops).
        for block in lock.split('provider "')[1:]:
            assert block.count('"h1:') >= 4, f"{config}: {block.splitlines()[0]}"


def test_state_and_plans_are_not_committed() -> None:
    # The cluster's state holds its admin key.
    paths = [
        "terraform/cluster/terraform.tfstate",
        "terraform/platform/terraform.tfstate.backup",
        "terraform/platform/tfplan",
        "terraform/cluster/.terraform/providers",
        "terraform/cluster/lakehouse-config",
    ]
    result = subprocess.run(
        ["git", "check-ignore", *paths], cwd=ROOT, capture_output=True, text=True
    )
    assert sorted(result.stdout.split()) == sorted(paths)
