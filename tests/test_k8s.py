"""The Kubernetes setup (k8s/) stays in step with docker-compose.yml.

Both run the same batch lakehouse, so the DAGs, jobs and dbt project must not care which one
they run on: same Service names as Compose hostnames, same host ports, same image versions,
same Spark catalog settings. The kind smoke test in CI checks that it all runs; these check
the files without a cluster.
"""

from __future__ import annotations

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
K8S = ROOT / "k8s"
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]
AIRFLOW_VALUES = yaml.safe_load((K8S / "helm" / "airflow-values.yaml").read_text())
TRINO_VALUES = yaml.safe_load((K8S / "helm" / "trino-values.yaml").read_text())
# Helm release names (terraform/platform/charts.tf): the chart names its Services after them.
HELM_SERVICES = {"trino", "airflow-api-server"}
# Where the two setups name the same thing differently.
COMPOSE_NAME = {"airflow-api-server": "airflow-apiserver"}


def base_objects() -> list[dict]:
    objects = []
    for path in sorted((K8S / "base").glob("*.yaml")):
        if path.name != "kustomization.yaml":
            objects += [doc for doc in yaml.safe_load_all(path.read_text()) if doc]
    return objects


def containers() -> list[dict]:
    found = []
    for obj in base_objects():
        spec = obj.get("spec", {})
        pod = spec.get("template", {}).get("spec", {})
        found += pod.get("containers", []) + pod.get("initContainers", [])
    return found


def node_ports() -> dict[int, str]:
    """NodePort -> name of the Service that owns it."""
    ports = {}
    for obj in base_objects():
        if obj["kind"] == "Service":
            for port in obj["spec"]["ports"]:
                if "nodePort" in port:
                    ports[port["nodePort"]] = obj["metadata"]["name"]
    ports[TRINO_VALUES["service"]["nodePort"]] = "trino"
    for port in AIRFLOW_VALUES["apiServer"]["service"]["ports"]:
        ports[port["nodePort"]] = "airflow-api-server"
    return ports


def compose_host_ports(service: str) -> set[int]:
    return {int(p.split(":")[1]) for p in COMPOSE[service].get("ports", [])}


def spark_conf(path: Path) -> list[str]:
    lines = path.read_text().splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("# ---- Iceberg"))
    return lines[start:]


def test_spark_catalog_and_storage_settings_match_compose() -> None:
    assert spark_conf(K8S / "base" / "spark-defaults.conf") == spark_conf(
        ROOT / "infra" / "spark" / "spark-defaults.conf"
    )


def test_every_host_port_reaches_the_same_service_as_in_compose() -> None:
    kind = yaml.safe_load((K8S / "kind-cluster.yaml").read_text())
    mappings = kind["nodes"][0]["extraPortMappings"]
    owners = node_ports()
    for mapping in mappings:
        assert mapping["listenAddress"] == "127.0.0.1", mapping
        service = owners[mapping["containerPort"]]
        compose_service = COMPOSE_NAME.get(service, service)
        assert mapping["hostPort"] in compose_host_ports(compose_service), mapping
    assert len(mappings) == len(owners), "a NodePort without a host port, or the reverse"


def test_service_names_are_the_compose_hostnames_the_code_uses() -> None:
    services = {o["metadata"]["name"] for o in base_objects() if o["kind"] == "Service"}
    services |= HELM_SERVICES
    env = {e["name"]: e["value"] for e in AIRFLOW_VALUES["env"]}
    hosts = {
        re.match(r"sc://([\w-]+):", env["SPARK_REMOTE"]).group(1),
        env["TRINO_HOST"],
    }
    for config in (
        (K8S / "base" / "spark-defaults.conf").read_text(),
        TRINO_VALUES["catalogs"]["lake"],
    ):
        hosts |= set(re.findall(r"http://([\w-]+):", config))
    assert hosts <= services, hosts - services
    for host in hosts:
        assert host in COMPOSE, f"{host} is not a Compose service"


def test_airflow_gets_the_settings_the_dags_read() -> None:
    compose_env = COMPOSE["airflow-scheduler"]["environment"]
    env = {e["name"]: e["value"] for e in AIRFLOW_VALUES["env"]}
    for name in ("SPARK_REMOTE", "TRINO_HOST", "TRINO_PORT", "DBT_PROFILES_DIR"):
        assert name in env, name
        assert name in compose_env, name
    assert env["TRINO_PORT"] == compose_env["TRINO_PORT"]
    assert env["DBT_PROFILES_DIR"] == compose_env["DBT_PROFILES_DIR"]


def test_images_are_pinned_and_match_compose() -> None:
    compose_images = {s["image"] for s in COMPOSE.values() if "image" in s}
    for container in containers():
        image = container["image"]
        assert re.search(r":[\w.-]+$", image) and not image.endswith(":latest"), image
        assert image in compose_images, f"{image} differs from docker-compose.yml"
    assert f"trinodb/trino:{TRINO_VALUES['image']['tag']}" == COMPOSE["trino"]["image"]
    assert AIRFLOW_VALUES["airflowVersion"] == COMPOSE["airflow-scheduler"]["image"].split(":")[1]


def test_every_container_has_requests_and_a_memory_limit() -> None:
    for container in containers():
        resources = container.get("resources", {})
        assert resources.get("requests"), container["name"]
        assert resources.get("limits", {}).get("memory"), container["name"]
    for role in ("coordinator", "worker"):
        assert TRINO_VALUES[role]["resources"]["limits"]["memory"], role
    for component in ("apiServer", "scheduler", "dagProcessor"):
        assert AIRFLOW_VALUES[component]["resources"]["limits"]["memory"], component
    assert AIRFLOW_VALUES["workers"]["kubernetes"]["resources"]["limits"]["memory"]


def test_the_task_log_bucket_is_created() -> None:
    job = next(o for o in base_objects() if o["metadata"]["name"] == "storage-init")
    script = job["spec"]["template"]["spec"]["containers"][0]["args"][0]
    buckets = re.search(r"for bucket in ([\w -]+); do", script).group(1).split()
    log_folder = AIRFLOW_VALUES["config"]["logging"]["remote_base_log_folder"]
    assert log_folder.removeprefix("s3://").split("/")[0] in buckets
    assert {"raw", "warehouse"} <= set(buckets)
