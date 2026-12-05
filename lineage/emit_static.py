"""Send the lineage of the streaming path (streaming.yml) to an OpenLineage backend.

Each job is sent as one START event of a streaming job that keeps running. The run id is
derived from the job's definition: sending the same file again changes nothing in Marquez,
and a changed job shows up as a new run of it.

Usage: OPENLINEAGE_URL=http://localhost:5000 python lineage/emit_static.py [streaming.yml]
"""

from __future__ import annotations

import json
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path

import yaml
from openlineage.client import OpenLineageClient
from openlineage.client.event_v2 import InputDataset, Job, OutputDataset, Run, RunEvent, RunState
from openlineage.client.facet_v2 import (
    documentation_job,
    job_type_job,
    source_code_location_job,
)

REPO = "https://github.com/minhkoytech/Lakehouse_Data_Platform"
PRODUCER = f"{REPO}/tree/main/lineage"


def load(path: str | Path) -> dict:
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def run_id(namespace: str, job: dict) -> str:
    """Same definition, same id (UUID v5 of the job as canonical JSON)."""
    definition = json.dumps({"namespace": namespace, **job}, sort_keys=True)
    return str(uuid.uuid5(uuid.NAMESPACE_URL, definition))


def datasets(sources: dict[str, str], by_source: dict[str, list[str]], cls) -> list:
    return [
        cls(namespace=sources[source], name=name)
        for source, names in by_source.items()
        for name in names
    ]


def build_events(graph: dict, now: datetime | None = None) -> list[RunEvent]:
    now = now or datetime.now(UTC)
    namespace, sources = graph["namespace"], graph["sources"]
    events = []
    for job in graph["jobs"]:
        facets = {
            "jobType": job_type_job.JobTypeJobFacet(
                processingType="STREAMING", integration=job["integration"], jobType=job["type"]
            ),
            "documentation": documentation_job.DocumentationJobFacet(
                description=" ".join(job["description"].split())
            ),
            "sourceCodeLocation": source_code_location_job.SourceCodeLocationJobFacet(
                type="git",
                url=f"{REPO}/blob/main/{job['code']}",
                repoUrl=REPO,
                path=job["code"],
                branch="main",
            ),
        }
        events.append(
            RunEvent(
                eventType=RunState.START,
                eventTime=now.isoformat(),
                run=Run(runId=run_id(namespace, job)),
                job=Job(namespace=namespace, name=job["name"], facets=facets),
                producer=PRODUCER,
                inputs=datasets(sources, job.get("inputs", {}), InputDataset),
                outputs=datasets(sources, job.get("outputs", {}), OutputDataset),
            )
        )
    return events


def main() -> None:
    path = sys.argv[1] if len(sys.argv) > 1 else Path(__file__).with_name("streaming.yml")
    events = build_events(load(path))
    # Reads OPENLINEAGE_URL (and the other OPENLINEAGE_* settings) from the environment.
    client = OpenLineageClient()
    for event in events:
        client.emit(event)
        print(
            f"sent {event.job.name}: {len(event.inputs)} inputs, {len(event.outputs)} outputs",
            flush=True,
        )


if __name__ == "__main__":
    main()
