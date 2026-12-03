{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='event_id',
        on_schema_change='append_new_columns',
        properties={
            "partitioning": "ARRAY['day(created_at)']",
            "sorted_by": "ARRAY['repo_id']"
        }
    )
}}

-- Sorted by repo_id: a day of 2024 data shrank from 170 MB to 87 MB after compaction and a
-- single-repo lookup read 70% fewer bytes (benchmarks/README.md).
-- One slim row per event. The payload stays in bronze: the per-type silver models parse
-- what they need from it, so MERGE here never has to hold large JSON documents in memory.
with deduplicated as (
    {{ deduplicated_bronze() }}
)

select
    event_id,
    event_type,
    json_extract_scalar(payload, '$.action') as action,
    actor_id,
    actor_login,
    repo_id,
    repo_name,
    org_login,
    is_public,
    created_at,
    cast(created_at as date) as event_date,
    ingest_hour,
    ingested_at
from deduplicated
