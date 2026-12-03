{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='event_id',
        on_schema_change='append_new_columns',
        properties={"partitioning": "ARRAY['day(created_at)']"}
    )
}}

with deduplicated as (
    {{ deduplicated_bronze('IssuesEvent') }}
)

select
    event_id,
    json_extract_scalar(payload, '$.action') as action,
    cast(json_extract_scalar(payload, '$.issue.id') as bigint) as issue_id,
    cast(json_extract_scalar(payload, '$.issue.number') as integer) as issue_number,
    json_extract_scalar(payload, '$.issue.state') as issue_state,
    json_extract_scalar(payload, '$.issue.title') as issue_title,
    json_array_length(json_extract(payload, '$.issue.labels')) as label_count,
    repo_id,
    repo_name,
    actor_id,
    actor_login,
    created_at,
    cast(created_at as date) as event_date,
    ingested_at
from deduplicated
