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
    {{ deduplicated_bronze('PullRequestEvent') }}
)

select
    event_id,
    json_extract_scalar(payload, '$.action') as action,
    cast(json_extract_scalar(payload, '$.pull_request.id') as bigint) as pull_request_id,
    cast(json_extract_scalar(payload, '$.number') as integer) as pr_number,
    -- Schema drift: newer GH Archive data has action "merged"; older data reports
    -- action "closed" with pull_request.merged = true.
    coalesce(
        json_extract_scalar(payload, '$.action') = 'merged'
        or (
            json_extract_scalar(payload, '$.action') = 'closed'
            and json_extract_scalar(payload, '$.pull_request.merged') = 'true'
        ),
        false
    ) as is_merged,
    json_extract_scalar(payload, '$.pull_request.head.ref') as head_ref,
    json_extract_scalar(payload, '$.pull_request.base.ref') as base_ref,
    repo_id,
    repo_name,
    actor_id,
    actor_login,
    created_at,
    cast(created_at as date) as event_date,
    ingested_at
from deduplicated
