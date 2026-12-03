{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='event_id',
        on_schema_change='append_new_columns'
    )
}}

with deduplicated as (
    {{ deduplicated_bronze('ReleaseEvent') }}
)

select
    event_id,
    cast(json_extract_scalar(payload, '$.release.id') as bigint) as release_id,
    json_extract_scalar(payload, '$.release.tag_name') as tag_name,
    json_extract_scalar(payload, '$.release.name') as release_name,
    cast(json_extract_scalar(payload, '$.release.prerelease') as boolean) as is_prerelease,
    cast(json_extract_scalar(payload, '$.release.draft') as boolean) as is_draft,
    -- from_iso8601_timestamp returns timestamp(3); Iceberg only stores precision 6 or 9.
    cast(
        from_iso8601_timestamp(json_extract_scalar(payload, '$.release.published_at'))
        as timestamp(6) with time zone
    ) as published_at,
    repo_id,
    repo_name,
    actor_id,
    actor_login,
    created_at,
    cast(created_at as date) as event_date,
    ingested_at
from deduplicated
