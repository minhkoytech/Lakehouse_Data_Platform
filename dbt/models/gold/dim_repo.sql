{{ config(materialized='table') }}

{#-
  SCD Type 2 of repository names, derived from event history rather than a dbt snapshot:
  a snapshot only records the state it sees when it runs, while history rebuilt from events
  stays correct when old hours are backfilled or re-processed.
-#}

with hourly_names as (
    -- Shrink events to one row per repo, name and hour before the window functions.
    select
        repo_id,
        repo_name,
        min(created_at) as first_seen,
        max(created_at) as last_seen
    from {{ ref('silver_events') }}
    where repo_id is not null
    group by repo_id, repo_name, date_trunc('hour', created_at)
),

flagged as (
    select
        *,
        case
            when lag(repo_name) over (partition by repo_id order by first_seen, repo_name)
                is distinct from repo_name then 1
            else 0
        end as is_new_name
    from hourly_names
),

-- Gaps and islands: every name change starts a new version, even a rename back to an
-- older name.
islands as (
    select
        *,
        sum(is_new_name) over (
            partition by repo_id order by first_seen, repo_name
            rows between unbounded preceding and current row
        ) as version_number
    from flagged
),

versions as (
    select
        repo_id,
        version_number,
        repo_name,
        min(first_seen) as valid_from,
        max(last_seen) as last_seen
    from islands
    group by repo_id, version_number, repo_name
)

select
    to_hex(md5(to_utf8(cast(repo_id as varchar) || '|' || cast(version_number as varchar))))
        as repo_sk,
    repo_id,
    version_number,
    repo_name,
    valid_from,
    lead(valid_from) over (partition by repo_id order by version_number) as valid_to,
    lead(valid_from) over (partition by repo_id order by version_number) is null as is_current,
    last_seen
from versions
