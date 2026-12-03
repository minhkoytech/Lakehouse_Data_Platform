{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['repo_id', 'event_date'],
        on_schema_change='append_new_columns',
        properties={"partitioning": "ARRAY['event_date']"}
    )
}}

{#-
  One row per repository and day. On each run, every day that received newly loaded
  events is recomputed in full from silver, so late or backfilled events land in the
  right day without double counting.
-#}

with
{% if is_incremental() %}
touched_days as (
    select distinct event_date
    from {{ ref('silver_events') }}
    where {{ loaded_since_watermark(target_column='last_ingested_at') }}
),
{% endif %}

events as (
    select *
    from {{ ref('silver_events') }}
    -- Events from hidden repositories (private forks) cannot be attributed to a repo.
    where repo_id is not null
    {% if is_incremental() %}
        and event_date in (select event_date from touched_days)
    {% endif %}
),

pull_requests as (
    select
        repo_id,
        event_date,
        count_if(action = 'opened') as prs_opened,
        count_if(is_merged) as prs_merged
    from {{ ref('silver_pull_request_events') }}
    {% if is_incremental() %}
    where event_date in (select event_date from touched_days)
    {% endif %}
    group by repo_id, event_date
),

activity as (
    select
        repo_id,
        event_date,
        count(*) as events,
        count_if(event_type = 'WatchEvent') as stars,
        count_if(event_type = 'ForkEvent') as forks,
        count_if(event_type = 'PushEvent') as pushes,
        count_if(event_type = 'IssuesEvent' and action = 'opened') as issues_opened,
        count_if(event_type = 'IssuesEvent' and action = 'closed') as issues_closed,
        count_if(event_type = 'ReleaseEvent') as releases,
        count(distinct actor_id) as active_actors,
        max(ingested_at) as last_ingested_at
    from events
    group by repo_id, event_date
)

select
    a.repo_id,
    a.event_date,
    a.events,
    a.stars,
    a.forks,
    a.pushes,
    coalesce(p.prs_opened, 0) as prs_opened,
    coalesce(p.prs_merged, 0) as prs_merged,
    a.issues_opened,
    a.issues_closed,
    a.releases,
    a.active_actors,
    a.last_ingested_at
from activity as a
left join pull_requests as p
    on a.repo_id = p.repo_id
    and a.event_date = p.event_date
