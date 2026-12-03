{{ config(materialized='table') }}

-- Platform-wide activity per day and event type: the first chart to check when volumes move.
select
    event_date,
    event_type,
    count(*) as events,
    count(distinct actor_id) as actors,
    count(distinct repo_id) as repos
from {{ ref('silver_events') }}
group by event_date, event_type
