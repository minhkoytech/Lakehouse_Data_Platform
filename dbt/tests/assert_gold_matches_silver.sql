-- Reconciliation: per day, gold must hold exactly the repository events silver has.
with silver as (
    select event_date, count(*) as events
    from {{ ref('silver_events') }}
    where repo_id is not null
    group by event_date
),

gold as (
    select event_date, sum(events) as events
    from {{ ref('gold_repo_daily_activity') }}
    group by event_date
)

select
    coalesce(s.event_date, g.event_date) as event_date,
    s.events as silver_events,
    g.events as gold_events
from silver as s
full outer join gold as g on s.event_date = g.event_date
where s.events is distinct from g.events
