{{ config(materialized='table') }}

-- Top 10 repositories per day by new stars, shown under their current name.
with ranked as (
    select
        event_date,
        repo_id,
        stars,
        forks,
        prs_opened,
        active_actors,
        row_number() over (partition by event_date order by stars desc, repo_id) as daily_rank
    from {{ ref('gold_repo_daily_activity') }}
    where stars > 0
)

select
    r.event_date,
    r.daily_rank,
    r.repo_id,
    d.repo_name,
    r.stars,
    r.forks,
    r.prs_opened,
    r.active_actors
from ranked as r
left join {{ ref('dim_repo') }} as d
    on r.repo_id = d.repo_id
    and d.is_current
where r.daily_rank <= 10
