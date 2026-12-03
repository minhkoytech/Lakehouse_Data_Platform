{#-
  Bronze rows an incremental model has not processed yet, one copy per event_id.

  The same event can sit in two hourly files; the most recently loaded copy wins. Bronze is
  unique per hour, so (event_id, ingested_at) picks exactly one row. The latest copy is
  found on narrow columns and joined back, so Trino never keeps payloads in a hash table:
  ranking full rows ran out of memory (EXCEEDED_LOCAL_MEMORY_LIMIT) on a 24-hour backfill.
-#}
{% macro deduplicated_bronze(event_type=none) -%}
with loaded as (
    select *
    from {{ source('bronze', 'gh_events') }}
    where true
    {%- if event_type %}
        and event_type = '{{ event_type }}'
    {%- endif %}
    {%- if is_incremental() %}
        and {{ loaded_since_watermark() }}
    {%- endif %}
),

latest_copy as (
    select event_id, max(ingested_at) as ingested_at
    from loaded
    group by event_id
)

select loaded.*
from loaded
inner join latest_copy
    on loaded.event_id = latest_copy.event_id
    and loaded.ingested_at = latest_copy.ingested_at
{%- endmacro %}
