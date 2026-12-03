{#-
  Rows loaded after the target's watermark. The watermark is load time (ingested_at), not
  event time, so backfilling an old hour still flows through: its events are old, but they
  were loaded just now.
-#}
{% macro loaded_since_watermark(column='ingested_at', target_column='ingested_at') -%}
    {{ column }} > (
        select coalesce(max({{ target_column }}), timestamp '1970-01-01 00:00:00 UTC')
        from {{ this }}
    ) - interval '{{ var("watermark_overlap_minutes") }}' minute
{%- endmacro %}
