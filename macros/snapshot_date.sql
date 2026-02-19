{% macro snapshot_date() -%}
    DATE_SUB(CURRENT_DATE(), INTERVAL {{ var('snapshot_backfill_days', 0) }} DAY)
{% endmacro %}

{% macro snapshot_timestamp() -%}
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {{ var('snapshot_backfill_days', 0) }} DAY)
{% endmacro %}

{% macro from_latest_snapshot(node, snapshot_field = 'snapshot_date') -%}
    {{ snapshot_field }} = (SELECT MAX({{ snapshot_field }}) FROM {{ node }} WHERE snapshot_date <= DATE_SUB(CURRENT_DATE(), INTERVAL {{ var('snapshot_backfill_days', 0) }} DAY))
{% endmacro %}

{% macro current_timestamp() -%}
    TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {{ var('snapshot_backfill_days', 0) }} DAY)
{% endmacro %}

{% macro current_date() -%}
    DATE_SUB(CURRENT_DATE(), INTERVAL {{ var('snapshot_backfill_days', 0) }} DAY)
{% endmacro %}

{% macro analytics_date() -%}
    DATE(TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {{ var('analytics_lookback_hours', 0) }} HOUR))
{% endmacro %}