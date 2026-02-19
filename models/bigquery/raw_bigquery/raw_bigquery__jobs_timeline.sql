{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "period_start",
      "data_type": "timestamp",
      "granularity": "day"
    })
}}

{#
  Per-second slot usage from JOBS_TIMELINE_BY_PROJECT.
  Used for accurate slot utilization calculations.
  Each row represents one second of job execution.
#}

WITH timeline AS (
    {% for project_id in var('bigquery_compute_projects') %}
        SELECT
            DATE(job_creation_time) AS snapshot_date,
            job_creation_time,
            project_id,
            job_id,
            reservation_id,
            period_start,
            period_slot_ms,
            period_shuffle_ram_usage_ratio,
            state,
            {{ dbt.current_timestamp() }} AS _snapshot_timestamp,
            '{{ var("run_id") }}' AS _run_id
        FROM
            `{{ project_id }}`.`region-{{ var('region') }}`.INFORMATION_SCHEMA.JOBS_TIMELINE_BY_PROJECT
        WHERE
            job_creation_time BETWEEN TIMESTAMP_SUB({{ snapshot_timestamp() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ snapshot_timestamp() }}
            AND reservation_id IS NOT NULL
        {% if not loop.last %}
            UNION ALL
        {% endif %}
    {% endfor %}
)
SELECT * FROM timeline
