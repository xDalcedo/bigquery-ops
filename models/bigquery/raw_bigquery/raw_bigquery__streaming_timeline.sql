{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    cluster_by = ["project_id", "dataset_id", "table_id"],
    partition_by={
      "field": "start_timestamp",
      "data_type": "timestamp",
      "granularity": "day"
    })
}}

{#
  Streaming buffer statistics from INFORMATION_SCHEMA.STREAMING_TIMELINE_BY_PROJECT.
  Useful for monitoring streaming ingestion health and buffer sizes.
#}

WITH streaming_timeline AS (
    {% for project_id in var('bigquery_storage_projects') %}
        SELECT
            DATE({{ dbt.current_timestamp() }}) AS snapshot_date,
            '{{ project_id }}' AS source_project_id,
            start_timestamp,
            TIMESTAMP_ADD(start_timestamp, INTERVAL 1 MINUTE) AS end_timestamp,
            project_id,
            dataset_id,
            table_id,
            total_rows,
            total_input_bytes,
            total_requests,
            error_code,
            {{ dbt.current_timestamp() }} AS _snapshot_timestamp,
            '{{ var("run_id") }}' AS _run_id
        FROM
            `{{ project_id }}`.`region-{{ var('region') }}`.INFORMATION_SCHEMA.STREAMING_TIMELINE_BY_PROJECT
        WHERE
            start_timestamp BETWEEN TIMESTAMP_SUB({{ current_timestamp() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ current_timestamp() }}
        {% if not loop.last %}
            UNION ALL
        {% endif %}
    {% endfor %}
)
SELECT * FROM streaming_timeline
