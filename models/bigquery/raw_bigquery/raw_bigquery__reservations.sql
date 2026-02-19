{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    })
}}

WITH reservations AS (
    {% for project_id in var('bigquery_compute_projects') %}
        SELECT
            DATE({{ dbt.current_timestamp() }}) AS snapshot_date,
            '{{ project_id }}' AS admin_project_id,
            CONCAT("{{ project_id }}", ":", "{{ var('region') }}", ".", reservation_name) AS reservation_id,
            project_id,
            reservation_name,
            ignore_idle_slots,
            slot_capacity,
            target_job_concurrency,
            autoscale,
            edition,
            {{ dbt.current_timestamp() }} AS _snapshot_timestamp,
            '{{ var("run_id") }}' AS _run_id
        FROM
            `{{ project_id }}`.`region-{{ var('region') }}`.INFORMATION_SCHEMA.RESERVATIONS
        {% if not loop.last %}
            UNION ALL
        {% endif %}
    {% endfor %}
)
SELECT * FROM reservations
