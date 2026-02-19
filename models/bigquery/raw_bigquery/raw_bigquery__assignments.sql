{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    })
}}

WITH assignments AS (
    {% for project_id in var('bigquery_compute_projects') %}
        SELECT
            DATE({{ dbt.current_timestamp() }}) AS snapshot_date,
            '{{ project_id }}' AS admin_project_id,
            project_id,
            assignment_id,
            reservation_name,
            job_type,
            assignee_id,
            assignee_type,
            {{ dbt.current_timestamp() }} AS _snapshot_timestamp,
            '{{ var("run_id") }}' AS _run_id
        FROM
            `{{ project_id }}`.`region-{{ var('region') }}`.INFORMATION_SCHEMA.ASSIGNMENTS
        {% if not loop.last %}
            UNION ALL
        {% endif %}
    {% endfor %}
)
SELECT * FROM assignments
