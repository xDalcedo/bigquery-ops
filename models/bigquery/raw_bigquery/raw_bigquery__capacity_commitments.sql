{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    })
}}

WITH capacity_commitments AS (
    {% for project_id in var('bigquery_compute_projects') %}
        SELECT
            DATE({{ dbt.current_timestamp() }}) AS snapshot_date,
            '{{ project_id }}' AS admin_project_id,
            project_id,
            capacity_commitment_id,
            commitment_plan,
            state,
            slot_count,
            edition,
            is_flat_rate,
            renewal_plan,
            {{ dbt.current_timestamp() }} AS _snapshot_timestamp,
            '{{ var("run_id") }}' AS _run_id
        FROM
            `{{ project_id }}`.`region-{{ var('region') }}`.INFORMATION_SCHEMA.CAPACITY_COMMITMENTS
        {% if not loop.last %}
            UNION ALL
        {% endif %}
    {% endfor %}
)
SELECT * FROM capacity_commitments
