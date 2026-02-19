{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    cluster_by = ["table_catalog", "table_schema"],
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    })
}}

WITH table_options AS (
    {% for project_id in var('bigquery_storage_projects') %}
        SELECT
            DATE({{ dbt.current_timestamp() }}) as snapshot_date,
            table_catalog,
            table_schema,
            table_name,
            option_name,
            option_type,
            option_value,
            {{ dbt.current_timestamp() }} as _snapshot_timestamp,
            '{{ var("run_id") }}' as _run_id,
        FROM
            `{{ project_id }}`.`region-{{ var('region') }}`.INFORMATION_SCHEMA.TABLE_OPTIONS
        {% if not loop.last %}
            UNION ALL
        {% endif %}
    {% endfor %}
)
SELECT * FROM table_options