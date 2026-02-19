{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    cluster_by = ["table_catalog", "table_schema", "table_name"],
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    })
}}

WITH table_columns AS (
    {% for project_id in var('bigquery_storage_projects') %}
        SELECT
            DATE({{ dbt.current_timestamp() }}) as snapshot_date,
            {{ dbt_utils.generate_surrogate_key(['table_catalog', 'table_schema', 'table_name', 'column_name']) }} as column_id,
            table_catalog,
            table_schema,
            table_name,
            column_name,
            ordinal_position,
            is_nullable,
            data_type,
            is_system_defined,
            is_partitioning_column,
            clustering_ordinal_position,
            column_default,
            rounding_mode,
            policy_tags,
            {{ dbt.current_timestamp() }} as _snapshot_timestamp,
            '{{ var("run_id") }}' as _run_id,
        FROM
            `{{ project_id }}`.`region-{{ var('region') }}`.INFORMATION_SCHEMA.COLUMNS
        {% if not loop.last %}
            UNION ALL
        {% endif %}
    {% endfor %}
)
SELECT * FROM table_columns