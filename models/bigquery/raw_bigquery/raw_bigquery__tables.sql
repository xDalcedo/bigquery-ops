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

WITH tables AS (
    {% for project_id in var('bigquery_storage_projects') %}
        SELECT
            DATE({{ dbt.current_timestamp() }}) as snapshot_date,
            table_catalog,
            table_schema,
            table_name,
            table_type,
            managed_table_type,
            is_insertable_into,
            is_change_history_enabled,
            creation_time,
            base_table_catalog,
            base_table_schema,
            base_table_name,
            ddl,
            farm_fingerprint(coalesce(ddl, '')) as schema_hash,
            {{ dbt.current_timestamp() }} as _snapshot_timestamp,
            '{{ var("run_id") }}' as _run_id,
        FROM
            `{{ project_id }}`.`region-{{ var('region') }}`.INFORMATION_SCHEMA.TABLES
        {% if not loop.last %}
            UNION ALL
        {% endif %}
    {% endfor %}
)
SELECT * FROM tables