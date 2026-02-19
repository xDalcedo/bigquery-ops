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

WITH views AS (
    {% for project_id in var('bigquery_storage_projects') %}
        SELECT
            DATE({{ dbt.current_timestamp() }}) as snapshot_date,
            table_catalog,
            table_schema,
            table_name,
            view_definition,
            farm_fingerprint(coalesce(view_definition, '')) as definition_hash,
            {{ dbt.current_timestamp() }} as _snapshot_timestamp,
            '{{ var("run_id") }}' as _run_id,
        FROM
            `{{ project_id }}`.`region-{{ var('region') }}`.INFORMATION_SCHEMA.VIEWS
        WHERE
            table_schema not in ('INFORMATION_SCHEMA')
            and table_schema not like '__%'
        {% if not loop.last %}
            UNION ALL
        {% endif %}
    {% endfor %}
)
SELECT * FROM views
