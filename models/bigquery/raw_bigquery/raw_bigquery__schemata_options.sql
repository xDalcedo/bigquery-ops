{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    cluster_by = ["catalog_name", "schema_name"],
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    })
}}

WITH datasets AS (
    {% for project_id in var('bigquery_storage_projects') %}
        SELECT
            DATE({{ dbt.current_timestamp() }}) as snapshot_date,
            {{ dbt_utils.generate_surrogate_key(['catalog_name', 'schema_name' ]) }} as dataset_id,
            catalog_name,
            schema_name,
            option_name,
            option_type,
            option_value,
            {{ dbt.current_timestamp() }} as _snapshot_timestamp,
            '{{ var("run_id") }}' as _run_id,
        FROM
            `{{ project_id }}`.`region-{{ var('region') }}`.INFORMATION_SCHEMA.SCHEMATA_OPTIONS
        {% if not loop.last %}
            UNION ALL
        {% endif %}
    {% endfor %}
)
SELECT * FROM datasets