{{ config(materialized = 'view') }}

SELECT
    snapshot_date,
    {{ dbt_utils.generate_surrogate_key(['catalog_name', 'schema_name' ]) }} as dataset_id,
    catalog_name,
    schema_name,
    creation_time,
    last_modified_time,
    `location`,
    _snapshot_timestamp,
    _run_id
FROM {{ ref('raw_bigquery__schemata') }}
