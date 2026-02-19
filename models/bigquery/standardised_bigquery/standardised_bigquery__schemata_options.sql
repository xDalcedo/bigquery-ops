{{ config(materialized = 'view') }}

SELECT
    snapshot_date,
    {{ dbt_utils.generate_surrogate_key(['catalog_name', 'schema_name' ]) }} as dataset_id,
    catalog_name,
    schema_name,
    option_name,
    option_type,
    option_value,
    _snapshot_timestamp,
    _run_id
FROM {{ ref('raw_bigquery__schemata_options') }}
