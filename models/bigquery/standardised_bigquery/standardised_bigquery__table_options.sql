{{ config(materialized = 'view') }}

SELECT
    snapshot_date,
    {{ generate_asset_id('table_catalog', 'table_schema', 'table_name', canonicalize=false) }} as asset_id,
    table_catalog,
    table_schema,
    table_name,
    option_name,
    option_type,
    option_value,
    _snapshot_timestamp,
    _run_id
FROM {{ ref('raw_bigquery__table_options') }}
