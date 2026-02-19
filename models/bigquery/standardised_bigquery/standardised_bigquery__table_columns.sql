{{ config(materialized = 'view') }}

SELECT
    snapshot_date,
    {{ generate_asset_id('table_catalog', 'table_schema', 'table_name', canonicalize=false) }} as asset_id,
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
    _snapshot_timestamp,
    _run_id
FROM {{ ref('raw_bigquery__table_columns') }}
