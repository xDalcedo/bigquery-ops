{{ config(materialized = 'view') }}

SELECT
    snapshot_date,
    {{ generate_asset_id('table_catalog', 'table_schema', 'table_name', canonicalize=false) }} as asset_id,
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
    _snapshot_timestamp,
    _run_id
FROM {{ ref('raw_bigquery__tables') }}
