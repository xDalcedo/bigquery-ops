{{ config(materialized = 'view') }}

SELECT
    snapshot_date,
    {{ generate_asset_id('table_catalog', 'table_schema', 'table_name', canonicalize=false) }} as asset_id,
    table_catalog,
    table_schema,
    table_name,
    creation_time,
    total_rows,
    total_partitions,
    total_logical_bytes,
    active_logical_bytes,
    long_term_logical_bytes,
    current_physical_bytes,
    total_physical_bytes,
    active_physical_bytes,
    long_term_physical_bytes,
    time_travel_physical_bytes,
    storage_last_modified_time,
    fail_safe_physical_bytes,
    deleted,
    last_metadata_index_refresh_time,
    table_deletion_reason,
    table_deletion_time,
    _snapshot_timestamp,
    _run_id
FROM {{ ref('raw_bigquery__table_storage') }}
