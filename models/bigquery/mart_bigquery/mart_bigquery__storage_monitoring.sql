{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    })
}}

WITH tracked_tables AS (
    SELECT DISTINCT asset_id
    FROM {{ ref('mart_bigquery__sys_tracking') }}
    WHERE {{ from_latest_snapshot(ref('mart_bigquery__sys_tracking')) }}
),

current_storage AS (
    SELECT
        snapshot_date,
        asset_id,
        table_catalog,
        table_schema,
        table_name,
        creation_time,
        total_rows,
        total_partitions,
        total_logical_bytes,
        active_logical_bytes,
        long_term_logical_bytes,
        storage_last_modified_time,
        deleted,
        _snapshot_timestamp
    FROM {{ ref('standardised_bigquery__table_storage') }}
    WHERE {{ from_latest_snapshot(ref('standardised_bigquery__table_storage')) }}
),

previous_storage AS (
    SELECT
        snapshot_date,
        asset_id,
        total_rows,
        total_partitions,
        total_logical_bytes,
        active_logical_bytes,
        storage_last_modified_time
    FROM {{ ref('standardised_bigquery__table_storage') }}
    WHERE snapshot_date = DATE_SUB((SELECT MAX(snapshot_date) FROM {{ ref('standardised_bigquery__table_storage') }} WHERE snapshot_date <= {{ snapshot_date() }}), INTERVAL 1 DAY)
),

storage_with_changes AS (
    SELECT
        curr.snapshot_date,
        curr.asset_id,
        curr.table_catalog,
        curr.table_schema,
        curr.table_name,
        curr.creation_time,
        curr.deleted,

        -- Current metrics
        curr.total_rows,
        curr.total_partitions,
        curr.total_logical_bytes,
        curr.active_logical_bytes,
        curr.long_term_logical_bytes,
        curr.storage_last_modified_time,

        -- Previous metrics
        prev.total_rows AS prev_total_rows,
        prev.total_partitions AS prev_total_partitions,
        prev.total_logical_bytes AS prev_total_logical_bytes,
        prev.storage_last_modified_time AS prev_storage_last_modified_time,

        -- Row changes
        curr.total_rows - COALESCE(prev.total_rows, 0) AS rows_delta,
        SAFE_DIVIDE(curr.total_rows - COALESCE(prev.total_rows, 0), NULLIF(prev.total_rows, 0)) AS rows_change_pct,

        -- Partition changes
        curr.total_partitions - COALESCE(prev.total_partitions, 0) AS partitions_delta,

        -- Byte changes
        curr.total_logical_bytes - COALESCE(prev.total_logical_bytes, 0) AS bytes_delta,
        SAFE_DIVIDE(curr.total_logical_bytes - COALESCE(prev.total_logical_bytes, 0), NULLIF(prev.total_logical_bytes, 0)) AS bytes_change_pct,

        -- Freshness metrics
        DATE_DIFF({{ current_date() }}, DATE(curr.storage_last_modified_time), DAY) AS days_since_last_modified,
        TIMESTAMP_DIFF({{ current_timestamp() }}, curr.storage_last_modified_time, HOUR) AS hours_since_last_modified,

        -- Modification detected this snapshot
        CASE
            WHEN prev.storage_last_modified_time IS NULL THEN TRUE
            WHEN curr.storage_last_modified_time > prev.storage_last_modified_time THEN TRUE
            ELSE FALSE
        END AS was_modified,

        curr._snapshot_timestamp

    FROM current_storage curr
    LEFT JOIN previous_storage prev ON curr.asset_id = prev.asset_id
)

SELECT
    s.snapshot_date,
    s.asset_id,
    s.table_catalog,
    s.table_schema,
    s.table_name,
    s.creation_time,
    s.deleted,

    s.total_rows,
    s.total_partitions,
    s.total_logical_bytes,
    s.active_logical_bytes,
    s.long_term_logical_bytes,
    s.storage_last_modified_time,

    s.prev_total_rows,
    s.prev_total_partitions,
    s.prev_total_logical_bytes,
    s.prev_storage_last_modified_time,

    s.rows_delta,
    s.rows_change_pct,
    s.partitions_delta,
    s.bytes_delta,
    s.bytes_change_pct,

    s.days_since_last_modified,
    s.hours_since_last_modified,
    s.was_modified,

    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id

FROM storage_with_changes s
INNER JOIN tracked_tables t ON s.asset_id = t.asset_id
WHERE s.deleted = FALSE
