{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    })
}}

WITH storage_history AS (
    SELECT
        snapshot_date,
        asset_id,
        table_catalog,
        table_schema,
        table_name,
        total_rows,
        total_partitions,
        total_logical_bytes,
        rows_delta,
        rows_change_pct,
        partitions_delta,
        bytes_delta,
        bytes_change_pct,
        days_since_last_modified,
        was_modified
    FROM {{ ref('mart_bigquery__storage_monitoring') }}
    WHERE snapshot_date >= DATE_SUB({{ snapshot_date() }}, INTERVAL 30 DAY)
),

current_snapshot AS (
    SELECT *
    FROM storage_history
    WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM storage_history WHERE snapshot_date <= {{ snapshot_date() }})
),

historical_stats AS (
    SELECT
        asset_id,
        AVG(ABS(rows_delta)) AS avg_rows_delta,
        STDDEV(rows_delta) AS stddev_rows_delta,
        AVG(ABS(bytes_delta)) AS avg_bytes_delta,
        STDDEV(bytes_delta) AS stddev_bytes_delta,
        AVG(CASE WHEN was_modified THEN 1 ELSE 0 END) AS modification_frequency,
        COUNT(*) AS history_days
    FROM storage_history
    WHERE snapshot_date < (SELECT MAX(snapshot_date) FROM storage_history WHERE snapshot_date <= {{ snapshot_date() }})
    GROUP BY asset_id
),

anomaly_detection AS (
    SELECT
        curr.snapshot_date,
        curr.asset_id,
        curr.table_catalog,
        curr.table_schema,
        curr.table_name,
        curr.total_rows,
        curr.total_partitions,
        curr.total_logical_bytes,
        curr.rows_delta,
        curr.rows_change_pct,
        curr.partitions_delta,
        curr.bytes_delta,
        curr.bytes_change_pct,
        curr.days_since_last_modified,
        curr.was_modified,

        hist.avg_rows_delta,
        hist.stddev_rows_delta,
        hist.avg_bytes_delta,
        hist.stddev_bytes_delta,
        hist.modification_frequency,
        hist.history_days,

        -- Z-scores for anomaly detection
        SAFE_DIVIDE(curr.rows_delta - hist.avg_rows_delta, NULLIF(hist.stddev_rows_delta, 0)) AS rows_zscore,
        SAFE_DIVIDE(curr.bytes_delta - hist.avg_bytes_delta, NULLIF(hist.stddev_bytes_delta, 0)) AS bytes_zscore,

        -- Backfill indicators
        CASE
            WHEN curr.partitions_delta > 1 THEN TRUE
            WHEN curr.rows_change_pct > 0.5 AND curr.rows_delta > 1000000 THEN TRUE
            WHEN curr.bytes_change_pct > 0.5 AND curr.bytes_delta > 1073741824 THEN TRUE  -- 1GB
            ELSE FALSE
        END AS is_potential_backfill,

        -- Anomaly flags
        CASE
            WHEN hist.history_days < 7 THEN FALSE  -- Not enough history
            WHEN ABS(SAFE_DIVIDE(curr.rows_delta - hist.avg_rows_delta, NULLIF(hist.stddev_rows_delta, 0))) > 3 THEN TRUE
            WHEN ABS(SAFE_DIVIDE(curr.bytes_delta - hist.avg_bytes_delta, NULLIF(hist.stddev_bytes_delta, 0))) > 3 THEN TRUE
            ELSE FALSE
        END AS is_anomaly,

        -- Data loss detection
        CASE
            WHEN curr.rows_delta < 0 AND ABS(curr.rows_change_pct) > 0.1 THEN TRUE
            WHEN curr.bytes_delta < 0 AND ABS(curr.bytes_change_pct) > 0.1 THEN TRUE
            ELSE FALSE
        END AS is_potential_data_loss,

        -- Freshness anomaly (not updated when expected)
        CASE
            WHEN hist.modification_frequency > 0.8 AND curr.was_modified = FALSE THEN TRUE
            WHEN hist.modification_frequency > 0.5 AND curr.days_since_last_modified > 3 THEN TRUE
            ELSE FALSE
        END AS is_freshness_anomaly

    FROM current_snapshot curr
    LEFT JOIN historical_stats hist ON curr.asset_id = hist.asset_id
    WHERE history_days > 7
)

SELECT
    snapshot_date,
    asset_id,
    table_catalog,
    table_schema,
    table_name,
    total_rows,
    total_partitions,
    total_logical_bytes,
    rows_delta,
    rows_change_pct,
    partitions_delta,
    bytes_delta,
    bytes_change_pct,
    days_since_last_modified,
    was_modified,

    avg_rows_delta,
    stddev_rows_delta,
    avg_bytes_delta,
    stddev_bytes_delta,
    modification_frequency,
    history_days,

    rows_zscore,
    bytes_zscore,

    is_potential_backfill,
    is_anomaly,
    is_potential_data_loss,
    is_freshness_anomaly,

    -- Summary flag
    (is_potential_backfill OR is_anomaly OR is_potential_data_loss OR is_freshness_anomaly) AS has_alert,

    -- Alert type for filtering
    CASE
        WHEN is_potential_data_loss THEN 'DATA_LOSS'
        WHEN is_freshness_anomaly THEN 'FRESHNESS'
        WHEN is_potential_backfill THEN 'BACKFILL'
        WHEN is_anomaly THEN 'ANOMALY'
        ELSE NULL
    END AS primary_alert_type,

    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id

FROM anomaly_detection
WHERE 
    is_potential_data_loss IS TRUE
    OR is_freshness_anomaly IS TRUE
    OR is_potential_backfill IS TRUE
    OR is_anomaly IS TRUE
