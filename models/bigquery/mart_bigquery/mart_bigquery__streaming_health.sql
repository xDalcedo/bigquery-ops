{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    cluster_by = ["project_id", "dataset_id", "table_id"],
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    }
) }}

{#
  Streaming ingestion health monitoring.
  Tracks throughput, errors, and detects anomalies in streaming pipelines.
#}

WITH daily_streaming AS (
    SELECT
        DATE(start_timestamp) AS snapshot_date,
        project_id,
        dataset_id,
        table_id,
        COUNT(*) AS interval_count,
        SUM(total_requests) AS total_requests,
        SUM(total_rows) AS total_rows_ingested,
        SUM(total_input_bytes) AS total_bytes_ingested,
        SUM(CASE WHEN error_code IS NOT NULL THEN 1 ELSE 0 END) AS error_count,
        SUM(CASE WHEN error_code IS NOT NULL THEN total_rows ELSE 0 END) AS failed_rows,
        ARRAY_AGG(DISTINCT error_code IGNORE NULLS) AS error_codes,
        MIN(start_timestamp) AS first_interval_start,
        MAX(end_timestamp) AS last_interval_end,
        -- Calculate total duration in seconds for throughput
        TIMESTAMP_DIFF(MAX(end_timestamp), MIN(start_timestamp), SECOND) AS total_duration_seconds
    FROM {{ ref('raw_bigquery__streaming_timeline') }}
    WHERE 
        DATE(start_timestamp) BETWEEN DATE_SUB({{ snapshot_date() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ snapshot_date() }}
    GROUP BY 1, 2, 3, 4
),

with_throughput AS (
    SELECT
        *,
        -- Throughput metrics
        SAFE_DIVIDE(total_rows_ingested, NULLIF(total_duration_seconds, 0)) AS avg_rows_per_second,
        SAFE_DIVIDE(total_bytes_ingested, NULLIF(total_duration_seconds, 0)) AS avg_bytes_per_second,
        -- Error rate
        SAFE_DIVIDE(error_count, interval_count) AS error_rate,
        SAFE_DIVIDE(failed_rows, total_rows_ingested + failed_rows) AS failed_row_rate
    FROM daily_streaming
),

-- Historical stats for anomaly detection (last 30 days)
historical_stats AS (
    SELECT
        project_id,
        dataset_id,
        table_id,
        AVG(total_requests) AS avg_daily_requests,
        STDDEV(total_requests) AS stddev_daily_requests,
        AVG(total_rows_ingested) AS avg_daily_rows,
        STDDEV(total_rows_ingested) AS stddev_daily_rows,
        AVG(total_bytes_ingested) AS avg_daily_bytes,
        STDDEV(total_bytes_ingested) AS stddev_daily_bytes,
        AVG(error_rate) AS avg_error_rate
    FROM with_throughput
    WHERE snapshot_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
    GROUP BY 1, 2, 3
)

SELECT
    t.snapshot_date,
    t.project_id,
    t.dataset_id,
    t.table_id,
    {{ generate_asset_id('t.project_id', 't.dataset_id', 't.table_id') }} AS table_asset_id,

    -- Volume metrics
    t.total_requests,
    t.interval_count,
    t.total_rows_ingested,
    t.total_bytes_ingested,
    ROUND(t.total_bytes_ingested / POWER(1024, 2), 2) AS total_mb_ingested,

    -- Throughput
    t.avg_rows_per_second,
    t.avg_bytes_per_second,

    -- Error metrics
    t.error_count,
    t.failed_rows,
    t.error_rate,
    t.failed_row_rate,
    t.error_codes,

    -- Time span
    t.first_interval_start,
    t.last_interval_end,
    t.total_duration_seconds,

    -- Anomaly detection: requests
    h.avg_daily_requests,
    h.stddev_daily_requests,
    CASE
        WHEN h.stddev_daily_requests > 0 THEN
            (t.total_requests - h.avg_daily_requests) / h.stddev_daily_requests
        ELSE 0
    END AS requests_z_score,

    -- Anomaly detection: rows
    h.avg_daily_rows,
    h.stddev_daily_rows,
    CASE
        WHEN h.stddev_daily_rows > 0 THEN
            (t.total_rows_ingested - h.avg_daily_rows) / h.stddev_daily_rows
        ELSE 0
    END AS rows_z_score,

    -- Anomaly detection: bytes
    h.avg_daily_bytes,
    h.stddev_daily_bytes,
    CASE
        WHEN h.stddev_daily_bytes > 0 THEN
            (t.total_bytes_ingested - h.avg_daily_bytes) / h.stddev_daily_bytes
        ELSE 0
    END AS bytes_z_score,

    -- Health status
    CASE
        WHEN t.error_rate > 0.1 THEN 'CRITICAL'  -- >10% error rate
        WHEN t.error_rate > 0.01 THEN 'WARNING'  -- >1% error rate
        WHEN h.stddev_daily_rows > 0
            AND (t.total_rows_ingested - h.avg_daily_rows) / h.stddev_daily_rows < -2 THEN 'WARNING'  -- Throughput drop
        ELSE 'HEALTHY'
    END AS health_status,

    -- Anomaly flags
    CASE
        WHEN h.stddev_daily_rows > 0
            AND ABS((t.total_rows_ingested - h.avg_daily_rows) / h.stddev_daily_rows) > 3
        THEN TRUE
        ELSE FALSE
    END AS is_throughput_anomaly,

    CASE
        WHEN t.error_rate > COALESCE(h.avg_error_rate * 2, 0.05)
        THEN TRUE
        ELSE FALSE
    END AS is_error_anomaly,

    CURRENT_TIMESTAMP() AS _processed_at,
    '{{ var("run_id") }}' AS _run_id

FROM with_throughput t
LEFT JOIN historical_stats h
    ON t.project_id = h.project_id
    AND t.dataset_id = h.dataset_id
    AND t.table_id = h.table_id
