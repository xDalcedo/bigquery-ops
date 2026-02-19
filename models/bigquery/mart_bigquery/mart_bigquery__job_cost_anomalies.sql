{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    })
}}

{#
  Detects cost anomalies at the job level.
  Compares each job against historical patterns for the same query hash.
#}

WITH job_history AS (
    SELECT
        snapshot_date,
        internal_job_id,
        job_id,
        asset_id,
        table_catalog,
        table_schema,
        table_name,
        user_email,
        statement_type,
        query_hash,
        creation_time,
        execution_ms,
        pending_ms,
        total_bytes_processed,
        total_bytes_billed,
        slot_ms,
        reservation_id,
        CASE
            WHEN reservation_id IS NULL THEN 'ON_DEMAND'
            ELSE 'RESERVATION'
        END AS pricing_model
    FROM {{ ref('mart_bigquery__table_write_jobs') }}
    WHERE snapshot_date >= DATE_SUB({{ snapshot_date() }}, INTERVAL 30 DAY)
),

current_jobs AS (
    SELECT *
    FROM job_history
    WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM job_history WHERE snapshot_date <= {{ snapshot_date() }})
),

-- Historical stats per query hash
query_stats AS (
    SELECT
        query_hash,
        COUNT(*) AS execution_count,
        AVG(total_bytes_billed) AS avg_bytes_billed,
        STDDEV(total_bytes_billed) AS stddev_bytes_billed,
        APPROX_QUANTILES(total_bytes_billed, 100)[OFFSET(95)] AS p95_bytes_billed,
        AVG(slot_ms) AS avg_slot_ms,
        STDDEV(slot_ms) AS stddev_slot_ms,
        APPROX_QUANTILES(slot_ms, 100)[OFFSET(95)] AS p95_slot_ms,
        AVG(execution_ms) AS avg_execution_ms,
        STDDEV(execution_ms) AS stddev_execution_ms,
        APPROX_QUANTILES(execution_ms, 100)[OFFSET(95)] AS p95_execution_ms,
        AVG(pending_ms) AS avg_pending_ms,
        STDDEV(pending_ms) AS stddev_pending_ms,
        APPROX_QUANTILES(pending_ms, 100)[OFFSET(95)] AS p95_pending_ms
    FROM job_history
    WHERE snapshot_date < (SELECT MAX(snapshot_date) FROM job_history WHERE snapshot_date <= {{ snapshot_date() }})
      AND query_hash IS NOT NULL
    GROUP BY 1
    HAVING COUNT(*) >= 5
),

-- Historical stats per table (fallback when query hash has no history)
table_stats AS (
    SELECT
        asset_id,
        COUNT(*) AS execution_count,
        AVG(total_bytes_billed) AS avg_bytes_billed,
        STDDEV(total_bytes_billed) AS stddev_bytes_billed,
        APPROX_QUANTILES(total_bytes_billed, 100)[OFFSET(95)] AS p95_bytes_billed,
        AVG(slot_ms) AS avg_slot_ms,
        STDDEV(slot_ms) AS stddev_slot_ms,
        APPROX_QUANTILES(slot_ms, 100)[OFFSET(95)] AS p95_slot_ms,
        AVG(execution_ms) AS avg_execution_ms,
        STDDEV(execution_ms) AS stddev_execution_ms,
        APPROX_QUANTILES(execution_ms, 100)[OFFSET(95)] AS p95_execution_ms
    FROM job_history
    WHERE snapshot_date < (SELECT MAX(snapshot_date) FROM job_history WHERE snapshot_date <= {{ snapshot_date() }})
    GROUP BY 1
    HAVING COUNT(*) >= 5
),

anomaly_detection AS (
    SELECT
        j.snapshot_date,
        j.internal_job_id,
        j.job_id,
        j.asset_id,
        j.table_catalog,
        j.table_schema,
        j.table_name,
        j.user_email,
        j.statement_type,
        j.query_hash,
        j.creation_time,
        j.execution_ms,
        j.pending_ms,
        j.total_bytes_processed,
        j.total_bytes_billed,
        j.slot_ms,
        j.reservation_id,
        j.pricing_model,

        -- Use query stats if available, else table stats
        COALESCE(qs.avg_bytes_billed, ts.avg_bytes_billed) AS baseline_bytes_billed,
        COALESCE(qs.avg_slot_ms, ts.avg_slot_ms) AS baseline_slot_ms,
        COALESCE(qs.avg_execution_ms, ts.avg_execution_ms) AS baseline_execution_ms,
        qs.avg_pending_ms AS baseline_pending_ms,

        -- P95 thresholds
        COALESCE(qs.p95_bytes_billed, ts.p95_bytes_billed) AS p95_bytes_billed,
        COALESCE(qs.p95_slot_ms, ts.p95_slot_ms) AS p95_slot_ms,
        COALESCE(qs.p95_execution_ms, ts.p95_execution_ms) AS p95_execution_ms,
        qs.p95_pending_ms AS p95_pending_ms,

        -- Z-scores
        SAFE_DIVIDE(j.total_bytes_billed - COALESCE(qs.avg_bytes_billed, ts.avg_bytes_billed),
                    NULLIF(COALESCE(qs.stddev_bytes_billed, ts.stddev_bytes_billed), 0)) AS bytes_billed_zscore,
        SAFE_DIVIDE(j.slot_ms - COALESCE(qs.avg_slot_ms, ts.avg_slot_ms),
                    NULLIF(COALESCE(qs.stddev_slot_ms, ts.stddev_slot_ms), 0)) AS slot_ms_zscore,
        SAFE_DIVIDE(j.execution_ms - COALESCE(qs.avg_execution_ms, ts.avg_execution_ms),
                    NULLIF(COALESCE(qs.stddev_execution_ms, ts.stddev_execution_ms), 0)) AS execution_ms_zscore,
        SAFE_DIVIDE(j.pending_ms - qs.avg_pending_ms, NULLIF(qs.stddev_pending_ms, 0)) AS pending_ms_zscore,

        COALESCE(qs.execution_count, ts.execution_count) AS query_history_count

    FROM current_jobs j
    LEFT JOIN query_stats qs ON j.query_hash = qs.query_hash
    LEFT JOIN table_stats ts ON j.asset_id = ts.asset_id
),

flagged AS (
    SELECT
        *,
        -- Thresholds to avoid noise (ALL must be met):
        -- 1. Absolute minimum: value must be significant on its own
        -- 2. Delta minimum: increase from baseline must be meaningful
        -- 3. Percentage increase: must be >= 25% above baseline
        --
        -- Absolute mins: Cost > 1GB, Duration > 60s, Slots > 60s, Queue > 30s
        -- Delta mins: Cost > 10GB, Duration > 5min, Slots > 5min, Queue > 2min

        -- Z-score anomaly flags (z-score > 3 AND above thresholds)
        CASE
            WHEN pricing_model = 'ON_DEMAND'
                AND total_bytes_billed > 1073741824*10  -- > 10GB absolute
                AND (total_bytes_billed - COALESCE(baseline_bytes_billed, 0)) > 1073741824*5  -- > 50GB delta
                AND SAFE_DIVIDE(total_bytes_billed, NULLIF(baseline_bytes_billed, 0)) >= 1.25  -- >= 25% increase
                THEN COALESCE(bytes_billed_zscore > 3, FALSE)
            ELSE FALSE
        END AS is_cost_anomaly,
        CASE
            WHEN pricing_model = 'RESERVATION'
                AND slot_ms > 600000  -- > 10min absolute
                AND (slot_ms - COALESCE(baseline_slot_ms, 0)) > 600000  -- > 10min delta
                AND SAFE_DIVIDE(slot_ms, NULLIF(baseline_slot_ms, 0)) >= 1.25  -- >= 25% increase
                THEN COALESCE(slot_ms_zscore > 3, FALSE)
            ELSE FALSE
        END AS is_slot_anomaly,
        CASE
            WHEN execution_ms > 600000  -- > 10min absolute
                AND (execution_ms - COALESCE(baseline_execution_ms, 0)) > 600000  -- > 10min delta
                AND SAFE_DIVIDE(execution_ms, NULLIF(baseline_execution_ms, 0)) >= 1.25  -- >= 25% increase
                THEN COALESCE(execution_ms_zscore > 3, FALSE)
            ELSE FALSE
        END AS is_slow_anomaly,
        CASE
            WHEN pending_ms > 120000  -- > 2min absolute
                AND (pending_ms - COALESCE(baseline_pending_ms, 0)) > 120000  -- > 2min delta
                AND SAFE_DIVIDE(pending_ms, NULLIF(baseline_pending_ms, 0)) >= 1.25  -- >= 25% increase
                THEN COALESCE(pending_ms_zscore > 3, FALSE)
            ELSE FALSE
        END AS is_queue_anomaly,

        -- P95-based flags (exceeds p95 AND above thresholds)
        CASE
            WHEN pricing_model = 'ON_DEMAND'
                AND p95_bytes_billed IS NOT NULL
                AND total_bytes_billed > 1073741824*10  -- > 10GB absolute
                AND (total_bytes_billed - COALESCE(p95_bytes_billed, 0)) > 10737418240*5  -- > 50GB delta
                AND SAFE_DIVIDE(total_bytes_billed, NULLIF(p95_bytes_billed, 0)) >= 1.25  -- >= 25% increase
                THEN total_bytes_billed > p95_bytes_billed
            ELSE FALSE
        END AS is_above_p95_cost,
        CASE
            WHEN pricing_model = 'RESERVATION'
                AND p95_slot_ms IS NOT NULL
                AND slot_ms > 600000  -- > 10min absolute
                AND (slot_ms - COALESCE(p95_slot_ms, 0)) > 600000  -- > 10min delta
                AND SAFE_DIVIDE(slot_ms, NULLIF(p95_slot_ms, 0)) >= 1.25  -- >= 25% increase
                THEN slot_ms > p95_slot_ms
            ELSE FALSE
        END AS is_above_p95_slots,
        CASE
            WHEN p95_execution_ms IS NOT NULL
                AND execution_ms > 300000  -- > 5min absolute
                AND (execution_ms - COALESCE(p95_execution_ms, 0)) > 300000  -- > 5min delta
                AND SAFE_DIVIDE(execution_ms, NULLIF(p95_execution_ms, 0)) >= 1.25  -- >= 25% increase
                THEN execution_ms > p95_execution_ms
            ELSE FALSE
        END AS is_above_p95_duration,
        CASE
            WHEN p95_pending_ms IS NOT NULL
                AND pending_ms > 120000  -- > 2min absolute
                AND (pending_ms - COALESCE(p95_pending_ms, 0)) > 120000  -- > 2min delta
                AND SAFE_DIVIDE(pending_ms, NULLIF(p95_pending_ms, 0)) >= 1.25  -- >= 25% increase
                THEN pending_ms > p95_pending_ms
            ELSE FALSE
        END AS is_above_p95_queue
    FROM anomaly_detection
)

SELECT
    snapshot_date,
    internal_job_id,
    job_id,
    asset_id,
    table_catalog,
    table_schema,
    table_name,
    user_email,
    statement_type,
    query_hash,
    creation_time,
    execution_ms,
    pending_ms,
    total_bytes_processed,
    total_bytes_billed,
    slot_ms,
    reservation_id,
    pricing_model,
    baseline_bytes_billed,
    baseline_slot_ms,
    baseline_execution_ms,
    baseline_pending_ms,
    p95_bytes_billed,
    p95_slot_ms,
    p95_execution_ms,
    p95_pending_ms,
    bytes_billed_zscore,
    slot_ms_zscore,
    execution_ms_zscore,
    pending_ms_zscore,
    query_history_count,
    -- Z-score anomalies (> 3 std devs from mean)
    is_cost_anomaly,
    is_slot_anomaly,
    is_slow_anomaly,
    is_queue_anomaly,
    -- P95 anomalies (exceeds historical 95th percentile)
    is_above_p95_cost,
    is_above_p95_slots,
    is_above_p95_duration,
    is_above_p95_queue,
    -- Summary flags
    (is_cost_anomaly OR is_slot_anomaly OR is_slow_anomaly OR is_queue_anomaly) AS has_zscore_anomaly,
    (is_above_p95_cost OR is_above_p95_slots OR is_above_p95_duration OR is_above_p95_queue) AS has_p95_anomaly,
    CASE
        WHEN is_cost_anomaly THEN 'COST_ZSCORE'
        WHEN is_slot_anomaly THEN 'SLOTS_ZSCORE'
        WHEN is_slow_anomaly THEN 'SLOW_ZSCORE'
        WHEN is_queue_anomaly THEN 'QUEUE_ZSCORE'
        WHEN is_above_p95_cost THEN 'COST_P95'
        WHEN is_above_p95_slots THEN 'SLOTS_P95'
        WHEN is_above_p95_duration THEN 'DURATION_P95'
        WHEN is_above_p95_queue THEN 'QUEUE_P95'
    END AS primary_anomaly_type,
    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id
FROM flagged
WHERE is_cost_anomaly OR is_slot_anomaly OR is_slow_anomaly OR is_queue_anomaly
   OR is_above_p95_cost OR is_above_p95_slots OR is_above_p95_duration OR is_above_p95_queue
