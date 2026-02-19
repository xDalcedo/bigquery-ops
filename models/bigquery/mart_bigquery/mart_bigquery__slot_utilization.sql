{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    }
) }}

{#
  Monitors slot utilization and performance for reservation-based jobs.
  Identifies capacity issues: high pending times, slot contention, under/over provisioning.

  Utilization is calculated from JOBS_TIMELINE data (per-second granularity)
  to match GCPs slot utilization metric.
#}

-- Accurate slot utilization from per-second timeline data
-- First aggregate slots per second (sum across concurrent jobs), then average
WITH slots_per_second AS (
    SELECT
        snapshot_date,
        reservation_id,
        period_start,
        -- Sum slots used in this second across all concurrent jobs
        SUM(period_slot_ms) / 1000.0 AS slots_used_this_second
    FROM {{ ref('raw_bigquery__jobs_timeline') }}
    WHERE
        snapshot_date BETWEEN DATE_SUB({{ snapshot_date() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ snapshot_date() }}
    GROUP BY 1, 2, 3
),

timeline_utilization AS (
    SELECT
        snapshot_date,
        reservation_id,
        -- Average slots used across all seconds
        AVG(slots_used_this_second) AS avg_slots_used_per_second,
        -- Total slot-hours from timeline (consistent with avg calculation)
        SUM(slots_used_this_second) / 3600.0 AS timeline_slot_hours,
        COUNT(*) AS seconds_with_activity
    FROM slots_per_second
    GROUP BY 1, 2
),

-- Get reservation capacity (latest snapshot, don't join on date)
reservation_capacity AS (
    SELECT
        reservation_id,
        slot_capacity
    FROM {{ ref('raw_bigquery__reservations') }}
    WHERE {{ from_latest_snapshot(ref('raw_bigquery__reservations')) }}
),

-- Calculate utilization per reservation
utilization_calc AS (
    SELECT
        t.snapshot_date,
        t.reservation_id,
        t.avg_slots_used_per_second,
        t.timeline_slot_hours,
        t.seconds_with_activity,
        r.slot_capacity,
        -- Utilization = avg slots used / capacity
        SAFE_DIVIDE(t.avg_slots_used_per_second, r.slot_capacity) AS slot_utilization
    FROM timeline_utilization t
    LEFT JOIN reservation_capacity r
        ON t.reservation_id = r.reservation_id
),

jobs AS (
    SELECT
        DATE(creation_time) AS snapshot_date,
        internal_job_id,
        reservation_id,
        creation_time,
        start_time,
        end_time,
        TIMESTAMP_DIFF(start_time, creation_time, MILLISECOND) AS pending_ms,
        TIMESTAMP_DIFF(end_time, start_time, MILLISECOND) AS execution_ms,
        slot_ms,
        total_bytes_processed,
        state,
        error_result
    FROM {{ ref('standardised_bigquery__jobs') }}
    WHERE 
      DATE(creation_time) BETWEEN DATE_SUB({{ snapshot_date() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ snapshot_date() }}
      AND reservation_id IS NOT NULL
),

hourly_stats AS (
    SELECT
        snapshot_date,
        reservation_id,
        EXTRACT(HOUR FROM creation_time) AS hour_of_day,

        -- Job counts
        COUNT(*) AS job_count,
        COUNTIF(state = 'DONE' AND error_result IS NULL) AS successful_jobs,
        COUNTIF(error_result IS NOT NULL) AS failed_jobs,

        -- Slot usage
        SUM(slot_ms) AS total_slot_ms,
        SUM(execution_ms) AS total_execution_ms,
        -- Wall-clock time span (for calculating concurrent slot usage)
        MIN(start_time) AS earliest_start,
        MAX(end_time) AS latest_end,
        AVG(slot_ms) AS avg_slot_ms_per_job,
        MAX(slot_ms) AS max_slot_ms,

        -- Performance metrics
        AVG(pending_ms) AS avg_pending_ms,
        MAX(pending_ms) AS max_pending_ms,
        APPROX_QUANTILES(pending_ms, 100)[OFFSET(90)] AS p90_pending_ms,
        APPROX_QUANTILES(pending_ms, 100)[OFFSET(99)] AS p99_pending_ms,

        AVG(execution_ms) AS avg_execution_ms,
        APPROX_QUANTILES(execution_ms, 100)[OFFSET(90)] AS p90_execution_ms,

        -- Bytes processed
        SUM(total_bytes_processed) AS total_bytes_processed,

        -- Contention indicators
        COUNTIF(pending_ms > 10000) AS jobs_pending_over_10s,
        COUNTIF(pending_ms > 60000) AS jobs_pending_over_1min,
        COUNTIF(pending_ms > 300000) AS jobs_pending_over_5min

    FROM jobs
    GROUP BY 1, 2, 3
),

-- Find peak hour per day/reservation using window function
peak_hours AS (
    SELECT
        snapshot_date,
        reservation_id,
        hour_of_day AS peak_hour,
        job_count AS peak_hour_job_count
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (PARTITION BY snapshot_date, reservation_id ORDER BY job_count DESC) AS rn
        FROM hourly_stats
    )
    WHERE rn = 1
),

daily_summary AS (
    SELECT
        h.snapshot_date,
        h.reservation_id,

        -- Job counts
        SUM(h.job_count) AS total_jobs,
        SUM(h.successful_jobs) AS successful_jobs,
        SUM(h.failed_jobs) AS failed_jobs,

        -- Slot usage
        SUM(h.total_slot_ms) AS total_slot_ms,
        SUM(h.total_slot_ms) / 3600000.0 AS total_slot_hours,
        SUM(h.total_execution_ms) AS total_execution_ms,
        -- Wall-clock time: from earliest job start to latest job end
        MIN(h.earliest_start) AS earliest_start,
        MAX(h.latest_end) AS latest_end,
        TIMESTAMP_DIFF(MAX(h.latest_end), MIN(h.earliest_start), MILLISECOND) AS wall_clock_ms,
        AVG(h.avg_slot_ms_per_job) AS avg_slot_ms_per_job,
        MAX(h.max_slot_ms) AS max_slot_ms_single_job,

        -- Performance metrics (daily)
        AVG(h.avg_pending_ms) AS avg_pending_ms,
        MAX(h.max_pending_ms) AS max_pending_ms,
        AVG(h.p90_pending_ms) AS avg_p90_pending_ms,
        MAX(h.p99_pending_ms) AS max_p99_pending_ms,

        AVG(h.avg_execution_ms) AS avg_execution_ms,
        AVG(h.p90_execution_ms) AS avg_p90_execution_ms,

        -- Bytes processed
        SUM(h.total_bytes_processed) AS total_bytes_processed,

        -- Contention indicators
        SUM(h.jobs_pending_over_10s) AS jobs_pending_over_10s,
        SUM(h.jobs_pending_over_1min) AS jobs_pending_over_1min,
        SUM(h.jobs_pending_over_5min) AS jobs_pending_over_5min,

        -- Peak hour analysis (from pre-computed CTE)
        ANY_VALUE(p.peak_hour_job_count) AS peak_hour_job_count,
        ANY_VALUE(p.peak_hour) AS peak_hour

    FROM hourly_stats h
    LEFT JOIN peak_hours p
        ON h.snapshot_date = p.snapshot_date
        AND h.reservation_id = p.reservation_id
    GROUP BY 1, 2
),

with_health_indicators AS (
    SELECT
        *,

        -- Health indicators
        CASE
            WHEN avg_pending_ms > 60000 THEN 'CRITICAL'  -- Avg > 1 min
            WHEN avg_pending_ms > 10000 THEN 'WARNING'   -- Avg > 10 sec
            WHEN max_p99_pending_ms > 300000 THEN 'WARNING'  -- P99 > 5 min
            ELSE 'HEALTHY'
        END AS pending_health,

        CASE
            WHEN jobs_pending_over_5min > total_jobs * 0.1 THEN 'CRITICAL'  -- >10% jobs waiting 5+ min
            WHEN jobs_pending_over_1min > total_jobs * 0.2 THEN 'WARNING'   -- >20% jobs waiting 1+ min
            WHEN jobs_pending_over_10s > total_jobs * 0.5 THEN 'WARNING'    -- >50% jobs waiting 10+ sec
            ELSE 'HEALTHY'
        END AS contention_health,

        CASE
            WHEN failed_jobs > total_jobs * 0.1 THEN 'CRITICAL'  -- >10% failure rate
            WHEN failed_jobs > total_jobs * 0.05 THEN 'WARNING'  -- >5% failure rate
            ELSE 'HEALTHY'
        END AS error_health,

        -- Overall health
        CASE
            WHEN avg_pending_ms > 60000 OR jobs_pending_over_5min > total_jobs * 0.1 OR failed_jobs > total_jobs * 0.1 THEN 'CRITICAL'
            WHEN avg_pending_ms > 10000 OR jobs_pending_over_1min > total_jobs * 0.2 OR failed_jobs > total_jobs * 0.05 THEN 'WARNING'
            ELSE 'HEALTHY'
        END AS overall_health

    FROM daily_summary
)

SELECT
    h.snapshot_date,
    h.reservation_id,
    h.total_jobs,
    h.successful_jobs,
    h.failed_jobs,
    h.total_slot_ms,
    h.total_slot_hours,
    h.total_execution_ms,
    h.wall_clock_ms,

    -- Utilization from timeline (accurate per-second measurement)
    u.slot_capacity,
    u.avg_slots_used_per_second,
    u.timeline_slot_hours,
    u.seconds_with_activity,
    u.slot_utilization,

    h.avg_slot_ms_per_job,
    h.max_slot_ms_single_job,
    h.avg_pending_ms,
    h.max_pending_ms,
    h.avg_p90_pending_ms,
    h.max_p99_pending_ms,
    h.avg_execution_ms,
    h.avg_p90_execution_ms,
    h.total_bytes_processed,
    h.jobs_pending_over_10s,
    h.jobs_pending_over_1min,
    h.jobs_pending_over_5min,
    h.peak_hour_job_count,
    h.peak_hour,
    h.pending_health,
    h.contention_health,
    h.error_health,

    -- Utilization health (based on slot_utilization)
    CASE
        WHEN u.slot_utilization IS NULL THEN 'UNKNOWN'
        WHEN u.slot_utilization >= 0.95 THEN 'CRITICAL'  -- >= 95% utilization
        WHEN u.slot_utilization >= 0.80 THEN 'WARNING'   -- >= 80% utilization
        ELSE 'HEALTHY'
    END AS utilization_health,

    -- Overall health (includes utilization)
    CASE
        WHEN h.avg_pending_ms > 60000
            OR h.jobs_pending_over_5min > h.total_jobs * 0.1
            OR h.failed_jobs > h.total_jobs * 0.1
            OR u.slot_utilization >= 0.95
        THEN 'CRITICAL'
        WHEN h.avg_pending_ms > 10000
            OR h.jobs_pending_over_1min > h.total_jobs * 0.2
            OR h.failed_jobs > h.total_jobs * 0.05
            OR u.slot_utilization >= 0.80
        THEN 'WARNING'
        ELSE 'HEALTHY'
    END AS overall_health,

    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id
FROM with_health_indicators h
LEFT JOIN utilization_calc u
    ON h.snapshot_date = u.snapshot_date
    AND h.reservation_id = u.reservation_id
