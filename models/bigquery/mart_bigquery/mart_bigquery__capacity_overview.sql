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
  Overview of BigQuery capacity: commitments, reservations, and assignments.
  Combines all capacity-related data for monitoring provisioned vs used slots.
#}

WITH commitments AS (
    SELECT
        snapshot_date,
        admin_project_id,
        SUM(slot_count) AS total_committed_slots,
        COUNT(*) AS commitment_count,
        ARRAY_AGG(STRUCT(
            capacity_commitment_id,
            commitment_plan,
            state,
            slot_count,
            edition
        )) AS commitments
    FROM {{ ref('raw_bigquery__capacity_commitments') }}
    WHERE {{ from_latest_snapshot(ref('raw_bigquery__capacity_commitments')) }}
      AND state = 'ACTIVE'
    GROUP BY 1, 2
),

reservations AS (
    SELECT
        snapshot_date,
        admin_project_id,
        SUM(slot_capacity) AS total_baseline_slots,
        SUM(COALESCE(CAST(autoscale.max_slots AS INT64), slot_capacity)) AS total_max_slots,
        COUNT(*) AS reservation_count,
        ARRAY_AGG(STRUCT(
            reservation_name,
            slot_capacity,
            CAST(autoscale.max_slots AS INT64) AS autoscale_max_slots,
            ignore_idle_slots,
            target_job_concurrency,
            edition
        )) AS reservations
    FROM {{ ref('raw_bigquery__reservations') }}
    WHERE {{ from_latest_snapshot(ref('raw_bigquery__reservations')) }}
    GROUP BY 1, 2
),

assignments AS (
    SELECT
        snapshot_date,
        admin_project_id,
        COUNT(*) AS assignment_count,
        COUNT(DISTINCT assignee_id) AS assigned_projects,
        ARRAY_AGG(STRUCT(
            reservation_name,
            job_type,
            assignee_id,
            assignee_type
        )) AS assignments
    FROM {{ ref('raw_bigquery__assignments') }}
    WHERE {{ from_latest_snapshot(ref('raw_bigquery__assignments')) }}
    GROUP BY 1, 2
),

-- Get actual slot usage from slot_utilization (latest available data)
-- Note: Usage dates may differ from capacity snapshot dates (jobs vs config)
slot_usage AS (
    SELECT
        MAX(snapshot_date) AS usage_snapshot_date,
        -- Use timeline_slot_hours for consistency with avg_slots_used_per_second
        SUM(timeline_slot_hours) AS total_slot_hours_used,
        SUM(total_jobs) AS total_jobs,
        SUM(slot_capacity) AS total_slot_capacity_used,
        SUM(avg_slots_used_per_second) AS total_avg_slots_used,
        -- Weighted average utilization across reservations
        SAFE_DIVIDE(
            SUM(avg_slots_used_per_second),
            SUM(slot_capacity)
        ) AS avg_slot_utilization,
        -- Count reservations with health issues
        COUNTIF(utilization_health = 'CRITICAL') AS critical_reservations,
        COUNTIF(utilization_health = 'WARNING') AS warning_reservations
    FROM {{ ref('mart_bigquery__slot_utilization') }}
    WHERE {{ from_latest_snapshot(ref('mart_bigquery__slot_utilization')) }}
    -- No GROUP BY - aggregate all latest snapshot data into single row
)

SELECT
    COALESCE(c.snapshot_date, r.snapshot_date, a.snapshot_date) AS snapshot_date,
    COALESCE(c.admin_project_id, r.admin_project_id, a.admin_project_id) AS admin_project_id,

    -- Commitments
    COALESCE(c.total_committed_slots, 0) AS total_committed_slots,
    COALESCE(c.commitment_count, 0) AS commitment_count,
    c.commitments,

    -- Reservations
    COALESCE(r.total_baseline_slots, 0) AS total_baseline_slots,
    COALESCE(r.total_max_slots, 0) AS total_max_slots,
    COALESCE(r.reservation_count, 0) AS reservation_count,
    r.reservations,

    -- Assignments
    COALESCE(a.assignment_count, 0) AS assignment_count,
    COALESCE(a.assigned_projects, 0) AS assigned_projects,
    a.assignments,

    -- Slot allocation check
    COALESCE(c.total_committed_slots, 0) - COALESCE(r.total_baseline_slots, 0) AS unallocated_committed_slots,

    -- Usage (if available) - from usage_snapshot_date which may differ from snapshot_date
    u.usage_snapshot_date,
    u.total_slot_hours_used,
    u.total_jobs,
    u.total_avg_slots_used,

    -- Utilization metrics (from per-second JOBS_TIMELINE data)
    -- avg_slot_utilization: Average slots used per second / total capacity
    -- This matches GCP's "Avg slot utilization" metric
    u.avg_slot_utilization,

    -- daily_slot_consumption: Total slot-hours used / total slot-hours available (24h)
    -- This shows what fraction of daily capacity was consumed (can exceed 1.0 with autoscale)
    SAFE_DIVIDE(u.total_slot_hours_used, COALESCE(r.total_baseline_slots, 0) * 24) AS daily_slot_consumption,

    -- Reservation health summary
    u.critical_reservations,
    u.warning_reservations,

    -- Overall utilization health
    CASE
        WHEN u.avg_slot_utilization IS NULL THEN 'UNKNOWN'
        WHEN u.critical_reservations > 0 OR u.avg_slot_utilization >= 0.95 THEN 'CRITICAL'
        WHEN u.warning_reservations > 0 OR u.avg_slot_utilization >= 0.80 THEN 'WARNING'
        ELSE 'HEALTHY'
    END AS utilization_health,

    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id

FROM commitments c
FULL OUTER JOIN reservations r
    ON c.snapshot_date = r.snapshot_date
    AND c.admin_project_id = r.admin_project_id
FULL OUTER JOIN assignments a
    ON COALESCE(c.snapshot_date, r.snapshot_date) = a.snapshot_date
    AND COALESCE(c.admin_project_id, r.admin_project_id) = a.admin_project_id
-- Cross join usage data (single row) - dates may differ from capacity config
LEFT JOIN slot_usage u ON TRUE
