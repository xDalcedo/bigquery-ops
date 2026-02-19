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
  Top expensive queries for cost investigation and optimization.
  Shows individual query details with cost estimates and performance metrics.
#}

WITH job_details AS (
    SELECT
        snapshot_date,
        internal_job_id,
        project_id,
        job_id,
        user_email,
        CASE
            WHEN user_email LIKE '%.iam.gserviceaccount.com' THEN 'SERVICE_ACCOUNT'
            ELSE 'HUMAN'
        END AS user_type,
        statement_type,
        statement_type_group,
        CASE
            WHEN reservation_id IS NULL THEN 'ON_DEMAND'
            ELSE 'RESERVATION'
        END AS pricing_model,
        reservation_id,

        -- System derived from job labels
        COALESCE(
            {% for mapping in var('system_tracking_labels') %}
            (SELECT '{{ mapping.system_name }}' FROM UNNEST(labels) WHERE key = '{{ mapping.label_key }}'){% if not loop.last %},{% endif %}
            {% endfor %}
        ) AS system_name,

        -- Destination table
        destination_table.project_id AS destination_project,
        destination_table.dataset_id AS destination_dataset,
        destination_table.table_id AS destination_table,

        -- Timing
        creation_time,
        start_time,
        end_time,
        TIMESTAMP_DIFF(end_time, start_time, SECOND) AS execution_seconds,

        -- Cost metrics
        total_bytes_billed,
        total_bytes_processed,
        slot_ms,

        -- Cost estimates based on pricing model
        CASE
            WHEN reservation_id IS NULL THEN total_bytes_billed * {{ var('on_demand_cost_per_tb_usd') }} / 1099511627776
            ELSE NULL
        END AS on_demand_cost_usd,
        CASE
            WHEN reservation_id IS NOT NULL THEN (slot_ms / 3600000.0) * {{ var('slot_cost_per_hour_usd') }}
            ELSE NULL
        END AS slot_cost_usd,
        -- Combined cost estimate (uses appropriate pricing model)
        CASE
            WHEN reservation_id IS NULL THEN total_bytes_billed * {{ var('on_demand_cost_per_tb_usd') }} / 1099511627776
            ELSE (slot_ms / 3600000.0) * {{ var('slot_cost_per_hour_usd') }}
        END AS estimated_cost_usd,

        -- Error info
        error_result.reason AS error_reason,
        error_result.message AS error_message,

        -- Performance metrics from job_stages
        ARRAY_LENGTH(job_stages) AS stage_count,
        (SELECT SUM(shuffle_output_bytes) FROM UNNEST(job_stages)) AS total_shuffle_bytes,
        (SELECT MAX(parallel_inputs) FROM UNNEST(job_stages)) AS max_parallel_inputs,

        -- Performance metrics from timeline
        (SELECT MAX(pending_units) FROM UNNEST(timeline)) AS peak_pending_units,
        (SELECT MAX(active_units) FROM UNNEST(timeline)) AS peak_active_units,

        -- Performance insights from query_info
        query_info.performance_insights.avg_previous_execution_ms,
        query_info.performance_insights.stage_performance_standalone_insights IS NOT NULL
            AND EXISTS(
                SELECT 1 FROM UNNEST(query_info.performance_insights.stage_performance_standalone_insights) s
                WHERE s.slot_contention = TRUE
            ) AS had_slot_contention,

        _snapshot_timestamp

    FROM {{ ref('standardised_bigquery__jobs') }} j
    WHERE
        DATE(j.creation_time) BETWEEN DATE_SUB({{ snapshot_date() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ snapshot_date() }}
        AND state = 'DONE'
        AND job_type = 'QUERY'
),

ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY snapshot_date, project_id
            ORDER BY estimated_cost_usd DESC, total_bytes_processed DESC
        ) AS cost_rank_in_project,
        ROW_NUMBER() OVER (
            PARTITION BY snapshot_date
            ORDER BY estimated_cost_usd DESC, total_bytes_processed DESC
        ) AS cost_rank_overall
    FROM job_details
)

SELECT
    snapshot_date,
    internal_job_id,
    project_id,
    job_id,
    user_email,
    user_type,
    statement_type,
    statement_type_group,
    pricing_model,
    reservation_id,
    system_name,

    destination_project,
    destination_dataset,
    destination_table,

    creation_time,
    start_time,
    end_time,
    execution_seconds,

    total_bytes_billed,
    total_bytes_billed / 1073741824.0 AS gb_billed,
    total_bytes_processed,
    total_bytes_processed / 1073741824.0 AS gb_processed,
    slot_ms,
    slot_ms / 1000.0 AS slot_seconds,
    slot_ms / 3600000.0 AS slot_hours,

    on_demand_cost_usd,
    slot_cost_usd,
    estimated_cost_usd,

    cost_rank_in_project,
    cost_rank_overall,

    error_reason,
    error_message,

    -- Performance analysis
    stage_count,
    total_shuffle_bytes,
    total_shuffle_bytes / 1073741824.0 AS shuffle_gb,
    max_parallel_inputs,
    peak_pending_units,
    peak_active_units,
    avg_previous_execution_ms,
    had_slot_contention,

    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id

FROM ranked
WHERE 
    estimated_cost_usd > 1 AND (
    cost_rank_overall <= 1000
   OR cost_rank_in_project <= 100
    )