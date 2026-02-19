{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    },
    cluster_by = ["error_reason"]
) }}

{#
  Tracks failed jobs for pipeline monitoring.
  Captures error details, affected tables, and patterns.
#}

SELECT
    DATE(j.creation_time) AS snapshot_date,
    j.internal_job_id,
    j.job_id,
    j.project_id,
    j.user_email,
    CASE
        WHEN j.user_email LIKE '%.iam.gserviceaccount.com' THEN 'SERVICE_ACCOUNT'
        ELSE 'HUMAN'
    END AS user_type,
    j.statement_type,
    j.statement_type_group,
    j.query_info.query_hashes.normalized_literals AS query_hash,

    -- Destination table (if any)
    j.downstream_asset_id AS destination_asset_id,
    j.destination_table.project_id AS destination_table_catalog,
    j.destination_table.dataset_id AS destination_table_schema,
    j.destination_table.table_id AS destination_table_name,

    -- Timing
    j.creation_time,
    j.start_time,
    j.end_time,
    TIMESTAMP_DIFF(j.end_time, j.start_time, MILLISECOND) AS execution_ms,
    TIMESTAMP_DIFF(j.start_time, j.creation_time, MILLISECOND) AS pending_ms,

    -- Error details
    j.state,
    j.error_result.reason AS error_reason,
    j.error_result.location AS error_location,
    j.error_result.message AS error_message,

    -- Resource usage before failure
    j.total_bytes_processed,
    j.slot_ms,
    j.reservation_id,
    CASE
        WHEN j.reservation_id IS NULL THEN 'ON_DEMAND'
        ELSE 'RESERVATION'
    END AS pricing_model,

    -- Context
    j.labels,
    j.query,
    j.referenced_tables,

    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id

FROM {{ ref('standardised_bigquery__jobs') }} j
WHERE
  DATE(j.creation_time) BETWEEN DATE_SUB({{ snapshot_date() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ snapshot_date() }}
  AND j.error_result IS NOT NULL
  -- Exclude user-initiated cancellations and stopped jobs (not actual failures)
  AND j.error_result.message != 'Job execution was cancelled: User requested cancellation'
  AND j.error_result.reason != 'stopped'
