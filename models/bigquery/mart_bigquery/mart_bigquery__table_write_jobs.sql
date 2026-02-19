{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    },
    cluster_by = ["table_catalog", "table_schema", "table_name"]
) }}

{#
  Jobs by destination (target) table.
  One row per job that writes to a table.
  Use for: build performance, cost analysis, DML tracking, upstream dependencies.
#}

SELECT
    DATE(j.creation_time) AS snapshot_date,
    j.internal_job_id,
    j.job_id,
    j.project_id AS job_project_id,

    -- Destination table
    j.downstream_asset_id AS asset_id,
    j.destination_table.project_id AS table_catalog,
    j.destination_table.dataset_id AS table_schema,
    j.destination_table.table_id AS table_name,

    -- Job context
    j.user_email,
    CASE
        WHEN j.user_email LIKE '%.iam.gserviceaccount.com' THEN 'SERVICE_ACCOUNT'
        ELSE 'HUMAN'
    END AS user_type,
    j.statement_type,
    j.statement_type_group,
    j.query_info.query_hashes.normalized_literals AS query_hash,

    -- Timing
    j.creation_time,
    j.start_time,
    j.end_time,
    TIMESTAMP_DIFF(j.end_time, j.start_time, MILLISECOND) AS execution_ms,
    TIMESTAMP_DIFF(j.start_time, j.creation_time, MILLISECOND) AS pending_ms,

    -- Cost metrics (fully attributable to destination table)
    j.total_bytes_processed,
    j.total_bytes_billed,
    j.slot_ms,

    -- DML statistics
    CAST(j.dml_statistics.inserted_row_count AS INT64) AS rows_inserted,
    CAST(j.dml_statistics.deleted_row_count AS INT64) AS rows_deleted,
    CAST(j.dml_statistics.updated_row_count AS INT64) AS rows_updated,
    j.total_modified_partitions,

    -- Upstream dependencies
    ARRAY_LENGTH(j.referenced_tables) AS upstream_table_count,
    j.referenced_tables,

    j.labels,
    j.reservation_id,
    j.error_result

FROM {{ ref("mart_bigquery__sys_tracking") }}
    LEFT JOIN {{ ref('standardised_bigquery__jobs') }} j ON sys_tracking.asset_id = j.downstream_asset_id
WHERE 
  j.state = 'DONE'
  AND j.downstream_asset_id IS NOT NULL
  AND DATE(j.creation_time) BETWEEN DATE_SUB({{ snapshot_date() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ snapshot_date() }}
  
