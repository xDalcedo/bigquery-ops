{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    },
    cluster_by = ["user_email"]
) }}

{#
  Daily user activity summary.
  Tracks what users are doing: reads, writes, costs, tables accessed.
  For service accounts, identifies the triggering system via job labels (see system_tracking_labels var).
#}

WITH read_activity AS (
    SELECT
        DATE(j.creation_time) AS snapshot_date,
        j.user_email,
        j.labels,
        {{ generate_asset_id('ref.project_id', 'ref.dataset_id', 'ref.table_id') }} AS asset_id,
        ref.project_id AS table_catalog,
        ref.dataset_id AS table_schema,
        'READ' AS activity_type,
        j.statement_type_group,
        j.total_bytes_billed,
        j.slot_ms,
        j.reservation_id
    FROM {{ ref('standardised_bigquery__jobs') }} j, UNNEST(j.referenced_tables) ref
    WHERE
      DATE(j.creation_time) BETWEEN DATE_SUB({{ snapshot_date() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ snapshot_date() }}
      AND j.state = 'DONE'
      AND j.referenced_tables IS NOT NULL
),

write_activity AS (
    SELECT
        DATE(creation_time) AS snapshot_date,
        user_email,
        labels,
        asset_id,
        table_catalog,
        table_schema,
        'WRITE' AS activity_type,
        statement_type_group,
        total_bytes_billed,
        slot_ms,
        reservation_id
    FROM {{ ref('mart_bigquery__table_write_jobs') }}
    WHERE
        DATE(creation_time) BETWEEN DATE_SUB({{ snapshot_date() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ snapshot_date() }}
),

all_activity AS (
    SELECT * FROM read_activity
    UNION ALL
    SELECT * FROM write_activity
),

with_system AS (
    SELECT
        *,
        CASE
            WHEN user_email LIKE '%.iam.gserviceaccount.com' THEN 'SERVICE_ACCOUNT'
            ELSE 'HUMAN'
        END AS user_type,
        {{ identify_system_from_labels('labels') }} AS system_name
    FROM all_activity
),

user_summary AS (
    SELECT
        snapshot_date,
        user_email,
        user_type,
        system_name,

        -- Activity counts
        COUNT(*) AS total_operations,
        COUNTIF(activity_type = 'READ') AS read_operations,
        COUNTIF(activity_type = 'WRITE') AS write_operations,

        -- Tables accessed
        COUNT(DISTINCT asset_id) AS distinct_tables_accessed,
        COUNT(DISTINCT CASE WHEN activity_type = 'READ' THEN asset_id END) AS distinct_tables_read,
        COUNT(DISTINCT CASE WHEN activity_type = 'WRITE' THEN asset_id END) AS distinct_tables_written,

        -- Datasets accessed
        COUNT(DISTINCT CONCAT(table_catalog, '.', table_schema)) AS distinct_datasets_accessed,

        -- Statement types
        COUNTIF(statement_type_group = 'QUERY') AS query_count,
        COUNTIF(statement_type_group = 'BUILD') AS build_count,
        COUNTIF(statement_type_group = 'LOAD') AS load_count,
        COUNTIF(statement_type_group = 'ALTER') AS alter_count,

        -- Cost metrics (on-demand)
        SUM(CASE WHEN reservation_id IS NULL THEN total_bytes_billed ELSE 0 END) AS on_demand_bytes_billed,
        SUM(CASE WHEN reservation_id IS NULL THEN total_bytes_billed ELSE 0 END) * 5.0 / 1099511627776 AS on_demand_cost_usd,

        -- Resource metrics (reservation)
        SUM(CASE WHEN reservation_id IS NOT NULL THEN slot_ms ELSE 0 END) AS reservation_slot_ms,

        -- Combined
        SUM(slot_ms) AS total_slot_ms

    FROM with_system
    GROUP BY 1, 2, 3, 4
)

SELECT
    snapshot_date,
    user_email,
    user_type,
    system_name,
    total_operations,
    read_operations,
    write_operations,
    distinct_tables_accessed,
    distinct_tables_read,
    distinct_tables_written,
    distinct_datasets_accessed,
    query_count,
    build_count,
    load_count,
    alter_count,
    on_demand_bytes_billed,
    on_demand_cost_usd,
    reservation_slot_ms,
    total_slot_ms,
    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id
FROM user_summary
