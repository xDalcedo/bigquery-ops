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
  Daily read metrics aggregated by table.
  One row per table per day.
  Use for: finding most-read tables, reader analysis, query pattern analysis.
#}

WITH job_table_reads AS (
    SELECT
        DATE(j.creation_time) AS snapshot_date,
        j.internal_job_id,
        {{ generate_asset_id('ref.project_id', 'ref.dataset_id', 'ref.table_id') }} AS asset_id,
        ref.project_id AS table_catalog,
        ref.dataset_id AS table_schema,
        ref.table_id AS table_name,
        j.user_email,
        j.query_info.query_hashes.normalized_literals AS query_hash,
        j.statement_type_group
    FROM {{ ref('standardised_bigquery__jobs') }} j, UNNEST(j.referenced_tables) ref
    WHERE 
      j.state = 'DONE'
      AND j.referenced_tables IS NOT NULL
      AND ARRAY_LENGTH(j.referenced_tables) > 0
      AND DATE(j.creation_time) BETWEEN DATE_SUB({{ snapshot_date() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ snapshot_date() }}
      AND NOT STARTS_WITH(ref.dataset_id, '_')
)

SELECT
    job_table_reads.snapshot_date,
    job_table_reads.asset_id,
    job_table_reads.table_catalog,
    job_table_reads.table_schema,
    job_table_reads.table_name,

    -- Job counts
    COUNT(*) AS read_count,
    COUNT(DISTINCT internal_job_id) AS distinct_job_count,
    COUNT(DISTINCT query_hash) AS distinct_query_count,

    -- Reader counts
    COUNT(DISTINCT user_email) AS distinct_readers,
    COUNT(DISTINCT CASE
        WHEN user_email NOT LIKE '%.iam.gserviceaccount.com' THEN user_email
    END) AS distinct_human_readers,
    COUNT(DISTINCT CASE
        WHEN user_email LIKE '%.iam.gserviceaccount.com' THEN user_email
    END) AS distinct_service_account_readers,

    -- Statement type counts
    COUNTIF(statement_type_group = 'QUERY') AS select_count,
    COUNTIF(statement_type_group = 'BUILD') AS build_source_count,
    COUNTIF(statement_type_group = 'TEST') AS test_count,
    COUNTIF(statement_type_group = 'LOAD') AS load_source_count,

    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id

FROM {{ ref("mart_bigquery__sys_tracking") }}
    LEFT JOIN job_table_reads ON sys_tracking.asset_id = job_table_reads.asset_id
GROUP BY 1, 2, 3, 4, 5
