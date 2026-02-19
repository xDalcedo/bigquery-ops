{{ config(materialized = 'table') }}

{#
  Identifies unused tables - not queried in 90+ days.
  Includes metrics to prioritize which tables to drop.
#}

{% set unused_threshold_days = 90 %}

WITH current_tables AS (
    SELECT
        snapshot_date,
        asset_id,
        table_catalog,
        table_schema,
        table_name,
        creation_time,
        total_rows,
        total_logical_bytes,
        active_logical_bytes,
        long_term_logical_bytes,
        storage_last_modified_time
    FROM {{ ref('standardised_bigquery__table_storage') }}
    WHERE {{ from_latest_snapshot(ref('standardised_bigquery__table_storage')) }}
      AND deleted = FALSE
      AND creation_time <= TIMESTAMP_SUB(TIMESTAMP({{ snapshot_date() }}), INTERVAL 7 DAY)
),

-- Last read date per table (from read activity history)
last_reads AS (
    SELECT
        asset_id,
        MAX(snapshot_date) AS last_read_date,
        SUM(read_count) AS total_read_count_90d,
        SUM(distinct_readers) AS total_readers_90d
    FROM {{ ref('mart_bigquery__table_read_activity') }}
    WHERE 
        snapshot_date >= DATE_SUB({{ snapshot_date() }}, INTERVAL {{ unused_threshold_days }} DAY)
        AND test_count != read_count
    GROUP BY 1
),

-- Last write date per table (from write jobs history)
last_writes AS (
    SELECT
        asset_id,
        MAX(snapshot_date) AS last_write_date,
        COUNT(*) AS total_write_count_90d
    FROM {{ ref('mart_bigquery__table_write_jobs') }}
    WHERE snapshot_date >= DATE_SUB({{ snapshot_date() }}, INTERVAL {{ unused_threshold_days }} DAY)
    GROUP BY 1
),

-- Check if table has downstream dependencies
downstream_deps AS (
    SELECT DISTINCT
        upstream_asset_id AS asset_id,
        TRUE AS has_downstream_dependencies
    FROM {{ ref('mart_bigquery__table_dependencies') }}
    WHERE last_seen_date >= DATE_SUB({{ snapshot_date() }}, INTERVAL 30 DAY)
),

combined AS (
    SELECT
        t.snapshot_date,
        t.asset_id,
        t.table_catalog,
        t.table_schema,
        t.table_name,
        t.creation_time,
        t.total_rows,
        t.total_logical_bytes,
        t.active_logical_bytes,
        t.long_term_logical_bytes,
        t.storage_last_modified_time,

        -- Read metrics
        r.last_read_date,
        r.total_read_count_90d,
        r.total_readers_90d,

        -- Write metrics
        w.last_write_date,
        w.total_write_count_90d,

        -- Dependencies
        COALESCE(d.has_downstream_dependencies, FALSE) AS has_downstream_dependencies,

        -- Derived metrics
        DATE_DIFF({{ current_date() }}, DATE(t.creation_time), DAY) AS table_age_days,
        DATE_DIFF({{ current_date() }}, r.last_read_date, DAY) AS days_since_last_read,
        DATE_DIFF({{ current_date() }}, w.last_write_date, DAY) AS days_since_last_write,

        -- Storage cost estimate (using long-term pricing $0.01/GB/month for simplicity)
        t.total_logical_bytes / 1073741824.0 * 0.01 AS estimated_monthly_storage_cost_usd

    FROM current_tables t
    LEFT JOIN last_reads r ON t.asset_id = r.asset_id
    LEFT JOIN last_writes w ON t.asset_id = w.asset_id
    LEFT JOIN downstream_deps d ON t.asset_id = d.asset_id
),

unused_tables AS (
    SELECT
        *,
        -- Priority score: higher = more important to drop
        -- Factors: size (bigger = higher priority), no dependencies, truly unused
        (
            -- Size factor (log scale, max ~10 points for 1TB)
            LEAST(LOG10(GREATEST(total_logical_bytes, 1)) - 6, 10)
            -- No dependencies bonus (+5)
            + CASE WHEN has_downstream_dependencies = FALSE THEN 5 ELSE 0 END
            -- Never read bonus (+3)
            + CASE WHEN last_read_date IS NULL THEN 3 ELSE 0 END
            -- Never written in 90d bonus (+2)
            + CASE WHEN last_write_date IS NULL THEN 2 ELSE 0 END
            -- Long-term storage bonus (already in cold storage, +1)
            + CASE WHEN long_term_logical_bytes > active_logical_bytes THEN 1 ELSE 0 END
        ) AS drop_priority_score

    FROM combined
    WHERE last_read_date IS NULL  -- Never read in 90 days
       OR days_since_last_read >= {{ unused_threshold_days }}
)

SELECT
    snapshot_date,
    asset_id,
    table_catalog,
    table_schema,
    table_name,
    creation_time,
    table_age_days,
    total_rows,
    total_logical_bytes,
    active_logical_bytes,
    long_term_logical_bytes,
    estimated_monthly_storage_cost_usd,
    storage_last_modified_time,
    last_read_date,
    days_since_last_read,
    total_read_count_90d,
    total_readers_90d,
    last_write_date,
    days_since_last_write,
    total_write_count_90d,
    has_downstream_dependencies,
    drop_priority_score,
    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id
FROM unused_tables
