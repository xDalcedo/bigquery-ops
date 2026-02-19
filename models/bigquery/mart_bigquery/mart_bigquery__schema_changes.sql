{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    })
}}

WITH tables AS (
    SELECT
        distinct asset_id
    FROM {{ ref('standardised_bigquery__table_columns') }}
    WHERE snapshot_date = DATE_SUB(
        (SELECT MAX(snapshot_date) FROM {{ ref('standardised_bigquery__table_columns') }} WHERE snapshot_date <= {{ snapshot_date() }}),
        INTERVAL 1 DAY
    )
    AND is_system_defined = 'NO'
    {{ exclude_dataset_filter('table_schema') }}
),

current_columns AS (
    SELECT
        tc.snapshot_date,
        tc.asset_id,
        tc.column_id,
        tc.table_catalog,
        tc.table_schema,
        tc.table_name,
        tc.column_name,
        tc.ordinal_position,
        tc.is_nullable,
        tc.data_type,
        tc.is_partitioning_column,
        tc.clustering_ordinal_position,
        tc.column_default,
        tc.policy_tags
    FROM --(SELECT asset_id FROM {{ ref('mart_bigquery__sys_tracking') }}) t
      --  LEFT JOIN 
      tables t LEFT JOIN
      {{ ref('standardised_bigquery__table_columns') }} tc ON t.asset_id = tc.asset_id
    WHERE {{ from_latest_snapshot(ref('standardised_bigquery__table_columns')) }}
      AND is_system_defined = 'NO'
      AND tc.asset_id IS NOT NULL
),

previous_columns AS (
    SELECT
        tc.asset_id,
        tc.column_id,
        tc.column_name,
        tc.ordinal_position,
        tc.is_nullable,
        tc.data_type,
        tc.is_partitioning_column,
        tc.clustering_ordinal_position,
        tc.column_default,
        tc.policy_tags
    FROM 
    --(SELECT asset_id FROM {{ ref('mart_bigquery__sys_tracking') }}) t
     --   LEFT JOIN 
     -- tables t LEFT JOIN
     {{ ref('standardised_bigquery__table_columns') }} tc -- ON t.asset_id = tc.asset_id
    WHERE snapshot_date = DATE_SUB(
        (SELECT MAX(snapshot_date) FROM {{ ref('standardised_bigquery__table_columns') }} WHERE snapshot_date <= {{ snapshot_date() }}),
        INTERVAL 1 DAY
    )
      AND is_system_defined = 'NO'
      AND tc.asset_id IS NOT NULL
      {{ exclude_dataset_filter('table_schema') }}
),

-- Columns added
added AS (
    SELECT
        curr.snapshot_date,
        curr.asset_id,
        curr.table_catalog,
        curr.table_schema,
        curr.table_name,
        curr.column_name,
        'COLUMN_ADDED' AS change_type,
        CAST(NULL AS STRING) AS previous_value,
        curr.data_type AS new_value,
        curr.ordinal_position
    FROM current_columns curr
    LEFT JOIN previous_columns prev
        ON curr.column_id = prev.column_id
    WHERE prev.column_id IS NULL
),

-- Columns removed
removed AS (
    SELECT
        curr_snap.snapshot_date,
        prev.asset_id,
        SPLIT(prev.asset_id, '.')[SAFE_OFFSET(1)] AS table_catalog,
        SPLIT(prev.asset_id, '.')[SAFE_OFFSET(2)] AS table_schema,
        SPLIT(prev.asset_id, '.')[SAFE_OFFSET(3)] AS table_name,
        prev.column_name,
        'COLUMN_REMOVED' AS change_type,
        prev.data_type AS previous_value,
        CAST(NULL AS STRING) AS new_value,
        prev.ordinal_position
    FROM previous_columns prev
    LEFT JOIN current_columns curr
        ON prev.column_id = curr.column_id
    CROSS JOIN (SELECT MAX(snapshot_date) AS snapshot_date FROM current_columns) curr_snap
    WHERE curr.column_id IS NULL
      -- Only report removals for tables that still exist in current snapshot
      AND prev.asset_id IN (SELECT DISTINCT asset_id FROM current_columns)
),

-- Column type changed
type_changed AS (
    SELECT
        curr.snapshot_date,
        curr.asset_id,
        curr.table_catalog,
        curr.table_schema,
        curr.table_name,
        curr.column_name,
        'TYPE_CHANGED' AS change_type,
        prev.data_type AS previous_value,
        curr.data_type AS new_value,
        curr.ordinal_position
    FROM current_columns curr
    INNER JOIN previous_columns prev
        ON curr.column_id = prev.column_id
    WHERE curr.data_type != prev.data_type
),

-- Nullable changed
nullable_changed AS (
    SELECT
        curr.snapshot_date,
        curr.asset_id,
        curr.table_catalog,
        curr.table_schema,
        curr.table_name,
        curr.column_name,
        'NULLABLE_CHANGED' AS change_type,
        prev.is_nullable AS previous_value,
        curr.is_nullable AS new_value,
        curr.ordinal_position
    FROM current_columns curr
    INNER JOIN previous_columns prev
        ON curr.column_id = prev.column_id
    WHERE curr.is_nullable != prev.is_nullable
),

-- Column position changed (reorder)
-- position_changed AS (
--     SELECT
--         curr.snapshot_date,
--         curr.asset_id,
--         curr.table_catalog,
--         curr.table_schema,
--         curr.table_name,
--         curr.column_name,
--         'POSITION_CHANGED' AS change_type,
--         CAST(prev.ordinal_position AS STRING) AS previous_value,
--         CAST(curr.ordinal_position AS STRING) AS new_value,
--         curr.ordinal_position
--     FROM current_columns curr
--     INNER JOIN previous_columns prev
--         ON curr.column_id = prev.column_id
--     WHERE curr.ordinal_position != prev.ordinal_position
-- ),

-- Policy tags changed
policy_changed AS (
    SELECT
        curr.snapshot_date,
        curr.asset_id,
        curr.table_catalog,
        curr.table_schema,
        curr.table_name,
        curr.column_name,
        'POLICY_TAGS_CHANGED' AS change_type,
        TO_JSON_STRING(prev.policy_tags) AS previous_value,
        TO_JSON_STRING(curr.policy_tags) AS new_value,
        curr.ordinal_position
    FROM current_columns curr
    INNER JOIN previous_columns prev
        ON curr.column_id = prev.column_id
    WHERE TO_JSON_STRING(curr.policy_tags) != TO_JSON_STRING(prev.policy_tags)
),

all_changes AS (
    SELECT * FROM added
    UNION ALL SELECT * FROM removed
    UNION ALL SELECT * FROM type_changed
    UNION ALL SELECT * FROM nullable_changed
    -- UNION ALL SELECT * FROM position_changed
    UNION ALL SELECT * FROM policy_changed
)

SELECT
    all_changes.snapshot_date,
    all_changes.asset_id,
    table_catalog,
    table_schema,
    table_name,
    column_name,
    change_type,
    previous_value,
    new_value,
    ordinal_position,
    COALESCE(t.downstream_count, 0) AS downstream_count,
    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id
FROM all_changes
LEFT JOIN (SELECT asset_id, downstream_count FROM {{ ref('mart_bigquery__sys_tracking') }}) t ON all_changes.asset_id = t.asset_id

