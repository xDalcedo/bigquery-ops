{{ config(
    materialized = 'table',
    cluster_by = ["user_email", "asset_id"]
) }}

{#
  Tracks user access to tables over the past 90 days.
  Aggregates by user/table/statement_type_group with access counts and first_seen_date.
  New access can be identified by filtering on first_seen_date = recent date.
#}

WITH all_access AS (
    SELECT
        DATE(j.creation_time) AS snapshot_date,
        j.user_email,
        CASE
            WHEN j.user_email LIKE '%.iam.gserviceaccount.com' THEN 'SERVICE_ACCOUNT'
            ELSE 'HUMAN'
        END AS user_type,
        {{ identify_system_from_labels('j.labels') }} AS system_name,
        {{ generate_asset_id('ref.project_id', 'ref.dataset_id', 'ref.table_id') }} AS asset_id,
        ref.project_id AS table_catalog,
        ref.dataset_id AS table_schema,
        ref.table_id AS table_name,
        j.statement_type_group
    FROM {{ ref('standardised_bigquery__jobs') }} j,
    UNNEST(j.referenced_tables) ref
    WHERE DATE(j.creation_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY)
      AND j.state = 'DONE'
      AND j.referenced_tables IS NOT NULL
),

aggregated AS (
    SELECT
        user_email,
        ANY_VALUE(user_type) AS user_type,
        system_name,
        asset_id,
        ANY_VALUE(table_catalog) AS table_catalog,
        ANY_VALUE(table_schema) AS table_schema,
        ANY_VALUE(table_name) AS table_name,
        statement_type_group,
        MIN(snapshot_date) AS first_seen_date,
        MAX(snapshot_date) AS last_seen_date,
        COUNT(*) AS access_count,
        COUNT(DISTINCT snapshot_date) AS days_accessed
    FROM all_access
    GROUP BY user_email, system_name, asset_id, statement_type_group
)

SELECT
    user_email,
    user_type,
    system_name,
    asset_id,
    table_catalog,
    table_schema,
    table_name,
    statement_type_group,
    first_seen_date,
    last_seen_date,
    access_count,
    days_accessed,
    -- Flag for easy filtering of new access (first seen in last 7 days)
    first_seen_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY) AS is_new_access,
    CURRENT_TIMESTAMP() AS _processed_at
FROM aggregated
