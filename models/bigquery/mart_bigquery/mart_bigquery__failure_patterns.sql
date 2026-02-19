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
  Aggregates failed jobs to identify patterns for debugging.
  Groups by error reason, table, user, and query to find recurring issues.
  Parses table names from error messages when available.
#}

WITH failed_jobs AS (
    SELECT
        snapshot_date,
        internal_job_id,
        user_email,
        user_type,
        statement_type,
        statement_type_group,
        query_hash,
        destination_asset_id,
        destination_table_catalog,
        destination_table_schema,
        destination_table_name,
        error_reason,
        error_message,
        execution_ms,
        total_bytes_processed,
        slot_ms,
        referenced_tables,
        -- Parse table reference from error message (pattern: project_id:dataset.table)
        REGEXP_EXTRACT(error_message, r'([a-zA-Z0-9_-]+):[a-zA-Z0-9_]+\.[a-zA-Z0-9_]+') AS parsed_table_catalog,
        REGEXP_EXTRACT(error_message, r'[a-zA-Z0-9_-]+:([a-zA-Z0-9_]+)\.[a-zA-Z0-9_]+') AS parsed_table_schema,
        REGEXP_EXTRACT(error_message, r'[a-zA-Z0-9_-]+:[a-zA-Z0-9_]+\.([a-zA-Z0-9_]+)') AS parsed_table_name
    FROM {{ ref('mart_bigquery__failed_jobs') }}
    WHERE
       snapshot_date BETWEEN DATE_SUB({{ snapshot_date() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ snapshot_date() }}
       AND error_reason NOT IN ('stopped')  -- Ignore non-actionable errors
),

-- Extract referenced tables for access denied errors
access_denied_tables AS (
    SELECT
        snapshot_date,
        internal_job_id,
        user_email,
        error_reason,
        error_message,
        query_hash,
        slot_ms,
        CAST(NULL AS STRING) AS table_catalog,
        CAST(NULL AS STRING) AS table_schema,
        CAST(NULL AS STRING) AS table_name,
        referenced_tables AS referenced_tables
    FROM failed_jobs
    WHERE error_reason = 'accessDenied'
      AND referenced_tables IS NOT NULL
),

-- Extract referenced tables for resourcesExceeded errors
resources_exceeded_tables AS (
    SELECT
        snapshot_date,
        internal_job_id,
        user_email,
        error_reason,
        error_message,
        query_hash,
        slot_ms,
        -- Use destination table if available, else first referenced table, else parsed from error
        COALESCE(
            destination_asset_id,
            {{ generate_asset_id('parsed_table_catalog', 'parsed_table_schema', 'parsed_table_name') }}
        ) AS table_asset_id,
        COALESCE(destination_table_catalog, parsed_table_catalog) AS table_catalog,
        COALESCE(destination_table_schema, parsed_table_schema) AS table_schema,
        COALESCE(destination_table_name, parsed_table_name) AS table_name,
        referenced_tables
    FROM failed_jobs
    WHERE error_reason = 'resourcesExceeded'
),

-- Extract context for rateLimitExceeded errors
rate_limit_tables AS (
    SELECT
        snapshot_date,
        internal_job_id,
        user_email,
        error_reason,
        error_message,
        query_hash,
        slot_ms,
        COALESCE(
            destination_asset_id,
            {{ generate_asset_id('parsed_table_catalog', 'parsed_table_schema', 'parsed_table_name') }}
        ) AS table_asset_id,
        COALESCE(destination_table_catalog, parsed_table_catalog) AS table_catalog,
        COALESCE(destination_table_schema, parsed_table_schema) AS table_schema,
        COALESCE(destination_table_name, parsed_table_name) AS table_name,
        referenced_tables
    FROM failed_jobs
    WHERE error_reason = 'rateLimitExceeded'
),

-- Errors with table parsed from message (invalid, notFound, duplicate)
table_parsed_errors AS (
    SELECT
        snapshot_date,
        internal_job_id,
        user_email,
        error_reason,
        error_message,
        query_hash,
        slot_ms,
        COALESCE(
            destination_asset_id,
            {{ generate_asset_id('parsed_table_catalog', 'parsed_table_schema', 'parsed_table_name') }}
        ) AS table_asset_id,
        COALESCE(destination_table_catalog, parsed_table_catalog) AS table_catalog,
        COALESCE(destination_table_schema, parsed_table_schema) AS table_schema,
        COALESCE(destination_table_name, parsed_table_name) AS table_name,
        referenced_tables
    FROM failed_jobs
    WHERE error_reason IN ('invalid', 'notFound', 'duplicate')
),

-- Failures by error reason (excluding errors handled separately)
by_error_reason AS (
    SELECT
        snapshot_date,
        error_reason,
        'ERROR_REASON' AS pattern_type,
        error_reason AS pattern_key,
        CAST(NULL AS STRING) AS table_catalog,
        CAST(NULL AS STRING) AS table_schema,
        CAST(NULL AS STRING) AS table_name,
        CAST(NULL AS STRING) AS user_email,
        COUNT(*) AS failure_count,
        COUNT(DISTINCT destination_asset_id) AS affected_tables,
        COUNT(DISTINCT user_email) AS affected_users,
        COUNT(DISTINCT query_hash) AS distinct_queries,
        ARRAY_AGG(DISTINCT error_message LIMIT 3) AS sample_error_messages,
        SUM(slot_ms) AS total_slot_ms_wasted,
        referenced_tables
    FROM failed_jobs
    WHERE error_reason NOT IN ('invalidQuery', 'accessDenied', 'resourcesExceeded', 'rateLimitExceeded', 'responseTooLarge', 'invalid', 'notFound', 'duplicate')
    GROUP BY 1, 2, referenced_tables
),

-- Failures by destination table
by_table AS (
    SELECT
        snapshot_date,
        error_reason,
        'TABLE' AS pattern_type,
        destination_asset_id AS pattern_key,
        destination_table_catalog AS table_catalog,
        destination_table_schema AS table_schema,
        destination_table_name AS table_name,
        CAST(NULL AS STRING) AS user_email,
        COUNT(*) AS failure_count,
        1 AS affected_tables,
        COUNT(DISTINCT user_email) AS affected_users,
        COUNT(DISTINCT query_hash) AS distinct_queries,
        ARRAY_AGG(DISTINCT error_message LIMIT 3) AS sample_error_messages,
        SUM(slot_ms) AS total_slot_ms_wasted,
        referenced_tables
    FROM failed_jobs
    WHERE destination_asset_id IS NOT NULL
      AND error_reason NOT IN ('invalidQuery', 'accessDenied', 'resourcesExceeded', 'rateLimitExceeded', 'responseTooLarge', 'invalid', 'notFound', 'duplicate')
      -- Exclude blacklisted datasets
      {{ exclude_dataset_filter('destination_table_schema') }}
    GROUP BY 1, 2, 4, 5, 6, 7, referenced_tables
),

-- Failures by user
by_user AS (
    SELECT
        snapshot_date,
        error_reason,
        'USER' AS pattern_type,
        user_email AS pattern_key,
        CAST(NULL AS STRING) AS table_catalog,
        CAST(NULL AS STRING) AS table_schema,
        CAST(NULL AS STRING) AS table_name,
        user_email,
        COUNT(*) AS failure_count,
        COUNT(DISTINCT destination_asset_id) AS affected_tables,
        1 AS affected_users,
        COUNT(DISTINCT query_hash) AS distinct_queries,
        ARRAY_AGG(DISTINCT error_message LIMIT 3) AS sample_error_messages,
        SUM(slot_ms) AS total_slot_ms_wasted,
        referenced_tables
    FROM failed_jobs
    WHERE error_reason NOT IN ('invalidQuery', 'accessDenied', 'resourcesExceeded', 'rateLimitExceeded', 'invalid', 'notFound', 'duplicate')
    GROUP BY 1, 2, 4, 8, referenced_tables
),

-- Failures by query (recurring query failures)
by_query AS (
    SELECT
        snapshot_date,
        error_reason,
        'QUERY' AS pattern_type,
        query_hash AS pattern_key,
        CAST(NULL AS STRING) AS table_catalog,
        CAST(NULL AS STRING) AS table_schema,
        CAST(NULL AS STRING) AS table_name,
        CAST(NULL AS STRING) AS user_email,
        COUNT(*) AS failure_count,
        COUNT(DISTINCT destination_asset_id) AS affected_tables,
        COUNT(DISTINCT user_email) AS affected_users,
        1 AS distinct_queries,
        ARRAY_AGG(DISTINCT error_message LIMIT 3) AS sample_error_messages,
        SUM(slot_ms) AS total_slot_ms_wasted,
        referenced_tables
    FROM failed_jobs
    WHERE query_hash IS NOT NULL
      AND error_reason NOT IN ('invalidQuery', 'accessDenied', 'resourcesExceeded', 'rateLimitExceeded', 'responseTooLarge', 'invalid', 'notFound', 'duplicate')
    GROUP BY 1, 2, 4, referenced_tables
    HAVING COUNT(*) > 1  -- Only recurring failures
),

-- Invalid query errors with full context (user + table + query)
by_invalid_query AS (
    SELECT
        snapshot_date,
        error_reason,
        'INVALID_QUERY' AS pattern_type,
        query_hash AS pattern_key,
        COALESCE(destination_table_catalog, parsed_table_catalog) AS table_catalog,
        COALESCE(destination_table_schema, parsed_table_schema) AS table_schema,
        COALESCE(destination_table_name, parsed_table_name) AS table_name,
        user_email,
        COUNT(*) AS failure_count,
        1 AS affected_tables,
        1 AS affected_users,
        1 AS distinct_queries,
        ARRAY_AGG(DISTINCT error_message LIMIT 3) AS sample_error_messages,
        SUM(slot_ms) AS total_slot_ms_wasted,
        referenced_tables
    FROM failed_jobs
    WHERE error_reason = 'invalidQuery'
      AND query_hash IS NOT NULL
      -- Exclude blacklisted datasets
      {{ exclude_dataset_filter('destination_table_schema') }}
      {{ exclude_dataset_filter('parsed_table_schema') }}
    GROUP BY 1, 2, 4, 5, 6, 7, 8, referenced_tables
),

-- Resources exceeded with table context
by_resources_exceeded AS (
    SELECT
        snapshot_date,
        error_reason,
        'RESOURCES_EXCEEDED' AS pattern_type,
        COALESCE(table_asset_id, query_hash) AS pattern_key,
        table_catalog,
        table_schema,
        table_name,
        user_email,
        COUNT(*) AS failure_count,
        1 AS affected_tables,
        1 AS affected_users,
        COUNT(DISTINCT query_hash) AS distinct_queries,
        ARRAY_AGG(DISTINCT error_message LIMIT 3) AS sample_error_messages,
        SUM(slot_ms) AS total_slot_ms_wasted,
        referenced_tables
    FROM resources_exceeded_tables
    WHERE TRUE
        {{ exclude_dataset_filter('table_schema') }}
    GROUP BY 1, 2, 4, 5, 6, 7, 8, referenced_tables
),

-- Rate limit exceeded with table context
by_rate_limit AS (
    SELECT
        snapshot_date,
        error_reason,
        'RATE_LIMIT' AS pattern_type,
        COALESCE(table_asset_id, query_hash) AS pattern_key,
        table_catalog,
        table_schema,
        table_name,
        user_email,
        COUNT(*) AS failure_count,
        1 AS affected_tables,
        1 AS affected_users,
        COUNT(DISTINCT query_hash) AS distinct_queries,
        ARRAY_AGG(DISTINCT error_message LIMIT 3) AS sample_error_messages,
        SUM(slot_ms) AS total_slot_ms_wasted,
        referenced_tables
    FROM rate_limit_tables
    WHERE TRUE
        {{ exclude_dataset_filter('table_schema') }}
    GROUP BY 1, 2, 4, 5, 6, 7, 8, referenced_tables
),

-- Response too large with user context
by_response_too_large AS (
    SELECT
        snapshot_date,
        error_reason,
        'RESPONSE_TOO_LARGE' AS pattern_type,
        COALESCE(query_hash, user_email) AS pattern_key,
        COALESCE(destination_table_catalog, parsed_table_catalog) AS table_catalog,
        COALESCE(destination_table_schema, parsed_table_schema) AS table_schema,
        COALESCE(destination_table_name, parsed_table_name) AS table_name,
        user_email,
        COUNT(*) AS failure_count,
        COUNT(DISTINCT destination_asset_id) AS affected_tables,
        1 AS affected_users,
        COUNT(DISTINCT query_hash) AS distinct_queries,
        ARRAY_AGG(DISTINCT error_message LIMIT 3) AS sample_error_messages,
        SUM(slot_ms) AS total_slot_ms_wasted,
        referenced_tables
    FROM failed_jobs
    WHERE error_reason = 'responseTooLarge'
        {{ exclude_dataset_filter('destination_table_schema') }}
        {{ exclude_dataset_filter('parsed_table_schema') }}
    GROUP BY 1, 2, 4, 5, 6, 7, 8, referenced_tables
),

-- Invalid errors with table context (parsed from error message)
by_invalid AS (
    SELECT
        snapshot_date,
        error_reason,
        'INVALID' AS pattern_type,
        COALESCE(table_asset_id, query_hash) AS pattern_key,
        table_catalog,
        table_schema,
        table_name,
        user_email,
        COUNT(*) AS failure_count,
        1 AS affected_tables,
        1 AS affected_users,
        COUNT(DISTINCT query_hash) AS distinct_queries,
        ARRAY_AGG(DISTINCT error_message LIMIT 3) AS sample_error_messages,
        SUM(slot_ms) AS total_slot_ms_wasted,
        referenced_tables
    FROM table_parsed_errors
    WHERE error_reason = 'invalid'
        {{ exclude_dataset_filter('table_schema') }}
    GROUP BY 1, 2, 4, 5, 6, 7, 8, referenced_tables
),

-- Not found errors with table context (parsed from error message)
by_not_found AS (
    SELECT
        snapshot_date,
        error_reason,
        'NOT_FOUND' AS pattern_type,
        COALESCE(table_asset_id, query_hash) AS pattern_key,
        table_catalog,
        table_schema,
        table_name,
        user_email,
        COUNT(*) AS failure_count,
        1 AS affected_tables,
        1 AS affected_users,
        COUNT(DISTINCT query_hash) AS distinct_queries,
        ARRAY_AGG(DISTINCT error_message LIMIT 3) AS sample_error_messages,
        SUM(slot_ms) AS total_slot_ms_wasted,
        referenced_tables
    FROM table_parsed_errors
    WHERE error_reason = 'notFound'
        {{ exclude_dataset_filter('table_schema') }}
    GROUP BY 1, 2, 4, 5, 6, 7, 8, referenced_tables
),

-- Duplicate errors with table context (parsed from error message)
by_duplicate AS (
    SELECT
        snapshot_date,
        error_reason,
        'DUPLICATE' AS pattern_type,
        COALESCE(table_asset_id, query_hash) AS pattern_key,
        table_catalog,
        table_schema,
        table_name,
        user_email,
        COUNT(*) AS failure_count,
        1 AS affected_tables,
        1 AS affected_users,
        COUNT(DISTINCT query_hash) AS distinct_queries,
        ARRAY_AGG(DISTINCT error_message LIMIT 3) AS sample_error_messages,
        SUM(slot_ms) AS total_slot_ms_wasted,
        referenced_tables
    FROM table_parsed_errors
    WHERE error_reason = 'duplicate'
        {{ exclude_dataset_filter('table_schema') }}
    GROUP BY 1, 2, 4, 5, 6, 7, 8, referenced_tables
),

-- Access denied by referenced table (shows which tables users couldn't read)
by_denied_table AS (
    SELECT
        snapshot_date,
        error_reason,
        'DENIED_TABLE' AS pattern_type,
        query_hash AS pattern_key,
        table_catalog,
        table_schema,
        table_name,
        CAST(NULL AS STRING) AS user_email,
        COUNT(*) AS failure_count,
        1 AS affected_tables,
        COUNT(DISTINCT user_email) AS affected_users,
        COUNT(DISTINCT query_hash) AS distinct_queries,
        ARRAY_AGG(DISTINCT error_message LIMIT 3) AS sample_error_messages,
        SUM(slot_ms) AS total_slot_ms_wasted,
        referenced_tables
    FROM access_denied_tables
    GROUP BY 1, 2, 4, 5, 6, 7, referenced_tables
),

-- Access denied by user+table combination (which users need access to which tables)
by_denied_user_table AS (
    SELECT
        snapshot_date,
        error_reason,
        'DENIED_USER_TABLE' AS pattern_type,
        CONCAT(user_email, ' -> ', query_hash) AS pattern_key,
        table_catalog,
        table_schema,
        table_name,
        user_email,
        COUNT(*) AS failure_count,
        1 AS affected_tables,
        1 AS affected_users,
        COUNT(DISTINCT query_hash) AS distinct_queries,
        ARRAY_AGG(DISTINCT error_message LIMIT 3) AS sample_error_messages,
        SUM(slot_ms) AS total_slot_ms_wasted,
        referenced_tables
    FROM access_denied_tables
    GROUP BY 1, 2, 4, 5, 6, 7, 8, referenced_tables
),

all_patterns AS (
    SELECT * FROM by_error_reason
    UNION ALL
    SELECT * FROM by_table
    UNION ALL
    SELECT * FROM by_user
    UNION ALL
    SELECT * FROM by_query
    UNION ALL
    SELECT * FROM by_invalid_query
    UNION ALL
    SELECT * FROM by_resources_exceeded
    UNION ALL
    SELECT * FROM by_rate_limit
    UNION ALL
    SELECT * FROM by_response_too_large
    UNION ALL
    SELECT * FROM by_invalid
    UNION ALL
    SELECT * FROM by_not_found
    UNION ALL
    SELECT * FROM by_duplicate
    UNION ALL
    SELECT * FROM by_denied_table
    UNION ALL
    SELECT * FROM by_denied_user_table
)

SELECT
    snapshot_date,
    pattern_type,
    pattern_key,
    error_reason,
    table_catalog,
    table_schema,
    table_name,
    user_email,
    failure_count,
    affected_tables,
    affected_users,
    distinct_queries,
    sample_error_messages,
    total_slot_ms_wasted,
    referenced_tables,
    -- Priority score for triage (higher = more urgent)
    (
        failure_count * 1.0
        + affected_tables * 2.0
        + affected_users * 1.5
        + (total_slot_ms_wasted / 3600000.0) * 0.5  -- Slot hours wasted
    ) AS priority_score,
    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id
FROM all_patterns
