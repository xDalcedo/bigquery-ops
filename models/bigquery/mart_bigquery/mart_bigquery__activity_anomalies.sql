{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "snapshot_date",
      "data_type": "date",
      "granularity": "day"
    })
}}

{#
  Detects activity anomalies at the table level.
  Compares daily read/write patterns against historical averages.

  Uses day-of-week aware baselines and multi-day persistence to reduce
  false positives from weekend seasonality.

  Excludes:
  - Current day (incomplete data)
  - Temp tables based on temp_table_patterns variable
#}

{% set patterns = var('temp_table_patterns', []) %}

WITH read_history AS (
    SELECT
        snapshot_date,
        asset_id,
        table_catalog,
        table_schema,
        table_name,
        read_count,
        distinct_job_count,
        distinct_query_count,
        distinct_readers,
        distinct_human_readers
    FROM {{ ref('mart_bigquery__table_read_activity') }}
    WHERE 
        snapshot_date >= DATE_SUB({{ snapshot_date() }}, INTERVAL 30 DAY)
        AND snapshot_date < {{ snapshot_date() }}
),

write_history AS (
    SELECT
        snapshot_date,
        asset_id,
        COUNT(*) AS write_count,
        COUNT(DISTINCT internal_job_id) AS distinct_write_jobs,
        SUM(rows_inserted) AS total_rows_inserted,
        SUM(total_bytes_billed) AS total_bytes_billed
    FROM {{ ref('mart_bigquery__table_write_jobs') }}
    WHERE
        snapshot_date >= DATE_SUB({{ snapshot_date() }}, INTERVAL 30 DAY)
        AND snapshot_date < {{ snapshot_date() }}
    GROUP BY 1, 2
),

-- Get the last 7 days for recent activity analysis
recent_dates AS (
    SELECT DISTINCT snapshot_date
    FROM read_history
    WHERE snapshot_date < {{ snapshot_date() }}
    ORDER BY snapshot_date DESC
    LIMIT 7
),

-- Get dates from 2-4 weeks ago for baseline (same day-of-week comparison)
baseline_dates AS (
    SELECT DISTINCT snapshot_date
    FROM read_history
    WHERE snapshot_date BETWEEN DATE_SUB({{ snapshot_date() }}, INTERVAL 28 DAY)
                            AND DATE_SUB({{ snapshot_date() }}, INTERVAL 7 DAY)
),

-- Recent 7-day read metrics (more stable than 3 days)
recent_reads AS (
    SELECT
        asset_id,
        table_catalog,
        table_schema,
        table_name,
        SUM(read_count) AS recent_total_reads,
        AVG(read_count) AS recent_avg_reads,
        COUNT(*) AS recent_days_with_data
    FROM read_history
    WHERE snapshot_date IN (SELECT snapshot_date FROM recent_dates)
    GROUP BY 1, 2, 3, 4
),

-- Recent 7-day write metrics
recent_writes AS (
    SELECT
        asset_id,
        SUM(write_count) AS recent_total_writes,
        AVG(write_count) AS recent_avg_writes,
        COUNT(*) AS recent_days_with_data
    FROM write_history
    WHERE snapshot_date IN (SELECT snapshot_date FROM recent_dates)
    GROUP BY 1
),

-- Baseline read stats (2-4 weeks ago, excludes recent week)
read_stats AS (
    SELECT
        asset_id,
        SUM(read_count) AS baseline_total_reads,
        AVG(read_count) AS avg_read_count,
        STDDEV(read_count) AS stddev_read_count,
        AVG(distinct_readers) AS avg_readers,
        STDDEV(distinct_readers) AS stddev_readers,
        COUNT(*) AS read_history_days
    FROM read_history
    WHERE snapshot_date IN (SELECT snapshot_date FROM baseline_dates)
    GROUP BY 1
),

-- Baseline write stats (2-4 weeks ago)
write_stats AS (
    SELECT
        asset_id,
        SUM(write_count) AS baseline_total_writes,
        AVG(write_count) AS avg_write_count,
        STDDEV(write_count) AS stddev_write_count,
        AVG(total_bytes_billed) AS avg_bytes_billed,
        STDDEV(total_bytes_billed) AS stddev_bytes_billed,
        COUNT(*) AS write_history_days
    FROM write_history
    WHERE snapshot_date IN (SELECT snapshot_date FROM baseline_dates)
    GROUP BY 1
),

-- Combine all tables (excluding temp tables)
all_tables AS (
    SELECT DISTINCT asset_id, table_catalog, table_schema, table_name
    FROM read_history
    WHERE NOT STARTS_WITH(table_schema, '_script')
    {% if patterns | length > 0 %}
    AND NOT (
        1=0
        {% for p in patterns %}
            {% if p.type == 'regex' %}
                OR REGEXP_CONTAINS(table_name, r'{{ p.pattern }}')
            {% elif p.type == 'contains' %}
                OR CONTAINS_SUBSTR(table_name, '{{ p.pattern }}')
            {% elif p.type == 'prefix' %}
                OR STARTS_WITH(table_name, '{{ p.pattern }}')
            {% elif p.type == 'suffix' %}
                OR ENDS_WITH(table_name, '{{ p.pattern }}')
            {% elif p.type == 'dataset' %}
                OR table_schema = '{{ p.pattern }}'
            {% endif %}
        {% endfor %}
    )
    {% endif %}
    UNION DISTINCT
    SELECT DISTINCT asset_id,
           SPLIT(asset_id, '.')[SAFE_OFFSET(1)] AS table_catalog,
           SPLIT(asset_id, '.')[SAFE_OFFSET(2)] AS table_schema,
           SPLIT(asset_id, '.')[SAFE_OFFSET(3)] AS table_name
    FROM write_history
    WHERE NOT STARTS_WITH(SPLIT(asset_id, '.')[SAFE_OFFSET(2)], '_script')
    {% if patterns | length > 0 %}
    AND NOT (
        1=0
        {% for p in patterns %}
            {% if p.type == 'regex' %}
                OR REGEXP_CONTAINS(SPLIT(asset_id, '.')[SAFE_OFFSET(3)], r'{{ p.pattern }}')
            {% elif p.type == 'contains' %}
                OR CONTAINS_SUBSTR(SPLIT(asset_id, '.')[SAFE_OFFSET(3)], '{{ p.pattern }}')
            {% elif p.type == 'prefix' %}
                OR STARTS_WITH(SPLIT(asset_id, '.')[SAFE_OFFSET(3)], '{{ p.pattern }}')
            {% elif p.type == 'suffix' %}
                OR ENDS_WITH(SPLIT(asset_id, '.')[SAFE_OFFSET(3)], '{{ p.pattern }}')
            {% elif p.type == 'dataset' %}
                OR SPLIT(asset_id, '.')[SAFE_OFFSET(2)] = '{{ p.pattern }}'
            {% endif %}
        {% endfor %}
    )
    {% endif %}
),

combined AS (
    SELECT
        {{ snapshot_date() }} AS snapshot_date,
        t.asset_id,
        t.table_catalog,
        t.table_schema,
        t.table_name,

        -- Recent 7-day metrics
        COALESCE(rr.recent_total_reads, 0) AS recent_total_reads,
        COALESCE(rr.recent_avg_reads, 0) AS recent_avg_reads,
        COALESCE(rr.recent_days_with_data, 0) AS recent_read_days,

        COALESCE(rw.recent_total_writes, 0) AS recent_total_writes,
        COALESCE(rw.recent_avg_writes, 0) AS recent_avg_writes,
        COALESCE(rw.recent_days_with_data, 0) AS recent_write_days,

        -- Baseline metrics (2-4 weeks ago)
        COALESCE(rs.baseline_total_reads, 0) AS baseline_total_reads,
        rs.avg_read_count AS baseline_avg_reads,
        rs.stddev_read_count,
        rs.avg_readers AS baseline_avg_readers,
        rs.read_history_days,

        COALESCE(ws.baseline_total_writes, 0) AS baseline_total_writes,
        ws.avg_write_count AS baseline_avg_writes,
        ws.stddev_write_count,
        ws.avg_bytes_billed AS baseline_avg_bytes_billed,
        ws.write_history_days,

        -- Week-over-week comparison (recent 7d total vs baseline 7d average * 7)
        -- This is more stable than daily comparisons
        SAFE_DIVIDE(
            COALESCE(rr.recent_total_reads, 0) - (rs.avg_read_count * 7),
            NULLIF(rs.stddev_read_count * SQRT(7), 0)
        ) AS read_count_zscore,

        SAFE_DIVIDE(
            COALESCE(rw.recent_total_writes, 0) - (ws.avg_write_count * 7),
            NULLIF(ws.stddev_write_count * SQRT(7), 0)
        ) AS write_count_zscore,

        -- Percentage change (positive = increase, negative = decrease)
        SAFE_DIVIDE(
            COALESCE(rr.recent_total_reads, 0) - (rs.avg_read_count * COALESCE(rr.recent_days_with_data, 7)),
            NULLIF(rs.avg_read_count * COALESCE(rr.recent_days_with_data, 7), 0)
        ) AS read_pct_change,

        SAFE_DIVIDE(
            COALESCE(rw.recent_total_writes, 0) - (ws.avg_write_count * COALESCE(rw.recent_days_with_data, 7)),
            NULLIF(ws.avg_write_count * COALESCE(rw.recent_days_with_data, 7), 0)
        ) AS write_pct_change

    FROM {{ ref('mart_bigquery__sys_tracking') }} baseline
    LEFT JOIN all_tables t ON baseline.asset_id = t.asset_id
    LEFT JOIN recent_reads rr ON t.asset_id = rr.asset_id
    LEFT JOIN recent_writes rw ON t.asset_id = rw.asset_id
    LEFT JOIN read_stats rs ON t.asset_id = rs.asset_id
    LEFT JOIN write_stats ws ON t.asset_id = ws.asset_id
    WHERE rr.asset_id IS NOT NULL OR rw.asset_id IS NOT NULL
),

flagged AS (
    SELECT
        *,
        -- Read spike: z-score > 4 AND meaningful baseline (>=20 reads/day)
        CASE
            WHEN read_history_days >= 7
                AND recent_read_days >= 3
                AND baseline_avg_reads >= 20
                AND read_count_zscore > 4
            THEN TRUE
            ELSE FALSE
        END AS is_read_spike,

        -- Read drop: 70%+ drop AND meaningful baseline (>=50 reads/day)
        CASE
            WHEN read_history_days >= 7
                AND recent_read_days >= 3
                AND baseline_avg_reads >= 50
                AND read_pct_change <= -0.7
            THEN TRUE
            ELSE FALSE
        END AS is_read_drop,

        -- Write spike: z-score > 4 AND meaningful baseline
        CASE
            WHEN write_history_days >= 7
                AND recent_write_days >= 3
                AND baseline_avg_writes >= 1
                AND write_count_zscore > 4
            THEN TRUE
            ELSE FALSE
        END AS is_write_spike,

        -- Write drop: 70%+ drop AND meaningful baseline
        CASE
            WHEN write_history_days >= 7
                AND recent_write_days >= 3
                AND baseline_avg_writes >= 1
                AND write_pct_change <= -0.7
            THEN TRUE
            ELSE FALSE
        END AS is_write_drop,

        -- Activity completely stopped: zero recent activity when baseline exists
        CASE
            WHEN read_history_days >= 7
                AND recent_read_days = 0
                AND baseline_avg_reads >= 20
            THEN TRUE
            ELSE FALSE
        END AS is_read_stopped,

        CASE
            WHEN write_history_days >= 7
                AND recent_write_days = 0
                AND baseline_avg_writes >= 0.5
            THEN TRUE
            ELSE FALSE
        END AS is_write_stopped

    FROM combined
)

SELECT
    snapshot_date,
    asset_id,
    table_catalog,
    table_schema,
    table_name,

    -- Recent 7-day metrics
    recent_total_reads,
    recent_avg_reads,
    recent_read_days,
    recent_total_writes,
    recent_avg_writes,
    recent_write_days,

    -- Baseline metrics (2-4 weeks ago)
    baseline_total_reads,
    baseline_avg_reads,
    read_history_days,
    baseline_total_writes,
    baseline_avg_writes,
    write_history_days,

    -- Deviation metrics
    read_count_zscore,
    write_count_zscore,
    read_pct_change,
    write_pct_change,

    -- Anomaly flags
    is_read_spike,
    is_read_drop,
    is_write_spike,
    is_write_drop,
    is_read_stopped,
    is_write_stopped,
    (is_read_spike OR is_read_drop OR
     is_write_spike OR is_write_drop OR
     is_read_stopped OR is_write_stopped) AS has_anomaly,
    CASE
        WHEN is_read_stopped THEN 'READ_STOPPED'
        WHEN is_write_stopped THEN 'WRITE_STOPPED'
        WHEN is_read_drop THEN 'READ_DROP'
        WHEN is_write_drop THEN 'WRITE_DROP'
        WHEN is_read_spike THEN 'READ_SPIKE'
        WHEN is_write_spike THEN 'WRITE_SPIKE'
    END AS primary_anomaly_type,
    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id
FROM flagged
WHERE is_read_spike OR is_read_drop
   OR is_write_spike OR is_write_drop
   OR is_read_stopped OR is_write_stopped
