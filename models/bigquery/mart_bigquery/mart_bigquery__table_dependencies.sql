{{ config(
    materialized = 'table',
    cluster_by = ["downstream_asset_id", "upstream_asset_id"]
) }}

{#
  Tracks dependencies between tables (upstream → downstream).
  - Uses 35 days of job history
  - Flags temp tables based on temp_table_patterns variable
  - Keeps all edges (including temp tables) for easier debugging

  Configure temp_table_patterns variable to identify temp tables:
    temp_table_patterns:
      - pattern: "_\\d{8}"           # matches table_20260131
        type: "regex"
      - pattern: "temp_"             # matches temp_* tables
        type: "prefix"
#}

WITH raw_dependencies AS (
    SELECT
        DATE(j.creation_time) AS snapshot_date,
        {{ generate_asset_id('ref.project_id', 'ref.dataset_id', 'ref.table_id') }} AS upstream_asset_id,
        ref.project_id AS upstream_table_catalog,
        ref.dataset_id AS upstream_table_schema,
        ref.table_id AS upstream_table_name,
        {{ generate_asset_id('j.destination_table.project_id', 'j.destination_table.dataset_id', 'j.destination_table.table_id') }} AS downstream_asset_id,
        j.destination_table.project_id AS downstream_table_catalog,
        j.destination_table.dataset_id AS downstream_table_schema,
        j.destination_table.table_id AS downstream_table_name
    FROM {{ ref('standardised_bigquery__jobs') }} j,
    UNNEST(j.referenced_tables) ref
    WHERE j.statement_type_group IN ('BUILD', 'LOAD')
      AND j.state = 'DONE'
      AND j.destination_table IS NOT NULL
      AND DATE(j.creation_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 35 DAY)
      -- Exclude self-dependencies (table A -> table A)
      AND {{ generate_asset_id('ref.project_id', 'ref.dataset_id', 'ref.table_id') }}
          != {{ generate_asset_id('j.destination_table.project_id', 'j.destination_table.dataset_id', 'j.destination_table.table_id') }}
),

-- Add temp table flags based on patterns
edges_with_flags AS (
    SELECT
        snapshot_date,
        upstream_asset_id,
        upstream_table_catalog,
        upstream_table_schema,
        upstream_table_name,
        downstream_asset_id,
        downstream_table_catalog,
        downstream_table_schema,
        downstream_table_name,
        -- Check if upstream is a temp table
        CASE WHEN (
            1=0
            {% set patterns = var('temp_table_patterns', []) %}
            {% for p in patterns %}
                {% if p.type == 'regex' %}
                    OR REGEXP_CONTAINS(upstream_table_name, r'{{ p.pattern }}')
                {% elif p.type == 'contains' %}
                    OR CONTAINS_SUBSTR(upstream_table_name, '{{ p.pattern }}')
                {% elif p.type == 'prefix' %}
                    OR STARTS_WITH(upstream_table_name, '{{ p.pattern }}')
                {% elif p.type == 'suffix' %}
                    OR ENDS_WITH(upstream_table_name, '{{ p.pattern }}')
                {% elif p.type == 'dataset' %}
                    OR upstream_table_schema = '{{ p.pattern }}'
                {% endif %}
            {% endfor %}
        ) THEN TRUE ELSE FALSE END AS upstream_is_temp,
        -- Check if downstream is a temp table
        CASE WHEN (
            1=0
            {% for p in patterns %}
                {% if p.type == 'regex' %}
                    OR REGEXP_CONTAINS(downstream_table_name, r'{{ p.pattern }}')
                {% elif p.type == 'contains' %}
                    OR CONTAINS_SUBSTR(downstream_table_name, '{{ p.pattern }}')
                {% elif p.type == 'prefix' %}
                    OR STARTS_WITH(downstream_table_name, '{{ p.pattern }}')
                {% elif p.type == 'suffix' %}
                    OR ENDS_WITH(downstream_table_name, '{{ p.pattern }}')
                {% elif p.type == 'dataset' %}
                    OR downstream_table_schema = '{{ p.pattern }}'
                {% endif %}
            {% endfor %}
        ) THEN TRUE ELSE FALSE END AS downstream_is_temp
    FROM raw_dependencies
),

-- Aggregate by dependency pair
aggregated AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['upstream_asset_id', 'downstream_asset_id']) }} AS dependency_id,
        upstream_asset_id,
        ANY_VALUE(upstream_table_catalog) AS upstream_table_catalog,
        ANY_VALUE(upstream_table_schema) AS upstream_table_schema,
        ANY_VALUE(upstream_table_name) AS upstream_table_name,
        ANY_VALUE(upstream_is_temp) AS upstream_is_temp,
        downstream_asset_id,
        ANY_VALUE(downstream_table_catalog) AS downstream_table_catalog,
        ANY_VALUE(downstream_table_schema) AS downstream_table_schema,
        ANY_VALUE(downstream_table_name) AS downstream_table_name,
        ANY_VALUE(downstream_is_temp) AS downstream_is_temp,
        MIN(snapshot_date) AS first_seen_date,
        MAX(snapshot_date) AS last_seen_date,
        COUNT(DISTINCT snapshot_date) AS occurrence_count
    FROM edges_with_flags
    GROUP BY 1, 2, 7
)

SELECT
    dependency_id,
    upstream_asset_id,
    upstream_table_catalog,
    upstream_table_schema,
    upstream_table_name,
    upstream_is_temp,
    downstream_asset_id,
    downstream_table_catalog,
    downstream_table_schema,
    downstream_table_name,
    downstream_is_temp,
    first_seen_date,
    last_seen_date,
    occurrence_count,
    CURRENT_TIMESTAMP() AS _processed_at
FROM aggregated
