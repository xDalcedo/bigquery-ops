{{ config(materialized = 'table') }}

{#
  Tracks table activity (upstream/downstream usage) over the past 35 days.
  Excludes temp tables based on temp_table_patterns variable.
#}

{% set patterns = var('temp_table_patterns', []) %}

WITH tables AS (
    SELECT
        asset_id,
        creation_time,
        storage_last_modified_time
    FROM {{ ref('standardised_bigquery__table_storage') }}
    WHERE
        {{ from_latest_snapshot(ref('standardised_bigquery__table_storage')) }}
        AND DATE(creation_time) <= DATE_SUB({{ current_date() }}, INTERVAL 7 DAY)
        AND NOT STARTS_WITH(table_schema, '_script')
        AND deleted = FALSE
        {{ exclude_dataset_filter('table_schema') }}
        -- Exclude temp tables based on patterns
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
),
downstreams AS (
    SELECT
        distinct downstream_asset_id as asset_id,
        COUNT(distinct query_info.query_hashes.normalized_literals) as downstream_count
    FROM {{ ref('standardised_bigquery__jobs') }}
    WHERE
        creation_time > TIMESTAMP_SUB({{ current_timestamp() }}, INTERVAL 35 DAY)
        AND downstream_asset_id is not null
        AND statement_type_group NOT IN ('TEST', 'OTHER')
        -- Exclude temp tables based on patterns
        {% if patterns | length > 0 %}
        AND NOT (
            1=0
            {% for p in patterns %}
                {% if p.type == 'regex' %}
                    OR REGEXP_CONTAINS(destination_table.table_id, r'{{ p.pattern }}')
                {% elif p.type == 'contains' %}
                    OR CONTAINS_SUBSTR(destination_table.table_id, '{{ p.pattern }}')
                {% elif p.type == 'prefix' %}
                    OR STARTS_WITH(destination_table.table_id, '{{ p.pattern }}')
                {% elif p.type == 'suffix' %}
                    OR ENDS_WITH(destination_table.table_id, '{{ p.pattern }}')
                {% elif p.type == 'dataset' %}
                    OR destination_table.dataset_id = '{{ p.pattern }}'
                {% endif %}
            {% endfor %}
        )
        {% endif %}
    GROUP BY 1
),
upstreams AS (
    SELECT
        distinct {{ generate_asset_id('ref.project_id', 'ref.dataset_id', 'ref.table_id') }} as asset_id,
        COUNT(distinct query_info.query_hashes.normalized_literals) as upstream_count
    FROM {{ ref('standardised_bigquery__jobs') }}, UNNEST(referenced_tables) ref
    WHERE
        creation_time > TIMESTAMP_SUB({{ current_timestamp() }}, INTERVAL 35 DAY)
        AND referenced_tables IS NOT NULL
        AND statement_type_group NOT IN ('TEST', 'OTHER')
        -- Exclude temp tables based on patterns
        {% if patterns | length > 0 %}
        AND NOT (
            1=0
            {% for p in patterns %}
                {% if p.type == 'regex' %}
                    OR REGEXP_CONTAINS(ref.table_id, r'{{ p.pattern }}')
                {% elif p.type == 'contains' %}
                    OR CONTAINS_SUBSTR(ref.table_id, '{{ p.pattern }}')
                {% elif p.type == 'prefix' %}
                    OR STARTS_WITH(ref.table_id, '{{ p.pattern }}')
                {% elif p.type == 'suffix' %}
                    OR ENDS_WITH(ref.table_id, '{{ p.pattern }}')
                {% elif p.type == 'dataset' %}
                    OR ref.dataset_id = '{{ p.pattern }}'
                {% endif %}
            {% endfor %}
        )
        {% endif %}
    GROUP BY 1
)
SELECT
    {{ current_date() }} as snapshot_date,
    tables.asset_id,
    tables.creation_time,
    tables.storage_last_modified_time,
    downstreams.downstream_count,
    upstreams.upstream_count,
    CURRENT_TIMESTAMP() as run_timestamp,
    '{{ var("run_id") }}' as run_id
FROM tables
LEFT JOIN downstreams ON tables.asset_id = downstreams.asset_id
LEFT JOIN upstreams ON tables.asset_id = upstreams.asset_id
WHERE 
    downstreams.downstream_count > 0
    OR upstreams.upstream_count > 0
    OR tables.storage_last_modified_time > TIMESTAMP_SUB({{ current_timestamp() }}, INTERVAL 35 DAY)