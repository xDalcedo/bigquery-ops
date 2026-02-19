{{ config(materialized = 'view') }}

WITH storage_usage AS (
    SELECT 
        {{ generate_asset_id('table_catalog', 'table_schema', 'table_name') }} as asset_id,
        deleted
  FROM {{ ref('raw_bigquery__table_storage') }}
  WHERE 
    {{ from_latest_snapshot(ref('raw_bigquery__table_storage')) }}
)
SELECT
    snapshot_date,
    internal_job_id,
    project_id,
    job_id,
    dml_statistics,
    user_email,
    creation_time,
    start_time,
    end_time,
    `state`,
    statement_type,
    CASE
      WHEN statement_type IN ('ASSERT') OR ends_with(query, ' dbt_internal_test') THEN 'TEST'
      WHEN statement_type IN ('INSERT', 'MERGE', 'CREATE_TABLE_AS_SELECT') THEN 'BUILD'
      WHEN statement_type IN ('UPDATE', 'DELETE', 'TRUNCATE_TABLE', 'LOAD_DATA') THEN 'LOAD'
      WHEN statement_type IN ('SELECT') THEN 'QUERY'
      WHEN statement_type LIKE 'ALTER_%' THEN 'ALTER'
      ELSE 'OTHER'
    END as statement_type_group,
    labels,
    priority,
    reservation_id,
    ARRAY(
        SELECT
            STRUCT(
                project_id,
                dataset_id,
                table_id
            )
        FROM UNNEST(referenced_tables) ref
        WHERE ref.dataset_id != 'INFORMATION_SCHEMA'
            AND NOT STARTS_WITH(ref.table_id, 'INFORMATION_SCHEMA.')
            AND CONCAT(ref.project_id, ref.dataset_id, ref.table_id) != CONCAT(destination_table.project_id, destination_table.dataset_id, destination_table.table_id)
            AND NOT STARTS_WITH(ref.table_id, '__')
            {{ exclude_dataset_filter('ref.dataset_id') }}
    ) as referenced_tables,
    destination_table,
    CASE
        WHEN destination_table is NULL THEN NULL
        WHEN STARTS_WITH(destination_table.dataset_id, '_') THEN NULL
        WHEN NOT EXISTS(SELECT 1 FROM storage_usage WHERE asset_id = {{ generate_asset_id('destination_table.project_id', 'destination_table.dataset_id', 'destination_table.table_id') }}) THEN NULL
        WHEN EXISTS(SELECT 1 FROM storage_usage WHERE asset_id = {{ generate_asset_id('destination_table.project_id', 'destination_table.dataset_id', 'destination_table.table_id') }} AND deleted is true) THEN NULL
        ELSE {{ generate_asset_id('destination_table.project_id', 'destination_table.dataset_id', 'destination_table.table_id') }}
    END as downstream_asset_id,
    error_result,
    job_stages,
    timeline,
    query,
    query_info,
    job_type,
    CASE WHEN reservation_id IS NULL THEN total_bytes_billed ELSE NULL END as total_bytes_billed,
    total_bytes_processed,
    total_modified_partitions,
    total_slot_ms as slot_ms,
    CASE WHEN reservation_id IS NULL THEN NULL ELSE total_slot_ms END as total_slot_ms,
    continuous,
    _snapshot_timestamp,
    _run_id,
FROM {{ ref('raw_bigquery__jobs') }}
WHERE
    1 = 1
    {{ exclude_dataset_filter('destination_table.dataset_id') }}
    {% if var('exclude_user_emails')|length > 0 %}
        AND user_email not in ('{{ var("exclude_user_emails") | join("','") }}')
    {% endif %}
    {% if var('exclude_job_labels')|length > 0 %}
        AND NOT EXISTS(SELECT 1 FROM UNNEST(labels) WHERE CONCAT(key,'=',value) in ('{{ var("exclude_job_labels") | join("','") }}'))
    {% endif %}