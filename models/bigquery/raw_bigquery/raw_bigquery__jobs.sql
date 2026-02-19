{{ config(
    materialized = 'incremental',
    incremental_strategy = 'insert_overwrite',
    partition_by={
      "field": "creation_time",
      "data_type": "timestamp",
      "granularity": "day"
    })
}}

WITH jobs AS (
    {% for project_id in var('bigquery_compute_projects') %}
        SELECT
            DATE({{ dbt.current_timestamp() }}) as snapshot_date,
            {{ dbt_utils.generate_surrogate_key(['project_id', 'job_id' ]) }} as internal_job_id,
            project_id,
            job_id,
            dml_statistics,
            user_email,
            creation_time,
            start_time,
            end_time,
            `state`,
            statement_type,
            labels,
            priority,
            reservation_id,
            referenced_tables,
            destination_table,
            error_result,
            job_stages,
            timeline,
            query,
            query_info,
            job_type,
            total_bytes_billed,
            total_bytes_processed,
            total_modified_partitions,
            total_slot_ms,
            continuous,
            {{ dbt.current_timestamp() }} as _snapshot_timestamp,
            '{{ var("run_id") }}' as _run_id,
        FROM
            `{{ project_id }}.region-{{ var('region') }}.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
        WHERE
            DATE(creation_time) BETWEEN DATE_SUB({{ snapshot_date() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ snapshot_date() }}
        {% if not loop.last %}
            UNION ALL
        {% endif %}
    {% endfor %}
)
SELECT * FROM jobs
