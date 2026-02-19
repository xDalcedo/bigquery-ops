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
  Dataset-level summary with storage metrics, billing type, and cost estimates.
  Compares logical vs physical storage to show compression benefits.
#}

WITH storage_by_dataset AS (
    SELECT
        snapshot_date,
        table_catalog,
        table_schema,

        -- Table counts
        COUNT(*) AS table_count,
        COUNTIF(deleted = FALSE) AS active_table_count,
        COUNTIF(deleted = TRUE) AS deleted_table_count,

        -- Row counts
        SUM(total_rows) AS total_rows,

        -- Logical storage (what you'd pay with logical billing)
        SUM(total_logical_bytes) AS total_logical_bytes,
        SUM(active_logical_bytes) AS active_logical_bytes,
        SUM(long_term_logical_bytes) AS long_term_logical_bytes,

        -- Physical storage (what you'd pay with physical billing)
        SUM(total_physical_bytes) AS total_physical_bytes,
        SUM(active_physical_bytes) AS active_physical_bytes,
        SUM(long_term_physical_bytes) AS long_term_physical_bytes,
        SUM(time_travel_physical_bytes) AS time_travel_physical_bytes,
        SUM(fail_safe_physical_bytes) AS fail_safe_physical_bytes

    FROM {{ ref('standardised_bigquery__table_storage') }}
    WHERE {{ from_latest_snapshot(ref('standardised_bigquery__table_storage')) }}
    GROUP BY 1, 2, 3
),

billing_model AS (
    SELECT
        snapshot_date,
        catalog_name AS table_catalog,
        schema_name AS table_schema,
        option_value AS storage_billing_model
    FROM {{ ref('standardised_bigquery__schemata_options') }}
    WHERE {{ from_latest_snapshot(ref('standardised_bigquery__schemata_options')) }}
      AND option_name = 'storage_billing_model'
),

dataset_metadata AS (
    SELECT
        snapshot_date,
        catalog_name AS table_catalog,
        schema_name AS table_schema,
        last_modified_time AS dataset_last_modified_at
    FROM {{ ref('standardised_bigquery__schemata') }}
    WHERE {{ from_latest_snapshot(ref('standardised_bigquery__schemata')) }}
),

combined AS (
    SELECT
        s.snapshot_date,
        s.table_catalog,
        s.table_schema,

        -- Billing model (default is LOGICAL if not set)
        COALESCE(b.storage_billing_model, 'LOGICAL') AS storage_billing_model,

        -- Dataset last modified timestamp
        d.dataset_last_modified_at,

        -- Table counts
        s.table_count,
        s.active_table_count,
        s.deleted_table_count,
        s.total_rows,

        -- Logical storage
        s.total_logical_bytes,
        s.active_logical_bytes,
        s.long_term_logical_bytes,

        -- Physical storage
        s.total_physical_bytes,
        s.active_physical_bytes,
        s.long_term_physical_bytes,
        s.time_travel_physical_bytes,
        s.fail_safe_physical_bytes,

        -- Compression ratio (logical / physical)
        SAFE_DIVIDE(s.total_logical_bytes, s.total_physical_bytes) AS compression_ratio,

        -- Storage savings from compression
        s.total_logical_bytes - s.total_physical_bytes AS compression_savings_bytes,

        -- Billable bytes based on billing model
        CASE
            WHEN COALESCE(b.storage_billing_model, 'LOGICAL') = 'PHYSICAL'
            THEN s.active_physical_bytes + s.long_term_physical_bytes + s.time_travel_physical_bytes + s.fail_safe_physical_bytes
            ELSE s.total_logical_bytes
        END AS billable_bytes

    FROM storage_by_dataset s
    LEFT JOIN billing_model b
        ON s.snapshot_date = b.snapshot_date
        AND s.table_catalog = b.table_catalog
        AND s.table_schema = b.table_schema
    LEFT JOIN dataset_metadata d
        ON s.snapshot_date = d.snapshot_date
        AND s.table_catalog = d.table_catalog
        AND s.table_schema = d.table_schema
),

with_costs AS (
    SELECT
        *,

        -- Convert to GB for readability
        total_logical_bytes / 1073741824.0 AS total_logical_gb,
        total_physical_bytes / 1073741824.0 AS total_physical_gb,
        billable_bytes / 1073741824.0 AS billable_gb,

        -- Estimated monthly cost
        -- Active: $0.02/GB, Long-term: $0.01/GB for logical
        -- Active: $0.04/GB, Long-term: $0.02/GB for physical (but includes compression)
        CASE
            WHEN storage_billing_model = 'PHYSICAL'
            THEN (
                (active_physical_bytes + time_travel_physical_bytes + fail_safe_physical_bytes) / 1073741824.0 * 0.04
                + long_term_physical_bytes / 1073741824.0 * 0.02
            )
            ELSE (
                active_logical_bytes / 1073741824.0 * 0.02
                + long_term_logical_bytes / 1073741824.0 * 0.01
            )
        END AS estimated_monthly_storage_cost_usd,

        -- What cost WOULD be under the other billing model (for comparison)
        CASE
            WHEN storage_billing_model = 'PHYSICAL'
            THEN (
                active_logical_bytes / 1073741824.0 * 0.02
                + long_term_logical_bytes / 1073741824.0 * 0.01
            )
            ELSE (
                (active_physical_bytes + time_travel_physical_bytes + fail_safe_physical_bytes) / 1073741824.0 * 0.04
                + long_term_physical_bytes / 1073741824.0 * 0.02
            )
        END AS alternative_billing_cost_usd

    FROM combined
)

SELECT
    snapshot_date,
    table_catalog,
    table_schema,
    storage_billing_model,
    dataset_last_modified_at,
    table_count,
    active_table_count,
    deleted_table_count,
    total_rows,

    -- Logical storage
    total_logical_bytes,
    total_logical_gb,
    active_logical_bytes,
    long_term_logical_bytes,

    -- Physical storage
    total_physical_bytes,
    total_physical_gb,
    active_physical_bytes,
    long_term_physical_bytes,
    time_travel_physical_bytes,
    fail_safe_physical_bytes,

    -- Comparison
    compression_ratio,
    compression_savings_bytes,
    billable_bytes,
    billable_gb,

    -- Cost estimates
    estimated_monthly_storage_cost_usd,
    alternative_billing_cost_usd,
    estimated_monthly_storage_cost_usd - alternative_billing_cost_usd AS billing_model_savings_usd,

    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id

FROM with_costs
