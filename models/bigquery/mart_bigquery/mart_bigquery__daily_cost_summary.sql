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
  Daily cost summary aggregated by project, user, system, and pricing model.
  Use for cost trends, budgeting, and chargeback analysis.

  Note: Costs are estimated using configurable rates from dbt variables:
        - on_demand_cost_per_tb_usd (default $5/TB)
        - slot_cost_per_hour_usd (default $0.04/slot/hour)
#}

WITH job_costs AS (
    SELECT
        snapshot_date,

        -- Dimensions
        project_id,
        user_email,
        CASE
            WHEN user_email LIKE '%.iam.gserviceaccount.com' THEN 'SERVICE_ACCOUNT'
            ELSE 'HUMAN'
        END AS user_type,
        statement_type_group,
        CASE
            WHEN reservation_id IS NULL THEN 'ON_DEMAND'
            ELSE 'RESERVATION'
        END AS pricing_model,
        reservation_id,

        -- System derived from job labels
        COALESCE(
            {% for mapping in var('system_tracking_labels') %}
            (SELECT '{{ mapping.system_name }}' FROM UNNEST(labels) WHERE key = '{{ mapping.label_key }}'){% if not loop.last %},{% endif %}
            {% endfor %}
        ) AS system_name,

        -- Metrics
        total_bytes_billed,
        total_bytes_processed,
        slot_ms,
        TIMESTAMP_DIFF(end_time, start_time, MILLISECOND) AS execution_ms

    FROM {{ ref('standardised_bigquery__jobs') }} j
    WHERE
      DATE(j.creation_time) BETWEEN DATE_SUB({{ snapshot_date() }}, INTERVAL {{ var('partition_lookback_days') }} DAY) AND {{ snapshot_date() }}
      AND state = 'DONE'
)

SELECT
    snapshot_date,
    project_id,
    user_email,
    user_type,
    statement_type_group,
    pricing_model,
    reservation_id,
    system_name,

    -- Job counts
    COUNT(*) AS job_count,

    -- On-demand cost metrics
    SUM(CASE WHEN pricing_model = 'ON_DEMAND' THEN total_bytes_billed ELSE 0 END) AS on_demand_bytes_billed,
    SUM(CASE WHEN pricing_model = 'ON_DEMAND' THEN total_bytes_processed ELSE 0 END) AS on_demand_bytes_processed,
    SUM(CASE WHEN pricing_model = 'ON_DEMAND' THEN total_bytes_billed ELSE 0 END) * {{ var('on_demand_cost_per_tb_usd') }} / 1099511627776 AS on_demand_cost_usd,

    -- Reservation resource metrics
    SUM(CASE WHEN pricing_model = 'RESERVATION' THEN slot_ms ELSE 0 END) AS reservation_slot_ms,
    SUM(CASE WHEN pricing_model = 'RESERVATION' THEN total_bytes_processed ELSE 0 END) AS reservation_bytes_processed,
    SUM(CASE WHEN pricing_model = 'RESERVATION' THEN slot_ms ELSE 0 END) / 3600000.0 AS reservation_slot_hours,
    SUM(CASE WHEN pricing_model = 'RESERVATION' THEN slot_ms ELSE 0 END) / 3600000.0 * {{ var('slot_cost_per_hour_usd') }} AS reservation_cost_usd,

    -- Total estimated cost (on-demand + reservation)
    SUM(CASE WHEN pricing_model = 'ON_DEMAND' THEN total_bytes_billed ELSE 0 END) * {{ var('on_demand_cost_per_tb_usd') }} / 1099511627776
    + SUM(CASE WHEN pricing_model = 'RESERVATION' THEN slot_ms ELSE 0 END) / 3600000.0 * {{ var('slot_cost_per_hour_usd') }} AS total_estimated_cost_usd,

    -- Combined metrics
    SUM(total_bytes_processed) AS total_bytes_processed,
    SUM(slot_ms) AS total_slot_ms,
    SUM(execution_ms) AS total_execution_ms,

    CURRENT_TIMESTAMP() AS run_timestamp,
    '{{ var("run_id") }}' AS run_id

FROM job_costs
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8
