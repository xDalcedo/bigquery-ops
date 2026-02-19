# bigquery_ops

A dbt package that extracts metadata from BigQuery's INFORMATION_SCHEMA, transforms it through a layered architecture, and produces analytics-ready datasets for cost analysis, lineage tracking, capacity monitoring, and anomaly detection.

Designed to be queried by text-to-SQL models or BI tools.

## Installation

Add to your project's `packages.yml`:

```yaml
packages:
  - git: "https://github.com/xDalcedo/bigquery-ops.git"
    revision: main
```

Then run:

```bash
dbt deps
```

## Prerequisites

The BigQuery service account or user running dbt needs these permissions on each monitored project:

- `bigquery.jobs.listAll` (for JOBS_BY_PROJECT)
- `bigquery.tables.list` and `bigquery.tables.get` (for TABLE_STORAGE, TABLES, COLUMNS)
- `bigquery.reservations.list` (for RESERVATIONS, CAPACITY_COMMITMENTS, ASSIGNMENTS)
- `roles/bigquery.resourceViewer` covers most of the above

The target project (where dbt writes output) needs standard `bigquery.dataEditor` permissions.

## Configuration

### Profiles

Update `profiles.yml` to configure your BigQuery connection (project and location).

### Required Variables

These must be set in your consuming project's `dbt_project.yml`:

```yaml
vars:
  orgId: "my_org"
  bigquery_storage_projects: ["my-project-prod", "my-project-staging"]
  bigquery_compute_projects: ["my-project-prod", "my-project-staging"]
  region: "us-central1"
```

| Variable | Type | Description |
|----------|------|-------------|
| `orgId` | string | Organization identifier. Used as schema prefix: `{orgId}_{dataset_name}`. Leave it empty if needed |
| `bigquery_storage_projects` | list | GCP projects to extract table/storage metadata from |
| `bigquery_compute_projects` | list | GCP projects to extract job/compute metadata from |
| `region` | string | BigQuery region for INFORMATION_SCHEMA queries (e.g., `us-central1`, `europe-west1`) |

### Optional Variables

| Variable | Type | Default | Description |
|----------|------|---------|-------------|
| `run_id` | string | `run_started_at` | Unique identifier for each dbt run |
| `intra_day_snapshot` | string | `"false"` | Set to `"true"` for intra-day incremental runs |
| `snapshot_backfill_days` | int | `0` | Days to offset snapshot date for historical backfill |
| `partition_lookback_days` | int | `2` | Partition lookback for incremental models |
| `analytics_lookback_hours` | int | `18` | Hour lookback for intra-day analytics |
| `on_demand_cost_per_tb_usd` | float | `5.0` | On-demand pricing rate ($/TB) |
| `slot_cost_per_hour_usd` | float | `0.04` | Reservation pricing rate ($/slot/hour) |
| `exclude_dataset_patterns` | list | Excludes `_` prefix | Datasets to exclude from analysis (see [Filtering](#filtering)) |
| `exclude_user_emails` | list | `[]` | User emails to exclude from job analysis |
| `exclude_job_labels` | list | `[]` | Job labels to exclude (format: `key=value`) |
| `system_tracking_labels` | list | airflow, dbt | Label-to-system mappings (see [System Tracking](#system-tracking)) |
| `temp_table_patterns` | list | dbt temp patterns | Patterns to identify temp tables in lineage (see [Temp Tables](#temp-table-patterns)) |

## Architecture

```
INFORMATION_SCHEMA ──> Raw Layer ──> Standardised Layer ──> Mart Layer
                      (incremental)   (views)               (tables/views)
```

### Raw Layer (`raw_bigquery`)

Extracts from BigQuery INFORMATION_SCHEMA. All models are incremental with `insert_overwrite` strategy, partitioned by `snapshot_date`.

| Model | Source |
|-------|--------|
| `raw_bigquery__jobs` | JOBS_BY_PROJECT |
| `raw_bigquery__jobs_timeline` | JOBS_TIMELINE_BY_PROJECT |
| `raw_bigquery__streaming_timeline` | STREAMING_TIMELINE_BY_PROJECT |
| `raw_bigquery__tables` | TABLES |
| `raw_bigquery__table_storage` | TABLE_STORAGE |
| `raw_bigquery__table_columns` | COLUMNS |
| `raw_bigquery__table_options` | TABLE_OPTIONS |
| `raw_bigquery__views` | VIEWS |
| `raw_bigquery__schemata` | SCHEMATA |
| `raw_bigquery__schemata_options` | SCHEMATA_OPTIONS |
| `raw_bigquery__reservations` | RESERVATIONS |
| `raw_bigquery__capacity_commitments` | CAPACITY_COMMITMENTS |
| `raw_bigquery__assignments` | ASSIGNMENTS |

### Standardised Layer (`standardised_bigquery`)

Enriches raw data with asset IDs, statement type grouping, exclusion filters, and cost metric splitting. Materialized as views.

### Mart Layer (`mart_bigquery`)

Business-focused analytics tables. These are the primary query targets.

**Cost & Billing**

| Model | Description |
|-------|-------------|
| `mart_bigquery__daily_cost_summary` | Daily costs aggregated by project, user, system, and pricing model |
| `mart_bigquery__expensive_queries` | Top expensive queries with cost ranking and performance insights |
| `mart_bigquery__dataset_summary` | Dataset-level storage metrics with billing model comparison |

**Lineage & Dependencies**

| Model | Description |
|-------|-------------|
| `mart_bigquery__sys_tracking` | Table activity over 35 days: upstream/downstream query counts |
| `mart_bigquery__table_dependencies` | Upstream/downstream table relationships |
| `mart_bigquery__table_read_activity` | Daily read metrics per table |
| `mart_bigquery__table_write_jobs` | Write/mutation jobs per destination table |

**Storage & Data Lifecycle**

| Model | Description |
|-------|-------------|
| `mart_bigquery__storage_monitoring` | Daily storage metrics with delta calculations |
| `mart_bigquery__storage_anomalies` | Storage growth anomalies using 30-day rolling stats |
| `mart_bigquery__unused_tables` | Tables not queried in 90+ days with drop priority scoring |
| `mart_bigquery__schema_changes` | Column-level DDL changes between snapshots |

**Operations & Monitoring**

| Model | Description |
|-------|-------------|
| `mart_bigquery__failed_jobs` | Failed jobs with error details |
| `mart_bigquery__failure_patterns` | Recurring error patterns with priority scoring |
| `mart_bigquery__activity_anomalies` | Query volume anomalies vs 2-4 week baseline |
| `mart_bigquery__job_cost_anomalies` | Cost/performance spikes per job |
| `mart_bigquery__user_activity` | Daily user activity: reads, writes, costs |
| `mart_bigquery__new_table_access` | User-table access patterns with new access detection |

**Capacity & Slots**

| Model | Description |
|-------|-------------|
| `mart_bigquery__slot_utilization` | Slot usage, utilization %, and pending time analysis per reservation |
| `mart_bigquery__capacity_overview` | Slot commitments, reservations, and assignments overview |
| `mart_bigquery__streaming_health` | Streaming ingestion throughput, errors, and anomaly detection |

## Macros

| Macro | Purpose |
|-------|---------|
| `generate_schema_name` | Creates schemas as `{orgId}_{dataset_name}`. Enforces `<dataset>__<table>` model naming |
| `generate_alias_name` | Extracts table name from model name using `__` separator |
| `generate_asset_id` | Creates stable asset IDs: `BIG_QUERY.{project}.{dataset}.{table}`. Optionally strips dbt temp markers |
| `snapshot_date` | Date/timestamp utilities with backfill support: `snapshot_date()`, `snapshot_timestamp()`, `from_latest_snapshot()`, `current_date()`, `current_timestamp()` |
| `exclude_dataset_filter` | Generates WHERE clauses from `exclude_dataset_patterns` |
| `identify_system_from_labels` | Maps job labels to system names (airflow, dbt, etc.) |

## Customization

### Filtering

Exclude datasets from analysis using pattern matching:

```yaml
vars:
  exclude_dataset_patterns:
    - pattern: "_"
      type: prefix        # Excludes datasets starting with _
    - pattern: "staging"
      type: exact          # Excludes dataset named exactly "staging"
    - pattern: "test"
      type: contains       # Excludes datasets containing "test"
    - pattern: "tmp_.*"
      type: regex          # Excludes datasets matching regex
    - pattern: "_backup"
      type: suffix         # Excludes datasets ending with _backup
```

Exclude specific users or job labels:

```yaml
vars:
  exclude_user_emails:
    - "bot@company.iam.gserviceaccount.com"
  exclude_job_labels:
    - "environment=dev"
```

### System Tracking

Map job labels to orchestration system names for cost attribution:

```yaml
vars:
  system_tracking_labels:
    - label_key: dag_id
      label_value_pattern: "*"
      system_name: airflow
    - label_key: dbt_invocation_id
      label_value_pattern: "*"
      system_name: dbt
    - label_key: dataflow_job_id
      label_value_pattern: "*"
      system_name: dataflow
```

### Temp Table Patterns

Exclude temporary tables from lineage tracking:

```yaml
vars:
  temp_table_patterns:
    - pattern: "temp_"
      type: prefix
    - pattern: "__dbt_tmp"
      type: suffix
    - pattern: "_\\d{8}"
      type: regex
```

Supported types: `prefix`, `suffix`, `contains`, `regex`, `exact`, `dataset`.

## Commands

```bash
# Run all models
dbt run

# Run a specific layer
dbt run --select tag:raw
dbt run --select tag:standardised
dbt run --select tag:mart

# Run a model and its upstream dependencies
dbt run --select +mart_bigquery__sys_tracking

# Full refresh (rebuild incremental models from scratch)
dbt run --full-refresh

# Run tests
dbt test

# Generate and serve docs
dbt docs generate && dbt docs serve
```

## Dependencies

- [dbt-labs/dbt_utils](https://hub.getdbt.com/dbt-labs/dbt_utils/latest/) v1.3.1
