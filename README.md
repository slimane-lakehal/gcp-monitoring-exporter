# gcp-monitoring-exporter

[![CI](https://github.com/slimane-lakehal/gcp-monitoring-exporter/actions/workflows/ci.yml/badge.svg)](https://github.com/slimane-lakehal/gcp-monitoring-exporter/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue)

**Your Google Cloud metrics, in BigQuery, queryable with SQL.**

Export [Google Cloud Monitoring](https://cloud.google.com/monitoring) (formerly Stackdriver)
metrics to BigQuery as hourly rows, with a small Cloud Run Job. One Python file, no framework.

```
Cloud Scheduler ──> Cloud Run Job ──> Monitoring API ──> BigQuery
    (hourly)                                             ├─ monitoring_scalar
                                                         └─ monitoring_distribution
```

## Why

- **Keep history.** Cloud Monitoring deletes points past their
  [retention period](https://cloud.google.com/monitoring/quotas): 6 weeks for many
  metrics (including Cloud Run built-ins and log-based metrics), 24 months with
  downsampling for custom ones.
- **Use SQL.** Join metrics with business data, model them in dbt, build dashboards.
- **Keep the histograms.** Raw buckets are stored, so you choose latency thresholds
  at query time.

## Features

- **Idempotent**: overlapping or repeated runs update rows instead of duplicating them.
- **Counters, gauges and histograms**: the right hourly alignment is picked per metric.
- **All bucket layouts**: explicit, linear and exponential.
- **Prefix matching**: `--metric 'run.googleapis.com/*'`.
- **Backfill** of past data, with bounded memory.
- **Cost-aware**: tables are partitioned by day, and each MERGE only scans recent partitions.

## Quickstart (local)

You need Python 3.10+, the [gcloud CLI](https://cloud.google.com/sdk/docs/install) and a
project with the Monitoring and BigQuery APIs enabled.

```bash
git clone https://github.com/slimane-lakehal/gcp-monitoring-exporter.git
cd gcp-monitoring-exporter
pip install -r requirements.txt
gcloud auth application-default login

# Preview: reads metrics, writes nothing
python main.py --project my-project --metric 'run.googleapis.com/request_count' --dry-run

# Export: create the dataset once, tables are created automatically
bq mk --dataset --location=EU my-project:monitoring
python main.py --project my-project --dataset monitoring \
  --metric 'run.googleapis.com/request_count' --backfill
```

## Configuration

| Flag | Environment variable | Default | Description |
|---|---|---|---|
| `--project` | `GCP_PROJECT` | required | Project whose metrics are read |
| `--dataset` | `BQ_DATASET` | required unless `--dry-run` | Existing BigQuery dataset |
| `--bq-project` | `BQ_PROJECT` | `--project` | Project that holds the dataset |
| `--metric` (repeatable) | `METRICS` (comma-separated) | required | Exact metric type, or a prefix ending in `*` |
| `--lookback-hours` | | `6` | Hours re-exported by a normal run |
| `--backfill` | | off | Export history instead |
| `--backfill-days` | | `42` | How far back `--backfill` goes |
| `--dry-run` | | off | Read only |

Browse available metric types in the
[metrics list](https://cloud.google.com/monitoring/api/metrics). Broad prefixes can match
hundreds of metrics, so start narrow.

## Deploy to Cloud Run

```bash
export PROJECT=my-project REGION=europe-west1 DATASET=monitoring
export SA=monitoring-exporter@$PROJECT.iam.gserviceaccount.com

gcloud config set project $PROJECT
gcloud services enable run.googleapis.com cloudbuild.googleapis.com \
  artifactregistry.googleapis.com cloudscheduler.googleapis.com \
  monitoring.googleapis.com bigquery.googleapis.com

bq mk --dataset --location=EU $PROJECT:$DATASET

# Least-privilege service account
gcloud iam service-accounts create monitoring-exporter
for role in roles/monitoring.viewer roles/bigquery.jobUser; do
  gcloud projects add-iam-policy-binding $PROJECT \
    --member="serviceAccount:$SA" --role="$role" --condition=None
done
bq query --use_legacy_sql=false \
  "grant \`roles/bigquery.dataEditor\` on schema \`$PROJECT.$DATASET\` to 'serviceAccount:$SA'"

# Build and deploy (^;^ lets METRICS contain commas)
gcloud run jobs deploy monitoring-exporter \
  --source . --region $REGION --service-account $SA --task-timeout 3600 \
  --set-env-vars "^;^GCP_PROJECT=$PROJECT;BQ_DATASET=$DATASET;METRICS=run.googleapis.com/request_count,run.googleapis.com/request_latencies"

# First load
gcloud run jobs execute monitoring-exporter --region $REGION --args=--backfill --wait

# Schedule hourly, at :10
gcloud run jobs add-iam-policy-binding monitoring-exporter --region $REGION \
  --member="serviceAccount:$SA" --role=roles/run.invoker
gcloud scheduler jobs create http monitoring-exporter-hourly \
  --location $REGION --schedule "10 * * * *" --http-method POST \
  --uri "https://run.googleapis.com/v2/projects/$PROJECT/locations/$REGION/jobs/monitoring-exporter:run" \
  --oauth-service-account-email $SA
```

## Data model

Both tables share these columns:

| Column | Type | Description |
|---|---|---|
| `metric_type` | STRING | e.g. `run.googleapis.com/request_count` |
| `labels_json` | STRING | Metric labels as JSON |
| `resource_type` | STRING | Monitored resource type, e.g. `cloud_run_revision` |
| `resource_labels_json` | STRING | Resource labels as JSON |
| `timestamp` | TIMESTAMP | End of the hour the row covers |

`monitoring_scalar` adds `value` (FLOAT64). Its meaning depends on the metric:

| Metric | `value` is |
|---|---|
| Counter (delta or cumulative) | Increase during the hour |
| Numeric gauge | Mean over the hour |
| Boolean gauge | Fraction of the hour that was true |

`monitoring_distribution` adds `count`, `mean`, `bucket_bounds` and `bucket_counts`.
With bounds `[b0, b1, ... bn]`, `bucket_counts[0]` counts values below `b0`,
`bucket_counts[i]` counts values in `[b(i-1), b(i))`, and the last bucket counts values
from `bn` up. Trailing empty buckets may be omitted.

## Query examples

Hourly requests per service and response class:

```sql
select
  timestamp,
  json_value(resource_labels_json, '$.service_name') as service,
  json_value(labels_json, '$.response_code_class') as response_class,
  sum(value) as requests
from `my-project.monitoring.monitoring_scalar`
where metric_type = 'run.googleapis.com/request_count'
group by all
order by timestamp desc
```

Share of requests slower than about one second:

```sql
select
  json_value(resource_labels_json, '$.service_name') as service,
  safe_divide(
    sum(if(pos > 0 and bucket_bounds[safe_offset(pos - 1)] >= 1000, n, 0)),
    sum(n)
  ) as share_slow
from `my-project.monitoring.monitoring_distribution`,
  unnest(bucket_counts) as n with offset as pos
where metric_type = 'run.googleapis.com/request_latencies'
group by service
```

The precision is that of the buckets: this counts from the first boundary at or above 1000.

## Good to know

- Counter deltas can be fractional (e.g. `4818.84`) because Monitoring interpolates
  samples that straddle an hour boundary.
- Only full hours are exported. If data arrives very late, raise `--lookback-hours`.
- If the job is down longer than the lookback, run it once with `--backfill`.
- String-valued metrics are skipped.

## Development

```bash
pip install -r requirements-dev.txt
pytest
ruff check .
ruff format --check .
```

Contributions and issues are welcome.

## License

[MIT](LICENSE)
