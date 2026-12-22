"""Export Google Cloud Monitoring metrics to BigQuery, one row per series per hour.

Designed to run as a scheduled Cloud Run Job. Runs are idempotent: windows end
on the clock hour and rows are MERGEd on (metric, labels, resource, timestamp),
so overlapping or repeated runs update rows instead of duplicating them.
See README.md for setup and query examples.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone

from google.api import metric_pb2
from google.cloud import bigquery, monitoring_v3

logger = logging.getLogger("gcp-monitoring-exporter")

LOOKBACK_HOURS = 6  # overlap between runs, absorbed by the MERGE
BACKFILL_DAYS = 42  # 6 weeks: retention of many built-in metrics
WINDOW_HOURS = 24  # time range of a single Monitoring API request
BATCH_SIZE = 500  # rows per MERGE, keeps query parameters within request limits

SCALAR_TABLE = "monitoring_scalar"
DISTRIBUTION_TABLE = "monitoring_distribution"

KEY_COLUMNS = ("metric_type", "labels_json", "resource_type", "resource_labels_json", "timestamp")
KEY_TYPES = ("STRING", "STRING", "STRING", "STRING", "TIMESTAMP")

# table -> ((column, BigQuery type, is array), ...)
VALUE_COLUMNS = {
    SCALAR_TABLE: (("value", "FLOAT64", False),),
    DISTRIBUTION_TABLE: (
        ("count", "INT64", False),
        ("mean", "FLOAT64", False),
        ("bucket_bounds", "FLOAT64", True),
        ("bucket_counts", "INT64", True),
    ),
}


def resolve_metrics(
    client: monitoring_v3.MetricServiceClient, project: str, patterns: list[str]
) -> list:
    """Return the metric descriptors matching exact types or `prefix*` patterns."""
    found = {}
    for pattern in patterns:
        if pattern.endswith("*"):
            condition = f'metric.type = starts_with("{pattern[:-1]}")'
        else:
            condition = f'metric.type = "{pattern}"'
        matches = list(
            client.list_metric_descriptors(
                request={"name": f"projects/{project}", "filter": condition}
            )
        )
        if not matches:
            # A custom metric has no descriptor until its first point is written.
            logger.warning("%s: no matching metric in project %s, skipping", pattern, project)
        for descriptor in matches:
            found[descriptor.type] = descriptor
    return list(found.values())


def choose_aligner(descriptor) -> monitoring_v3.Aggregation.Aligner | None:
    """Pick the hourly aligner valid for this metric's kind and value type."""
    aligner = monitoring_v3.Aggregation.Aligner
    kind = metric_pb2.MetricDescriptor
    numeric = (kind.INT64, kind.DOUBLE)

    if descriptor.value_type not in (*numeric, kind.DISTRIBUTION, kind.BOOL):
        return None
    if descriptor.metric_kind in (kind.DELTA, kind.CUMULATIVE):
        return aligner.ALIGN_DELTA
    if descriptor.value_type in numeric:
        return aligner.ALIGN_MEAN
    if descriptor.value_type == kind.DISTRIBUTION:
        return aligner.ALIGN_SUM
    return aligner.ALIGN_FRACTION_TRUE


def bucket_bounds(options) -> list[float]:
    """Return histogram boundaries for any of the three Monitoring bucket layouts."""
    layout = options.WhichOneof("options")
    if layout == "explicit_buckets":
        return list(options.explicit_buckets.bounds)
    if layout == "linear_buckets":
        b = options.linear_buckets
        return [b.offset + b.width * i for i in range(b.num_finite_buckets + 1)]
    if layout == "exponential_buckets":
        b = options.exponential_buckets
        return [b.scale * b.growth_factor**i for i in range(b.num_finite_buckets + 1)]
    return []


def _labels_json(labels) -> str:
    # Sorted keys, so the same label set always produces the same MERGE key.
    return json.dumps(dict(labels), sort_keys=True, separators=(",", ":"))


def to_rows(metric_type: str, series_list) -> Iterator[tuple[str, dict]]:
    """Turn Monitoring time series into (table name, row) pairs."""
    for series in series_list:
        base = {
            "metric_type": metric_type,
            "labels_json": _labels_json(series.metric.labels),
            "resource_type": series.resource.type,
            "resource_labels_json": _labels_json(series.resource.labels),
        }
        for point in series.points:
            row = {**base, "timestamp": point.interval.end_time}
            value = point.value
            field = value._pb.WhichOneof("value")
            if field == "distribution_value":
                dist = value.distribution_value
                row.update(
                    count=dist.count,
                    mean=dist.mean,
                    bucket_bounds=bucket_bounds(dist.bucket_options),
                    bucket_counts=list(dist.bucket_counts),
                )
                yield DISTRIBUTION_TABLE, row
            else:
                row["value"] = float(getattr(value, field))
                yield SCALAR_TABLE, row


def fetch(
    client: monitoring_v3.MetricServiceClient,
    project: str,
    metric_type: str,
    aligner: monitoring_v3.Aggregation.Aligner,
    start: datetime,
    end: datetime,
):
    return client.list_time_series(
        request={
            "name": f"projects/{project}",
            "filter": f'metric.type = "{metric_type}"',
            "interval": {"start_time": start, "end_time": end},
            "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
            "aggregation": {
                "alignment_period": {"seconds": 3600},
                "per_series_aligner": aligner,
            },
        }
    )


def time_windows(start: datetime, end: datetime) -> Iterator[tuple[datetime, datetime]]:
    while start < end:
        stop = min(start + timedelta(hours=WINDOW_HOURS), end)
        yield start, stop
        start = stop


def ensure_tables(client: bigquery.Client, dataset: str) -> None:
    """Create the destination tables if missing. The dataset must already exist."""
    for name, value_columns in VALUE_COLUMNS.items():
        schema = [bigquery.SchemaField(c, t) for c, t in zip(KEY_COLUMNS, KEY_TYPES, strict=True)]
        schema += [
            bigquery.SchemaField(c, t, mode="REPEATED" if is_array else "NULLABLE")
            for c, t, is_array in value_columns
        ]
        table = bigquery.Table(f"{client.project}.{dataset}.{name}", schema=schema)
        table.time_partitioning = bigquery.TimePartitioning(field="timestamp")
        table.clustering_fields = ["metric_type"]
        client.create_table(table, exists_ok=True)


def merge_sql(table_id: str, table: str) -> str:
    values = [c for c, _, _ in VALUE_COLUMNS[table]]
    columns = [*KEY_COLUMNS, *values]
    match = " and ".join(f"target.{c} = source.{c}" for c in KEY_COLUMNS)
    updates = ", ".join(f"{c} = source.{c}" for c in values)
    # @min_timestamp limits the scan to the partitions this batch can touch.
    return f"""
        merge `{table_id}` as target
        using unnest(@rows) as source
        on target.timestamp >= @min_timestamp and {match}
        when matched then update set {updates}
        when not matched then
          insert ({", ".join(columns)})
          values ({", ".join(f"source.{c}" for c in columns)})
    """


def _struct(table: str, row: dict) -> bigquery.StructQueryParameter:
    fields = [
        bigquery.ScalarQueryParameter(c, t, row[c])
        for c, t in zip(KEY_COLUMNS, KEY_TYPES, strict=True)
    ]
    for column, type_, is_array in VALUE_COLUMNS[table]:
        parameter = bigquery.ArrayQueryParameter if is_array else bigquery.ScalarQueryParameter
        fields.append(parameter(column, type_, row[column]))
    return bigquery.StructQueryParameter(None, *fields)


def upsert(client: bigquery.Client, dataset: str, table: str, rows: list[dict]) -> None:
    # MERGE rejects several source rows matching one target row, so dedupe first.
    unique = list({tuple(row[c] for c in KEY_COLUMNS): row for row in rows}.values())
    query = merge_sql(f"{client.project}.{dataset}.{table}", table)
    for i in range(0, len(unique), BATCH_SIZE):
        batch = unique[i : i + BATCH_SIZE]
        config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ArrayQueryParameter("rows", "STRUCT", [_struct(table, r) for r in batch]),
                bigquery.ScalarQueryParameter(
                    "min_timestamp", "TIMESTAMP", min(r["timestamp"] for r in batch)
                ),
            ]
        )
        client.query(query, job_config=config).result()
        logger.info("%s: upserted %d rows", table, len(batch))


def export(
    monitoring: monitoring_v3.MetricServiceClient,
    bq: bigquery.Client | None,
    project: str,
    dataset: str | None,
    patterns: list[str],
    start: datetime,
    end: datetime,
) -> dict[str, int]:
    """Export [start, end] for every matching metric. `bq=None` means dry run."""
    totals = dict.fromkeys(VALUE_COLUMNS, 0)
    for descriptor in resolve_metrics(monitoring, project, patterns):
        aligner = choose_aligner(descriptor)
        if aligner is None:
            logger.warning("%s: unsupported value type, skipping", descriptor.type)
            continue

        buffers: dict[str, list[dict]] = {table: [] for table in VALUE_COLUMNS}
        points = 0
        for window_start, window_end in time_windows(start, end):
            series = fetch(monitoring, project, descriptor.type, aligner, window_start, window_end)
            for table, row in to_rows(descriptor.type, series):
                buffers[table].append(row)
                totals[table] += 1
                points += 1
                # Flush as we go so a long backfill runs in bounded memory.
                if len(buffers[table]) >= BATCH_SIZE:
                    if bq:
                        upsert(bq, dataset, table, buffers[table])
                    buffers[table] = []

        for table, rows in buffers.items():
            if bq and rows:
                upsert(bq, dataset, table, rows)
        logger.info("%s: %d points", descriptor.type, points)
    return totals


def positive_int(text: str) -> int:
    number = int(text)
    if number <= 0:
        raise argparse.ArgumentTypeError("must be greater than 0")
    return number


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    env = os.environ.get
    parser = argparse.ArgumentParser(
        description="Export Google Cloud Monitoring metrics to BigQuery.",
        epilog="Environment variables are used when the matching flag is absent.",
    )
    parser.add_argument(
        "--project", default=env("GCP_PROJECT"), help="project to read [GCP_PROJECT]"
    )
    parser.add_argument(
        "--bq-project",
        default=env("BQ_PROJECT"),
        help="project to write [BQ_PROJECT, else --project]",
    )
    parser.add_argument(
        "--dataset", default=env("BQ_DATASET"), help="existing dataset [BQ_DATASET]"
    )
    parser.add_argument(
        "--metric",
        action="append",
        dest="metrics",
        help="metric type or prefix*, repeatable [METRICS, comma-separated]",
    )
    parser.add_argument("--lookback-hours", type=positive_int, default=LOOKBACK_HOURS)
    parser.add_argument(
        "--backfill", action="store_true", help="export history, not just recent hours"
    )
    parser.add_argument("--backfill-days", type=positive_int, default=BACKFILL_DAYS)
    parser.add_argument("--dry-run", action="store_true", help="read metrics, write nothing")
    args = parser.parse_args(argv)

    if not args.metrics:
        args.metrics = [m.strip() for m in env("METRICS", "").split(",") if m.strip()]
    if not args.project:
        parser.error("set --project or GCP_PROJECT")
    if not args.metrics:
        parser.error("set --metric or METRICS")
    if not args.dataset and not args.dry_run:
        parser.error("set --dataset or BQ_DATASET")
    args.bq_project = args.bq_project or args.project
    return args


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    args = parse_args(argv)

    bq = None
    if not args.dry_run:
        bq = bigquery.Client(project=args.bq_project)
        ensure_tables(bq, args.dataset)

    # End on the last full hour: hourly buckets are counted back from the end of
    # the interval, so this keeps timestamps identical from one run to the next.
    end = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    hours = args.backfill_days * 24 if args.backfill else args.lookback_hours

    totals = export(
        monitoring_v3.MetricServiceClient(),
        bq,
        args.project,
        args.dataset,
        args.metrics,
        end - timedelta(hours=hours),
        end,
    )
    logger.info(
        "%s: %d scalar and %d distribution points",
        "Dry run, nothing written" if args.dry_run else "Done",
        totals[SCALAR_TABLE],
        totals[DISTRIBUTION_TABLE],
    )


if __name__ == "__main__":
    main()
