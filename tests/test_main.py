from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest
from google.api import metric_pb2
from google.cloud import monitoring_v3

import main

Kind = metric_pb2.MetricDescriptor
Aligner = monitoring_v3.Aggregation.Aligner
END = datetime(2026, 1, 2, tzinfo=timezone.utc)


def series(value, labels=None):
    return monitoring_v3.TimeSeries(
        metric={"labels": labels or {}},
        resource={"type": "generic_task", "labels": {"job": "api"}},
        points=[{"interval": {"end_time": END}, "value": value}],
    )


def distribution(options):
    return {
        "distribution_value": {
            "count": 3,
            "mean": 2.0,
            "bucket_options": options,
            "bucket_counts": [0, 3],
        }
    }


@pytest.mark.parametrize(
    ("options", "expected"),
    [
        ({"explicit_buckets": {"bounds": [1, 5]}}, [1, 5]),
        ({"linear_buckets": {"num_finite_buckets": 2, "width": 10, "offset": 5}}, [5, 15, 25]),
        (
            {"exponential_buckets": {"num_finite_buckets": 3, "growth_factor": 2, "scale": 1}},
            [1, 2, 4, 8],
        ),
    ],
)
def test_bucket_bounds(options, expected):
    [(table, row)] = main.to_rows("m", [series(distribution(options))])
    assert table == main.DISTRIBUTION_TABLE
    assert row["bucket_bounds"] == expected
    assert row["bucket_counts"] == [0, 3]


@pytest.mark.parametrize(
    ("value", "expected"),
    [({"int64_value": 0}, 0.0), ({"double_value": 1.5}, 1.5), ({"bool_value": True}, 1.0)],
)
def test_scalar_values(value, expected):
    [(table, row)] = main.to_rows("m", [series(value)])
    assert table == main.SCALAR_TABLE
    assert row["value"] == expected


def test_labels_are_order_independent():
    [(_, a)] = main.to_rows("m", [series({"int64_value": 1}, {"a": "1", "b": "2"})])
    [(_, b)] = main.to_rows("m", [series({"int64_value": 1}, {"b": "2", "a": "1"})])
    assert a["labels_json"] == b["labels_json"] == '{"a":"1","b":"2"}'


@pytest.mark.parametrize(
    ("kind", "value_type", "expected"),
    [
        (Kind.CUMULATIVE, Kind.INT64, Aligner.ALIGN_DELTA),
        (Kind.DELTA, Kind.DISTRIBUTION, Aligner.ALIGN_DELTA),
        (Kind.GAUGE, Kind.DOUBLE, Aligner.ALIGN_MEAN),
        (Kind.GAUGE, Kind.DISTRIBUTION, Aligner.ALIGN_SUM),
        (Kind.GAUGE, Kind.BOOL, Aligner.ALIGN_FRACTION_TRUE),
        (Kind.GAUGE, Kind.STRING, None),
    ],
)
def test_choose_aligner(kind, value_type, expected):
    descriptor = MagicMock(metric_kind=kind, value_type=value_type)
    assert main.choose_aligner(descriptor) == expected


def test_time_windows_cover_range_without_gaps():
    windows = list(main.time_windows(END - timedelta(hours=50), END))
    assert windows[0][0] == END - timedelta(hours=50)
    assert windows[-1][1] == END
    assert all(a[1] == b[0] for a, b in zip(windows, windows[1:], strict=False))


def test_upsert_dedupes_and_batches(monkeypatch):
    monkeypatch.setattr(main, "BATCH_SIZE", 2)
    client = MagicMock(project="p")
    rows = [
        row
        for _, row in main.to_rows(
            "m", [series({"int64_value": 1}, {"i": str(i)}) for i in (1, 2, 3, 3)]
        )
    ]

    main.upsert(client, "d", main.SCALAR_TABLE, rows)

    sizes = [
        len(call.kwargs["job_config"].query_parameters[0].values)
        for call in client.query.call_args_list
    ]
    assert sizes == [2, 1]


def test_dry_run_reads_but_never_writes():
    monitoring = MagicMock()
    monitoring.list_metric_descriptors.return_value = [
        MagicMock(type="m", metric_kind=Kind.CUMULATIVE, value_type=Kind.INT64)
    ]
    monitoring.list_time_series.return_value = [series({"int64_value": 4})]

    totals = main.export(monitoring, None, "p", None, ["m*"], END - timedelta(hours=6), END)

    assert totals[main.SCALAR_TABLE] == 1
    request = monitoring.list_metric_descriptors.call_args.kwargs["request"]
    assert request["filter"] == 'metric.type = starts_with("m")'


def test_config_from_environment(monkeypatch):
    for name in ("BQ_PROJECT", "BQ_DATASET"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("GCP_PROJECT", "p")
    monkeypatch.setenv("METRICS", "a, b*")

    args = main.parse_args(["--dry-run"])

    assert (args.metrics, args.bq_project) == (["a", "b*"], "p")
    with pytest.raises(SystemExit):
        main.parse_args([])  # a real run needs a dataset


def test_fetch_builds_a_valid_api_request():
    client = MagicMock()

    main.fetch(client, "p", "m", Aligner.ALIGN_DELTA, END - timedelta(hours=1), END)

    request = monitoring_v3.ListTimeSeriesRequest(
        client.list_time_series.call_args.kwargs["request"]
    )
    assert request.name == "projects/p"
    assert request.interval.end_time == END
    assert request.aggregation.per_series_aligner == Aligner.ALIGN_DELTA
