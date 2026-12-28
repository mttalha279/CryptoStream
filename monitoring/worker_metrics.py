"""Prometheus metrics for CryptoStream workers."""

from prometheus_client import (
    Counter,
    Gauge,
    Histogram,
    CollectorRegistry,
    start_http_server
)


# Dedicated registry for worker metrics.
WORKER_REGISTRY = CollectorRegistry()


# Total batch processing outcomes.
BATCHES_TOTAL = Counter(
    "cryptostream_worker_batches_total",
    "Total batch processing outcomes",
    ["status"],
    registry=WORKER_REGISTRY
)


# Total records processed in successful batches.
RECORDS_TOTAL = Counter(
    "cryptostream_worker_records_total",
    "Total records processed by workers",
    ["status"],
    registry=WORKER_REGISTRY
)


# Time spent handling batch messages.
PROCESSING_DURATION = Histogram(
    "cryptostream_worker_processing_duration_seconds",
    "Time spent handling batch messages in seconds",
    buckets=(
        0.01,
        0.05,
        0.1,
        0.25,
        0.5,
        1,
        2.5,
        5,
        10,
        30,
        60
    ),
    registry=WORKER_REGISTRY
)


# Number of messages currently being handled.
ACTIVE_BATCHES = Gauge(
    "cryptostream_worker_active_batches",
    "Number of batches currently being handled",
    registry=WORKER_REGISTRY
)


# Total processing retry attempts.
RETRIES_TOTAL = Counter(
    "cryptostream_worker_retries_total",
    "Total batch processing retry attempts",
    registry=WORKER_REGISTRY
)


# Redis publication failures.
STREAMING_FAILURES_TOTAL = Counter(
    "cryptostream_worker_streaming_failures_total",
    "Total Redis event publication failures",
    registry=WORKER_REGISTRY
)


# Initialize known label values.
for status in (
    "success",
    "failed",
    "duplicate"
):
    BATCHES_TOTAL.labels(status=status)


for status in (
    "valid",
    "rejected",
    "inserted"
):
    RECORDS_TOTAL.labels(status=status)


def start_worker_metrics(
    port=9100,
    address="0.0.0.0"
):
    """Start the worker Prometheus HTTP endpoint."""

    server, thread = start_http_server(
        port,
        addr=address,
        registry=WORKER_REGISTRY
    )

    print(
        f"[METRICS] Worker metrics available "
        f"on {address}:{port}/metrics",
        flush=True
    )

    return server, thread

def safe_metric_update(operation, *args, **kwargs):
    try:
        operation(*args, **kwargs)
    except Exception as error:
        print(
            f"[METRICS WARNING] "
            f"{type(error).__name__}: {error}",
            flush=True
        )