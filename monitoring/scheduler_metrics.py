"""Prometheus metrics for the CryptoStream scheduler."""

import time

from prometheus_client import (
    CollectorRegistry,
    Gauge,
    push_to_gateway
)

from config import (
    PUSHGATEWAY_URL,
    PUSHGATEWAY_TIMEOUT
)


SCHEDULER_REGISTRY = CollectorRegistry()


API_BATCHES = Gauge(
    "cryptostream_scheduler_api_batches",
    "API batches collected in the latest cycle",
    registry=SCHEDULER_REGISTRY
)


CSV_BATCHES = Gauge(
    "cryptostream_scheduler_csv_batches",
    "CSV batches collected in the latest cycle",
    registry=SCHEDULER_REGISTRY
)


PUBLISHED_BATCHES = Gauge(
    "cryptostream_scheduler_published_batches",
    "Batches published in the latest cycle",
    registry=SCHEDULER_REGISTRY
)


PENDING_BATCHES = Gauge(
    "cryptostream_scheduler_pending_batches",
    "Batches awaiting publication",
    registry=SCHEDULER_REGISTRY
)


CYCLE_ERRORS = Gauge(
    "cryptostream_scheduler_cycle_errors",
    "Collection errors reported in the latest cycle",
    registry=SCHEDULER_REGISTRY
)


CYCLE_DURATION = Gauge(
    "cryptostream_scheduler_cycle_duration_seconds",
    "Duration of the latest scheduler cycle",
    registry=SCHEDULER_REGISTRY
)


LAST_CYCLE_TIMESTAMP = Gauge(
    "cryptostream_scheduler_last_cycle_timestamp_seconds",
    "Unix timestamp of the latest completed cycle",
    registry=SCHEDULER_REGISTRY
)


def update_scheduler_metrics(result, duration):
    """Update metrics using the latest cycle result."""

    API_BATCHES.set(result["api_batches"])

    CSV_BATCHES.set(result["csv_batches"])

    PUBLISHED_BATCHES.set(
        result["published_batches"]
    )

    PENDING_BATCHES.set(
        result["pending_batches"]
    )

    CYCLE_ERRORS.set(result["errors"])

    CYCLE_DURATION.set(duration)

    LAST_CYCLE_TIMESTAMP.set(time.time())


def publish_scheduler_metrics(result, duration):
    """Push scheduler metrics without interrupting ingestion."""

    try:

        update_scheduler_metrics(
            result,
            duration
        )

        push_to_gateway(
            PUSHGATEWAY_URL,
            job="cryptostream_scheduler",
            registry=SCHEDULER_REGISTRY,
            timeout=PUSHGATEWAY_TIMEOUT
        )

        print(
            "[METRICS PUSHED] Scheduler metrics "
            "sent to Pushgateway",
            flush=True
        )

        return True

    except Exception as error:

        print(
            f"[METRICS WARNING] "
            f"{type(error).__name__}: {error}",
            flush=True
        )

        return False