"""Publish real-time CryptoStream batch notifications."""

import json
from datetime import datetime, timezone
from uuid import UUID

from config import REDIS_CHANNEL
from streaming.connection import redis_connection


def build_batch_event(
    batch_id,
    valid_records,
    rejected_records,
    inserted_records,
):
    """Build a validated batch completion event."""

    normalized_batch_id = str(UUID(str(batch_id)))

    counts = {
        "valid_records": valid_records,
        "rejected_records": rejected_records,
        "inserted_records": inserted_records,
    }

    for name, value in counts.items():

        if type(value) is not int or value < 0:
            raise ValueError(
                f"{name} must be a non-negative integer"
            )

    if inserted_records > valid_records:
        raise ValueError(
            "Inserted records cannot exceed valid records"
        )

    return {
        "schema_version": 1,
        "event_type": "batch.completed",
        "batch_id": normalized_batch_id,
        "published_at": datetime.now(
            timezone.utc
        ).isoformat(),
        **counts,
    }


def publish_batch_event(
    batch_id,
    valid_records,
    rejected_records,
    inserted_records,
):
    """Broadcast a batch completion event through Redis."""

    event = build_batch_event(
        batch_id=batch_id,
        valid_records=valid_records,
        rejected_records=rejected_records,
        inserted_records=inserted_records,
    )

    payload = json.dumps(
        event,
        ensure_ascii=False,
        allow_nan=False,
    )

    with redis_connection() as client:

        subscribers = client.publish(
            REDIS_CHANNEL,
            payload,
        )

    print(
        f"[REDIS PUBLISHED] "
        f"Batch: {event['batch_id']} | "
        f"Subscribers: {subscribers}",
        flush=True,
    )

    return subscribers