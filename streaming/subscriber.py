"""Asynchronous Redis Pub/Sub subscriber."""

import asyncio
import json
from datetime import datetime
from uuid import UUID

import redis.asyncio as redis

from redis.backoff import NoBackoff
from redis.asyncio.retry import Retry

from config import (
    REDIS_HOST,
    REDIS_PORT,
    REDIS_DB,
    REDIS_CHANNEL,
    REDIS_CONNECT_TIMEOUT,
)


def decode_event(payload):

    """Validate and decode a batch notification."""

    try:

        event = json.loads(payload)

        if not isinstance(event, dict):
            return None

        if type(event.get("schema_version")) is not int:
            return None

        if event["schema_version"] != 1:
            return None

        if event.get("event_type") != "batch.completed":
            return None

        batch_id = event["batch_id"]

        if not isinstance(batch_id, str):
            return None

        if str(UUID(batch_id)) != batch_id:
            return None

        timestamp = datetime.fromisoformat(
            event["published_at"]
        )

        if timestamp.utcoffset() is None:
            return None

        for field in (
            "valid_records",
            "rejected_records",
            "inserted_records",
        ):

            value = event[field]

            if type(value) is not int or value < 0:
                return None

        if (
            event["inserted_records"]
            > event["valid_records"]
        ):
            return None

        return event

    except (
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
    ):

        return None


class RedisSubscriber:

    def __init__(self, manager):

        self.manager = manager
        self.connected = False

    async def run(self):

        reconnect_delay = 1

        while True:

            client = None

            try:

                client = redis.Redis(
                    host=REDIS_HOST,
                    port=REDIS_PORT,
                    db=REDIS_DB,
                    decode_responses=True,
                    socket_connect_timeout=(
                        REDIS_CONNECT_TIMEOUT
                    ),
                    socket_timeout=10,
                    health_check_interval=15,
                    retry=Retry(NoBackoff(), 0),
                )

                async with client.pubsub() as pubsub:

                    await pubsub.subscribe(
                        REDIS_CHANNEL
                    )

                    # Wait for subscription confirmation.
                    while True:

                        message = await pubsub.get_message(
                            ignore_subscribe_messages=False,
                            timeout=1.0,
                        )

                        if (
                            message
                            and message["type"] == "subscribe"
                            and message["channel"] == REDIS_CHANNEL
                        ):
                            break

                        await asyncio.sleep(0.05)

                    self.connected = True
                    reconnect_delay = 1

                    print(
                        f"[REDIS SUBSCRIBED] "
                        f"Channel: {REDIS_CHANNEL}",
                        flush=True,
                    )

                    while True:

                        message = await pubsub.get_message(
                            ignore_subscribe_messages=True,
                            timeout=1.0,
                        )

                        if not message:
                            await asyncio.sleep(0.05)
                            continue

                        if message["type"] != "message":
                            continue

                        event = decode_event(
                            message["data"]
                        )

                        if event is None:

                            print(
                                "[REDIS EVENT REJECTED] "
                                "Invalid event payload",
                                flush=True,
                            )

                            continue

                        clients = await self.manager.broadcast(
                            event
                        )

                        print(
                            f"[WEBSOCKET BROADCAST] "
                            f"Batch: {event['batch_id']} | "
                            f"Clients: {clients}",
                            flush=True,
                        )

            except asyncio.CancelledError:

                raise

            except Exception as error:

                print(
                    f"[REDIS SUBSCRIBER WARNING] "
                    f"{type(error).__name__}: {error}",
                    flush=True,
                )

            finally:

                self.connected = False

                if client is not None:

                    try:
                        await client.aclose()

                    except Exception as error:

                        print(
                            f"[REDIS CLEANUP WARNING] {error}",
                            flush=True,
                        )

            print(
                f"[REDIS RECONNECT] "
                f"Retrying in {reconnect_delay}s",
                flush=True,
            )

            await asyncio.sleep(reconnect_delay)

            reconnect_delay = min(
                reconnect_delay * 2,
                30,
            )