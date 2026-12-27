
"""Automated tests for CryptoStream real-time WebSocket streaming."""

import asyncio
import json
import unittest

from unittest.mock import AsyncMock, patch
from uuid import uuid4

from fastapi.testclient import TestClient

from api.main import app
from api.websocket_manager import WebSocketManager
from streaming.publisher import build_batch_event
from streaming.subscriber import decode_event, RedisSubscriber


def create_event():
    """Create a valid batch completion event for testing."""

    return build_batch_event(
        batch_id=str(uuid4()),
        valid_records=15,
        rejected_records=0,
        inserted_records=15,
    )


class TestWebSocketManager(unittest.IsolatedAsyncioTestCase):
    """Test WebSocket connection and broadcasting behavior."""

    async def asyncSetUp(self):
        self.manager = WebSocketManager(queue_size=2)

    async def test_initial_connection_count(self):
        self.assertEqual(self.manager.connection_count, 0)

    async def test_connect_client(self):
        websocket = AsyncMock()

        queue = await self.manager.connect(websocket)

        websocket.accept.assert_awaited_once()
        self.assertEqual(self.manager.connection_count, 1)
        self.assertIsInstance(queue, asyncio.Queue)

    async def test_connect_multiple_clients(self):
        first = AsyncMock()
        second = AsyncMock()

        await self.manager.connect(first)
        await self.manager.connect(second)

        self.assertEqual(self.manager.connection_count, 2)

    async def test_disconnect_client(self):
        websocket = AsyncMock()

        await self.manager.connect(websocket)
        self.manager.disconnect(websocket)

        self.assertEqual(self.manager.connection_count, 0)

    async def test_disconnect_unknown_client(self):
        websocket = AsyncMock()

        self.manager.disconnect(websocket)

        self.assertEqual(self.manager.connection_count, 0)

    async def test_broadcast_single_client(self):
        websocket = AsyncMock()
        queue = await self.manager.connect(websocket)

        event = create_event()

        await self.manager.broadcast(event)

        received = queue.get_nowait()

        self.assertEqual(received, event)

    async def test_broadcast_multiple_clients(self):
        first = AsyncMock()
        second = AsyncMock()

        first_queue = await self.manager.connect(first)
        second_queue = await self.manager.connect(second)

        event = create_event()

        await self.manager.broadcast(event)

        self.assertEqual(first_queue.get_nowait(), event)
        self.assertEqual(second_queue.get_nowait(), event)

    async def test_broadcast_without_clients(self):
        event = create_event()

        await self.manager.broadcast(event)

        self.assertEqual(self.manager.connection_count, 0)

    async def test_queue_overflow_discards_oldest_event(self):
        websocket = AsyncMock()
        queue = await self.manager.connect(websocket)

        first = create_event()
        second = create_event()
        third = create_event()

        await self.manager.broadcast(first)
        await self.manager.broadcast(second)
        await self.manager.broadcast(third)

        self.assertEqual(queue.qsize(), 2)
        self.assertEqual(queue.get_nowait(), second)
        self.assertEqual(queue.get_nowait(), third)

    async def test_disconnected_client_receives_no_new_events(self):
        websocket = AsyncMock()
        queue = await self.manager.connect(websocket)

        self.manager.disconnect(websocket)

        await self.manager.broadcast(create_event())

        self.assertTrue(queue.empty())


class TestEventDecoder(unittest.TestCase):
    """Test validation of incoming Redis events."""

    def test_valid_event(self):
        event = create_event()

        result = decode_event(json.dumps(event))

        self.assertEqual(result, event)

    def test_invalid_json(self):
        self.assertIsNone(decode_event("invalid-json"))

    def test_non_dictionary_event(self):
        self.assertIsNone(decode_event("[]"))

    def test_missing_required_field(self):
        event = create_event()
        del event["batch_id"]

        self.assertIsNone(decode_event(json.dumps(event)))

    def test_invalid_schema_version(self):
        event = create_event()
        event["schema_version"] = 99

        self.assertIsNone(decode_event(json.dumps(event)))

    def test_boolean_schema_version(self):
        event = create_event()
        event["schema_version"] = True

        self.assertIsNone(decode_event(json.dumps(event)))

    def test_invalid_event_type(self):
        event = create_event()
        event["event_type"] = "unknown.event"

        self.assertIsNone(decode_event(json.dumps(event)))

    def test_invalid_batch_id(self):
        event = create_event()
        event["batch_id"] = "invalid-uuid"

        self.assertIsNone(decode_event(json.dumps(event)))

    def test_invalid_timestamp(self):
        event = create_event()
        event["published_at"] = "invalid-time"

        self.assertIsNone(decode_event(json.dumps(event)))

    def test_timestamp_without_timezone(self):
        event = create_event()
        event["published_at"] = "2026-12-26T12:00:00"

        self.assertIsNone(decode_event(json.dumps(event)))

    def test_negative_record_count(self):
        event = create_event()
        event["valid_records"] = -1

        self.assertIsNone(decode_event(json.dumps(event)))

    def test_boolean_record_count(self):
        event = create_event()
        event["valid_records"] = True

        self.assertIsNone(decode_event(json.dumps(event)))

    def test_inserted_records_exceed_valid_records(self):
        event = create_event()
        event["inserted_records"] = 16

        self.assertIsNone(decode_event(json.dumps(event)))

    def test_zero_record_counts(self):
        event = create_event()

        event["valid_records"] = 0
        event["rejected_records"] = 0
        event["inserted_records"] = 0

        self.assertEqual(
            decode_event(json.dumps(event)),
            event,
        )


async def fake_subscriber_run(self):
    """Simulate a connected Redis subscriber without network access."""

    self.connected = True

    try:
        await asyncio.Event().wait()
    finally:
        self.connected = False


class TestWebSocketEndpoints(unittest.TestCase):
    """Test FastAPI WebSocket and streaming health endpoints."""

    def test_streaming_health_connected(self):
        with patch.object(
            RedisSubscriber,
            "run",
            new=fake_subscriber_run,
        ):
            with TestClient(app) as client:
                response = client.get("/health/streaming")

                self.assertEqual(response.status_code, 200)
                self.assertTrue(response.json()["redis_connected"])
                self.assertEqual(
                    response.json()["websocket_clients"],
                    0,
                )

    def test_streaming_health_disconnected(self):
        async def disconnected_subscriber(self):
            self.connected = False
            await asyncio.Event().wait()

        with patch.object(
            RedisSubscriber,
            "run",
            new=disconnected_subscriber,
        ):
            with TestClient(app) as client:
                response = client.get("/health/streaming")

                self.assertEqual(response.status_code, 503)

    def test_websocket_connection_handshake(self):
        with patch.object(
            RedisSubscriber,
            "run",
            new=fake_subscriber_run,
        ):
            with TestClient(app) as client:
                with client.websocket_connect("/ws/live") as ws:
                    message = ws.receive_json()

                    self.assertEqual(
                        message["event_type"],
                        "connection.established",
                    )
                    self.assertEqual(message["schema_version"], 1)

    def test_websocket_client_count(self):
        with patch.object(
            RedisSubscriber,
            "run",
            new=fake_subscriber_run,
        ):
            with TestClient(app) as client:
                with client.websocket_connect("/ws/live") as ws:
                    ws.receive_json()

                    response = client.get("/health/streaming")

                    self.assertEqual(
                        response.json()["websocket_clients"],
                        1,
                    )

    def test_multiple_websocket_connections(self):
        with patch.object(
            RedisSubscriber,
            "run",
            new=fake_subscriber_run,
        ):
            with TestClient(app) as client:
                with client.websocket_connect("/ws/live") as first:
                    first.receive_json()

                    with client.websocket_connect("/ws/live") as second:
                        second.receive_json()

                        response = client.get("/health/streaming")

                        self.assertEqual(
                            response.json()["websocket_clients"],
                            2,
                        )


if __name__ == "__main__":
    unittest.main()
