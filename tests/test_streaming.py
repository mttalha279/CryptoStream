"""Tests for CryptoStream real-time streaming."""

import json
import unittest

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

from streaming.publisher import (
    build_batch_event,
    publish_batch_event,
)

from messaging.consumer import handle_message


class TestBatchEvent(unittest.TestCase):

    def test_valid_event(self):

        batch_id = str(uuid4())

        event = build_batch_event(
            batch_id, 15, 0, 15
        )

        self.assertEqual(event["schema_version"], 1)
        self.assertEqual(event["event_type"], "batch.completed")
        self.assertEqual(event["batch_id"], batch_id)
        self.assertEqual(event["valid_records"], 15)
        self.assertEqual(event["inserted_records"], 15)

    def test_invalid_uuid(self):

        with self.assertRaises(ValueError):

            build_batch_event("invalid", 15, 0, 15)

    def test_negative_count(self):

        with self.assertRaises(ValueError):

            build_batch_event(uuid4(), -1, 0, 0)

    def test_boolean_count(self):

        with self.assertRaises(ValueError):

            build_batch_event(uuid4(), True, 0, 1)

    def test_inserted_exceeds_valid(self):

        with self.assertRaises(ValueError):

            build_batch_event(uuid4(), 5, 0, 10)

    def test_zero_records(self):

        event = build_batch_event(uuid4(), 0, 0, 0)

        self.assertEqual(event["inserted_records"], 0)

    def test_timezone_present(self):

        event = build_batch_event(uuid4(), 15, 0, 15)

        timestamp = datetime.fromisoformat(
            event["published_at"]
        )

        self.assertIsNotNone(timestamp.tzinfo)

    @patch("streaming.publisher.redis_connection")
    def test_successful_publication(self, connection):

        client = connection.return_value.__enter__.return_value

        client.publish.return_value = 2

        batch_id = str(uuid4())

        subscribers = publish_batch_event(
            batch_id, 15, 0, 15
        )

        self.assertEqual(subscribers, 2)

        channel, payload = client.publish.call_args.args

        self.assertEqual(channel, "crypto.updates")
        self.assertEqual(
            json.loads(payload)["batch_id"],
            batch_id
        )

    @patch("streaming.publisher.redis_connection")
    def test_no_subscribers(self, connection):

        client = connection.return_value.__enter__.return_value

        client.publish.return_value = 0

        subscribers = publish_batch_event(
            uuid4(), 15, 0, 15
        )

        self.assertEqual(subscribers, 0)


class TestWorkerStreaming(unittest.TestCase):

    def setUp(self):

        self.batch_id = str(uuid4())

        self.channel = MagicMock()

        self.method = SimpleNamespace(delivery_tag=1)

        self.body = json.dumps({
            "schema_version": 1,
            "batch_id": self.batch_id,
            "filename": f"{self.batch_id}.json",
            "published_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "attempt": 0
        }).encode("utf-8")

        self.result = {
            "batch_id": self.batch_id,
            "valid_records": 15,
            "rejected_records": 0,
            "dry_run": False,
            "repository_result": {
                "status": "SUCCESS",
                "inserted_prices": 15
            }
        }

    @patch("messaging.consumer.publish_batch_event")
    @patch("messaging.consumer.execute_with_retry")
    def test_success_publishes_event(
        self, retry, publisher
    ):

        retry.return_value = self.result

        def verify_ack(**kwargs):

            self.channel.basic_ack.assert_called_once_with(
                delivery_tag=1
            )

            return 1

        publisher.side_effect = verify_ack

        success = handle_message(
            self.channel, self.method, None, self.body
        )

        self.assertTrue(success)

        publisher.assert_called_once_with(
            batch_id=self.batch_id,
            valid_records=15,
            rejected_records=0,
            inserted_records=15
        )

        self.channel.basic_nack.assert_not_called()

    @patch("messaging.consumer.publish_batch_event")
    @patch("messaging.consumer.execute_with_retry")
    def test_duplicate_skips_event(
        self, retry, publisher
    ):

        self.result["repository_result"]["status"] = (
            "ALREADY_PROCESSED"
        )

        retry.return_value = self.result

        success = handle_message(
            self.channel, self.method, None, self.body
        )

        self.assertTrue(success)

        self.channel.basic_ack.assert_called_once()

        publisher.assert_not_called()

    @patch("messaging.consumer.publish_batch_event")
    @patch("messaging.consumer.execute_with_retry")
    def test_redis_failure_preserves_ack(
        self, retry, publisher
    ):

        retry.return_value = self.result

        publisher.side_effect = ConnectionError(
            "Redis unavailable"
        )

        success = handle_message(
            self.channel, self.method, None, self.body
        )

        self.assertTrue(success)

        self.channel.basic_ack.assert_called_once()

        self.channel.basic_nack.assert_not_called()

        publisher.assert_called_once()

    @patch("messaging.consumer.publish_batch_event")
    @patch("messaging.consumer.execute_with_retry")
    def test_database_failure_skips_event(
        self, retry, publisher
    ):

        retry.side_effect = ValueError(
            "Database processing failed"
        )

        success = handle_message(
            self.channel, self.method, None, self.body
        )

        self.assertFalse(success)

        self.channel.basic_ack.assert_not_called()

        self.channel.basic_nack.assert_called_once_with(
            delivery_tag=1,
            requeue=False
        )

        publisher.assert_not_called()


if __name__ == "__main__":

    unittest.main()