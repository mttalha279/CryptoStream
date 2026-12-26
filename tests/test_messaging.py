import json
import tempfile
import unittest

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import uuid4
from datetime import datetime, timezone

import psycopg

from messaging.publisher import build_batch_message

from messaging.consumer import (
    validate_message,
    resolve_batch_file,
    handle_message
)

from messaging.retry import (
    is_retryable_error,
    calculate_retry_delay,
    execute_with_retry
)


class TestMessageValidation(unittest.TestCase):

    def setUp(self):

        self.batch_id = str(uuid4())

        self.message = {
            "schema_version": 1,
            "batch_id": self.batch_id,
            "filename": f"{self.batch_id}.json",
            "published_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "attempt": 0
        }

    def encode(self):

        return json.dumps(
            self.message
        ).encode("utf-8")

    def test_valid_message(self):

        result = validate_message(self.encode())

        self.assertEqual(
            result["batch_id"],
            self.batch_id
        )

    def test_invalid_json(self):

        with self.assertRaises(ValueError):

            validate_message(b"invalid-json")

    def test_non_object_message(self):

        with self.assertRaises(ValueError):

            validate_message(b"[]")

    def test_missing_field(self):

        del self.message["batch_id"]

        with self.assertRaises(ValueError):

            validate_message(self.encode())

    def test_unsupported_schema(self):

        self.message["schema_version"] = 2

        with self.assertRaises(ValueError):

            validate_message(self.encode())

    def test_boolean_schema_version(self):

        self.message["schema_version"] = True

        with self.assertRaises(ValueError):

            validate_message(self.encode())

    def test_invalid_batch_id(self):

        self.message["batch_id"] = "invalid-id"

        with self.assertRaises(ValueError):

            validate_message(self.encode())

    def test_unsafe_filename(self):

        self.message["filename"] = "../unsafe.json"

        with self.assertRaises(ValueError):

            validate_message(self.encode())

    def test_windows_unsafe_filename(self):

        self.message["filename"] = "..\\unsafe.json"

        with self.assertRaises(ValueError):

            validate_message(self.encode())

    def test_invalid_file_extension(self):

        self.message["filename"] = "batch.txt"

        with self.assertRaises(ValueError):

            validate_message(self.encode())

    def test_negative_attempt(self):

        self.message["attempt"] = -1

        with self.assertRaises(ValueError):

            validate_message(self.encode())

    def test_boolean_attempt(self):

        self.message["attempt"] = True

        with self.assertRaises(ValueError):

            validate_message(self.encode())

    def test_missing_timestamp_timezone(self):

        self.message["published_at"] = (
            "2026-12-26T10:00:00"
        )

        with self.assertRaises(ValueError):

            validate_message(self.encode())


class TestPublisher(unittest.TestCase):

    def test_build_batch_message(self):

        with tempfile.TemporaryDirectory() as directory:

            raw_dir = Path(directory)

            batch_id = str(uuid4())

            file_path = raw_dir / f"{batch_id}.json"

            file_path.write_text(
                json.dumps({"batch_id": batch_id}),
                encoding="utf-8"
            )

            with patch(
                "messaging.publisher.RAW_DIR",
                raw_dir
            ):

                result = build_batch_message(file_path)

            self.assertEqual(
                result["batch_id"],
                batch_id
            )

            self.assertEqual(
                result["filename"],
                file_path.name
            )

            self.assertEqual(result["attempt"], 0)

            self.assertEqual(
                result["schema_version"], 1
            )

    def test_file_outside_raw_directory(self):

        with tempfile.TemporaryDirectory() as directory:

            root = Path(directory)

            raw_dir = root / "raw"

            raw_dir.mkdir()

            file_path = root / "outside.json"

            with patch(
                "messaging.publisher.RAW_DIR",
                raw_dir
            ):

                with self.assertRaises(ValueError):

                    build_batch_message(file_path)


class TestBatchFileResolution(unittest.TestCase):

    def test_missing_batch_file(self):

        with tempfile.TemporaryDirectory() as directory:

            with patch(
                "messaging.consumer.RAW_DIR",
                Path(directory)
            ):

                message = {
                    "filename": "missing.json",
                    "batch_id": str(uuid4())
                }

                with self.assertRaises(FileNotFoundError):

                    resolve_batch_file(message)

    def test_batch_id_mismatch(self):

        with tempfile.TemporaryDirectory() as directory:

            raw_dir = Path(directory)

            file_path = raw_dir / "batch.json"

            file_path.write_text(
                "{}",
                encoding="utf-8"
            )

            message = {
                "filename": "batch.json",
                "batch_id": str(uuid4())
            }

            with patch(
                "messaging.consumer.RAW_DIR",
                raw_dir
            ), patch(
                "messaging.consumer.load_raw_batch",
                return_value={
                    "batch_id": str(uuid4())
                }
            ):

                with self.assertRaises(ValueError):

                    resolve_batch_file(message)


class TestRetryMechanism(unittest.TestCase):

    def test_operational_error_is_retryable(self):

        self.assertTrue(
            is_retryable_error(
                psycopg.OperationalError("outage")
            )
        )

    def test_missing_file_is_retryable(self):

        self.assertTrue(
            is_retryable_error(
                FileNotFoundError("missing")
            )
        )

    def test_value_error_is_not_retryable(self):

        self.assertFalse(
            is_retryable_error(
                ValueError("invalid")
            )
        )

    def test_exponential_backoff(self):

        delays = [
            calculate_retry_delay(i)
            for i in range(1, 4)
        ]

        self.assertEqual(delays, [1, 2, 4])

    def test_maximum_delay(self):

        self.assertEqual(
            calculate_retry_delay(20),
            30
        )

    def test_invalid_retry_number(self):

        with self.assertRaises(ValueError):

            calculate_retry_delay(0)

    @patch("messaging.retry.time.sleep")
    def test_temporary_failure_recovery(self, sleep):

        operation = Mock(
            side_effect=[
                psycopg.OperationalError("outage"),
                "SUCCESS"
            ]
        )

        result = execute_with_retry(operation)

        self.assertEqual(result, "SUCCESS")

        self.assertEqual(operation.call_count, 2)

        sleep.assert_called_once_with(1)

    @patch("messaging.retry.time.sleep")
    def test_retry_exhaustion(self, sleep):

        operation = Mock(
            side_effect=psycopg.OperationalError(
                "outage"
            )
        )

        with self.assertRaises(psycopg.OperationalError):

            execute_with_retry(operation)

        self.assertEqual(operation.call_count, 4)

        self.assertEqual(sleep.call_count, 3)

    @patch("messaging.retry.time.sleep")
    def test_permanent_failure(self, sleep):

        operation = Mock(
            side_effect=ValueError("invalid")
        )

        with self.assertRaises(ValueError):

            execute_with_retry(operation)

        operation.assert_called_once()

        sleep.assert_not_called()


class TestConsumerAcknowledgment(unittest.TestCase):

    def setUp(self):

        self.channel = Mock()

        self.method = SimpleNamespace(
            delivery_tag=1
        )

        self.batch_id = str(uuid4())

        self.message = {
            "schema_version": 1,
            "batch_id": self.batch_id,
            "filename": f"{self.batch_id}.json",
            "published_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "attempt": 0
        }

        self.body = json.dumps(
            self.message
        ).encode("utf-8")

    @patch("messaging.consumer.process_batch")
    @patch("messaging.consumer.resolve_batch_file")
    def test_success_acknowledged(
        self,
        resolve,
        process
    ):

        resolve.return_value = Path("batch.json")

        process.return_value = {
            "valid_records": 15,
            "rejected_records": 0
        }

        result = handle_message(
            self.channel,
            self.method,
            None,
            self.body
        )

        self.assertTrue(result)

        self.channel.basic_ack.assert_called_once_with(
            delivery_tag=1
        )

        self.channel.basic_nack.assert_not_called()

    def test_malformed_message_rejected(self):

        result = handle_message(
            self.channel,
            self.method,
            None,
            b"invalid-json"
        )

        self.assertFalse(result)

        self.channel.basic_nack.assert_called_once_with(
            delivery_tag=1,
            requeue=False
        )

        self.channel.basic_ack.assert_not_called()

    @patch("messaging.consumer.process_batch")
    @patch("messaging.consumer.resolve_batch_file")
    def test_processing_failure_rejected(
        self,
        resolve,
        process
    ):

        resolve.return_value = Path("batch.json")

        process.side_effect = ValueError(
            "Invalid batch"
        )

        result = handle_message(
            self.channel,
            self.method,
            None,
            self.body
        )

        self.assertFalse(result)

        self.channel.basic_nack.assert_called_once_with(
            delivery_tag=1,
            requeue=False
        )

        self.channel.basic_ack.assert_not_called()

    @patch("messaging.retry.time.sleep")
    @patch("messaging.consumer.process_batch")
    @patch("messaging.consumer.resolve_batch_file")
    def test_recovery_after_retry(
        self,
        resolve,
        process,
        sleep
    ):

        resolve.return_value = Path("batch.json")

        process.side_effect = [
            psycopg.OperationalError("outage"),
            {
                "valid_records": 15,
                "rejected_records": 0
            }
        ]

        result = handle_message(
            self.channel,
            self.method,
            None,
            self.body
        )

        self.assertTrue(result)

        self.assertEqual(process.call_count, 2)

        self.channel.basic_ack.assert_called_once_with(
            delivery_tag=1
        )

        self.channel.basic_nack.assert_not_called()

    @patch("messaging.retry.time.sleep")
    @patch("messaging.consumer.process_batch")
    @patch("messaging.consumer.resolve_batch_file")
    def test_retry_exhaustion_rejected(
        self,
        resolve,
        process,
        sleep
    ):

        resolve.return_value = Path("batch.json")

        process.side_effect = psycopg.OperationalError(
            "Database unavailable"
        )

        result = handle_message(
            self.channel,
            self.method,
            None,
            self.body
        )

        self.assertFalse(result)

        self.assertEqual(process.call_count, 4)

        self.channel.basic_nack.assert_called_once_with(
            delivery_tag=1,
            requeue=False
        )

        self.channel.basic_ack.assert_not_called()


if __name__ == "__main__":

    unittest.main()