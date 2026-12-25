
import json
import unittest
import tempfile
import uuid

from pathlib import Path
from datetime import datetime, timezone
from unittest.mock import patch

from worker.processor import (
    load_raw_batch,
    process_batch,
    process_all_batches
)


class TestBatchProcessor(unittest.TestCase):

    def setUp(self):

        self.temp_dir = tempfile.TemporaryDirectory()

        self.addCleanup(self.temp_dir.cleanup)

        self.directory = Path(self.temp_dir.name)

        self.timestamp = datetime.now(
            timezone.utc
        ).isoformat()

        self.batch = {
            "batch_id": str(uuid.uuid4()),
            "batch_type": "csv",
            "started_at": self.timestamp,
            "completed_at": self.timestamp,
            "total_records": 1,
            "successful_records": 1,
            "failed_records": 0,
            "records": [
                {
                    "source": "CSV",
                    "symbol": "BTC",
                    "status": "success",
                    "requested_at": self.timestamp,
                    "fetched_at": self.timestamp,
                    "payload": {
                        "symbol": "BTC",
                        "price": "50000",
                        "currency": "USDT",
                        "volume_24h_quote": "1000000",
                        "change_24h_pct": "2.5",
                        "timestamp": self.timestamp
                    }
                }
            ]
        }

        self.file_path = (
            self.directory / "test_batch.json"
        )

    def write_batch(self):

        self.file_path.write_text(
            json.dumps(self.batch),
            encoding="utf-8"
        )

    # TEST 1: VALID BATCH
    def test_valid_batch(self):

        self.write_batch()

        result = load_raw_batch(self.file_path)

        self.assertEqual(
            result["batch_id"],
            self.batch["batch_id"]
        )

    # TEST 2: MISSING REQUIRED FIELD
    def test_missing_batch_field(self):

        del self.batch["batch_id"]

        self.write_batch()

        with self.assertRaises(ValueError):
            load_raw_batch(self.file_path)

    # TEST 3: UNSUPPORTED BATCH TYPE
    def test_invalid_batch_type(self):

        self.batch["batch_type"] = "unknown"

        self.write_batch()

        with self.assertRaises(ValueError):
            load_raw_batch(self.file_path)

    # TEST 4: INVALID RECORD COUNT
    def test_record_count_mismatch(self):

        self.batch["total_records"] = 10

        self.write_batch()

        with self.assertRaises(ValueError):
            load_raw_batch(self.file_path)

    # TEST 5: INVALID INGESTION COUNTS
    def test_ingestion_count_mismatch(self):

        self.batch["successful_records"] = 0

        self.write_batch()

        with self.assertRaises(ValueError):
            load_raw_batch(self.file_path)

    # TEST 6: CORRUPTED JSON
    def test_corrupted_json(self):

        self.file_path.write_text(
            "{invalid json",
            encoding="utf-8"
        )

        with self.assertRaises(json.JSONDecodeError):
            load_raw_batch(self.file_path)

    # TEST 7: DRY RUN MUST NOT ACCESS DATABASE
    @patch("worker.processor.store_processed_batch")
    def test_dry_run(self, mock_store):

        self.write_batch()

        result = process_batch(
            self.file_path,
            dry_run=True
        )

        self.assertEqual(result["valid_records"], 1)

        self.assertEqual(result["rejected_records"], 0)

        self.assertTrue(result["dry_run"])

        mock_store.assert_not_called()

    # TEST 8: INVALID RECORD IS REJECTED
    @patch("worker.processor.store_processed_batch")
    def test_invalid_record(self, mock_store):

        self.batch["records"][0]["payload"]["price"] = "-100"

        self.write_batch()

        result = process_batch(
            self.file_path,
            dry_run=True
        )

        self.assertEqual(result["valid_records"], 0)

        self.assertEqual(result["rejected_records"], 1)

        mock_store.assert_not_called()

    # TEST 9: REPOSITORY HANDOFF
    @patch("worker.processor.store_processed_batch")
    def test_repository_called(self, mock_store):

        self.write_batch()

        mock_store.return_value = {
            "status": "done"
        }

        result = process_batch(
            self.file_path,
            dry_run=False
        )

        mock_store.assert_called_once()

        args = mock_store.call_args.args

        self.assertEqual(
            args[0]["batch_id"],
            self.batch["batch_id"]
        )

        self.assertEqual(args[1], self.file_path)

        self.assertEqual(len(args[2]), 1)

        self.assertEqual(len(args[3]), 0)

        self.assertFalse(result["dry_run"])

    # TEST 10: DATABASE FAILURE PROPAGATION
    @patch("worker.processor.store_processed_batch")
    def test_repository_failure(self, mock_store):

        self.write_batch()

        mock_store.side_effect = RuntimeError(
            "Database unavailable"
        )

        with self.assertRaises(RuntimeError):

            process_batch(
                self.file_path,
                dry_run=False
            )

    # TEST 11: EMPTY STAGING DIRECTORY
    def test_empty_directory(self):

        with patch(
            "worker.processor.RAW_DIR",
            self.directory
        ):

            result = process_all_batches(
                dry_run=True
            )

        self.assertTrue(result)

    # TEST 12: BATCH FAILURE ISOLATION
    def test_batch_failure_isolation(self):

        self.write_batch()

        invalid_file = (
            self.directory / "invalid.json"
        )

        invalid_file.write_text(
            "{invalid json",
            encoding="utf-8"
        )

        with patch(
            "worker.processor.RAW_DIR",
            self.directory
        ):

            with patch(
                "worker.processor.process_batch",
                wraps=process_batch
            ) as mock_process:

                result = process_all_batches(
                    dry_run=True
                )

                self.assertEqual(
                    mock_process.call_count,
                    2
                )

        self.assertFalse(result)


if __name__ == "__main__":
    unittest.main()
