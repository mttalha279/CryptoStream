
import json
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest.mock import patch

from ingestor import scheduler


class TestScheduler(unittest.TestCase):

    def setUp(self):

        self.temp_directory = TemporaryDirectory()

        self.addCleanup(
            self.temp_directory.cleanup
        )

        self.raw_directory = Path(
            self.temp_directory.name
        )

        self.raw_patch = patch.object(
            scheduler,
            "RAW_DIR",
            self.raw_directory
        )

        self.raw_patch.start()

        self.addCleanup(
            self.raw_patch.stop
        )

    def create_batch(self, filename):

        file_path = (
            self.raw_directory / filename
        )

        file_path.write_text(
            json.dumps({
                "test_batch": filename
            }),
            encoding="utf-8"
        )

        return file_path

    def test_initial_state(self):

        state = scheduler.load_state()

        self.assertEqual(
            state["schema_version"], 1
        )

        self.assertEqual(
            state["historical"], []
        )

        self.assertEqual(
            state["pending"], []
        )

        self.assertEqual(
            state["published"], []
        )

        self.assertTrue(
            scheduler.get_state_path().exists()
        )

    def test_historical_batches(self):

        self.create_batch("old_batch.json")

        state = scheduler.load_state()

        self.assertEqual(
            state["historical"],
            ["old_batch.json"]
        )

        self.assertEqual(
            state["pending"], []
        )

    def test_state_persistence(self):

        state = scheduler.load_state()

        state["pending"].append(
            "pending_batch.json"
        )

        scheduler.save_state(state)

        restored = scheduler.load_state()

        self.assertEqual(
            restored, state
        )

    def test_new_batch_registration(self):

        state = scheduler.load_state()

        self.create_batch("new_batch.json")

        registered = (
            scheduler.register_new_batches(state)
        )

        self.assertEqual(
            registered,
            ["new_batch.json"]
        )

        self.assertIn(
            "new_batch.json",
            state["pending"]
        )

    def test_duplicate_registration(self):

        state = scheduler.load_state()

        self.create_batch("new_batch.json")

        scheduler.register_new_batches(state)

        scheduler.register_new_batches(state)

        self.assertEqual(
            state["pending"],
            ["new_batch.json"]
        )

    def test_successful_publication(self):

        state = scheduler.load_state()

        path = self.create_batch(
            "new_batch.json"
        )

        scheduler.register_new_batches(state)

        with patch.object(
            scheduler,
            "publish_batch"
        ) as publisher:

            count = scheduler.publish_pending(
                state
            )

        publisher.assert_called_once_with(
            path
        )

        self.assertEqual(count, 1)

        self.assertEqual(
            state["pending"], []
        )

        self.assertEqual(
            state["published"],
            ["new_batch.json"]
        )

        self.assertEqual(
            scheduler.load_state(), state
        )

    def test_failed_publication(self):

        state = scheduler.load_state()

        self.create_batch("failed_batch.json")

        scheduler.register_new_batches(state)

        with patch.object(
            scheduler,
            "publish_batch",
            side_effect=ConnectionError(
                "RabbitMQ unavailable"
            )
        ):

            count = scheduler.publish_pending(
                state
            )

        self.assertEqual(count, 0)

        self.assertEqual(
            state["pending"],
            ["failed_batch.json"]
        )

        self.assertEqual(
            state["published"], []
        )

        restored = scheduler.load_state()

        self.assertEqual(
            restored["pending"],
            ["failed_batch.json"]
        )

    def test_publication_recovery(self):

        state = scheduler.load_state()

        self.create_batch(
            "recovery_batch.json"
        )

        scheduler.register_new_batches(state)

        with patch.object(
            scheduler,
            "publish_batch",
            side_effect=ConnectionError(
                "Temporary outage"
            )
        ):

            scheduler.publish_pending(state)

        restored = scheduler.load_state()

        with patch.object(
            scheduler,
            "publish_batch"
        ) as publisher:

            count = scheduler.publish_pending(
                restored
            )

        publisher.assert_called_once()

        self.assertEqual(count, 1)

        self.assertEqual(
            restored["pending"], []
        )

        self.assertIn(
            "recovery_batch.json",
            restored["published"]
        )

    def test_interrupted_collection_recovery(self):

        scheduler.load_state()

        # Simulate a batch saved before the
        # scheduler could update its journal.
        self.create_batch(
            "interrupted_batch.json"
        )

        restored = scheduler.load_state()

        scheduler.register_new_batches(
            restored
        )

        self.assertIn(
            "interrupted_batch.json",
            restored["pending"]
        )

    def test_historical_not_published(self):

        self.create_batch(
            "historical_batch.json"
        )

        state = scheduler.load_state()

        scheduler.register_new_batches(state)

        with patch.object(
            scheduler,
            "publish_batch"
        ) as publisher:

            count = scheduler.publish_pending(
                state
            )

        publisher.assert_not_called()

        self.assertEqual(count, 0)

    def test_published_not_registered_again(self):

        state = scheduler.load_state()

        self.create_batch(
            "published_batch.json"
        )

        scheduler.register_new_batches(state)

        with patch.object(
            scheduler,
            "publish_batch"
        ):

            scheduler.publish_pending(state)

        registered = (
            scheduler.register_new_batches(state)
        )

        self.assertEqual(registered, [])

        self.assertEqual(
            state["pending"], []
        )

    def test_temporary_files_ignored(self):

        self.create_batch("valid.json")

        self.create_batch("unfinished.json.tmp")

        self.create_batch(".hidden.json")

        discovered = (
            scheduler.discover_raw_batches()
        )

        self.assertEqual(
            discovered,
            {"valid.json"}
        )

    def test_invalid_state_version(self):

        scheduler.save_state({
            "schema_version": 99,
            "historical": [],
            "published": [],
            "pending": []
        })

        with self.assertRaises(ValueError):

            scheduler.load_state()

    def test_unsafe_state_filename(self):

        scheduler.save_state({
            "schema_version": 1,
            "historical": [],
            "published": [],
            "pending": ["../unsafe.json"]
        })

        with self.assertRaises(ValueError):

            scheduler.load_state()

    def test_shutdown_preserves_pending(self):

        state = scheduler.load_state()

        self.create_batch(
            "pending_batch.json"
        )

        scheduler.register_new_batches(state)

        stop_event = Event()

        stop_event.set()

        with patch.object(
            scheduler,
            "publish_batch"
        ) as publisher:

            count = scheduler.publish_pending(
                state,
                stop_event
            )

        publisher.assert_not_called()

        self.assertEqual(count, 0)

        self.assertEqual(
            state["pending"],
            ["pending_batch.json"]
        )

    def test_complete_api_csv_cycle(self):

        state = scheduler.load_state()

        def fake_api():

            self.create_batch("api_batch.json")

            return {
                "batch_id": "api_batch"
            }

        def fake_csv():

            self.create_batch("csv_batch.json")

            return [{
                "batch_id": "csv_batch"
            }]

        with (
            patch.object(
                scheduler,
                "collect_all",
                side_effect=fake_api
            ),
            patch.object(
                scheduler,
                "collect_inbox",
                side_effect=fake_csv
            ),
            patch.object(
                scheduler,
                "publish_batch"
            ) as publisher
        ):

            result = scheduler.run_cycle(state)

        self.assertEqual(
            result["api_batches"], 1
        )

        self.assertEqual(
            result["csv_batches"], 1
        )

        self.assertEqual(
            result["published_batches"], 2
        )

        self.assertEqual(
            result["pending_batches"], 0
        )

        self.assertEqual(
            result["errors"], 0
        )

        self.assertEqual(
            publisher.call_count, 2
        )

    def test_api_failure_csv_continues(self):

        state = scheduler.load_state()

        def fake_csv():

            self.create_batch("csv_batch.json")

            return [{
                "batch_id": "csv_batch"
            }]

        with (
            patch.object(
                scheduler,
                "collect_all",
                side_effect=ConnectionError(
                    "API unavailable"
                )
            ),
            patch.object(
                scheduler,
                "collect_inbox",
                side_effect=fake_csv
            ),
            patch.object(
                scheduler,
                "publish_batch"
            )
        ):

            result = scheduler.run_cycle(state)

        self.assertEqual(
            result["api_batches"], 0
        )

        self.assertEqual(
            result["csv_batches"], 1
        )

        self.assertEqual(
            result["published_batches"], 1
        )

        self.assertEqual(
            result["errors"], 1
        )

    def test_csv_failure_api_continues(self):

        state = scheduler.load_state()

        def fake_api():

            self.create_batch("api_batch.json")

            return {
                "batch_id": "api_batch"
            }

        with (
            patch.object(
                scheduler,
                "collect_all",
                side_effect=fake_api
            ),
            patch.object(
                scheduler,
                "collect_inbox",
                side_effect=ValueError(
                    "Invalid CSV"
                )
            ),
            patch.object(
                scheduler,
                "publish_batch"
            )
        ):

            result = scheduler.run_cycle(state)

        self.assertEqual(
            result["api_batches"], 1
        )

        self.assertEqual(
            result["csv_batches"], 0
        )

        self.assertEqual(
            result["published_batches"], 1
        )

        self.assertEqual(
            result["errors"], 1
        )

    def test_single_cycle_mode(self):

        expected_result = {
            "api_batches": 1,
            "csv_batches": 0,
            "published_batches": 1,
            "pending_batches": 0,
            "errors": 0
        }

        with patch.object(
            scheduler,
            "run_cycle",
            return_value=expected_result
        ) as run_cycle:

            result = scheduler.start_scheduler(
                interval=120,
                once=True
            )

        run_cycle.assert_called_once()

        self.assertEqual(
            result,
            expected_result
        )

    def test_invalid_interval(self):

        with self.assertRaises(ValueError):

            scheduler.start_scheduler(
                interval=0,
                once=True
            )

    def test_shutdown_before_collection(self):

        state = scheduler.load_state()

        stop_event = Event()

        stop_event.set()

        with (
            patch.object(
                scheduler,
                "collect_all"
            ) as api,
            patch.object(
                scheduler,
                "collect_inbox"
            ) as csv
        ):

            result = scheduler.run_cycle(
                state,
                stop_event
            )

        api.assert_not_called()

        csv.assert_not_called()

        self.assertEqual(
            result["api_batches"], 0
        )

        self.assertEqual(
            result["csv_batches"], 0
        )


if __name__ == "__main__":

    unittest.main()
