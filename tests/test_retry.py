
import unittest

from unittest.mock import patch, MagicMock
from urllib.error import URLError, HTTPError

from ingestor.collector import fetch_json
from config import MAX_RETRIES


class TestAPIRetry(unittest.TestCase):

    @patch("ingestor.collector.time.sleep")
    @patch("ingestor.collector.urllib.request.urlopen")
    def test_recovers_after_failure(
        self, mock_urlopen, mock_sleep
    ):

        response = MagicMock()

        response.__enter__.return_value.read.return_value = (
            b'{"price": "49000"}'
        )

        mock_urlopen.side_effect = [
            URLError("Temporary network failure"),
            response
        ]

        result = fetch_json(
            "https://example.com/test"
        )

        self.assertEqual(
            result["price"], "49000"
        )

        self.assertEqual(
            mock_urlopen.call_count, 2
        )

        mock_sleep.assert_called_once_with(1)


    @patch("ingestor.collector.time.sleep")
    @patch("ingestor.collector.urllib.request.urlopen")
    def test_retry_limit(
        self, mock_urlopen, mock_sleep
    ):

        mock_urlopen.side_effect = URLError(
            "Network unavailable"
        )

        with self.assertRaises(URLError):

            fetch_json(
                "https://example.com/test"
            )

        self.assertEqual(
            mock_urlopen.call_count,
            MAX_RETRIES + 1
        )

        self.assertEqual(
            mock_sleep.call_count,
            MAX_RETRIES
        )

        delays = [
            call.args[0]
            for call in mock_sleep.call_args_list
        ]

        self.assertEqual(delays, [1, 2, 4])


    @patch("ingestor.collector.time.sleep")
    @patch("ingestor.collector.urllib.request.urlopen")
    def test_permanent_error_not_retried(
        self, mock_urlopen, mock_sleep
    ):

        mock_urlopen.side_effect = HTTPError(
            "https://example.com/test",
            404,
            "Not Found",
            {},
            None
        )

        with self.assertRaises(HTTPError):

            fetch_json(
                "https://example.com/test"
            )

        self.assertEqual(
            mock_urlopen.call_count, 1
        )

        mock_sleep.assert_not_called()


if __name__ == "__main__":
    unittest.main()
