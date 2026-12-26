
import unittest
from unittest.mock import patch, MagicMock
from datetime import datetime, timezone

import psycopg
from fastapi.testclient import TestClient

from api.main import app


class TestCryptoStreamAPI(unittest.TestCase):

    def setUp(self):
        self.client = TestClient(app)
        self.addCleanup(self.client.close)

        self.sample_prices = [
            {
                "symbol": "BTC",
                "source": "Binance",
                "currency": "USDT",
                "price": 50000.0
            },
            {
                "symbol": "BTC",
                "source": "Bybit",
                "currency": "USDT",
                "price": 49990.0
            }
        ]

    # ==========================================
    # APPLICATION AND DATABASE HEALTH
    # ==========================================

    def test_root(self):
        response = self.client.get("/")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json()["service"],
            "CryptoStream API"
        )
        self.assertEqual(
            response.json()["status"], "running"
        )

    def test_api_health(self):
        response = self.client.get("/health")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {"status": "healthy", "service": "api"}
        )

    @patch("api.main.database_transaction")
    def test_database_health(self, mock_transaction):
        connection = MagicMock()

        mock_transaction.return_value.__enter__.return_value = (
            connection
        )

        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = (1,)

        response = self.client.get("/health/db")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {
                "status": "healthy",
                "service": "postgresql"
            }
        )

        cursor.execute.assert_called_once_with("SELECT 1;")

    @patch("api.main.database_transaction")
    def test_database_unavailable(self, mock_transaction):
        mock_transaction.side_effect = psycopg.OperationalError(
            "Database offline"
        )

        response = self.client.get("/health/db")

        self.assertEqual(response.status_code, 503)
        self.assertEqual(
            response.json()["detail"],
            "Database unavailable"
        )

    # ==========================================
    # MARKET DATA ENDPOINTS
    # ==========================================

    @patch("api.market_routes.get_latest_prices")
    def test_latest_prices(self, mock_prices):
        mock_prices.return_value = self.sample_prices

        response = self.client.get("/prices/latest")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["count"], 2)
        self.assertEqual(
            response.json()["data"], self.sample_prices
        )

        mock_prices.assert_called_once_with()

    @patch("api.market_routes.get_latest_prices")
    def test_latest_symbol_prices(self, mock_prices):
        mock_prices.return_value = self.sample_prices

        response = self.client.get("/prices/latest/BTC")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["symbol"], "BTC")
        self.assertEqual(response.json()["count"], 2)

        mock_prices.assert_called_once_with("BTC")

    @patch("api.market_routes.get_latest_prices")
    def test_lowercase_symbol(self, mock_prices):
        mock_prices.return_value = self.sample_prices

        response = self.client.get("/prices/latest/btc")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["symbol"], "BTC")

        mock_prices.assert_called_once_with("BTC")

    @patch("api.market_routes.get_latest_prices")
    def test_unsupported_symbol(self, mock_prices):
        response = self.client.get("/prices/latest/DOGE")

        self.assertEqual(response.status_code, 400)
        self.assertEqual(
            response.json()["detail"],
            "Unsupported cryptocurrency: DOGE"
        )

        mock_prices.assert_not_called()

    @patch("api.market_routes.get_latest_prices")
    def test_empty_latest_prices(self, mock_prices):
        mock_prices.return_value = []

        response = self.client.get("/prices/latest")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {"count": 0, "data": []}
        )

    @patch("api.market_routes.get_price_history")
    def test_price_history(self, mock_history):
        mock_history.return_value = self.sample_prices

        response = self.client.get(
            "/prices/history/BTC?limit=5"
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["symbol"], "BTC")
        self.assertEqual(response.json()["limit"], 5)
        self.assertEqual(response.json()["count"], 2)

        mock_history.assert_called_once_with("BTC", 5)

    @patch("api.market_routes.get_price_history")
    def test_invalid_history_limit(self, mock_history):

        for limit in (0, -1, 1001, "abc"):
            with self.subTest(limit=limit):

                response = self.client.get(
                    f"/prices/history/BTC?limit={limit}"
                )

                self.assertEqual(response.status_code, 422)

        mock_history.assert_not_called()

    @patch("api.market_routes.get_latest_batches")
    def test_recent_batches(self, mock_batches):
        mock_batches.return_value = [
            {
                "batch_id": "test-batch",
                "status": "done",
                "total_records": 15
            }
        ]

        response = self.client.get("/batches?limit=3")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["limit"], 3)
        self.assertEqual(response.json()["count"], 1)

        mock_batches.assert_called_once_with(3)

    @patch("api.market_routes.get_latest_batches")
    def test_invalid_batch_limit(self, mock_batches):

        for limit in (0, 101):
            with self.subTest(limit=limit):

                response = self.client.get(
                    f"/batches?limit={limit}"
                )

                self.assertEqual(response.status_code, 422)

        mock_batches.assert_not_called()

    @patch("api.market_routes.get_latest_prices")
    def test_market_database_failure(self, mock_prices):
        mock_prices.side_effect = psycopg.OperationalError(
            "Database offline"
        )

        response = self.client.get("/prices/latest")

        self.assertEqual(response.status_code, 503)
        self.assertEqual(
            response.json()["detail"],
            "Database unavailable"
        )

    # ==========================================
    # EXCHANGE COMPARISON ENDPOINTS
    # ==========================================

    @patch("api.comparison_routes.compare_exchanges")
    @patch("api.comparison_routes.get_latest_prices")
    def test_all_comparisons(
        self, mock_prices, mock_comparator
    ):
        mock_prices.return_value = self.sample_prices

        mock_comparator.return_value = [
            {
                "symbol": "BTC",
                "status": "SUCCESS",
                "lowest_exchange": "Bybit",
                "price_difference": 10.0
            }
        ]

        response = self.client.get("/comparisons")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["count"], 1)
        self.assertEqual(
            response.json()["data"][0]["lowest_exchange"],
            "Bybit"
        )

        mock_comparator.assert_called_once_with(
            self.sample_prices
        )

    @patch("api.comparison_routes.compare_exchanges")
    @patch("api.comparison_routes.get_latest_prices")
    def test_symbol_comparison(
        self, mock_prices, mock_comparator
    ):
        mock_prices.return_value = self.sample_prices

        mock_comparator.return_value = [
            {
                "symbol": "BTC",
                "status": "SUCCESS",
                "lowest_exchange": "Bybit"
            }
        ]

        response = self.client.get("/comparisons/btc")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["symbol"], "BTC")
        self.assertEqual(
            response.json()["lowest_exchange"], "Bybit"
        )

        mock_prices.assert_called_once_with("BTC")

    @patch("api.comparison_routes.get_latest_prices")
    def test_unsupported_comparison_symbol(self, mock_prices):
        response = self.client.get("/comparisons/DOGE")

        self.assertEqual(response.status_code, 400)

        mock_prices.assert_not_called()

    @patch("api.comparison_routes.compare_exchanges")
    @patch("api.comparison_routes.get_latest_prices")
    def test_stale_comparison(
        self, mock_prices, mock_comparator
    ):
        mock_prices.return_value = self.sample_prices

        mock_comparator.return_value = [
            {
                "symbol": "BTC",
                "status": "STALE_DATA",
                "lowest_exchange": None
            }
        ]

        response = self.client.get("/comparisons/BTC")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json()["status"], "STALE_DATA"
        )
        self.assertIsNone(
            response.json()["lowest_exchange"]
        )

    @patch("api.comparison_routes.compare_exchanges")
    @patch("api.comparison_routes.get_latest_prices")
    def test_equal_exchange_prices(
        self, mock_prices, mock_comparator
    ):
        mock_prices.return_value = self.sample_prices

        mock_comparator.return_value = [
            {
                "symbol": "BTC",
                "status": "SUCCESS",
                "lowest_exchange": "TIE",
                "highest_exchange": "TIE",
                "price_difference": 0.0
            }
        ]

        response = self.client.get("/comparisons/BTC")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json()["lowest_exchange"], "TIE"
        )
        self.assertEqual(
            response.json()["price_difference"], 0.0
        )

    @patch("api.comparison_routes.get_latest_prices")
    def test_comparison_database_failure(self, mock_prices):
        mock_prices.side_effect = psycopg.OperationalError(
            "Database offline"
        )

        response = self.client.get("/comparisons")

        self.assertEqual(response.status_code, 503)
        self.assertEqual(
            response.json()["detail"],
            "Database unavailable"
        )

    @patch("api.comparison_routes.compare_exchanges")
    @patch("api.comparison_routes.get_latest_prices")
    def test_comparison_timestamp_conversion(
        self, mock_prices, mock_comparator
    ):
        timestamp = datetime(
            2026, 12, 26, 7, 0, 0,
            tzinfo=timezone.utc
        )

        mock_prices.return_value = [
            {
                "symbol": "BTC",
                "source_timestamp": timestamp,
                "fetched_at": timestamp
            }
        ]

        mock_comparator.return_value = []

        response = self.client.get("/comparisons")

        self.assertEqual(response.status_code, 200)

        mock_comparator.assert_called_once_with([
            {
                "symbol": "BTC",
                "source_timestamp": timestamp.isoformat(),
                "fetched_at": timestamp.isoformat()
            }
        ])


if __name__ == "__main__":
    unittest.main()
