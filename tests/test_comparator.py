
import unittest

from decimal import Decimal
from datetime import datetime, timezone, timedelta

from config import (
    COINS,
    MAX_QUOTE_AGE,
    MAX_TIME_DIFFERENCE,
    MAX_FUTURE_SKEW
)

from worker.comparator import compare_exchanges


class TestComparator(unittest.TestCase):

    def setUp(self):

        self.now = datetime(
            2026, 12, 25, 10, 0, 0,
            tzinfo=timezone.utc
        )


    def make_record(
        self,
        source,
        price,
        age=10,
        symbol="BTC",
        currency="USDT",
        source_type="exchange"
    ):

        timestamp = (
            self.now - timedelta(seconds=age)
        ).isoformat()

        return {
            "source": source,
            "source_type": source_type,
            "symbol": symbol,
            "currency": currency,
            "ask_price": Decimal(str(price)),
            "source_timestamp": timestamp,
            "fetched_at": self.now.isoformat()
        }


    def compare_btc(self, records):

        results = compare_exchanges(
            records,
            now=self.now
        )

        return next(
            item for item in results
            if item["symbol"] == "BTC"
        )


    def test_cheapest_exchange(self):

        records = [
            self.make_record("Binance", 100),
            self.make_record("Bybit", 99)
        ]

        result = self.compare_btc(records)

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(
            result["lowest_exchange"], "Bybit"
        )
        self.assertEqual(
            result["price_difference"], Decimal("1")
        )


    def test_equal_prices(self):

        records = [
            self.make_record("Binance", 100),
            self.make_record("Bybit", 100)
        ]

        result = self.compare_btc(records)

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(
            result["lowest_exchange"], "TIE"
        )
        self.assertEqual(
            result["price_difference"], Decimal("0")
        )


    def test_missing_exchange(self):

        records = [
            self.make_record("Binance", 100)
        ]

        result = self.compare_btc(records)

        self.assertEqual(
            result["status"], "INSUFFICIENT_DATA"
        )


    def test_stale_prices(self):

        records = [
            self.make_record(
                "Binance", 100,
                age=MAX_QUOTE_AGE + 1
            ),
            self.make_record(
                "Bybit", 99,
                age=MAX_QUOTE_AGE + 1
            )
        ]

        result = self.compare_btc(records)

        self.assertEqual(
            result["status"], "STALE_DATA"
        )


    def test_timestamp_mismatch(self):

        records = [
            self.make_record(
                "Binance", 100, age=0
            ),
            self.make_record(
                "Bybit", 99,
                age=MAX_TIME_DIFFERENCE + 1
            )
        ]

        result = self.compare_btc(records)

        self.assertEqual(
            result["status"], "TIME_MISMATCH"
        )


    def test_future_timestamp(self):

        records = [
            self.make_record("Binance", 100),
            self.make_record(
                "Bybit", 99,
                age=-(MAX_FUTURE_SKEW + 1)
            )
        ]

        result = self.compare_btc(records)

        self.assertEqual(
            result["status"], "INVALID_TIMESTAMP"
        )


    def test_aggregator_excluded(self):

        records = [
            self.make_record("Binance", 100),
            self.make_record(
                "CoinPaprika", 80,
                source_type="aggregator"
            )
        ]

        result = self.compare_btc(records)

        self.assertEqual(
            result["status"], "INSUFFICIENT_DATA"
        )


    def test_csv_excluded(self):

        records = [
            self.make_record("Binance", 100),
            self.make_record(
                "CSV", 70,
                source_type="historical"
            )
        ]

        result = self.compare_btc(records)

        self.assertEqual(
            result["status"], "INSUFFICIENT_DATA"
        )


    def test_currency_mismatch(self):

        records = [
            self.make_record("Binance", 100),
            self.make_record(
                "Bybit", 99, currency="USD"
            )
        ]

        result = self.compare_btc(records)

        self.assertEqual(
            result["status"], "INSUFFICIENT_DATA"
        )


    def test_duplicate_exchange(self):

        records = [
            self.make_record(
                "Binance", 100, age=10
            ),
            self.make_record(
                "Binance", 99, age=5
            )
        ]

        result = self.compare_btc(records)

        self.assertEqual(
            result["status"], "INSUFFICIENT_DATA"
        )


    def test_newest_exchange_record(self):

        records = [
            self.make_record(
                "Binance", 90, age=20
            ),
            self.make_record(
                "Binance", 100, age=5
            ),
            self.make_record(
                "Bybit", 99, age=5
            )
        ]

        result = self.compare_btc(records)

        self.assertEqual(
            result["lowest_exchange"], "Bybit"
        )


    def test_invalid_price(self):

        records = [
            self.make_record("Binance", 100),
            self.make_record("Bybit", -1)
        ]

        result = self.compare_btc(records)

        self.assertEqual(
            result["status"], "INSUFFICIENT_DATA"
        )


    def test_all_five_coins(self):

        records = []

        for coin in COINS:

            records.append(
                self.make_record(
                    "Binance", 100, symbol=coin
                )
            )

            records.append(
                self.make_record(
                    "Bybit", 99, symbol=coin
                )
            )

        results = compare_exchanges(
            records,
            now=self.now
        )

        self.assertEqual(len(results), 5)

        for result in results:

            self.assertEqual(
                result["status"], "SUCCESS"
            )

            self.assertEqual(
                result["lowest_exchange"], "Bybit"
            )


if __name__ == "__main__":
    unittest.main()
