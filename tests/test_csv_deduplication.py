import unittest

from worker.transformer import transform_batch


class TestCsvDeduplication(unittest.TestCase):

    def csv_record(self, timestamp, currency="USD", price="90000"):

        return {
            "source": "CSV",
            "symbol": "BTC",
            "status": "success",
            "fetched_at": "2026-12-27T12:00:00+00:00",
            "payload": {
                "symbol": "BTC",
                "price": price,
                "currency": currency,
                "volume_24h_quote": "1000000",
                "change_24h_pct": "2.5",
                "timestamp": timestamp
            }
        }

    def transform(self, *records):

        return transform_batch({
            "batch_id": "test-batch",
            "records": list(records)
        })

    def test_distinct_timestamps(self):

        valid, rejected = self.transform(
            self.csv_record("2026-12-26T10:00:00Z"),
            self.csv_record(
                "2026-12-26T10:01:00Z",
                price="90100"
            )
        )

        self.assertEqual(len(valid), 2)
        self.assertEqual(rejected, [])

    def test_exact_duplicate(self):

        row = self.csv_record(
            "2026-12-26T10:00:00Z"
        )

        valid, rejected = self.transform(row, row)

        self.assertEqual(len(valid), 1)
        self.assertEqual(len(rejected), 1)
        self.assertEqual(
            rejected[0]["reason"],
            "Duplicate record"
        )

    def test_different_currencies(self):

        valid, rejected = self.transform(
            self.csv_record(
                "2026-12-26T10:00:00Z",
                "USD"
            ),
            self.csv_record(
                "2026-12-26T10:00:00Z",
                "USDT"
            )
        )

        self.assertEqual(len(valid), 2)
        self.assertEqual(rejected, [])

    def test_equivalent_timezone_offsets(self):

        valid, rejected = self.transform(
            self.csv_record("2026-12-26T10:00:00Z"),
            self.csv_record("2026-12-26T15:00:00+05:00")
        )

        self.assertEqual(len(valid), 1)
        self.assertEqual(len(rejected), 1)
        self.assertEqual(
            rejected[0]["reason"],
            "Duplicate record"
        )

    def test_invalid_record_does_not_block_valid_record(self):

        timestamp = "2026-12-26T10:00:00Z"

        valid, rejected = self.transform(
            self.csv_record(timestamp, price="-1"),
            self.csv_record(timestamp)
        )

        self.assertEqual(len(valid), 1)
        self.assertEqual(len(rejected), 1)
        self.assertEqual(
            rejected[0]["reason"],
            "Price must be positive"
        )

    def test_existing_api_duplicate_behavior(self):

        row = {
            "source": "Binance",
            "symbol": "BTC",
            "status": "success",
            "fetched_at": "2026-12-27T12:00:00+00:00",
            "payload": {
                "symbol": "BTCUSDT",
                "lastPrice": "90000",
                "askPrice": "90001",
                "bidPrice": "89999",
                "quoteVolume": "1000000",
                "priceChangePercent": "2.5",
                "closeTime": 1798372800000
            }
        }

        valid, rejected = self.transform(row, row)

        self.assertEqual(len(valid), 1)
        self.assertEqual(len(rejected), 1)
        self.assertEqual(
            rejected[0]["reason"],
            "Duplicate record"
        )


if __name__ == "__main__":
    unittest.main()
