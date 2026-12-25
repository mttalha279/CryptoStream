
from decimal import Decimal, InvalidOperation
from datetime import datetime, timezone

from config import (
    COINS,
    MAX_QUOTE_AGE,
    MAX_TIME_DIFFERENCE,
    MAX_FUTURE_SKEW
)


SUPPORTED_EXCHANGES = {
    "Binance",
    "Bybit"
}


def parse_timestamp(value):

    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:
        raise ValueError("Timestamp must include timezone")

    return timestamp.astimezone(timezone.utc)


def compare_exchanges(records, now=None):

    if now is None:
        now = datetime.now(timezone.utc)

    comparisons = []

    for coin in COINS:

        result = {
            "symbol": coin,
            "status": "INSUFFICIENT_DATA",
            "currency": "USDT",
            "exchange_prices": {},
            "lowest_exchange": None,
            "highest_exchange": None,
            "lowest_price": None,
            "highest_price": None,
            "price_difference": None,
            "percentage_difference": None,
            "timestamp_difference_seconds": None,
            "oldest_quote_age_seconds": None
        }

        candidates = {}

        for record in records:

            if record.get("symbol") != coin:
                continue

            if record.get("source_type") != "exchange":
                continue

            source = record.get("source")

            if source not in SUPPORTED_EXCHANGES:
                continue

            if record.get("currency") != "USDT":
                continue

            if record.get("ask_price") is None:
                continue

            try:

                ask_price = Decimal(
                    str(record["ask_price"])
                )

                if not ask_price.is_finite():
                    continue

                if ask_price <= 0:
                    continue

                timestamp = parse_timestamp(
                    record["source_timestamp"]
                )

                fetched_at = parse_timestamp(
                    record["fetched_at"]
                )

            except (
                ValueError,
                TypeError,
                AttributeError,
                KeyError,
                InvalidOperation
            ):
                continue

            # Keep only the newest observation
            # from each exchange.
            if source in candidates:

                previous = candidates[source]

                if (
                    timestamp,
                    fetched_at
                ) <= (
                    previous["timestamp"],
                    previous["fetched_at"]
                ):
                    continue

            candidates[source] = {
                "price": ask_price,
                "timestamp": timestamp,
                "fetched_at": fetched_at
            }

        # At least two distinct exchanges are required.
        if len(candidates) < 2:

            comparisons.append(result)
            continue

        timestamps = [
            item["timestamp"]
            for item in candidates.values()
        ]

        ages = [
            (now - timestamp).total_seconds()
            for timestamp in timestamps
        ]

        fetched_ages = [
            (
                now - item["fetched_at"]
            ).total_seconds()
            for item in candidates.values()
        ]

        oldest_age = max(ages + fetched_ages)

        result["oldest_quote_age_seconds"] = oldest_age

        # Reject timestamps too far in the future.
        if min(ages + fetched_ages) < -MAX_FUTURE_SKEW:

            result["status"] = "INVALID_TIMESTAMP"

            comparisons.append(result)
            continue

        # Reject outdated exchange observations.
        if oldest_age > MAX_QUOTE_AGE:

            result["status"] = "STALE_DATA"

            comparisons.append(result)
            continue

        timestamp_gap = (
            max(timestamps) - min(timestamps)
        ).total_seconds()

        result[
            "timestamp_difference_seconds"
        ] = timestamp_gap

        # Ensure observations are sufficiently close.
        if timestamp_gap > MAX_TIME_DIFFERENCE:

            result["status"] = "TIME_MISMATCH"

            comparisons.append(result)
            continue

        prices = {
            source: item["price"]
            for source, item in sorted(candidates.items())
        }

        lowest_price = min(prices.values())
        highest_price = max(prices.values())

        difference = highest_price - lowest_price

        percentage = (
            difference / lowest_price
        ) * Decimal("100")

        lowest_sources = [
            source
            for source, price in prices.items()
            if price == lowest_price
        ]

        highest_sources = [
            source
            for source, price in prices.items()
            if price == highest_price
        ]

        if len(lowest_sources) > 1:
            lowest_exchange = "TIE"
        else:
            lowest_exchange = lowest_sources[0]

        if len(highest_sources) > 1:
            highest_exchange = "TIE"
        else:
            highest_exchange = highest_sources[0]

        result.update({
            "status": "SUCCESS",
            "exchange_prices": prices,
            "lowest_exchange": lowest_exchange,
            "highest_exchange": highest_exchange,
            "lowest_price": lowest_price,
            "highest_price": highest_price,
            "price_difference": difference,
            "percentage_difference": percentage,
            "lowest_exchanges": lowest_sources,
            "highest_exchanges": highest_sources
        })

        comparisons.append(result)

    return comparisons
