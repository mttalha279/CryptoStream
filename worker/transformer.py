
from decimal import Decimal
from datetime import datetime, timezone

from config import COINS, PKR_RATE


def validate_number(value, positive=False):
    number = Decimal(str(value))

    if not number.is_finite():
        raise ValueError("Non-finite number")

    if positive and number <= 0:
        raise ValueError("Price must be positive")

    return number


def normalize_record(record, batch_id):

    if record["status"] != "success":
        raise ValueError("Source request failed")

    source = record["source"]
    symbol = record["symbol"]
    payload = record["payload"]

    if symbol not in COINS:
        raise ValueError("Unsupported cryptocurrency")

    ask_price = None
    bid_price = None
    market_cap = None

    # SOURCE 1: BINANCE
    if source == "Binance":

        if payload["symbol"] != symbol + "USDT":
            raise ValueError("Trading pair mismatch")

        price = payload["lastPrice"]
        ask_price = payload["askPrice"]
        bid_price = payload["bidPrice"]
        volume = payload["quoteVolume"]
        change = payload["priceChangePercent"]
        currency = "USDT"
        source_type = "exchange"

        source_timestamp = datetime.fromtimestamp(
            payload["closeTime"] / 1000,
            tz=timezone.utc
        ).isoformat()

    # SOURCE 2: BYBIT
    elif source == "Bybit":

        data = payload["result"]["list"][0]

        if data["symbol"] != symbol + "USDT":
            raise ValueError("Trading pair mismatch")

        price = data["lastPrice"]
        ask_price = data["ask1Price"]
        bid_price = data["bid1Price"]
        volume = data["turnover24h"]

        change = (
            validate_number(data["price24hPcnt"]) * 100
        )

        currency = "USDT"
        source_type = "exchange"

        source_timestamp = datetime.fromtimestamp(
            payload["time"] / 1000,
            tz=timezone.utc
        ).isoformat()

    # SOURCE 3: COINPAPRIKA
    elif source == "CoinPaprika":

        if payload["symbol"] != symbol:
            raise ValueError("Coin symbol mismatch")

        data = payload["quotes"]["USD"]

        price = data["price"]
        volume = data["volume_24h"]
        change = data["percent_change_24h"]
        market_cap = data["market_cap"]

        currency = "USD"
        source_type = "aggregator"

        source_timestamp = payload["last_updated"]

    # SOURCE 4: CSV HISTORICAL DATA
    elif source == "CSV":

        if payload["symbol"].strip().upper() != symbol:
            raise ValueError("Coin symbol mismatch")

        price = payload["price"]
        volume = payload["volume_24h_quote"]
        change = payload["change_24h_pct"]

        currency = payload["currency"].strip().upper()

        if currency not in ("USD", "USDT"):
            raise ValueError("Unsupported currency")

        source_type = "historical"

        timestamp = datetime.fromisoformat(
            payload["timestamp"].replace("Z", "+00:00")
        )

        if timestamp.tzinfo is None:
            raise ValueError(
                "Timestamp must include timezone"
            )

        source_timestamp = timestamp.astimezone(
            timezone.utc
        ).isoformat()

    else:
        raise ValueError("Unknown data source")

    # COMMON DATA VALIDATION
    price = validate_number(price, positive=True)
    volume = validate_number(volume)
    change = validate_number(change)

    if volume < 0:
        raise ValueError("Negative trading volume")

    if ask_price is not None:
        ask_price = validate_number(
            ask_price, positive=True
        )

    if bid_price is not None:
        bid_price = validate_number(
            bid_price, positive=True
        )

    if ask_price is not None and bid_price is not None:
        if ask_price < bid_price:
            raise ValueError("Invalid bid-ask relationship")

    if market_cap is not None:
        market_cap = validate_number(market_cap)

        if market_cap < 0:
            raise ValueError("Negative market cap")

    # ESTIMATED PKR CONVERSION
    price_pkr = price * Decimal(str(PKR_RATE))

    # CLASSIFY ABSOLUTE 24-HOUR PRICE MOVEMENT
    movement = abs(change)

    if movement >= 5:
        alert = "SPIKE_ALERT"

    elif movement >= 2:
        alert = "MODERATE"

    else:
        alert = "NORMAL"

    # STANDARDIZED OUTPUT RECORD
    return {
        "batch_id": batch_id,
        "source": source,
        "source_type": source_type,
        "symbol": symbol,
        "currency": currency,
        "price": price,
        "ask_price": ask_price,
        "bid_price": bid_price,
        "price_pkr_estimate": price_pkr,
        "volume_24h_quote": volume,
        "change_24h_pct": change,
        "market_cap": market_cap,
        "alert": alert,
        "source_timestamp": source_timestamp,
        "fetched_at": record["fetched_at"]
    }


def transform_batch(batch):

    valid_records = []
    rejected_records = []
    seen = set()

    for record_index, record in enumerate(batch["records"]):

        try:
            normalized = normalize_record(
                record,
                batch["batch_id"]
            )

            # Historical CSV rows may represent multiple observations
            # of the same asset. Match the database's CSV uniqueness key.
            if normalized["source"] == "CSV":
                key = (
                    normalized["source"],
                    normalized["symbol"],
                    normalized["currency"],
                    normalized["source_timestamp"]
                )
            else:
                # One observation per API source and symbol per batch.
                key = (
                    normalized["source"],
                    normalized["symbol"]
                )

            if key in seen:
                raise ValueError("Duplicate record")

            seen.add(key)
            valid_records.append(normalized)

        except Exception as error:

            rejected_records.append({
                "record_index": record_index,
                "source": record.get("source"),
                "symbol": record.get("symbol"),
                "reason": str(error)
            })

    return valid_records, rejected_records
