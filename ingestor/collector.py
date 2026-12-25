
import json
import uuid
import time
import urllib.request
import urllib.error

from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

from config import (
    COINS,
    COINPAPRIKA_IDS,
    RAW_DIR,
    BINANCE_BASE_URL,
    BYBIT_BASE_URL,
    COINPAPRIKA_BASE_URL,
    REQUEST_TIMEOUT,
    MAX_RETRIES,
    RETRY_BASE_DELAY,
    MAX_RETRY_DELAY
)


RETRYABLE_HTTP_CODES = {
    408, 429, 500, 502, 503, 504
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def fetch_json(url):

    request = urllib.request.Request(
        url,
        headers={
            "User-Agent": "CryptoStream/1.0",
            "Accept": "application/json"
        }
    )

    for attempt in range(MAX_RETRIES + 1):

        retry_after = 0

        try:

            with urllib.request.urlopen(
                request,
                timeout=REQUEST_TIMEOUT
            ) as response:

                return json.loads(
                    response.read().decode("utf-8")
                )

        except urllib.error.HTTPError as error:

            # Release HTTP response resources before
            # propagating a non-retryable error.
            if error.code not in RETRYABLE_HTTP_CODES:
                error.close()
                raise

            # Release resources when retries are exhausted.
            if attempt == MAX_RETRIES:
                error.close()
                raise

            reason = f"HTTP {error.code}"

            header = error.headers.get("Retry-After")

            if header:
                try:
                    retry_after = max(0, int(header))

                except ValueError:
                    try:
                        from email.utils import parsedate_to_datetime

                        retry_time = parsedate_to_datetime(header)

                        retry_after = max(
                            0,
                            (
                                retry_time -
                                datetime.now(timezone.utc)
                            ).total_seconds()
                        )

                    except (ValueError, TypeError):
                        retry_after = 0

            # Release resources before retrying.
            error.close()

        except (
            urllib.error.URLError,
            TimeoutError,
            ConnectionError
        ) as error:

            if attempt == MAX_RETRIES:
                raise

            reason = str(error)

        delay = min(
            RETRY_BASE_DELAY * (2 ** attempt),
            MAX_RETRY_DELAY
        )

        # Respect the server's requested waiting time.
        delay = max(delay, retry_after)

        # Avoid retrying too early when a server requests
        # a delay beyond our retry budget.
        if delay > MAX_RETRY_DELAY:
            raise RuntimeError(
                f"Server requested retry after {delay}s"
            )

        print(
            f"[RETRY] {reason} | "
            f"Retry {attempt + 1}/{MAX_RETRIES} "
            f"in {delay}s"
        )

        time.sleep(delay)


def fetch_binance(coin):

    url = (
        f"{BINANCE_BASE_URL}/api/v3/ticker/24hr"
        f"?symbol={coin}USDT"
    )

    return fetch_json(url)


def fetch_bybit(coin):

    url = (
        f"{BYBIT_BASE_URL}/v5/market/tickers"
        f"?category=spot&symbol={coin}USDT"
    )

    data = fetch_json(url)

    if data.get("retCode") != 0:
        raise ValueError(data.get("retMsg"))

    if not data.get("result", {}).get("list"):
        raise ValueError("Empty Bybit response")

    return data


def fetch_coinpaprika(coin):

    coin_id = COINPAPRIKA_IDS[coin]

    url = (
        f"{COINPAPRIKA_BASE_URL}"
        f"/tickers/{coin_id}"
    )

    return fetch_json(url)


def collect_record(source, coin, fetch_function):

    started_at = utc_now()

    try:

        payload = fetch_function(coin)

        return {
            "source": source,
            "symbol": coin,
            "status": "success",
            "requested_at": started_at,
            "fetched_at": utc_now(),
            "payload": payload
        }

    except Exception as error:

        return {
            "source": source,
            "symbol": coin,
            "status": "failed",
            "requested_at": started_at,
            "fetched_at": utc_now(),
            "error": str(error),
            "payload": None
        }


def save_batch(batch):

    RAW_DIR.mkdir(parents=True, exist_ok=True)

    filename = f"{batch['batch_id']}.json"

    final_path = RAW_DIR / filename
    temporary_path = RAW_DIR / f"{filename}.tmp"

    with temporary_path.open(
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            batch,
            file,
            indent=2,
            ensure_ascii=False
        )

    temporary_path.replace(final_path)

    return final_path


def collect_all():

    batch_id = str(uuid.uuid4())
    started_at = utc_now()

    sources = {
        "Binance": fetch_binance,
        "Bybit": fetch_bybit,
        "CoinPaprika": fetch_coinpaprika
    }

    records = []

    print("=" * 65)
    print("CRYPTOSTREAM - DATA INGESTOR")
    print("=" * 65)

    print(f"Batch ID: {batch_id}")
    print(f"Started at: {started_at}")
    print()

    with ThreadPoolExecutor(max_workers=5) as executor:

        futures = []

        # Submit the same coin across different sources
        # close together to reduce timestamp differences.
        for coin in COINS:

            for source, fetch_function in sources.items():

                future = executor.submit(
                    collect_record,
                    source,
                    coin,
                    fetch_function
                )

                futures.append(future)

        for future in as_completed(futures):

            record = future.result()

            records.append(record)

            source = record["source"]
            coin = record["symbol"]
            status = record["status"]

            if status == "success":

                print(f"[SUCCESS] {source} - {coin}")

            else:

                print(
                    f"[FAILED] {source} - {coin}: "
                    f"{record['error']}"
                )

    success_count = sum(
        record["status"] == "success"
        for record in records
    )

    failed_count = len(records) - success_count

    batch = {
        "batch_id": batch_id,
        "batch_type": "api",
        "started_at": started_at,
        "completed_at": utc_now(),
        "total_records": len(records),
        "successful_records": success_count,
        "failed_records": failed_count,
        "records": records
    }

    path = save_batch(batch)

    print()
    print("=" * 65)
    print("INGESTION SUMMARY")
    print("=" * 65)

    print(f"Total records: {len(records)}")
    print(f"Successful records: {success_count}")
    print(f"Failed records: {failed_count}")
    print(f"Raw batch saved: {path}")
    print("=" * 65)

    return batch


if __name__ == "__main__":
    collect_all()
