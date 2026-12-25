
import json
import argparse

from config import RAW_DIR
from worker.transformer import transform_batch
from worker.comparator import compare_exchanges


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--type",
        choices=["api", "csv", "any"],
        default="api"
    )

    args = parser.parse_args()

    files = sorted(
        RAW_DIR.glob("*.json"),
        key=lambda file: file.stat().st_mtime,
        reverse=True
    )

    batch = None
    selected_file = None

    for path in files:

        with path.open(
            "r", encoding="utf-8"
        ) as file:

            candidate = json.load(file)

        if (
            args.type == "any"
            or candidate.get("batch_type") == args.type
        ):

            batch = candidate
            selected_file = path
            break

    if batch is None:

        raise SystemExit(
            f"No {args.type} raw JSON batches found"
        )

    valid, rejected = transform_batch(batch)

    print("=" * 65)
    print("CRYPTOSTREAM - TRANSFORMATION TEST")
    print("=" * 65)

    print(f"File: {selected_file.name}")
    print(f"Batch: {batch['batch_id']}")
    print(f"Batch type: {batch['batch_type']}")
    print(f"Input records: {len(batch['records'])}")
    print(f"Valid records: {len(valid)}")
    print(f"Rejected records: {len(rejected)}")

    print("\nNORMALIZED RECORDS")
    print("-" * 65)

    for record in valid:

        print(
            f"{record['source']:12} | "
            f"{record['symbol']:4} | "
            f"{record['price']:>15.6f} "
            f"{record['currency']} | "
            f"{record['alert']}"
        )

    print("\nREJECTED RECORDS")
    print("-" * 65)

    for record in rejected:
        print(record)

    if not rejected:
        print("None")

    print("\nMULTI-EXCHANGE COMPARISON")
    print("=" * 65)

    comparisons = compare_exchanges(valid)

    for item in comparisons:

        print(f"\nCoin: {item['symbol']}")
        print(f"Status: {item['status']}")

        age = item["oldest_quote_age_seconds"]

        if age is not None:
            print(f"Oldest observation: {age:.3f}s")

        if item["status"] != "SUCCESS":
            continue

        for source, price in item[
            "exchange_prices"
        ].items():

            print(f"{source}: {price:,.6f} USDT")

        print(
            f"Lowest exchange: "
            f"{item['lowest_exchange']}"
        )

        print(
            f"Lowest ask: "
            f"{item['lowest_price']:,.6f} USDT"
        )

        print(
            f"Highest exchange: "
            f"{item['highest_exchange']}"
        )

        print(
            f"Difference: "
            f"{item['price_difference']:,.6f} USDT"
        )

        print(
            f"Percentage: "
            f"{item['percentage_difference']:.4f}%"
        )

        print(
            f"Timestamp gap: "
            f"{item['timestamp_difference_seconds']:.3f}s"
        )

    print("\n" + "=" * 65)
    print("TEST COMPLETED")
    print("=" * 65)


if __name__ == "__main__":
    main()
