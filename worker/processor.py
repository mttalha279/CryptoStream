
import json
import argparse

from pathlib import Path

from config import RAW_DIR
from worker.transformer import transform_batch
from database.repository import store_processed_batch


def load_raw_batch(file_path):

    with file_path.open(
        "r",
        encoding="utf-8"
    ) as file:

        batch = json.load(file)

    required_fields = {
        "batch_id",
        "batch_type",
        "started_at",
        "completed_at",
        "total_records",
        "successful_records",
        "failed_records",
        "records"
    }

    missing_fields = required_fields - batch.keys()

    if missing_fields:
        raise ValueError(
            f"Missing batch fields: {missing_fields}"
        )

    if batch["batch_type"] not in ("api", "csv"):
        raise ValueError("Unsupported batch type")

    if not isinstance(batch["records"], list):
        raise ValueError("Invalid records format")

    if batch["total_records"] != len(batch["records"]):
        raise ValueError("Batch record count mismatch")

    if (
        batch["successful_records"]
        + batch["failed_records"]
        != batch["total_records"]
    ):
        raise ValueError("Invalid ingestion counts")

    return batch


def process_batch(file_path, dry_run=False):

    file_path = Path(file_path)

    batch = load_raw_batch(file_path)

    print("=" * 65)
    print("CRYPTOSTREAM - BATCH PROCESSOR")
    print("=" * 65)

    print(f"File: {file_path.name}")
    print(f"Batch ID: {batch['batch_id']}")
    print(f"Batch type: {batch['batch_type']}")

    valid_records, rejected_records = transform_batch(
        batch
    )

    print(f"Input records: {len(batch['records'])}")
    print(f"Valid records: {len(valid_records)}")
    print(f"Rejected records: {len(rejected_records)}")

    if rejected_records:

        print("\nREJECTED RECORDS")

        for record in rejected_records:
            print(record)

    repository_result = None

    if dry_run:

        print("\n[DRY RUN] Database storage skipped")
        print("[SUCCESS] Batch transformation completed")

    else:

        repository_result = store_processed_batch(
            batch,
            file_path,
            valid_records,
            rejected_records
        )

        print(f"\nRepository result: {repository_result}")

    print("=" * 65)

    return {
        "batch_id": batch["batch_id"],
        "valid_records": len(valid_records),
        "rejected_records": len(rejected_records),
        "dry_run": dry_run,
        "repository_result": repository_result
    }


def process_all_batches(dry_run=False):

    files = sorted(RAW_DIR.glob("*.json"))

    if not files:

        print("[WORKER] No raw batches found")

        return True

    completed = 0
    failed = 0

    for file_path in files:

        try:

            process_batch(
                file_path,
                dry_run=dry_run
            )

            completed += 1

        except Exception as error:

            failed += 1

            print(
                f"[PROCESSING FAILED] "
                f"{file_path.name}: {error}"
            )

    print("\n" + "=" * 65)
    print("WORKER EXECUTION SUMMARY")
    print("=" * 65)

    print(f"Total batches: {len(files)}")
    print(f"Completed calls: {completed}")
    print(f"Failed calls: {failed}")
    print(f"Dry run: {dry_run}")

    print("=" * 65)

    return failed == 0


def main():

    parser = argparse.ArgumentParser(
        description="CryptoStream batch processor"
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Process without database storage"
    )

    parser.add_argument(
        "--file",
        type=Path,
        help="Process a specific raw JSON file"
    )

    args = parser.parse_args()

    if args.file:

        process_batch(
            args.file,
            dry_run=args.dry_run
        )

    else:

        success = process_all_batches(
            dry_run=args.dry_run
        )

        if not success:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
