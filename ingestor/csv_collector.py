
import csv
import uuid
import hashlib
import io

from config import INBOX_DIR, RAW_DIR
from ingestor.collector import utc_now, save_batch


REQUIRED_COLUMNS = {
    "symbol",
    "price",
    "currency",
    "volume_24h_quote",
    "change_24h_pct",
    "timestamp"
}


def collect_csv(file_path):

    started_at = utc_now()

    # Read once so the hash and parsed records
    # represent exactly the same file contents.
    content = file_path.read_bytes()

    content_hash = hashlib.sha256(
        content
    ).hexdigest()

    batch_id = str(
        uuid.uuid5(uuid.NAMESPACE_URL, content_hash)
    )

    existing_batch = RAW_DIR / f"{batch_id}.json"

    # Skip content already present in raw staging.
    if existing_batch.exists():

        print(
            f"[CSV SKIPPED] {file_path.name}: "
            "Already imported"
        )

        return None

    records = []

    with io.StringIO(
        content.decode("utf-8-sig"),
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        if not REQUIRED_COLUMNS.issubset(
            reader.fieldnames or []
        ):
            raise ValueError(
                "Missing required CSV columns"
            )

        for row in reader:

            records.append({
                "source": "CSV",
                "symbol": (
                    row.get("symbol") or ""
                ).strip().upper(),
                "status": "success",
                "requested_at": started_at,
                "fetched_at": utc_now(),
                "payload": row
            })

    if not records:
        raise ValueError("CSV file is empty")

    batch = {
        "batch_id": batch_id,
        "batch_type": "csv",
        "filename": file_path.name,
        "content_hash": content_hash,
        "started_at": started_at,
        "completed_at": utc_now(),
        "total_records": len(records),
        "successful_records": len(records),
        "failed_records": 0,
        "records": records
    }

    path = save_batch(batch)

    print(f"[CSV] Imported: {file_path.name}")
    print(f"[CSV] Records: {len(records)}")
    print(f"[CSV] Raw batch: {path}")

    return batch


def collect_inbox():

    INBOX_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    batches = []

    for file_path in sorted(
        INBOX_DIR.glob("*.csv")
    ):

        try:

            batch = collect_csv(file_path)

            if batch is not None:
                batches.append(batch)

        except Exception as error:

            print(
                f"[CSV FAILED] {file_path.name}: "
                f"{error}"
            )

    if not batches:
        print("[CSV] No new batches imported")

    return batches


if __name__ == "__main__":
    collect_inbox()
