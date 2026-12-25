
from database.connection import database_transaction


def register_batch(batch, raw_file_path):

    query = """
        INSERT INTO batches (
            batch_id,
            batch_type,
            raw_file_path,
            status,
            total_records,
            successful_records,
            failed_records,
            created_at,
            ingestion_completed_at
        )
        VALUES (
            %s, %s, %s, 'pending',
            %s, %s, %s, %s, %s
        )
        ON CONFLICT (batch_id)
        DO NOTHING;
    """

    values = (
        batch["batch_id"],
        batch["batch_type"],
        str(raw_file_path),
        batch["total_records"],
        batch["successful_records"],
        batch["failed_records"],
        batch["started_at"],
        batch["completed_at"]
    )

    with database_transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(query, values)

            return cursor.rowcount == 1


def get_batch_status(batch_id):

    query = """
        SELECT status
        FROM batches
        WHERE batch_id = %s;
    """

    with database_transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(query, (batch_id,))

            result = cursor.fetchone()

            if result is None:
                return None

            return result[0]


def insert_price(cursor, record):

    query = """
        INSERT INTO crypto_prices (
            batch_id,
            source,
            source_type,
            symbol,
            currency,
            price,
            ask_price,
            bid_price,
            price_pkr_estimate,
            volume_24h_quote,
            change_24h_pct,
            market_cap,
            alert,
            source_timestamp,
            fetched_at,
            recorded_at
        )
        VALUES (
            %s, %s, %s, %s,
            %s, %s, %s, %s,
            %s, %s, %s, %s,
            %s, %s, %s, %s
        )
        ON CONFLICT (
            symbol,
            source,
            currency,
            recorded_at
        )
        DO NOTHING;
    """

    # Use the original observation time for CSV.
    # Use the fetch time for live API observations.
    if record["source"] == "CSV":
        recorded_at = record["source_timestamp"]

    else:
        recorded_at = record["fetched_at"]

    values = (
        record["batch_id"],
        record["source"],
        record["source_type"],
        record["symbol"],
        record["currency"],
        record["price"],
        record["ask_price"],
        record["bid_price"],
        record["price_pkr_estimate"],
        record["volume_24h_quote"],
        record["change_24h_pct"],
        record["market_cap"],
        record["alert"],
        record["source_timestamp"],
        record["fetched_at"],
        recorded_at
    )

    cursor.execute(query, values)

    return cursor.rowcount == 1


def insert_rejected_record(
    cursor,
    batch_id,
    record
):

    query = """
        INSERT INTO rejected_records (
            batch_id,
            record_index,
            source,
            symbol,
            reason
        )
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (
            batch_id,
            record_index
        )
        DO NOTHING;
    """

    values = (
        batch_id,
        record["record_index"],
        record.get("source"),
        record.get("symbol"),
        record["reason"]
    )

    cursor.execute(query, values)

    return cursor.rowcount == 1


def store_processed_batch(
    batch,
    raw_file_path,
    valid_records,
    rejected_records
):

    batch_id = batch["batch_id"]

    if (
        len(valid_records) + len(rejected_records)
        != batch["total_records"]
    ):
        raise ValueError("Processed record count mismatch")

    for record in valid_records:

        if record["batch_id"] != batch_id:
            raise ValueError("Record batch ID mismatch")

    register_batch(batch, raw_file_path)

    inserted_prices = 0
    duplicate_prices = 0
    inserted_rejections = 0

    try:

        with database_transaction() as connection:

            with connection.cursor() as cursor:

                # Lock the batch to prevent two workers
                # from processing it simultaneously.
                cursor.execute(
                    """
                    SELECT status
                    FROM batches
                    WHERE batch_id = %s
                    FOR UPDATE;
                    """,
                    (batch_id,)
                )

                result = cursor.fetchone()

                if result is None:
                    raise ValueError("Batch not registered")

                if result[0] == "done":

                    return {
                        "batch_id": batch_id,
                        "status": "ALREADY_PROCESSED",
                        "inserted_prices": 0,
                        "duplicate_prices": 0,
                        "inserted_rejections": 0
                    }

                cursor.execute(
                    """
                    UPDATE batches
                    SET
                        status = 'processing',
                        attempt_count = attempt_count + 1,
                        processing_started_at = NOW(),
                        processing_completed_at = NULL,
                        error_message = NULL
                    WHERE batch_id = %s;
                    """,
                    (batch_id,)
                )

                for record in valid_records:

                    if insert_price(cursor, record):
                        inserted_prices += 1

                    else:
                        duplicate_prices += 1

                for record in rejected_records:

                    if insert_rejected_record(
                        cursor,
                        batch_id,
                        record
                    ):
                        inserted_rejections += 1

                cursor.execute(
                    """
                    UPDATE batches
                    SET
                        status = 'done',
                        valid_records = %s,
                        rejected_records = %s,
                        processing_completed_at = NOW(),
                        error_message = NULL
                    WHERE batch_id = %s;
                    """,
                    (
                        len(valid_records),
                        len(rejected_records),
                        batch_id
                    )
                )

    except Exception as error:

        try:
            mark_batch_failed(batch_id, str(error))

        except Exception as status_error:

            print(
                "[DATABASE] Could not record failure: "
                f"{status_error}"
            )

        raise

    return {
        "batch_id": batch_id,
        "status": "SUCCESS",
        "inserted_prices": inserted_prices,
        "duplicate_prices": duplicate_prices,
        "inserted_rejections": inserted_rejections
    }


def mark_batch_failed(batch_id, error_message):

    query = """
        UPDATE batches
        SET
            status = 'failed',
            attempt_count = attempt_count + 1,
            processing_completed_at = NOW(),
            error_message = %s
        WHERE batch_id = %s
        AND status != 'done';
    """

    with database_transaction() as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                query,
                (error_message, batch_id)
            )
