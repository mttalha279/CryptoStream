
from psycopg.rows import dict_row

from database.connection import database_transaction


def get_latest_prices(symbol=None):

    query = """
        SELECT DISTINCT ON (symbol, source, currency)
            symbol,
            source,
            source_type,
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
        FROM crypto_prices
    """

    parameters = []

    if symbol is not None:
        query += " WHERE symbol = %s"
        parameters.append(symbol)

    query += """
        ORDER BY
            symbol,
            source,
            currency,
            recorded_at DESC,
            id DESC;
    """

    with database_transaction() as connection:

        with connection.cursor(row_factory=dict_row) as cursor:

            cursor.execute(query, parameters)

            return cursor.fetchall()


def get_price_history(symbol, limit=100):

    query = """
        SELECT
            symbol,
            source,
            currency,
            price,
            price_pkr_estimate,
            volume_24h_quote,
            change_24h_pct,
            alert,
            source_timestamp,
            recorded_at
        FROM crypto_prices
        WHERE symbol = %s
        ORDER BY recorded_at DESC, id DESC
        LIMIT %s;
    """

    with database_transaction() as connection:

        with connection.cursor(row_factory=dict_row) as cursor:

            cursor.execute(query, (symbol, limit))

            return cursor.fetchall()


def get_latest_batches(limit=10):

    query = """
        SELECT
            batch_id,
            batch_type,
            status,
            total_records,
            successful_records,
            failed_records,
            valid_records,
            rejected_records,
            attempt_count,
            created_at,
            ingestion_completed_at,
            processing_started_at,
            processing_completed_at
        FROM batches
        ORDER BY created_at DESC, batch_id DESC
        LIMIT %s;
    """

    with database_transaction() as connection:

        with connection.cursor(row_factory=dict_row) as cursor:

            cursor.execute(query, (limit,))

            return cursor.fetchall()
