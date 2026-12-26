
from datetime import datetime

from fastapi import APIRouter, HTTPException
import psycopg

from api.market_routes import validate_symbol
from database.read_repository import get_latest_prices
from worker.comparator import compare_exchanges


router = APIRouter()


def prepare_comparison_records(records):

    prepared_records = []

    for record in records:

        prepared = dict(record)

        for field in ("source_timestamp", "fetched_at"):

            value = prepared.get(field)

            if isinstance(value, datetime):

                prepared[field] = value.isoformat()

        prepared_records.append(prepared)

    return prepared_records


@router.get("/comparisons", tags=["Exchange Comparison"])
def all_comparisons():

    try:

        records = get_latest_prices()

        prepared_records = prepare_comparison_records(
            records
        )

        results = compare_exchanges(prepared_records)

        return {
            "count": len(results),
            "data": results
        }

    except psycopg.Error:

        raise HTTPException(
            status_code=503,
            detail="Database unavailable"
        )


@router.get(
    "/comparisons/{symbol}",
    tags=["Exchange Comparison"]
)
def symbol_comparison(symbol: str):

    symbol = validate_symbol(symbol)

    try:

        records = get_latest_prices(symbol)

        prepared_records = prepare_comparison_records(
            records
        )

        results = compare_exchanges(prepared_records)

        result = next(
            item for item in results
            if item["symbol"] == symbol
        )

        return result

    except psycopg.Error:

        raise HTTPException(
            status_code=503,
            detail="Database unavailable"
        )
