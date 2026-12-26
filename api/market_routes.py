
from fastapi import APIRouter, HTTPException, Query
import psycopg

from database.read_repository import (
    get_latest_prices,
    get_price_history,
    get_latest_batches,
)


router = APIRouter()

SUPPORTED_SYMBOLS = {"BTC", "ETH", "SOL", "BNB", "XRP"}


def validate_symbol(symbol):

    symbol = symbol.strip().upper()

    if symbol not in SUPPORTED_SYMBOLS:

        raise HTTPException(
            status_code=400,
            detail=f"Unsupported cryptocurrency: {symbol}"
        )

    return symbol


@router.get("/prices/latest", tags=["Market Data"])
def latest_prices():

    try:

        records = get_latest_prices()

        return {
            "count": len(records),
            "data": records
        }

    except psycopg.Error:

        raise HTTPException(
            status_code=503,
            detail="Database unavailable"
        )


@router.get("/prices/latest/{symbol}", tags=["Market Data"])
def latest_symbol_prices(symbol: str):

    symbol = validate_symbol(symbol)

    try:

        records = get_latest_prices(symbol)

        return {
            "symbol": symbol,
            "count": len(records),
            "data": records
        }

    except psycopg.Error:

        raise HTTPException(
            status_code=503,
            detail="Database unavailable"
        )


@router.get("/prices/history/{symbol}", tags=["Market Data"])
def price_history(
    symbol: str,
    limit: int = Query(default=100, ge=1, le=1000)
):

    symbol = validate_symbol(symbol)

    try:

        records = get_price_history(symbol, limit)

        return {
            "symbol": symbol,
            "limit": limit,
            "count": len(records),
            "data": records
        }

    except psycopg.Error:

        raise HTTPException(
            status_code=503,
            detail="Database unavailable"
        )


@router.get("/batches", tags=["Batches"])
def recent_batches(
    limit: int = Query(default=10, ge=1, le=100)
):

    try:

        records = get_latest_batches(limit)

        return {
            "limit": limit,
            "count": len(records),
            "data": records
        }

    except psycopg.Error:

        raise HTTPException(
            status_code=503,
            detail="Database unavailable"
        )
