
from fastapi import FastAPI, HTTPException
import psycopg

from database.connection import database_transaction
from api.market_routes import router as market_router
from api.comparison_routes import router as comparison_router

app = FastAPI(

    title="CryptoStream API",
    description="Cryptocurrency market data and exchange comparison API.",
    version="1.0.0",
)


@app.get("/")
def root():

    return {
        "service": "CryptoStream API",
        "version": "1.0.0",
        "status": "running",
    }


@app.get("/health", tags=["Health"])
def health_check():

    return {
        "status": "healthy",
        "service": "api",
    }


@app.get("/health/db", tags=["Health"])
def database_health():

    try:

        with database_transaction() as connection:

            with connection.cursor() as cursor:

                cursor.execute("SELECT 1;")
                cursor.fetchone()

        return {
            "status": "healthy",
            "service": "postgresql"
        }

    except psycopg.Error:

        raise HTTPException(
            status_code=503,
            detail="Database unavailable"
        )


app.include_router(market_router)
app.include_router(comparison_router)