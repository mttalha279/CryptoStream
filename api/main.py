from fastapi import FastAPI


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


@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "service": "api",
    }
from fastapi import HTTPException
from database.connection import database_transaction
import psycopg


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