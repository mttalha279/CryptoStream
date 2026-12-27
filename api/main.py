"""Main FastAPI application for CryptoStream."""

import asyncio

from contextlib import (
    asynccontextmanager,
    suppress,
)

from fastapi import (
    FastAPI,
    HTTPException,
    Request,
)

import psycopg

from database.connection import database_transaction

from api.market_routes import router as market_router
from api.comparison_routes import router as comparison_router
from api.websocket_routes import router as websocket_router

from api.websocket_manager import WebSocketManager
from streaming.subscriber import RedisSubscriber


@asynccontextmanager
async def lifespan(app: FastAPI):

    manager = WebSocketManager()

    subscriber = RedisSubscriber(manager)

    app.state.websocket_manager = manager
    app.state.redis_subscriber = subscriber

    subscriber_task = asyncio.create_task(
        subscriber.run()
    )

    print(
        "[API STARTUP] Real-time streaming initialized",
        flush=True,
    )

    try:

        yield

    finally:

        subscriber_task.cancel()

        with suppress(asyncio.CancelledError):

            await subscriber_task

        print(
            "[API SHUTDOWN] Real-time streaming stopped",
            flush=True,
        )


app = FastAPI(

    title="CryptoStream API",

    description=(
        "Cryptocurrency market data, exchange "
        "comparison and real-time streaming API."
    ),

    version="1.0.0",

    lifespan=lifespan,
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
            "service": "postgresql",
        }

    except psycopg.Error:

        raise HTTPException(
            status_code=503,
            detail="Database unavailable",
        )


@app.get("/health/streaming", tags=["Health"])
async def streaming_health(request: Request):

    subscriber = request.app.state.redis_subscriber

    manager = request.app.state.websocket_manager

    if not subscriber.connected:

        raise HTTPException(
            status_code=503,
            detail="Redis subscriber unavailable",
        )

    return {
        "status": "healthy",
        "service": "streaming",
        "redis_connected": subscriber.connected,
        "websocket_clients": manager.connection_count,
    }


app.include_router(market_router)
app.include_router(comparison_router)
app.include_router(websocket_router)