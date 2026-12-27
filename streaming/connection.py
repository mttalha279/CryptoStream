"""Redis connection management for CryptoStream."""

from contextlib import contextmanager

import redis

from redis.backoff import NoBackoff
from redis.retry import Retry

from config import (
    REDIS_HOST,
    REDIS_PORT,
    REDIS_DB,
    REDIS_CONNECT_TIMEOUT,
    REDIS_SOCKET_TIMEOUT,
)


def get_redis_client():
    """Create a configured synchronous Redis client."""

    return redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        db=REDIS_DB,
        socket_connect_timeout=REDIS_CONNECT_TIMEOUT,
        socket_timeout=REDIS_SOCKET_TIMEOUT,
        decode_responses=True,
        retry=Retry(NoBackoff(), 0),
    )


@contextmanager
def redis_connection():
    """Provide a Redis client and close it after use."""

    client = get_redis_client()

    try:
        yield client

    finally:
        client.close()