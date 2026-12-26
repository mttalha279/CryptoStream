from contextlib import contextmanager

import pika

from config import (
    RABBITMQ_HOST,
    RABBITMQ_PORT,
    RABBITMQ_USER,
    RABBITMQ_PASSWORD,
    RABBITMQ_VHOST,
    RABBITMQ_HEARTBEAT,
    RABBITMQ_SOCKET_TIMEOUT,
    RABBITMQ_STACK_TIMEOUT,
    RABBITMQ_BLOCKED_TIMEOUT,
)


def get_connection():

    if not RABBITMQ_PASSWORD:
        raise RuntimeError(
            "RABBITMQ_PASSWORD is not configured"
        )

    credentials = pika.PlainCredentials(
        RABBITMQ_USER,
        RABBITMQ_PASSWORD
    )

    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        virtual_host=RABBITMQ_VHOST,
        credentials=credentials,
        heartbeat=RABBITMQ_HEARTBEAT,
        socket_timeout=RABBITMQ_SOCKET_TIMEOUT,
        stack_timeout=RABBITMQ_STACK_TIMEOUT,
        blocked_connection_timeout=RABBITMQ_BLOCKED_TIMEOUT,
        connection_attempts=1
    )

    return pika.Connection(
        parameters,
        timeout=RABBITMQ_STACK_TIMEOUT + 5
    )


@contextmanager
def rabbitmq_connection():

    connection = get_connection()

    try:

        yield connection

    finally:

        if connection.is_open:

            connection.close()