import json
from datetime import datetime, timezone
from pathlib import Path
from threading import Event
from uuid import UUID

import pika

from config import RAW_DIR

from messaging.connection import rabbitmq_connection

from messaging.topology import (
    declare_topology,
    MAIN_EXCHANGE,
    PROCESSING_ROUTING_KEY,
)


PUBLISH_CONFIRM_TIMEOUT = 15


def build_batch_message(file_path):

    file_path = Path(file_path).resolve()

    if file_path.parent != RAW_DIR.resolve():

        raise ValueError(
            "Batch file must be inside the raw staging directory"
        )

    if file_path.suffix.lower() != ".json":

        raise ValueError("Batch file must be a JSON file")

    with file_path.open("r", encoding="utf-8") as file:

        batch = json.load(file)

    batch_id = str(UUID(str(batch["batch_id"])))

    return {
        "schema_version": 1,
        "batch_id": batch_id,
        "filename": file_path.name,
        "published_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "attempt": 0
    }


def publish_batch(file_path):

    message = build_batch_message(file_path)

    body = json.dumps(message).encode("utf-8")

    confirmation_event = Event()

    result = {
        "acknowledged": False,
        "returned": False,
        "return_reason": None,
        "delivery_tag": None
    }

    def on_confirm(method_frame):

        result["delivery_tag"] = (
            method_frame.method.delivery_tag
        )

        result["acknowledged"] = isinstance(
            method_frame.method,
            pika.spec.Basic.Ack
        )

        confirmation_event.set()

    def on_return(channel, method, properties, body):

        result["returned"] = True

        result["return_reason"] = (
            method.reply_text
        )

    with rabbitmq_connection() as connection:

        channel = connection.channel()

        declare_topology(channel)

        channel.add_on_return_callback(on_return)

        channel.confirm_delivery(on_confirm)

        channel.basic_publish(
            exchange=MAIN_EXCHANGE,
            routing_key=PROCESSING_ROUTING_KEY,
            body=body,
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=2,
                message_id=message["batch_id"],
                type="batch.process"
            ),
            mandatory=True
        )

        if not confirmation_event.wait(
            timeout=PUBLISH_CONFIRM_TIMEOUT
        ):

            raise TimeoutError(
                "RabbitMQ publisher confirmation timed out"
            )

        if result["returned"]:

            raise RuntimeError(
                "Message was unroutable: "
                f"{result['return_reason']}"
            )

        if not result["acknowledged"]:

            raise RuntimeError(
                "RabbitMQ rejected the published message"
            )

    print("[PUBLISHED] Batch message confirmed by RabbitMQ")
    print(f"Batch ID: {message['batch_id']}")
    print(f"Filename: {message['filename']}")
    print(f"Delivery tag: {result['delivery_tag']}")

    return message


def main():

    import argparse

    parser = argparse.ArgumentParser(
        description="Publish a CryptoStream batch to RabbitMQ"
    )

    parser.add_argument(
        "--file",
        required=True,
        help="Path to the raw JSON batch"
    )

    args = parser.parse_args()

    publish_batch(args.file)


if __name__ == "__main__":

    main()