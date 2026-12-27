import json
import socket
import argparse

from pathlib import Path
from threading import Event
from uuid import UUID
from datetime import datetime

from config import RAW_DIR

from messaging.connection import rabbitmq_connection
from messaging.retry import execute_with_retry

from messaging.topology import (
    declare_topology,
    PROCESSING_QUEUE
)

from worker.processor import (
    load_raw_batch,
    process_batch
)
from streaming.publisher import publish_batch_event

def validate_message(body):

    message = json.loads(body.decode("utf-8"))

    if not isinstance(message, dict):

        raise ValueError("Message must be a JSON object")

    required_fields = {
        "schema_version",
        "batch_id",
        "filename",
        "published_at",
        "attempt"
    }

    missing_fields = required_fields - message.keys()

    if missing_fields:

        raise ValueError(
            f"Missing message fields: {missing_fields}"
        )

    if (
        type(message["schema_version"]) is not int
        or message["schema_version"] != 1
    ):

        raise ValueError("Unsupported message schema")

    batch_id = str(UUID(str(message["batch_id"])))

    filename = message["filename"]

    if not isinstance(filename, str):

        raise ValueError("Invalid filename")

    if (
        "/" in filename
        or "\\" in filename
        or ":" in filename
        or Path(filename).name != filename
    ):

        raise ValueError("Unsafe batch filename")

    if Path(filename).suffix.lower() != ".json":

        raise ValueError("Batch file must be JSON")

    attempt = message["attempt"]

    if type(attempt) is not int or attempt < 0:

        raise ValueError("Invalid attempt count")

    published_at = datetime.fromisoformat(
        message["published_at"]
    )

    if published_at.tzinfo is None:

        raise ValueError("Missing timestamp timezone")

    message["batch_id"] = batch_id

    return message


def resolve_batch_file(message):

    raw_directory = RAW_DIR.resolve()

    file_path = (
        raw_directory / message["filename"]
    ).resolve()

    if file_path.parent != raw_directory:

        raise ValueError("Unsafe batch file path")

    if not file_path.is_file():

        raise FileNotFoundError(
            f"Raw batch not found: {file_path.name}"
        )

    batch = load_raw_batch(file_path)

    actual_batch_id = str(
        UUID(str(batch["batch_id"]))
    )

    if actual_batch_id != message["batch_id"]:

        raise ValueError("Message and file batch ID mismatch")

    return file_path


def handle_message(channel, method, properties, body):

    delivery_tag = method.delivery_tag

    try:

        message = validate_message(body)

        print(
            f"\n[RECEIVED] Batch: {message['batch_id']}",
            flush=True
        )

        print(
            f"Delivery tag: {delivery_tag}",
            flush=True
        )

        def process_operation():

            file_path = resolve_batch_file(message)

            return process_batch(
                file_path,
                dry_run=False
            )

        result = execute_with_retry(
            process_operation
        )

    except Exception as error:

        print(
            f"[FAILED] {type(error).__name__}: {error}",
            flush=True
        )

        channel.basic_nack(
            delivery_tag=delivery_tag,
            requeue=False
        )

        print(
            "[NACK] Message rejected without requeue",
            flush=True
        )

        return False

    channel.basic_ack(
        delivery_tag=delivery_tag
    )

    print(
        f"[ACK] Batch: {message['batch_id']}",
        flush=True
    )

    print(
        f"Valid records: {result['valid_records']}",
        flush=True
    )

    print(
        f"Rejected records: {result['rejected_records']}",
        flush=True
    )

    # Redis notifications are best-effort.
    # A Redis failure must not invalidate database processing.

    repository_result = result.get("repository_result") or {}

    if repository_result.get("status") == "SUCCESS":

        try:

            publish_batch_event(
                batch_id=message["batch_id"],
                valid_records=result["valid_records"],
                rejected_records=result["rejected_records"],
                inserted_records=repository_result["inserted_prices"]
            )

        except Exception as error:

            print(
                f"[REDIS WARNING] "
                f"{type(error).__name__}: {error}",
                flush=True
            )

            print(
                "[REDIS WARNING] Database processing "
                "remains successful",
                flush=True
            )

    elif repository_result.get("status") == "ALREADY_PROCESSED":

        print(
            "[REDIS SKIPPED] Batch already processed",
            flush=True
        )

    return True

def run_consumer(once=False):

    worker_name = socket.gethostname()

    stop_event = Event()

    outcome = {
        "success": None,
        "error": None
    }

    def on_message(channel, method, properties, body):

        try:

            outcome["success"] = handle_message(
                channel,
                method,
                properties,
                body
            )

        except Exception as error:

            outcome["error"] = error

            stop_event.set()

        finally:

            if once:

                stop_event.set()

    with rabbitmq_connection() as connection:

        channel = connection.channel()

        declare_topology(channel)

        channel.basic_qos(
            prefetch_count=1
        )

        print("=" * 65)
        print("CRYPTOSTREAM - RABBITMQ CONSUMER")
        print("=" * 65)
        print(f"Worker: {worker_name}")
        print(f"Queue: {PROCESSING_QUEUE}")
        print("Prefetch: 1")
        print("Acknowledgment: Manual")
        print(f"Single-message mode: {once}")
        print("[WAITING] Waiting for batch messages")
        print("=" * 65, flush=True)

        consumer_tag = channel.basic_consume(
            queue=PROCESSING_QUEUE,
            on_message_callback=on_message,
            auto_ack=False
        )

        try:

            while not stop_event.wait(timeout=1):

                if not connection.is_open:

                    raise ConnectionError(
                        "RabbitMQ connection closed"
                    )

                if not channel.is_open:

                    raise ConnectionError(
                        "RabbitMQ channel closed"
                    )

        except KeyboardInterrupt:

            print("\n[STOPPING] Consumer shutdown requested")

        finally:

            if channel.is_open:

                channel.basic_cancel(
                    consumer_tag=consumer_tag
                )

        if outcome["error"] is not None:

            raise outcome["error"]

        print("[STOPPED] Consumer closed", flush=True)

    return outcome["success"]


def main():

    parser = argparse.ArgumentParser(
        description="CryptoStream RabbitMQ consumer"
    )

    parser.add_argument(
        "--once",
        action="store_true",
        help="Process one message and exit"
    )

    args = parser.parse_args()

    success = run_consumer(
        once=args.once
    )

    if args.once and success is not True:

        raise SystemExit(1)


if __name__ == "__main__":

    main()