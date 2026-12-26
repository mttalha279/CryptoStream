from messaging.connection import rabbitmq_connection


MAIN_EXCHANGE = "cryptostream.batches"
PROCESSING_QUEUE = "cryptostream.processing"
PROCESSING_ROUTING_KEY = "batch.process"

DEAD_LETTER_EXCHANGE = "cryptostream.dead"
DEAD_LETTER_QUEUE = "cryptostream.failed"
DEAD_LETTER_ROUTING_KEY = "batch.failed"


def declare_topology(channel):

    # Declare the main exchange
    channel.exchange_declare(
        exchange=MAIN_EXCHANGE,
        exchange_type="direct",
        durable=True
    )

    # Declare the dead-letter exchange
    channel.exchange_declare(
        exchange=DEAD_LETTER_EXCHANGE,
        exchange_type="direct",
        durable=True
    )

    # Declare the dead-letter queue
    channel.queue_declare(
        queue=DEAD_LETTER_QUEUE,
        durable=True
    )

    # Bind the dead-letter queue
    channel.queue_bind(
        queue=DEAD_LETTER_QUEUE,
        exchange=DEAD_LETTER_EXCHANGE,
        routing_key=DEAD_LETTER_ROUTING_KEY
    )

    # Declare the main processing queue
    channel.queue_declare(
        queue=PROCESSING_QUEUE,
        durable=True,
        arguments={
            "x-dead-letter-exchange": DEAD_LETTER_EXCHANGE,
            "x-dead-letter-routing-key": DEAD_LETTER_ROUTING_KEY
        }
    )

    # Bind the processing queue
    channel.queue_bind(
        queue=PROCESSING_QUEUE,
        exchange=MAIN_EXCHANGE,
        routing_key=PROCESSING_ROUTING_KEY
    )


def main():

    with rabbitmq_connection() as connection:

        channel = connection.channel()

        declare_topology(channel)

        print("=" * 60)
        print("CRYPTOSTREAM - RABBITMQ TOPOLOGY")
        print("=" * 60)
        print(f"Main exchange: {MAIN_EXCHANGE}")
        print(f"Processing queue: {PROCESSING_QUEUE}")
        print(f"Dead-letter exchange: {DEAD_LETTER_EXCHANGE}")
        print(f"Dead-letter queue: {DEAD_LETTER_QUEUE}")
        print("[SUCCESS] RabbitMQ topology declared")
        print("=" * 60)


if __name__ == "__main__":

    main()