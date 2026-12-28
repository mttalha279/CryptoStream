import time

import psycopg

from config import (
    MAX_RETRIES,
    RETRY_BASE_DELAY,
    MAX_RETRY_DELAY
)

from monitoring.worker_metrics import (
    RETRIES_TOTAL,
    safe_metric_update
)


def is_retryable_error(error):

    return isinstance(
        error,
        (
            FileNotFoundError,
            psycopg.OperationalError,
            psycopg.InterfaceError
        )
    )


def calculate_retry_delay(retry_number):

    if retry_number < 1:

        raise ValueError(
            "Retry number must be at least 1"
        )

    return min(
        RETRY_BASE_DELAY * (2 ** (retry_number - 1)),
        MAX_RETRY_DELAY
    )


def execute_with_retry(operation):

    for attempt in range(MAX_RETRIES + 1):

        try:

            return operation()

        except Exception as error:

            if not is_retryable_error(error):

                print(
                    f"[PERMANENT FAILURE] "
                    f"{type(error).__name__}: {error}",
                    flush=True
                )

                raise

            if attempt >= MAX_RETRIES:

                print(
                    "[RETRY EXHAUSTED] "
                    f"All {MAX_RETRIES} retries failed",
                    flush=True
                )

                raise

            retry_number = attempt + 1

            delay = calculate_retry_delay(
                retry_number
            )

            safe_metric_update(
                RETRIES_TOTAL.inc
            )

            print(
                f"[RETRY] "
                f"{type(error).__name__}: {error} | "
                f"Retry {retry_number}/{MAX_RETRIES} "
                f"in {delay}s",
                flush=True
            )

            time.sleep(delay)