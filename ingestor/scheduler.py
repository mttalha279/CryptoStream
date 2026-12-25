
import time

from config import INGESTION_INTERVAL
from ingestor.collector import collect_all, utc_now
from ingestor.csv_collector import collect_inbox


def run_cycle():

    print("\n" + "=" * 65)
    print(f"SCHEDULED CYCLE: {utc_now()}")
    print("=" * 65)

    try:
        collect_all()

    except Exception as error:
        print(f"[API CYCLE FAILED] {error}")

    try:
        collect_inbox()

    except Exception as error:
        print(f"[CSV CYCLE FAILED] {error}")


def start_scheduler():

    print("CRYPTOSTREAM - AUTOMATIC SCHEDULER")
    print(f"Interval: {INGESTION_INTERVAL} seconds")

    cycle_number = 0

    try:

        while True:

            cycle_number += 1

            print(f"\nStarting cycle #{cycle_number}")

            started = time.monotonic()

            run_cycle()

            elapsed = time.monotonic() - started

            wait_time = max(
                0,
                INGESTION_INTERVAL - elapsed
            )

            print(f"Cycle #{cycle_number} completed")
            print(f"Cycle duration: {elapsed:.2f}s")
            print(f"Next cycle in: {wait_time:.2f}s")

            time.sleep(wait_time)

    except KeyboardInterrupt:

        print("\nScheduler stopped.")


if __name__ == "__main__":
    start_scheduler()
