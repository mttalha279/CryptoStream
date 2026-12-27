
import argparse
import json
import signal
import time

from threading import Event

from config import (
    RAW_DIR,
    INGESTION_INTERVAL,
    SCHEDULER_METRICS_ENABLED
)

from ingestor.collector import collect_all, utc_now
from ingestor.csv_collector import collect_inbox

from messaging.publisher import publish_batch

from monitoring.scheduler_metrics import (
    publish_scheduler_metrics
)


STATE_FILENAME = ".scheduler_state.json"


def get_state_path():

    return RAW_DIR / STATE_FILENAME


def discover_raw_batches():

    RAW_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    return {
        path.name
        for path in RAW_DIR.glob("*.json")
        if path.is_file()
        and not path.name.startswith(".")
    }


def save_state(state):

    RAW_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    state_path = get_state_path()

    temporary_path = state_path.with_suffix(
        ".tmp"
    )

    with temporary_path.open(
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            state,
            file,
            indent=2,
            sort_keys=True
        )

    temporary_path.replace(state_path)


def load_state():

    state_path = get_state_path()

    if not state_path.exists():

        # Existing raw batches belong to earlier
        # manual collection and processing operations.
        historical_batches = sorted(
            discover_raw_batches()
        )

        state = {
            "schema_version": 1,
            "historical": historical_batches,
            "published": [],
            "pending": []
        }

        save_state(state)

        print(
            "[STATE] Publication journal initialized"
        )

        print(
            f"[STATE] Historical batches: "
            f"{len(historical_batches)}"
        )

        return state

    with state_path.open(
        "r",
        encoding="utf-8"
    ) as file:

        state = json.load(file)

    if state.get("schema_version") != 1:

        raise ValueError(
            "Unsupported scheduler state version"
        )

    for key in (
        "historical",
        "published",
        "pending"
    ):

        if not isinstance(state.get(key), list):

            raise ValueError(
                f"Invalid scheduler state: {key}"
            )

        for filename in state[key]:

            if (
                not isinstance(filename, str)
                or "/" in filename
                or "\\" in filename
                or ":" in filename
                or not filename.endswith(".json")
                or filename.startswith(".")
            ):

                raise ValueError(
                    "Unsafe filename in scheduler state"
                )

    print(
        f"[STATE] Pending batches: "
        f"{len(state['pending'])}"
    )

    return state


def register_new_batches(state):

    known_batches = (
        set(state["historical"])
        | set(state["published"])
        | set(state["pending"])
    )

    new_batches = sorted(
        discover_raw_batches() - known_batches
    )

    if new_batches:

        state["pending"].extend(
            new_batches
        )

        save_state(state)

        print(
            f"[STATE] Registered "
            f"{len(new_batches)} pending batch(es)"
        )

    return new_batches


def publish_pending(state, stop_event=None):

    published_count = 0

    for filename in list(state["pending"]):

        if (
            stop_event is not None
            and stop_event.is_set()
        ):

            break

        file_path = RAW_DIR / filename

        try:

            publish_batch(file_path)

        except Exception as error:

            print(
                f"[PUBLICATION FAILED] "
                f"{filename}: "
                f"{type(error).__name__}: {error}",
                flush=True
            )

            print(
                "[RECOVERY] Batch retained for retry",
                flush=True
            )

            continue

        state["pending"].remove(filename)

        if filename not in state["published"]:

            state["published"].append(filename)

        save_state(state)

        published_count += 1

        print(
            f"[STATE] Publication recorded: "
            f"{filename}",
            flush=True
        )

    return published_count


def run_cycle(state, stop_event=None):

    print("\n" + "=" * 65)

    print(
        f"SCHEDULED CYCLE: {utc_now()}"
    )

    print("=" * 65)

    published_count = 0
    api_batches = 0
    csv_batches = 0
    errors = 0

    # Recover batches saved during an earlier
    # interrupted or unsuccessful cycle.
    register_new_batches(state)

    published_count += publish_pending(
        state,
        stop_event
    )

    if (
        stop_event is not None
        and stop_event.is_set()
    ):

        return {
            "api_batches": 0,
            "csv_batches": 0,
            "published_batches": published_count,
            "pending_batches": len(state["pending"]),
            "errors": 0
        }

    # API collection
    try:

        batch = collect_all()

        if batch is not None:

            api_batches = 1

    except Exception as error:

        errors += 1

        print(
            f"[API CYCLE FAILED] "
            f"{type(error).__name__}: {error}",
            flush=True
        )

    # Register files even if collection raised
    # an exception after saving a batch.
    register_new_batches(state)

    # CSV collection
    if (
        stop_event is None
        or not stop_event.is_set()
    ):

        try:

            batches = collect_inbox()

            csv_batches = len(batches)

        except Exception as error:

            errors += 1

            print(
                f"[CSV CYCLE FAILED] "
                f"{type(error).__name__}: {error}",
                flush=True
            )

    register_new_batches(state)

    # Publish all pending batch references.
    published_count += publish_pending(
        state,
        stop_event
    )

    result = {
        "api_batches": api_batches,
        "csv_batches": csv_batches,
        "published_batches": published_count,
        "pending_batches": len(state["pending"]),
        "errors": errors
    }

    print("\n" + "=" * 65)
    print("SCHEDULER CYCLE SUMMARY")
    print("=" * 65)

    print(f"API batches: {api_batches}")
    print(f"CSV batches: {csv_batches}")
    print(f"Published batches: {published_count}")

    print(
        f"Pending publications: "
        f"{result['pending_batches']}"
    )

    print(f"Cycle errors: {errors}")
    print("=" * 65, flush=True)

    return result


def start_scheduler(
    interval=INGESTION_INTERVAL,
    once=False,
    stop_event=None
):

    if interval <= 0:

        raise ValueError(
            "Ingestion interval must be positive"
        )

    if stop_event is None:

        stop_event = Event()

    state = load_state()

    print("=" * 65)
    print("CRYPTOSTREAM - AUTOMATIC SCHEDULER")
    print("=" * 65)

    print(f"Interval: {interval} seconds")
    print(f"Single-cycle mode: {once}")

    cycle_number = 0

    try:

        while not stop_event.is_set():

            cycle_number += 1

            print(
                f"\nStarting cycle #{cycle_number}",
                flush=True
            )

            started = time.monotonic()

            result = run_cycle(
                state,
                stop_event
            )

            elapsed = (
                time.monotonic() - started
            )

            print(
                f"Cycle #{cycle_number} completed"
            )

            print(
                f"Cycle duration: {elapsed:.2f}s"
            )

            if SCHEDULER_METRICS_ENABLED and not stop_event.is_set():

                publish_scheduler_metrics(
                    result,
                    elapsed
                )

            if once:

                return result

            wait_time = max(
                0,
                interval - elapsed
            )

            print(
                f"Next cycle in: "
                f"{wait_time:.2f}s",
                flush=True
            )

            stop_event.wait(wait_time)

    except KeyboardInterrupt:

        stop_event.set()

    finally:

        print(
            "[STOPPED] Scheduler stopped.",
            flush=True
        )


def main():

    parser = argparse.ArgumentParser(
        description=(
            "CryptoStream automated ingestion "
            "and publication scheduler"
        )
    )

    parser.add_argument(
        "--once",
        action="store_true",
        help="Execute one collection cycle and exit"
    )

    parser.add_argument(
        "--interval",
        type=int,
        default=INGESTION_INTERVAL,
        help="Collection interval in seconds"
    )

    args = parser.parse_args()

    if args.interval <= 0:

        parser.error(
            "--interval must be greater than zero"
        )

    stop_event = Event()

    def request_shutdown(signum, frame):

        print(
            "\n[STOPPING] Shutdown requested",
            flush=True
        )

        stop_event.set()

    signal.signal(
        signal.SIGINT,
        request_shutdown
    )

    signal.signal(
        signal.SIGTERM,
        request_shutdown
    )

    result = start_scheduler(
        interval=args.interval,
        once=args.once,
        stop_event=stop_event
    )

    if args.once:

        if (
            result is None
            or result["errors"] > 0
            or result["pending_batches"] > 0
            or stop_event.is_set()
        ):

            raise SystemExit(1)


if __name__ == "__main__":

    main()
