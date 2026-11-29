"""Replay saved games into Kafka (raw.events) as if they were live.

Usage:
    uv run python scripts/replay.py data/raw/401909317.json --speed 50
    uv run python scripts/replay.py data/raw/*.json --speed 0   # backfill, no waiting

Games are replayed one after another. Each game is one message per play (in game order)
followed by one game_snapshot message, all keyed by game_id. Exits non-zero if any
message fails to deliver.
"""

import argparse
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from confluent_kafka import Producer

from slate.config import KAFKA_BOOTSTRAP, RAW_EVENTS_TOPIC
from slate.replay import build_events, delays, game_id_of, load_game


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def replay_game(producer: Producer, path: Path, speed: float) -> tuple[int, int]:
    game = load_game(path)
    game_id = game_id_of(game)
    events = build_events(game, source="replay")
    waits = delays(events, speed)

    results = {"sent": 0, "failed": 0}

    def on_delivery(err, _msg) -> None:
        if err is None:
            results["sent"] += 1
        else:
            results["failed"] += 1
            print(f"  delivery failed: {err}", file=sys.stderr)

    # Schedule each send against the start time rather than sleeping after each send,
    # so time spent producing doesn't add up and make the replay drift slow.
    start = time.monotonic()
    due = 0.0
    for event, wait in zip(events, waits, strict=True):
        due += wait
        remaining = start + due - time.monotonic()
        if remaining > 0:
            time.sleep(remaining)
        event["emitted_at"] = now_iso()
        producer.produce(
            RAW_EVENTS_TOPIC,
            key=game_id.encode(),
            value=json.dumps(event).encode(),
            on_delivery=on_delivery,
        )
        producer.poll(0)  # serve delivery callbacks as we go

    producer.flush()
    elapsed = time.monotonic() - start
    print(
        f"{game_id}: {results['sent']} sent, {results['failed']} failed "
        f"(expected {len(events)}), {elapsed:.1f}s"
    )
    return results["sent"], results["failed"]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("files", nargs="+", type=Path, help="saved game JSON files")
    parser.add_argument(
        "--speed", type=float, default=50, help="replay speed multiplier; 0 = no waiting"
    )
    args = parser.parse_args()
    if args.speed < 0:
        parser.error("--speed must be >= 0")

    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            # Idempotent producer: retries can't create duplicates or reorder messages
            # within a partition. Also implies acks=all.
            "enable.idempotence": True,
            "client.id": "slate-replayer",
        }
    )

    total_failed = 0
    for path in args.files:
        _, failed = replay_game(producer, path, args.speed)
        total_failed += failed
    return 1 if total_failed else 0


if __name__ == "__main__":
    sys.exit(main())
