"""Turn a saved ESPN game summary into raw.events messages and work out replay timing.

Everything here is pure (no Kafka, no clock), so it can be tested without Docker.
scripts/replay.py does the producing and sleeping.

Message shape (one per play, then one game_snapshot at the end):
    {
      "schema_version": 1,
      "event_type": "play" | "game_snapshot",
      "source": "replay" | "live",
      "sport": "basketball", "league": "nba",
      "game_id": "401909317",
      "sequence_number": 4,           # None for the snapshot
      "event_time": "2026-11-25T22:12:49Z",
      "payload": {...},               # raw ESPN data, unchanged
    }
The producer adds "emitted_at" when it sends each message.
"""

import json
from datetime import datetime
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 1
SPORT = "basketball"
LEAGUE = "nba"

Event = dict[str, Any]


def load_game(path: Path) -> dict[str, Any]:
    return json.loads(Path(path).read_text())


def game_id_of(game: dict[str, Any]) -> str:
    return str(game["header"]["id"])


def build_events(game: dict[str, Any], source: str = "replay") -> list[Event]:
    """Plays in array order (which is game order), followed by one game_snapshot.

    The array order is used rather than sequenceNumber: sequenceNumber follows the order
    ESPN *recorded* plays, so sorting by it would replay ESPN's late inserts as late.
    """
    game_id = game_id_of(game)
    plays = game.get("plays", [])

    def envelope(event_type: str, seq: int | None, event_time: str | None, payload) -> Event:
        return {
            "schema_version": SCHEMA_VERSION,
            "event_type": event_type,
            "source": source,
            "sport": SPORT,
            "league": LEAGUE,
            "game_id": game_id,
            "sequence_number": seq,
            "event_time": event_time,
            "payload": payload,
        }

    events = [
        envelope("play", int(play["sequenceNumber"]), play.get("wallclock"), play) for play in plays
    ]
    snapshot = {k: v for k, v in game.items() if k != "plays"}
    last_time = plays[-1].get("wallclock") if plays else None
    events.append(envelope("game_snapshot", None, last_time, snapshot))
    return events


def _parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def delays(events: list[Event], speed: float) -> list[float]:
    """Seconds to wait before sending each event, scaled by `speed` (50 = 50x faster).

    - speed 0 means "as fast as possible" (backfill): all zeros.
    - A gap where event_time goes backwards counts as 0. In ESPN data this happens with
      substitutions between free throws, which are stamped with the time of the foul.
    - Events without a time, and the snapshot, get 0.
    """
    if speed < 0:
        raise ValueError("speed must be >= 0")
    result: list[float] = []
    prev: datetime | None = None
    for event in events:
        t = _parse_time(event["event_time"]) if event["event_type"] == "play" else None
        if speed == 0 or t is None or prev is None:
            result.append(0.0)
        else:
            result.append(max(0.0, (t - prev).total_seconds()) / speed)
        if t is not None:
            # Keep the latest time seen, so a backwards stamp doesn't create a fake
            # long gap for the play after it.
            prev = t if prev is None else max(prev, t)
    return result
