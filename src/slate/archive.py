"""Raw event archive: turn batches of Kafka messages into S3 objects, and read them back.

Everything here is pure (no Kafka, no S3), so it can be tested without Docker.
scripts/archive.py does the consuming and uploading; scripts/verify_archive.py checks counts.

Layout (newline-delimited JSON, one object per game per partition per batch):
    raw/league=nba/game_id=401909317/p01-000000000000-000000000461.jsonl
    raw/_invalid/p01-000000000007-000000000007.jsonl   # messages that couldn't be parsed

Each line is {"kafka": {topic, partition, offset, timestamp_ms}, "event": {...}}.

Delivery is at-least-once: the archiver commits Kafka offsets only after the upload
succeeds, so a crash between the two re-archives that batch. Object names come from offsets,
but batch boundaries can differ after a restart, so a re-archived batch may land under a
different name. Readers therefore dedupe by (partition, offset), which identifies a message
uniquely within the topic.
"""

import json
from collections import defaultdict
from dataclasses import dataclass
from typing import Any

PREFIX = "raw"
INVALID_PREFIX = f"{PREFIX}/_invalid"


@dataclass(frozen=True)
class RawMessage:
    topic: str
    partition: int
    offset: int
    timestamp_ms: int | None
    value: bytes | None


def game_prefix(league: str, game_id: str) -> str:
    return f"{PREFIX}/league={league}/game_id={game_id}/"


def _object_name(prefix: str, partition: int, offsets: list[int]) -> str:
    return f"{prefix}p{partition:02d}-{min(offsets):012d}-{max(offsets):012d}.jsonl"


def _record(msg: RawMessage, event: Any) -> dict[str, Any]:
    return {
        "kafka": {
            "topic": msg.topic,
            "partition": msg.partition,
            "offset": msg.offset,
            "timestamp_ms": msg.timestamp_ms,
        },
        "event": event,
    }


def _parse(msg: RawMessage) -> dict[str, Any] | None:
    """The decoded event, or None if it isn't a usable slate event."""
    if msg.value is None:
        return None
    try:
        event = json.loads(msg.value)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(event, dict) or not event.get("league") or not event.get("game_id"):
        return None
    return event


def build_objects(messages: list[RawMessage]) -> dict[str, bytes]:
    """Group a batch into archive objects: {key: jsonl bytes}.

    Valid events are grouped by (league, game_id, partition). Anything unparseable goes to
    raw/_invalid/ with its bytes kept as text, so nothing is silently dropped.
    """
    groups: dict[tuple[str, int], list[tuple[int, dict[str, Any]]]] = defaultdict(list)
    for msg in messages:
        event = _parse(msg)
        if event is None:
            prefix = f"{INVALID_PREFIX}/"
            raw = None if msg.value is None else msg.value.decode("utf-8", errors="replace")
            record = _record(msg, None) | {"raw_value": raw}
        else:
            prefix = game_prefix(event["league"], str(event["game_id"]))
            record = _record(msg, event)
        groups[(prefix, msg.partition)].append((msg.offset, record))

    objects: dict[str, bytes] = {}
    for (prefix, partition), items in groups.items():
        items.sort(key=lambda item: item[0])
        key = _object_name(prefix, partition, [offset for offset, _ in items])
        body = "".join(json.dumps(record) + "\n" for _, record in items)
        objects[key] = body.encode()
    return objects


def commit_offsets(messages: list[RawMessage]) -> dict[tuple[str, int], int]:
    """Offsets to commit after a batch is archived: last offset + 1 per (topic, partition)."""
    result: dict[tuple[str, int], int] = {}
    for msg in messages:
        key = (msg.topic, msg.partition)
        result[key] = max(result.get(key, 0), msg.offset + 1)
    return result


def parse_jsonl(body: bytes) -> list[dict[str, Any]]:
    return [json.loads(line) for line in body.decode().splitlines() if line.strip()]


@dataclass(frozen=True)
class GameSummary:
    lines: int  # every line in every object, duplicates included
    messages: int  # distinct Kafka messages, by (partition, offset)
    plays: int  # distinct plays, by sequence_number
    snapshots: int  # distinct game_snapshot messages
    sequence_numbers: frozenset[int]


def summarize(records: list[dict[str, Any]]) -> GameSummary:
    """What the archive holds for one game, after deduping redelivered messages."""
    unique = {(r["kafka"]["partition"], r["kafka"]["offset"]): r for r in records}
    seqs = {
        r["event"]["sequence_number"] for r in unique.values() if r["event"]["event_type"] == "play"
    }
    snapshots = sum(1 for r in unique.values() if r["event"]["event_type"] == "game_snapshot")
    return GameSummary(
        lines=len(records),
        messages=len(unique),
        plays=len(seqs),
        snapshots=snapshots,
        sequence_numbers=frozenset(seqs),
    )
