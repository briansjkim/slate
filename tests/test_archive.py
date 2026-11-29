import json

from slate.archive import (
    RawMessage,
    build_objects,
    commit_offsets,
    game_prefix,
    parse_jsonl,
    summarize,
)


def event(game_id: str, seq: int | None, event_type: str = "play") -> dict:
    return {
        "schema_version": 1,
        "event_type": event_type,
        "league": "nba",
        "game_id": game_id,
        "sequence_number": seq,
    }


def msg(partition: int, offset: int, value: dict | bytes | None) -> RawMessage:
    if isinstance(value, dict):
        value = json.dumps(value).encode()
    return RawMessage("raw.events", partition, offset, 1_700_000_000_000, value)


def test_one_object_per_game_per_partition_named_by_offsets():
    batch = [
        msg(1, 10, event("401", 4)),
        msg(1, 11, event("402", 2)),
        msg(1, 12, event("401", 7)),
        msg(3, 5, event("401", 9)),
    ]

    objects = build_objects(batch)

    assert sorted(objects) == [
        "raw/league=nba/game_id=401/p01-000000000010-000000000012.jsonl",
        "raw/league=nba/game_id=401/p03-000000000005-000000000005.jsonl",
        "raw/league=nba/game_id=402/p01-000000000011-000000000011.jsonl",
    ]


def test_lines_keep_kafka_position_and_event_in_offset_order():
    batch = [msg(1, 12, event("401", 7)), msg(1, 10, event("401", 4))]

    (body,) = build_objects(batch).values()
    records = parse_jsonl(body)

    assert [r["kafka"]["offset"] for r in records] == [10, 12]
    assert records[0]["kafka"] == {
        "topic": "raw.events",
        "partition": 1,
        "offset": 10,
        "timestamp_ms": 1_700_000_000_000,
    }
    assert records[0]["event"] == event("401", 4)


def test_unparseable_messages_go_to_invalid_not_dropped():
    batch = [
        msg(2, 1, b"not json"),
        msg(2, 2, None),
        msg(2, 3, {"no": "game id"}),
        msg(2, 4, event("401", 1)),
    ]

    objects = build_objects(batch)
    invalid = parse_jsonl(objects["raw/_invalid/p02-000000000001-000000000003.jsonl"])

    assert [r["raw_value"] for r in invalid] == ["not json", None, '{"no": "game id"}']
    assert all(r["event"] is None for r in invalid)
    assert sum(len(parse_jsonl(b)) for b in objects.values()) == len(batch)


def test_commit_offsets_are_next_offset_per_partition():
    batch = [msg(1, 10, b"x"), msg(1, 12, b"x"), msg(3, 5, b"x")]

    assert commit_offsets(batch) == {("raw.events", 1): 13, ("raw.events", 3): 6}


def test_summary_dedupes_redelivered_messages():
    # The same batch archived twice (a crash before the offset commit), split differently.
    first = build_objects([msg(1, 0, event("401", 4)), msg(1, 1, event("401", 7))])
    second = build_objects(
        [
            msg(1, 1, event("401", 7)),
            msg(1, 2, event("401", None, "game_snapshot")),
        ]
    )
    records = [r for body in [*first.values(), *second.values()] for r in parse_jsonl(body)]

    summary = summarize(records)

    assert summary.lines == 4
    assert summary.messages == 3
    assert summary.plays == 2
    assert summary.snapshots == 1
    assert summary.sequence_numbers == {4, 7}


def test_game_prefix():
    assert game_prefix("nba", "401") == "raw/league=nba/game_id=401/"
