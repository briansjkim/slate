import pytest

from slate.replay import build_events, delays


def play(seq: int, wallclock: str | None) -> dict:
    return {"id": f"401{seq}", "sequenceNumber": str(seq), "wallclock": wallclock}


def game(plays: list[dict]) -> dict:
    return {"header": {"id": "401"}, "boxscore": {"teams": []}, "plays": plays}


@pytest.fixture
def sample_game() -> dict:
    # Mirrors a real free-throw sequence: FT1, FT2 a minute later, then a substitution
    # stamped with the earlier (foul) time, then the next play.
    return game(
        [
            play(4, "2026-11-25T22:00:00Z"),
            play(7, "2026-11-25T22:00:10Z"),
            play(9, "2026-11-25T22:01:10Z"),
            play(11, "2026-11-25T22:00:10Z"),  # backwards: sub between free throws
            play(12, "2026-11-25T22:01:30Z"),
        ]
    )


def test_one_event_per_play_plus_snapshot_last(sample_game):
    events = build_events(sample_game)

    assert len(events) == len(sample_game["plays"]) + 1
    assert [e["event_type"] for e in events] == ["play"] * 5 + ["game_snapshot"]
    assert {e["game_id"] for e in events} == {"401"}


def test_plays_keep_array_order_and_int_sequence(sample_game):
    events = build_events(sample_game)

    assert [e["sequence_number"] for e in events[:-1]] == [4, 7, 9, 11, 12]
    assert events[0]["payload"] is sample_game["plays"][0]
    assert events[0]["event_time"] == "2026-11-25T22:00:00Z"


def test_snapshot_has_everything_but_plays(sample_game):
    snapshot = build_events(sample_game)[-1]

    assert "plays" not in snapshot["payload"]
    assert snapshot["payload"]["boxscore"] == {"teams": []}
    assert snapshot["sequence_number"] is None
    assert snapshot["event_time"] == "2026-11-25T22:01:30Z"


def test_envelope_fields(sample_game):
    event = build_events(sample_game, source="live")[0]

    assert event["schema_version"] == 1
    assert event["source"] == "live"
    assert (event["sport"], event["league"]) == ("basketball", "nba")


def test_delays_real_time(sample_game):
    # 0 (first), 10s, 60s, 0 (backwards sub), then 20s measured from the latest
    # time seen (22:01:10), not 80s from the sub's stale stamp. Snapshot is 0.
    assert delays(build_events(sample_game), speed=1) == [0, 10, 60, 0, 20, 0]


def test_delays_scale_with_speed(sample_game):
    assert delays(build_events(sample_game), speed=10) == [0, 1, 6, 0, 2, 0]


def test_speed_zero_means_no_waiting(sample_game):
    assert delays(build_events(sample_game), speed=0) == [0] * 6


def test_missing_wallclock_gets_no_delay():
    events = build_events(game([play(1, "2026-11-25T22:00:00Z"), play(2, None)]))

    assert delays(events, speed=1) == [0, 0, 0]


def test_negative_speed_rejected(sample_game):
    with pytest.raises(ValueError):
        delays(build_events(sample_game), speed=-1)
