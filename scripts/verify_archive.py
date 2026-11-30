"""Check that the S3 archive holds exactly the events of the saved source games.

Usage:
    uv run python scripts/verify_archive.py data/raw/401909317.json
    uv run python scripts/verify_archive.py data/raw/*.json

For each game, compares the archive (deduped by Kafka partition and offset) with the
source file: every play's sequence number present exactly once, nothing extra, and at
least one game_snapshot. Exits non-zero if any game doesn't match.
"""

import argparse
import sys
from pathlib import Path

from slate import s3
from slate.archive import game_prefix, parse_jsonl, summarize
from slate.config import ARCHIVE_BUCKET
from slate.replay import LEAGUE, game_id_of, load_game


def verify(client, path: Path) -> bool:
    game = load_game(path)
    game_id = game_id_of(game)
    expected = {int(p["sequenceNumber"]) for p in game.get("plays", [])}

    objects = s3.read_prefix(client, ARCHIVE_BUCKET, game_prefix(LEAGUE, game_id))
    records = [r for body in objects.values() for r in parse_jsonl(body)]
    summary = summarize(records)

    missing = expected - summary.sequence_numbers
    extra = summary.sequence_numbers - expected
    ok = not missing and not extra and summary.snapshots >= 1

    print(
        f"{game_id}: {'OK' if ok else 'MISMATCH'}  "
        f"source {len(expected)} plays + 1 snapshot = {len(expected) + 1} | "
        f"archive {summary.plays} plays + {summary.snapshots} snapshot(s) "
        f"({summary.messages} distinct messages, {summary.lines} lines, {len(objects)} objects)"
    )
    if missing:
        print(f"  missing sequence numbers: {sorted(missing)[:20]}")
    if extra:
        print(f"  unexpected sequence numbers: {sorted(extra)[:20]}")
    if summary.lines > summary.messages:
        print(f"  note: {summary.lines - summary.messages} redelivered duplicates (deduped)")
    if summary.messages > summary.plays + summary.snapshots:
        print("  note: game was replayed more than once (same plays, new Kafka messages)")
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("files", nargs="+", type=Path, help="saved game JSON files")
    args = parser.parse_args()

    client = s3.client()
    results = [verify(client, path) for path in args.files]
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
