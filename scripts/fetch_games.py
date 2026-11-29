"""Save raw ESPN NBA game summaries (incl. play-by-play) for replay and analysis.

Usage:
    uv run python scripts/fetch_games.py 2026-11-24 2026-11-25 --limit 10

Writes data/raw/<game_id>.json (the unmodified API response). Skips games already saved
and games that aren't final. Sleeps between requests to stay polite: this is an
unofficial, undocumented API.
"""

import argparse
import json
import time
from datetime import date
from pathlib import Path

import httpx

BASE = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba"
OUT_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"
REQUEST_DELAY_S = 2.0


def final_game_ids(client: httpx.Client, day: date) -> list[str]:
    resp = client.get(f"{BASE}/scoreboard", params={"dates": day.strftime("%Y%m%d")})
    resp.raise_for_status()
    return [
        e["id"]
        for e in resp.json().get("events", [])
        if e["status"]["type"]["name"] == "STATUS_FINAL"
    ]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("dates", nargs="+", type=date.fromisoformat, help="YYYY-MM-DD")
    parser.add_argument("--limit", type=int, default=10, help="max new games to save")
    args = parser.parse_args()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    saved = 0
    with httpx.Client(timeout=30) as client:
        for day in args.dates:
            for game_id in final_game_ids(client, day):
                if saved >= args.limit:
                    return
                path = OUT_DIR / f"{game_id}.json"
                if path.exists():
                    continue
                time.sleep(REQUEST_DELAY_S)
                resp = client.get(f"{BASE}/summary", params={"event": game_id})
                resp.raise_for_status()
                path.write_text(json.dumps(resp.json()))
                saved += 1
                print(f"saved {game_id} ({len(resp.json().get('plays', []))} plays)")
            time.sleep(REQUEST_DELAY_S)


if __name__ == "__main__":
    main()
