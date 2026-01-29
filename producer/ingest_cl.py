import os, json, time
from datetime import datetime, timezone, timedelta
import requests
from confluent_kafka import Producer

# -----------------------------
# CONFIG
# -----------------------------
API_TOKEN = os.environ["FOOTBALL_DATA_TOKEN"]
HEADERS = {"X-Auth-Token": API_TOKEN}

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "football.raw.matches"

# Rate-limit friendly settings (free tier)
IDLE_CHECK_EVERY = timedelta(minutes=5)     # check LIVE every 5 min when idle (or pre-window)
LIVE_POLL_EVERY  = timedelta(seconds=60)    # poll match details every 60s when live
MAX_LIVE_MATCHES = 8                        # 8 matches * 1 req/min + occasional live-check <= ~10 req/min

# Window around the NEXT scheduled CL kickoff
START_OFFSET = timedelta(hours=2)           # start 2h BEFORE kickoff
END_OFFSET   = timedelta(hours=3)           # stop 3h AFTER kickoff (safety margin)

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def parse_utc(s: str) -> datetime:
    # football-data returns ISO8601 with 'Z' like "2026-01-21T17:45:00Z"
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def delivery_report(err, msg):
    if err is not None:
        print(f"Kafka delivery failed: {err}")


# -----------------------------
# API calls
# -----------------------------
def get_next_scheduled_kickoff_cl() -> datetime | None:
    """
    Fetch CL scheduled matches and return the earliest utcDate (next kickoff).
    Returns None if no scheduled match is found.
    """
    url = "https://api.football-data.org/v4/competitions/CL/matches"
    params = {"status": "SCHEDULED"}  # upcoming only
    r = requests.get(url, headers=HEADERS, params=params, timeout=20)
    r.raise_for_status()

    matches = r.json().get("matches", [])
    if not matches:
        return None

    # Find minimum utcDate
    kickoffs = [parse_utc(m["utcDate"]) for m in matches if m.get("utcDate")]
    return min(kickoffs) if kickoffs else None


def get_live_cl():
    """Return matches list for LIVE CL."""
    url = "https://api.football-data.org/v4/matches"
    params = {"competitions": "CL", "status": "LIVE"}
    r = requests.get(url, headers=HEADERS, params=params, timeout=20)
    r.raise_for_status()
    return r.json().get("matches", [])



def get_match_detail(match_id: int):
    """Return full match detail JSON."""
    url = f"https://api.football-data.org/v4/matches/{match_id}"
    r = requests.get(url, headers=HEADERS, timeout=20)
    r.raise_for_status()
    return r.json()


def produce_match(detail_json: dict, match_id: int):
    """Wrap payload with metadata and send to Kafka."""
    event = {
        "source": "football-data.org",
        "ingested_at": now_utc().strftime("%Y-%m-%dT%H:%M:%SZ"),
        "match_id": match_id,
        "payload": detail_json,
    }
    producer.produce(
        TOPIC,
        key=str(match_id),
        value=json.dumps(event),
        callback=delivery_report,
    )
    producer.poll(0)


# -----------------------------
# MAIN (auto start/stop)
# -----------------------------
while True:
    try:
        kickoff = get_next_scheduled_kickoff_cl()

        # If there is no next scheduled match, sleep long and retry
        if kickoff is None:
            print("No scheduled CL matches found. Sleeping 6h...")
            time.sleep(6 * 3600)
            continue

        window_start = kickoff - START_OFFSET
        window_end   = kickoff + END_OFFSET

        # Sleep until window_start
        if now_utc() < window_start:
            sleep_s = (window_start - now_utc()).total_seconds()
            print(f"Sleeping until window_start: {window_start.isoformat()} (UTC)")
            time.sleep(max(1, int(sleep_s)))

        # Inside the window: check live, poll details when live, stop when window ends
        print(f"Window started (UTC): {window_start.isoformat()} → {window_end.isoformat()}")

        # Small state: if we had live and then it goes empty, we can stop early
        had_live_once = False
        empty_live_checks_in_a_row = 0
        EARLY_STOP_AFTER_EMPTY_CHECKS = 3  # 3 * 5min = 15min with no live -> stop early

        while now_utc() <= window_end:
            live = get_live_cl()
            live = [m for m in live if m.get("status") in ("IN_PLAY", "PAUSED")][:MAX_LIVE_MATCHES]



            if not live:
                empty_live_checks_in_a_row += 1
                if had_live_once and empty_live_checks_in_a_row >= EARLY_STOP_AFTER_EMPTY_CHECKS:
                    print("No live matches for a while after having live. Early stop.")
                    break

                # idle inside window
                time.sleep(int(IDLE_CHECK_EVERY.total_seconds()))
                continue

            # we have live matches
            had_live_once = True
            empty_live_checks_in_a_row = 0

            # Poll each live match once (1 request per match)
            for m in live:
                mid = m["id"]
                detail = get_match_detail(mid)
                produce_match(detail, mid)

            producer.flush(10)

            # Wait for next live poll cycle
            time.sleep(int(LIVE_POLL_EVERY.total_seconds()))

        print("Window finished. Looping to next scheduled kickoff...")

    except Exception as e:
        print("Error:", e)
        time.sleep(30)
