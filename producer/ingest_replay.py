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

# replay quota-friendly
MAX_REPLAY_MATCHES = 8                 # comme ton code
DETAIL_THROTTLE_SECONDS = 7.0          # ~8-9 req/min (safe free tier)
LOOP_EVERY_SECONDS = 300               # toutes les 5 minutes

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def parse_utc(s: str) -> datetime:
    # ex: "2026-01-21T17:45:00Z"
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def delivery_report(err, msg):
    if err is not None:
        print(f"Kafka delivery failed: {err}")


# -----------------------------
# API calls
# -----------------------------
def get_finished_cl_matches():
    """
    Retourne tous les matchs CL (subresource matches), puis filtre FINISHED.
    (On trie ensuite localement pour être sûr de la "dernière date".)
    """
    url = "https://api.football-data.org/v4/competitions/CL/matches"
    r = requests.get(url, headers=HEADERS, timeout=20)
    r.raise_for_status()
    matches = r.json().get("matches", [])
    finished = [m for m in matches if m.get("status") == "FINISHED" and m.get("utcDate")]
    return finished


def get_match_detail(match_id: int):
    url = f"https://api.football-data.org/v4/matches/{match_id}"
    r = requests.get(url, headers=HEADERS, timeout=20)
    r.raise_for_status()
    return r.json()


def compute_last_match_date_and_matches(finished_matches: list[dict]):
    """
    "Dernière journée" = la dernière DATE (UTC) où un match a eu lieu.
    On prend max(utcDate), puis on garde tous les matchs de cette date.
    """
    if not finished_matches:
        return None, []

    # Trie desc par utcDate
    finished_matches.sort(key=lambda m: parse_utc(m["utcDate"]), reverse=True)

    last_dt = parse_utc(finished_matches[0]["utcDate"])
    last_day = last_dt.date()  # date UTC
    last_day_str = last_day.isoformat()

    same_day = [m for m in finished_matches if parse_utc(m["utcDate"]).date().isoformat() == last_day_str]
    return last_day_str, same_day


def produce_match(detail_json: dict, match_id: int):
    event = {
        "source": "football-data.org",
        "mode": "replay",
        "ingested_at": now_utc().strftime("%Y-%m-%dT%H:%M:%SZ"),
        "match_id": match_id,
        "payload": detail_json,
    }
    producer.produce(
        TOPIC,
        key=str(match_id),
        value=json.dumps(event, ensure_ascii=False, allow_nan=False),
        callback=delivery_report,
    )
    producer.poll(0)


# -----------------------------
# MAIN
# -----------------------------
while True:
    started = time.time()
    try:
        finished = get_finished_cl_matches()
        last_day_str, matches_that_day = compute_last_match_date_and_matches(finished)

        if not matches_that_day:
            print("No finished CL matches returned, sleeping 5 min...")
            time.sleep(LOOP_EVERY_SECONDS)
            continue

        # limite replay (quota)
        matches_that_day = matches_that_day[:MAX_REPLAY_MATCHES]
        print(f"Replay last CL match date (UTC): {last_day_str} ; matches={len(matches_that_day)}")

        for m in matches_that_day:
            mid = m["id"]
            detail = get_match_detail(mid)
            produce_match(detail, mid)

            # throttle pour rester quota-friendly
            time.sleep(DETAIL_THROTTLE_SECONDS)

        producer.flush(10)

        # cadence fixe (toutes les 5 minutes) en tenant compte du temps déjà consommé
        elapsed = time.time() - started
        sleep_left = max(1, int(LOOP_EVERY_SECONDS - elapsed))
        time.sleep(sleep_left)

    except Exception as e:
        print("Error:", e)
        time.sleep(30)
