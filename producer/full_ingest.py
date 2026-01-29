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
MAX_MATCHES_PER_CYCLE = 8                   # keep under ~10 req/min

# Window around the NEXT scheduled CL kickoff
START_OFFSET = timedelta(hours=2)           # start 2h BEFORE kickoff
END_OFFSET   = timedelta(hours=3)           # stop 3h AFTER kickoff (safety margin)

# Throttle between detail calls (helps a lot on free tier)
DETAIL_THROTTLE_SECONDS = 7.0               # ~8-9 req/min if you do 1 detail at a time

UPCOMING_LIMIT = 20   # nombre de prochains matchs à publier
UPCOMING_EVERY_SECONDS = 6 * 3600  # refresh toutes les 6h (ça change peu)

last_upcoming = 0

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def now_utc_iso() -> str:
    return now_utc().strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_utc(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def delivery_report(err, msg):
    if err is not None:
        print(f"Kafka delivery failed: {err}")


# -----------------------------
# API calls (football-data.org)
# -----------------------------
def get_competition_matches(competition_code: str, status: str):
    """
    Competition matches endpoint with filters (status=SCHEDULED/FINISHED/etc.)
    Docs: competitions/{code}/matches supports status filtering. :contentReference[oaicite:2]{index=2}
    """
    url = f"https://api.football-data.org/v4/competitions/{competition_code}/matches"
    params = {"status": status}
    r = requests.get(url, headers=HEADERS, params=params, timeout=20)
    r.raise_for_status()
    return r.json().get("matches", [])


def get_next_scheduled_kickoff_cl() -> datetime | None:
    """
    Earliest utcDate among SCHEDULED CL matches.
    """
    matches = get_competition_matches("CL", "SCHEDULED")
    kickoffs = [parse_utc(m["utcDate"]) for m in matches if m.get("utcDate")]
    return min(kickoffs) if kickoffs else None


def get_upcoming_next_matchday_cl():
    """
    'Next matchday' = smallest matchday found among SCHEDULED matches.
    Returns (matchday:int|None, matches:list)
    """
    matches = get_competition_matches("CL", "SCHEDULED")
    scheduled = [m for m in matches if m.get("utcDate") and m.get("matchday") is not None]
    if not scheduled:
        return None, []

    next_md = min(int(m["matchday"]) for m in scheduled)
    next_md_matches = [m for m in scheduled if int(m["matchday"]) == next_md]
    # sort by kickoff
    next_md_matches.sort(key=lambda m: parse_utc(m["utcDate"]))
    return next_md, next_md_matches


def get_live_cl():
    """
    LIVE matches for CL.
    Note: football-data supports pseudo-status 'LIVE' as a filter,
    which corresponds to IN_PLAY + PAUSED. :contentReference[oaicite:3]{index=3}
    """
    url = "https://api.football-data.org/v4/matches"
    params = {"competitions": "CL", "status": "LIVE"}
    r = requests.get(url, headers=HEADERS, params=params, timeout=20)
    r.raise_for_status()
    return r.json().get("matches", [])


def get_finished_last_day_cl():
    """
    'Last played day' = max(utcDate).date() among FINISHED matches, then keep that day.
    """
    matches = get_competition_matches("CL", "FINISHED")
    finished = [m for m in matches if m.get("utcDate")]
    if not finished:
        return None, []

    finished.sort(key=lambda m: parse_utc(m["utcDate"]), reverse=True)
    last_day = parse_utc(finished[0]["utcDate"]).date()
    last_day_str = last_day.isoformat()
    same_day = [m for m in finished if parse_utc(m["utcDate"]).date().isoformat() == last_day_str]
    # sort by kickoff
    same_day.sort(key=lambda m: parse_utc(m["utcDate"]))
    return last_day_str, same_day


def get_match_detail(match_id: int):
    url = f"https://api.football-data.org/v4/matches/{match_id}"
    r = requests.get(url, headers=HEADERS, timeout=20)
    r.raise_for_status()
    return r.json()


def produce_match(detail_json: dict, match_id: int, mode: str):
    event = {
        "source": "football-data.org",
        "mode": mode,  # "live" | "replay" | "upcoming"
        "ingested_at": now_utc_iso(),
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


def emit_upcoming_once():
    matches = get_competition_matches("CL", "SCHEDULED")

    # garder uniquement les prochains matchs avec équipes connues
    good = []
    for m in matches:
        if not m.get("utcDate"):
            continue
        ht = (m.get("homeTeam") or {}).get("id")
        at = (m.get("awayTeam") or {}).get("id")
        if ht is None or at is None:
            continue
        good.append(m)

    if not good:
        print("UPCOMING: no SCHEDULED matches with known teams yet.")
        return

    # trier par date kickoff
    good.sort(key=lambda x: parse_utc(x["utcDate"]))

    # prendre les N prochains
    good = good[:UPCOMING_LIMIT]
    print(f"UPCOMING: publishing next {len(good)} scheduled matches with teams.")

    for m in good:
        mid = m["id"]
        # IMPORTANT: on publie l'objet match DIRECTEMENT (pas /matches/{id})
        produce_match(m, mid, mode="upcoming")
        # pas besoin de throttle, on ne fait qu'1 appel API pour la liste
    producer.flush(10)

def emit_replay_once():
    last_day_str, matches = get_finished_last_day_cl()
    if not matches:
        print("REPLAY: no FINISHED matches found.")
        return

    matches = matches[:MAX_MATCHES_PER_CYCLE]
    print(f"REPLAY: last played day (UTC)={last_day_str}, matches={len(matches)}")

    for m in matches:
        mid = m["id"]
        detail = get_match_detail(mid)
        produce_match(detail, mid, mode="replay")
        time.sleep(DETAIL_THROTTLE_SECONDS)

    producer.flush(10)


# -----------------------------
# MAIN (3 modes)
# -----------------------------
while True:
    try:
        # 1) UPCOMING seulement toutes les 6h
        if time.time() - last_upcoming >= UPCOMING_EVERY_SECONDS:
            emit_upcoming_once()
            last_upcoming = time.time()

        kickoff = get_next_scheduled_kickoff_cl()
        if kickoff is None:
            print("No scheduled CL matches found. Sleeping 6h...")
            time.sleep(6 * 3600)
            continue

        window_start = kickoff - START_OFFSET
        window_end   = kickoff + END_OFFSET

        # 2) Sleep until live window
        if now_utc() < window_start:
            sleep_s = (window_start - now_utc()).total_seconds()
            print(f"Sleeping until window_start: {window_start.isoformat()} (UTC)")
            time.sleep(max(1, int(sleep_s)))

        print(f"Window started (UTC): {window_start.isoformat()} → {window_end.isoformat()}")

        had_live_once = False
        empty_live_checks_in_a_row = 0
        EARLY_STOP_AFTER_EMPTY_CHECKS = 3  # 3 * 5min = 15min

        # 3) LIVE mode inside window
        while now_utc() <= window_end:
            live = get_live_cl()
            # API returns matches with real statuses like IN_PLAY/PAUSED, etc. :contentReference[oaicite:4]{index=4}
            live = [m for m in live if m.get("status") in ("IN_PLAY", "PAUSED")][:MAX_MATCHES_PER_CYCLE]

            if not live:
                empty_live_checks_in_a_row += 1
                if had_live_once and empty_live_checks_in_a_row >= EARLY_STOP_AFTER_EMPTY_CHECKS:
                    print("No live matches for a while after having live. Early stop.")
                    break
                time.sleep(int(IDLE_CHECK_EVERY.total_seconds()))
                continue

            had_live_once = True
            empty_live_checks_in_a_row = 0

            for m in live:
                mid = m["id"]
                detail = get_match_detail(mid)
                produce_match(detail, mid, mode="live")
                time.sleep(DETAIL_THROTTLE_SECONDS)

            producer.flush(10)
            time.sleep(int(LIVE_POLL_EVERY.total_seconds()))

        print("Window finished. Emitting replay, then looping...")

        # 4) After live window: publish replay of last finished day
        emit_replay_once()

    except Exception as e:
        print("Error:", e)
        time.sleep(30)
