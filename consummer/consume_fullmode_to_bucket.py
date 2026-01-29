import json
import time
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Consumer
from google.cloud import storage


# ---------- Kafka ----------
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "football.raw.matches"
GROUP_ID = "gcs_raw_sink"

# ---------- GCS ----------
GCS_BUCKET = "livefootball"
GCS_PREFIX = "kafka/matches"  # no leading slash


def now_utc_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def gcs_client():
    return storage.Client()


def safe_mode(event: dict) -> str:
    """
    Normalise le mode pour le partitionnement GCS.
    """
    m = (event.get("mode") or "unknown").strip().lower()
    if m in ("live", "replay", "upcoming"):
        return m
    return "unknown"


def flush_to_gcs(gcs: storage.Client, rows, topic: str, mode: str) -> str | None:
    """
    Ecrit JSON Lines (jsonl) dans:
    gs://<bucket>/kafka/matches/mode=<mode>/topic=<topic>/dt=YYYY-MM-DD/hour=HH/matches_<ts>_<uuid>.jsonl
    """
    if not rows:
        return None

    bucket = gcs.bucket(GCS_BUCKET)
    now = datetime.now(timezone.utc)
    dt = now.strftime("%Y-%m-%d")
    hour = now.strftime("%H")

    object_name = (
        f"{GCS_PREFIX}/mode={mode}/topic={topic}/"
        f"matches_{now.strftime('%Y%m%dT%H%M%SZ')}_{uuid4().hex}.jsonl"
    )

    body = "\n".join(json.dumps(r, ensure_ascii=False, allow_nan=False) for r in rows) + "\n"
    blob = bucket.blob(object_name)
    blob.upload_from_string(body, content_type="application/x-ndjson")

    uri = f"gs://{GCS_BUCKET}/{object_name}"
    print(f"Wrote {len(rows)} rows -> {uri}")
    return uri


def main():
    c = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    c.subscribe([TOPIC])

    gcs = gcs_client()

    # on batch par mode pour écrire des fichiers propres
    batches = {
        "live": [],
        "replay": [],
        "upcoming": [],
        "unknown": [],
    }

    BATCH_SIZE = 200
    FLUSH_EVERY_SECONDS = 5
    last_flush = time.time()

    print("Consumer started. Kafka -> GCS (jsonl), with mode support...")

    def flush_and_commit():
        nonlocal last_flush
        wrote_any = False

        for mode, batch in batches.items():
            if not batch:
                continue
            flush_to_gcs(gcs, batch, TOPIC, mode)
            batch.clear()
            wrote_any = True

        if wrote_any:
            c.commit(asynchronous=False)

        last_flush = time.time()

    try:
        while True:
            msg = c.poll(1.0)

            if msg is None:
                if any(batches[m] for m in batches) and (time.time() - last_flush) >= FLUSH_EVERY_SECONDS:
                    flush_and_commit()
                continue

            if msg.error():
                print("Kafka error:", msg.error())
                continue

            # Parse event (du producer)
            try:
                event = json.loads(msg.value().decode("utf-8"))
            except Exception as e:
                print("Bad JSON, skipping:", e)
                continue

            ingested_at = event.get("ingested_at") or now_utc_iso()
            match_id = event.get("match_id")
            payload = event.get("payload")
            source = event.get("source")
            mode = safe_mode(event)

            if match_id is None or payload is None:
                print("Missing match_id or payload, skipping")
                continue

            record = {
                "ingested_at": ingested_at,     # string ISO ; BQ pourra parser
                "match_id": int(match_id),
                "source": source,
                "mode": mode,                   # <-- ajouté
                "payload": payload,
                "kafka": {
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "timestamp": msg.timestamp()[1] if msg.timestamp() else None,
                    "key": msg.key().decode("utf-8") if msg.key() else None,
                },
            }

            # strict JSON
            try:
                json.dumps(record, ensure_ascii=False, allow_nan=False)
            except ValueError as e:
                print("Non-strict JSON (NaN/Infinity?) skipping match_id=", match_id, "error=", e)
                continue

            batches[mode].append(record)

            # flush condition
            total_rows = sum(len(batches[m]) for m in batches)
            if total_rows >= BATCH_SIZE or (time.time() - last_flush) >= FLUSH_EVERY_SECONDS:
                flush_and_commit()

    except KeyboardInterrupt:
        print("Stopping... flushing remaining rows.")
        if any(batches[m] for m in batches):
            flush_and_commit()
    finally:
        c.close()


if __name__ == "__main__":
    main()
