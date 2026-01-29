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
GCS_PROJECT_ID = "livefootball-485209"
GCS_BUCKET = "livefootball"
GCS_PREFIX = "kafka/matches"  # no leading slash


def gcs_client():
    return storage.Client(project=GCS_PROJECT_ID)


def _match_day_utc_from_record(r: dict) -> str | None:
    """
    Lit payload.utcDate (ISO8601 '...Z') et retourne 'YYYY-MM-DD' en UTC.
    """
    try:
        utc_dt = (r.get("payload") or {}).get("utcDate")
        if not utc_dt:
            return None
        dt = datetime.fromisoformat(utc_dt.replace("Z", "+00:00"))
        return dt.date().isoformat()
    except Exception:
        return None


def flush_to_gcs(gcs: storage.Client, rows, topic: str):
    """
    Ecrit JSON Lines (jsonl) dans:
    gs://livefootball/kafka/matches/topic=football.raw.matches/matches_lastmatch=YYYY-MM-DD_<...>.jsonl
    """
    if not rows:
        return

    bucket = gcs.bucket(GCS_BUCKET)
    now = datetime.now(timezone.utc)

    # date du "dernier match joué" présent dans le batch
    days = [d for d in (_match_day_utc_from_record(r) for r in rows) if d]
    last_match_day = max(days) if days else "unknown"

    object_name = (
        f"{GCS_PREFIX}/topic={topic}/"
        f"matches_lastmatch={last_match_day}_{now.strftime('%Y%m%dT%H%M%SZ')}_{uuid4().hex}.jsonl"
    )

    body = "\n".join(json.dumps(r, ensure_ascii=False, allow_nan=False) for r in rows) + "\n"
    blob = bucket.blob(object_name)
    blob.upload_from_string(body, content_type="application/json")

    print(f"Wrote {len(rows)} rows -> gs://{GCS_BUCKET}/{object_name}")


def main():
    c = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    c.subscribe([TOPIC])

    gcs = gcs_client()

    batch = []
    BATCH_SIZE = 200
    FLUSH_EVERY_SECONDS = 5
    last_flush = time.time()

    print("Consumer started. Reading Kafka and writing to GCS...")

    try:
        while True:
            msg = c.poll(1.0)

            if msg is None:
                if batch and (time.time() - last_flush) >= FLUSH_EVERY_SECONDS:
                    flush_to_gcs(gcs, batch, TOPIC)
                    c.commit(asynchronous=False)
                    batch.clear()
                    last_flush = time.time()
                continue

            if msg.error():
                print("Kafka error:", msg.error())
                continue

            try:
                event = json.loads(msg.value().decode("utf-8"))
            except Exception as e:
                print("Bad JSON, skipping:", e)
                continue

            match_id = event.get("match_id")
            payload = event.get("payload")
            if match_id is None or payload is None:
                print("Missing match_id or payload, skipping")
                continue

            record = {
                "ingested_at": event.get("ingested_at") or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "match_id": int(match_id),
                "source": event.get("source"),
                "mode": event.get("mode"),
                "payload": payload,
                "kafka": {
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "timestamp": msg.timestamp()[1] if msg.timestamp() else None,
                    "key": msg.key().decode("utf-8") if msg.key() else None,
                },
            }

            try:
                json.dumps(record, ensure_ascii=False, allow_nan=False)
            except ValueError as e:
                print("Non-strict JSON (NaN/Infinity?) skipping match_id=", match_id, "error=", e)
                continue

            batch.append(record)

            if len(batch) >= BATCH_SIZE or (time.time() - last_flush) >= FLUSH_EVERY_SECONDS:
                flush_to_gcs(gcs, batch, TOPIC)
                c.commit(asynchronous=False)
                batch.clear()
                last_flush = time.time()

    except KeyboardInterrupt:
        print("Stopping... flushing remaining rows.")
        if batch:
            flush_to_gcs(gcs, batch, TOPIC)
            c.commit(asynchronous=False)
    finally:
        c.close()


if __name__ == "__main__":
    main()
