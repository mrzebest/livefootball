import json
import time
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Consumer

from google.cloud import storage
from google.cloud import bigquery


# ---------- Kafka ----------
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "football.raw.matches"
GROUP_ID = "gcs_bq_raw_sink"

# ---------- GCS ----------
GCS_BUCKET = "livefootball"
GCS_PREFIX = "kafka/replay"  # no leading slash

# ---------- BigQuery ----------
BQ_PROJECT = None  # ex "my-project" ; None => project ADC
BQ_DATASET = "livefootball_raw"
BQ_TABLE = "matches_raw"


def now_utc_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def gcs_client():
    return storage.Client()


def bq_client():
    return bigquery.Client(project=BQ_PROJECT) if BQ_PROJECT else bigquery.Client()


def ensure_bq_dataset_and_table(bq: bigquery.Client) -> str:
    dataset_id = f"{bq.project}.{BQ_DATASET}"
    table_id = f"{bq.project}.{BQ_DATASET}.{BQ_TABLE}"

    # Dataset
    try:
        bq.get_dataset(dataset_id)
    except Exception:
        ds = bigquery.Dataset(dataset_id)
        # Optionnel: ds.location = "EU"
        bq.create_dataset(ds)
        print(f"Created dataset: {dataset_id}")

    # Table
    try:
        bq.get_table(table_id)
        return table_id
    except Exception:
        schema = [
            bigquery.SchemaField("ingested_at", "TIMESTAMP", mode="REQUIRED"),
            bigquery.SchemaField("match_id", "INT64", mode="REQUIRED"),
            bigquery.SchemaField("source", "STRING", mode="NULLABLE"),
            # payload JSON natif BigQuery
            bigquery.SchemaField("payload", "JSON", mode="REQUIRED"),
            bigquery.SchemaField(
                "kafka",
                "RECORD",
                mode="NULLABLE",
                fields=[
                    bigquery.SchemaField("topic", "STRING", mode="NULLABLE"),
                    bigquery.SchemaField("partition", "INT64", mode="NULLABLE"),
                    bigquery.SchemaField("offset", "INT64", mode="NULLABLE"),
                    bigquery.SchemaField("timestamp", "INT64", mode="NULLABLE"),
                    bigquery.SchemaField("key", "STRING", mode="NULLABLE"),
                ],
            ),
        ]

        table = bigquery.Table(table_id, schema=schema)

        # Partition par jour sur ingested_at (colonne TIMESTAMP)
        table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="ingested_at",
        )

        # Clustering utile pour requêtes par match_id
        table.clustering_fields = ["match_id"]

        bq.create_table(table)
        print(f"Created table: {table_id}")
        return table_id


def flush_to_gcs(gcs: storage.Client, rows, topic: str) -> str | None:
    if not rows:
        return None

    bucket = gcs.bucket(GCS_BUCKET)
    now = datetime.now(timezone.utc)
    dt = now.strftime("%Y-%m-%d")
    hour = now.strftime("%H")

    object_name = (
        f"{GCS_PREFIX}/topic={topic}/dt={dt}/hour={hour}/"
        f"matches_{now.strftime('%Y%m%dT%H%M%SZ')}_{uuid4().hex}.jsonl"
    )

    body = "\n".join(json.dumps(r, ensure_ascii=False, allow_nan=False) for r in rows) + "\n"
    blob = bucket.blob(object_name)
    blob.upload_from_string(body, content_type="application/json")

    uri = f"gs://{GCS_BUCKET}/{object_name}"
    print(f"Wrote {len(rows)} rows -> {uri}")
    return uri


def load_gcs_jsonl_to_bigquery(bq: bigquery.Client, table_id: str, gcs_uri: str):
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    )
    job = bq.load_table_from_uri(gcs_uri, table_id, job_config=job_config)
    job.result()  # raise si erreur
    print(f"Loaded {gcs_uri} -> {table_id}")


def main():
    c = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    c.subscribe([TOPIC])

    gcs = gcs_client()
    bq = bq_client()
    table_id = ensure_bq_dataset_and_table(bq)

    batch = []
    BATCH_SIZE = 200
    FLUSH_EVERY_SECONDS = 5
    last_flush = time.time()

    print("Consumer started. Kafka -> GCS -> BigQuery...")

    def flush_and_commit():
        nonlocal last_flush
        gcs_uri = flush_to_gcs(gcs, batch, TOPIC)
        if gcs_uri:
            load_gcs_jsonl_to_bigquery(bq, table_id, gcs_uri)
            c.commit(asynchronous=False)
        batch.clear()
        last_flush = time.time()

    try:
        while True:
            msg = c.poll(1.0)

            if msg is None:
                if batch and (time.time() - last_flush) >= FLUSH_EVERY_SECONDS:
                    flush_and_commit()
                continue

            if msg.error():
                print("Kafka error:", msg.error())
                continue

            # Parse event (du producer live)
            try:
                event = json.loads(msg.value().decode("utf-8"))
            except Exception as e:
                print("Bad JSON, skipping:", e)
                continue

            ingested_at = event.get("ingested_at") or now_utc_iso()
            match_id = event.get("match_id")
            payload = event.get("payload")
            source = event.get("source")  # ajouté par ton producer
            

            if match_id is None or payload is None:
                print("Missing match_id or payload, skipping")
                continue

            record = {
                "ingested_at": ingested_at,
                "match_id": int(match_id),
                "source": source,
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

            batch.append(record)

            if len(batch) >= BATCH_SIZE or (time.time() - last_flush) >= FLUSH_EVERY_SECONDS:
                flush_and_commit()

    except KeyboardInterrupt:
        print("Stopping... flushing remaining rows.")
        if batch:
            flush_and_commit()
    finally:
        c.close()


if __name__ == "__main__":
    main()
