import os
import time

import psycopg
from confluent_kafka import Producer

from app.codec import LATEST, encode

producer = Producer({
    "bootstrap.servers": os.environ["KAFKA"],
    "enable.idempotence": True,
    "message.timeout.ms": 8000,
})


def publish_batch():
    errors = []

    def delivered(error, _):
        if error:
            errors.append(error)

    with psycopg.connect(os.environ["PRIMARY_URL"]) as conn:
        rows = conn.execute(
            "SELECT id, doctor_id, payload FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED"
        ).fetchall()
        for _, doctor_id, payload in rows:
            producer.produce(
                "appointments",
                key=str(doctor_id),
                value=encode(payload),
                headers={"schema-version": str(LATEST)},
                on_delivery=delivered,
            )
        if producer.flush(10) or errors:
            raise RuntimeError(f"Kafka delivery failed: {errors}")
        if rows:
            conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY(%s)", ([r[0] for r in rows],))
            print(f"published {len(rows)}")


while True:
    publish_batch()
    time.sleep(1)
