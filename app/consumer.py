import os

import psycopg
from confluent_kafka import Consumer

from app.codec import decode

consumer = Consumer({
    "bootstrap.servers": os.environ["KAFKA"],
    "group.id": "stats",
    "enable.auto.commit": False,
    "auto.offset.reset": "earliest",
})
consumer.subscribe(["appointments"])

while True:
    message = consumer.poll(1.0)
    if message is None:
        continue
    if message.error():
        print(message.error())
        continue
    version = int(dict(message.headers())["schema-version"])
    event = decode(message.value(), version)
    sign = 1 if event["type"] == "booked" else -1
    with psycopg.connect(os.environ["PRIMARY_URL"]) as conn:
        new = conn.execute(
            "INSERT INTO processed_messages VALUES (%s) ON CONFLICT DO NOTHING RETURNING message_id",
            (event["message_id"],),
        ).fetchone()
        if new:
            conn.execute(
                "INSERT INTO doctor_stats VALUES (%s, %s, %s) ON CONFLICT (doctor_id) DO UPDATE SET sold = doctor_stats.sold + EXCLUDED.sold, revenue = doctor_stats.revenue + EXCLUDED.revenue",
                (event["doctor_id"], sign, sign * event["fee"]),
            )
    consumer.commit(message)
    print(f"partition={message.partition()} offset={message.offset()} {event['type']} new={bool(new)}")
