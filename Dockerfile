"""
Alert sink.

Consumes: cheat-alerts
Sinks to: Postgres (cheat_alerts table)

Kept separate from the detector so the alert topic remains a clean
integration point — other consumers (Discord bot, ban service, etc.)
can subscribe to `cheat-alerts` independently.
"""

import json
import os
import time

import psycopg2
from kafka import KafkaConsumer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://telemetry:telemetry@localhost:5432/game_analytics"
)


def connect_pg():
    while True:
        try:
            conn = psycopg2.connect(POSTGRES_DSN)
            conn.autocommit = True
            return conn
        except psycopg2.OperationalError as e:
            print(f"Postgres not ready ({e}); retrying in 3s...")
            time.sleep(3)


def main():
    consumer = KafkaConsumer(
        "cheat-alerts",
        bootstrap_servers=BOOTSTRAP,
        group_id="alert-sink",
        auto_offset_reset="earliest",
    )
    conn = connect_pg()
    print("Alert sink running: cheat-alerts -> Postgres")

    for msg in consumer:
        try:
            alert = json.loads(msg.value)
        except (json.JSONDecodeError, UnicodeDecodeError):
            continue
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO cheat_alerts (player_id, region, reasons,
                                              kills_last_minute, detected_at)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (
                        alert.get("player_id"),
                        alert.get("region"),
                        ", ".join(alert.get("reasons", [])),
                        alert.get("kills_last_minute"),
                        alert.get("detected_at"),
                    ),
                )
        except psycopg2.Error as e:
            print(f"Postgres write failed: {e}; reconnecting")
            conn = connect_pg()


if __name__ == "__main__":
    main()
