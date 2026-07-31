"""
Tumbling-window aggregator.

Consumes: player-events, purchases, matches, chat
Produces: dead-letter (malformed messages)
Sinks to: Postgres (metrics_minute table)

Every WINDOW_SECONDS (default 60) it flushes one row of aggregates:
  - active players (distinct player_ids seen in window)
  - kills, deaths, headshot rate
  - revenue and purchase count
  - matches completed, avg match duration
  - chat volume + toxic message count (keyword filter)
  - malformed event count

This is a deliberately simple "windowed aggregation by hand" implementation
using a plain consumer — the same logic Kafka Streams' tumbling windows give
you, made explicit so the mechanics are visible.
"""

import json
import os
import time
from collections import defaultdict

import psycopg2
from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://telemetry:telemetry@localhost:5432/game_analytics"
)
WINDOW_SECONDS = int(os.environ.get("WINDOW_SECONDS", "60"))

TOXIC_KEYWORDS = {"trash", "noob", "idiot", "uninstall", "report"}

TOPICS = ["player-events", "purchases", "matches", "chat"]


def new_window():
    return {
        "players": set(),
        "kills": 0,
        "deaths": 0,
        "headshots": 0,
        "revenue": 0.0,
        "purchases": 0,
        "matches": 0,
        "match_duration_total": 0,
        "chat_messages": 0,
        "toxic_messages": 0,
        "malformed": 0,
        "events_total": 0,
        "region_counts": defaultdict(int),
    }


def connect_pg():
    while True:
        try:
            conn = psycopg2.connect(POSTGRES_DSN)
            conn.autocommit = True
            return conn
        except psycopg2.OperationalError as e:
            print(f"Postgres not ready ({e}); retrying in 3s...")
            time.sleep(3)


def flush(conn, window_start: float, w: dict):
    top_region = max(w["region_counts"], key=w["region_counts"].get) if w["region_counts"] else None
    avg_match = (
        w["match_duration_total"] / w["matches"] if w["matches"] else None
    )
    headshot_rate = w["headshots"] / w["kills"] if w["kills"] else 0.0

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO metrics_minute (
                window_start, active_players, kills, deaths, headshot_rate,
                revenue_usd, purchases, matches, avg_match_duration_sec,
                chat_messages, toxic_messages, malformed_events, events_total,
                top_region
            ) VALUES (to_timestamp(%s), %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                window_start, len(w["players"]), w["kills"], w["deaths"],
                round(headshot_rate, 4), round(w["revenue"], 2), w["purchases"],
                w["matches"], avg_match, w["chat_messages"], w["toxic_messages"],
                w["malformed"], w["events_total"], top_region,
            ),
        )
    print(
        f"[window {time.strftime('%H:%M:%S', time.gmtime(window_start))}] "
        f"players={len(w['players'])} kills={w['kills']} "
        f"revenue=${w['revenue']:.2f} toxic={w['toxic_messages']} "
        f"malformed={w['malformed']}"
    )


def main():
    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=BOOTSTRAP,
        group_id="aggregator",
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=None,  # raw bytes; we parse (and DLQ) ourselves
        consumer_timeout_ms=1000,
    )
    dlq = KafkaProducer(bootstrap_servers=BOOTSTRAP)
    conn = connect_pg()

    window_start = time.time()
    w = new_window()

    print(f"Aggregating {TOPICS} in {WINDOW_SECONDS}s tumbling windows -> Postgres")

    while True:
        for msg in consumer:
            w["events_total"] += 1
            try:
                ev = json.loads(msg.value)
            except (json.JSONDecodeError, UnicodeDecodeError):
                w["malformed"] += 1
                dlq.send("dead-letter", value=msg.value,
                         headers=[("source_topic", msg.topic.encode())])
                continue

            pid = ev.get("player_id")
            if pid:
                w["players"].add(pid)
            if ev.get("region"):
                w["region_counts"][ev["region"]] += 1

            etype = ev.get("event_type")
            if etype == "kill":
                w["kills"] += 1
                if ev.get("headshot"):
                    w["headshots"] += 1
            elif etype == "death":
                w["deaths"] += 1
            elif etype == "purchase":
                w["purchases"] += 1
                w["revenue"] += float(ev.get("price_usd", 0))
            elif etype == "match_result":
                w["matches"] += 1
                w["match_duration_total"] += int(ev.get("duration_sec", 0))
            elif etype == "chat_message":
                w["chat_messages"] += 1
                text = str(ev.get("message", "")).lower()
                if any(k in text for k in TOXIC_KEYWORDS):
                    w["toxic_messages"] += 1

            if time.time() - window_start >= WINDOW_SECONDS:
                break  # flush outside the message loop

        if time.time() - window_start >= WINDOW_SECONDS:
            try:
                flush(conn, window_start, w)
            except psycopg2.Error as e:
                print(f"Postgres write failed: {e}; reconnecting")
                conn = connect_pg()
                flush(conn, window_start, w)
            window_start = time.time()
            w = new_window()


if __name__ == "__main__":
    main()
