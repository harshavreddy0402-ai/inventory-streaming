"""Replay-safe inventory event aggregation with an optional Kafka input."""
import argparse
import csv
import json
import sqlite3
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).parent
SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY, sku TEXT NOT NULL, location TEXT NOT NULL,
    event_time TEXT NOT NULL, delta INTEGER NOT NULL, payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rejects (
    payload TEXT PRIMARY KEY, reason TEXT NOT NULL
);
CREATE VIEW IF NOT EXISTS inventory_hourly AS
SELECT substr(event_time,1,13)||':00:00+00:00' AS hour_utc,
       sku, location, SUM(delta) AS net_units, COUNT(*) AS event_count
FROM events GROUP BY 1,2,3;
CREATE VIEW IF NOT EXISTS current_inventory AS
SELECT sku, location, SUM(delta) AS units_on_hand,
       CASE WHEN SUM(delta)<0 THEN 'CHECK' ELSE 'OK' END AS status
FROM events GROUP BY sku,location;
"""

def parse(raw):
    data = json.loads(raw)
    if not isinstance(data, dict): raise ValueError("expected object")
    for k in ("event_id","sku","location","event_time"):
        if not isinstance(data.get(k), str) or not data[k].strip():
            raise ValueError(f"invalid {k}")
    dt = datetime.fromisoformat(data["event_time"].replace("Z","+00:00"))
    if dt.tzinfo is None: raise ValueError("timezone required")
    from datetime import timezone
    delta = data.get("delta")
    if type(delta) is not int or delta == 0: raise ValueError("nonzero integer delta required")
    return (data["event_id"],data["sku"],data["location"],
            dt.astimezone(timezone.utc).isoformat(),delta)

def ingest(conn, raw):
    try:
        event = parse(raw)
    except (ValueError,TypeError,KeyError) as exc:
        conn.execute("INSERT OR IGNORE INTO rejects VALUES (?,?)",(raw,str(exc)))
        return "rejected"
    previous = conn.execute("SELECT event_id,sku,location,event_time,delta FROM events WHERE event_id=?",(event[0],)).fetchone()
    if previous:
        if tuple(previous) == event: return "duplicate"
        conn.execute("INSERT OR IGNORE INTO rejects VALUES (?,?)",(raw,"conflicting event_id"))
        return "rejected"
    conn.execute("INSERT INTO events VALUES (?,?,?,?,?,?)",(*event,raw))
    return "accepted"

def process(db, events):
    counts = {"accepted":0,"duplicate":0,"rejected":0}
    with sqlite3.connect(db) as conn:
        conn.executescript(SCHEMA)
        for raw in events:
            counts[ingest(conn,raw)] += 1
    return counts

def export(db, output):
    with sqlite3.connect(db) as conn:
        rows = conn.execute("SELECT * FROM current_inventory ORDER BY sku,location")
        with open(output,"w",newline="") as f:
            w = csv.writer(f); w.writerow([c[0] for c in rows.description]); w.writerows(rows)

def consume_kafka(db, brokers, topic, group):
    from kafka import KafkaConsumer
    consumer = KafkaConsumer(topic, bootstrap_servers=brokers.split(","), group_id=group,
                             enable_auto_commit=False, auto_offset_reset="earliest")
    try:
        for msg in consumer:
            process(db,[msg.value.decode("utf-8",errors="replace")])
            # Commit offsets only after the database transaction commits.
            consumer.commit()
    finally: consumer.close()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--db",default=str(ROOT/"inventory.db"))
    p.add_argument("--input",default=str(ROOT/"events.jsonl"))
    p.add_argument("--output",default=str(ROOT/"inventory.csv"))
    p.add_argument("--kafka-brokers")
    p.add_argument("--topic",default="inventory")
    p.add_argument("--group",default="inventory-demo")
    a=p.parse_args()
    if a.kafka_brokers: consume_kafka(a.db,a.kafka_brokers,a.topic,a.group)
    else:
        print(process(a.db,Path(a.input).read_text().splitlines()))
        export(a.db,a.output)
