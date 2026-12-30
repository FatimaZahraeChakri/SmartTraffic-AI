"""Lectures des données réellement publiées et du flux Kafka local."""

import json
import os
import threading
import time

import psycopg2
from psycopg2.extras import RealDictCursor

from app.jobs import ROOT

DSN = os.getenv("SMARTTRAFFIC_DB_DSN",
                "postgresql://smarttraffic:smarttraffic@127.0.0.1:5433/smarttraffic")
_cache = {}
_lock = threading.Lock()


def overview(period="all"):
    windows = {"all": "", "24h": "24 hours", "7d": "7 days"}
    if period not in windows:
        raise ValueError("Période inconnue.")
    interval = windows[period]
    live_filter = f" WHERE event_time >= (now() AT TIME ZONE 'UTC') - interval '{interval}'" if interval else ""
    history_filter = (f" WHERE event_time >= (SELECT max(event_time) FROM traffic_history) - interval '{interval}'"
                      if interval else "")
    limit = 96 if period == "24h" else 672
    with psycopg2.connect(DSN, connect_timeout=4) as conn:
        conn.set_session(isolation_level="REPEATABLE READ", readonly=True)
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            def query(sql):
                cur.execute(sql)
                return [dict(row) for row in cur.fetchall()]

            return {
                "live_total": query("SELECT count(*) AS n FROM traffic_events" + live_filter)[0]["n"],
                "categories": query("SELECT vehicle_class AS name, count(*) AS value FROM traffic_events" + live_filter + " GROUP BY 1 ORDER BY 2 DESC"),
                "zones": query("SELECT camera_id AS name, count(*) AS value, round(avg(confidence)::numeric, 3) AS confidence FROM traffic_events" + live_filter + " GROUP BY 1 ORDER BY 2 DESC"),
                "history_total": query("SELECT count(*) AS n FROM traffic_history" + history_filter)[0]["n"],
                "history": query(f"""SELECT event_time, total_vehicles, traffic_situation FROM
                    (SELECT * FROM traffic_history {history_filter} ORDER BY seq_idx DESC LIMIT {limit}) t ORDER BY seq_idx"""),
                "predictions": query("""SELECT observation_time, actual, predicted, is_correct
                    FROM traffic_predictions ORDER BY seq_idx DESC LIMIT 12"""),
                "models": query("SELECT * FROM model_metrics ORDER BY f1_macro DESC"),
                "publication": query("SELECT * FROM pipeline_publications ORDER BY published_at DESC LIMIT 1"),
            }


def kafka_snapshot():
    with _lock:
        if _cache and time.monotonic() - _cache["at"] < 8:
            return _cache["data"]
        from kafka import KafkaConsumer, TopicPartition
        consumer = KafkaConsumer(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            group_id=None, enable_auto_commit=False, consumer_timeout_ms=1500,
            api_version_auto_timeout_ms=3000, request_timeout_ms=7000,
            value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        )
        try:
            topic = os.getenv("KAFKA_TOPIC", "traffic-events")
            partitions = consumer.partitions_for_topic(topic) or set()
            tps = [TopicPartition(topic, p) for p in sorted(partitions)]
            if not tps:
                return {"partitions": [], "events": [], "end_offsets": 0}
            consumer.assign(tps)
            ends = consumer.end_offsets(tps)
            beginnings = consumer.beginning_offsets(tps)
            for tp in tps:
                consumer.seek(tp, max(beginnings[tp], ends[tp] - 12))
            batches = consumer.poll(timeout_ms=1800, max_records=100)
            events = [record.value for records in batches.values() for record in records]
            events.sort(key=lambda e: e.get("timestamp_utc", ""), reverse=True)
            data = {"partitions": [{"partition": tp.partition, "end_offset": ends[tp]} for tp in tps],
                    "events": events[:20],
                    "end_offsets": sum(ends[tp] - beginnings[tp] for tp in tps)}
            _cache.update(at=time.monotonic(), data=data)
            return data
        finally:
            consumer.close()


def delta_status():
    paths = {
        "Bronze": "bronze/traffic_events_stream",
        "Silver": "silver/traffic_events_stream",
        "Gold": "gold/traffic_stream_kpis",
    }
    result = []
    for layer, relative in paths.items():
        log = ROOT / "data/lakehouse" / relative / "_delta_log"
        commits = list(log.glob("[0-9]*.json")) if log.is_dir() else []
        versions = [int(p.stem) for p in commits if p.stem.isdigit()]
        result.append({"layer": layer, "available": log.is_dir(),
                       "version": max(versions) if versions else None})
    return result
