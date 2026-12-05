"""Consumes service-events from Kafka and bulk-indexes them into Elasticsearch.

No database involved on this path at all -- Elasticsearch is the only store
for this pipeline, by design (see README: "event logging / monitoring").

Offsets are committed manually, only after a batch is successfully indexed
(at-least-once delivery): if Elasticsearch is down, this consumer simply
doesn't advance and will re-read the same batch once ES recovers, rather
than silently dropping events. The one thing that *can* still lose events
is Kafka's own retention (time/size cap) rolling past them while this
consumer is stopped or badly lagging -- see README for how to watch for
that with consumer-group lag.
"""
import datetime
import json
import os
import time

import requests
from kafka import KafkaConsumer

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SERVICE_EVENTS_TOPIC = os.environ.get("SERVICE_EVENTS_TOPIC", "service-events")
CONSUMER_GROUP = os.environ.get("CONSUMER_GROUP", "es-indexer")
ELASTICSEARCH_URL = os.environ.get("ELASTICSEARCH_URL", "http://elasticsearch:9200")


def _index_name_for(event):
    occurred_at = event.get("occurred_at", "")
    try:
        dt = datetime.datetime.fromisoformat(occurred_at.replace("Z", "+00:00"))
    except ValueError:
        dt = datetime.datetime.now(datetime.timezone.utc)
    return f"events-{dt:%Y.%m.%d}"


def _bulk_index(events):
    """POST a batch to Elasticsearch's _bulk API. Returns True on success."""
    lines = []
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    for event in events:
        lines.append(json.dumps({"index": {"_index": _index_name_for(event)}}))
        lines.append(json.dumps({**event, "indexed_at": now}))
    body = "\n".join(lines) + "\n"

    resp = requests.post(
        f"{ELASTICSEARCH_URL}/_bulk",
        data=body.encode("utf-8"),
        headers={"Content-Type": "application/x-ndjson"},
        timeout=15,
    )
    resp.raise_for_status()
    result = resp.json()
    if result.get("errors"):
        failed = [item for item in result["items"] if item.get("index", {}).get("error")]
        print(f"[indexer] {len(failed)}/{len(events)} documents failed: {failed[:3]}", flush=True)
        return False
    return True


def _wait_for_elasticsearch():
    while True:
        try:
            resp = requests.get(f"{ELASTICSEARCH_URL}/_cluster/health", timeout=5)
            if resp.ok:
                print("[indexer] elasticsearch is reachable", flush=True)
                return
        except requests.RequestException:
            pass
        print("[indexer] waiting for elasticsearch...", flush=True)
        time.sleep(3)


def main():
    _wait_for_elasticsearch()

    consumer = KafkaConsumer(
        SERVICE_EVENTS_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=0,
    )
    print(f"[indexer] consuming '{SERVICE_EVENTS_TOPIC}' as group '{CONSUMER_GROUP}'", flush=True)

    batch = []
    last_flush = time.monotonic()
    BATCH_SIZE = 200
    FLUSH_INTERVAL_SECONDS = 2

    while True:
        records = consumer.poll(timeout_ms=1000, max_records=BATCH_SIZE)
        for messages in records.values():
            for message in messages:
                batch.append(message.value)

        should_flush = batch and (len(batch) >= BATCH_SIZE or time.monotonic() - last_flush >= FLUSH_INTERVAL_SECONDS)
        if not should_flush:
            continue

        # Retry this exact batch until it's durably indexed before polling for
        # more -- poll() already removed these messages from the fetch queue,
        # so silently moving on after a failure would lose them for good.
        while True:
            try:
                if _bulk_index(batch):
                    consumer.commit()
                    print(f"[indexer] indexed {len(batch)} events, offsets committed", flush=True)
                    break
                print("[indexer] partial failure indexing batch; retrying in 3s", flush=True)
            except requests.RequestException as exc:
                print(f"[indexer] elasticsearch unreachable ({exc}); retrying in 3s", flush=True)
            time.sleep(3)

        batch = []
        last_flush = time.monotonic()


if __name__ == "__main__":
    main()
