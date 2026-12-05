"""Shared Kafka event-publishing helper.

This is a *separate* communication path from common/rpc.py. RabbitMQ (rpc.py)
is for synchronous internal request/reply between services -- the caller
blocks for an answer. Kafka (this file) is for one-way "something happened"
event logging: services fire events here and never wait for a reply, any
number of independent consumers (here: event-indexer) can read the same
stream, and the broker keeps a durable, replayable log of it for a bounded
window (see docker-compose.yml's topic retention settings).

Producing is best-effort: a Kafka hiccup must never break the business
request that triggered the event, so publish() only logs on failure.
"""
import datetime
import json
import os

from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SERVICE_EVENTS_TOPIC = os.environ.get("SERVICE_EVENTS_TOPIC", "service-events")

_producer = None


def _get_producer():
    global _producer
    if _producer is None:
        _producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks=1,
            retries=3,
            linger_ms=50,
        )
    return _producer


def publish(event_type, service, detail=None, **fields):
    """Fire-and-forget an event onto the service-events topic.

    event_type: short name, e.g. "user_logged_in", "cart_item_added"
    service:    which microservice emitted it, e.g. "auth", "cart", "history"
    detail:     free-form dict of event-specific fields
    **fields:   convenience top-level fields (e.g. user_id=123) merged into detail
    """
    payload = {
        "event_type": event_type,
        "service": service,
        "occurred_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "detail": {**(detail or {}), **fields},
    }
    try:
        _get_producer().send(SERVICE_EVENTS_TOPIC, value=payload).add_errback(
            lambda exc: print(f"[events] failed to publish {event_type}: {exc}", flush=True)
        )
    except Exception as exc:  # noqa: BLE001 - must never break the caller
        print(f"[events] failed to publish {event_type}: {exc}", flush=True)


def flush():
    """Block until every buffered send has actually gone out. A short-lived
    script (e.g. the load generator) must call this before exiting, or
    KafkaProducer's async buffering can silently drop its last batch."""
    if _producer is not None:
        _producer.flush()
