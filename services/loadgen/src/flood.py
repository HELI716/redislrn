"""Retention-limit demo: publish enough padded synthetic events to the
service-events topic to exceed its 500MiB retention.bytes cap, so you can
watch Kafka delete its own oldest segments (see README for the commands
to observe this happening).

Run on demand (not part of the normal stack):
    docker compose --profile tools run --rm loadgen
"""
import os
import time

from common.events import publish, flush

TARGET_BYTES = int(os.environ.get("FLOOD_TARGET_BYTES", 600 * 1024 * 1024))  # ~600 MiB: over the 500MiB cap
PAYLOAD_BYTES = int(os.environ.get("FLOOD_PAYLOAD_BYTES", 50 * 1024))         # ~50 KiB per event


def main():
    count = TARGET_BYTES // PAYLOAD_BYTES
    print(
        f"[loadgen] publishing {count} synthetic events "
        f"(~{PAYLOAD_BYTES // 1024}KiB each, ~{TARGET_BYTES / 1024 / 1024:.0f}MiB total) "
        f"to exceed the topic's 500MiB retention.bytes cap",
        flush=True,
    )

    padding = "x" * PAYLOAD_BYTES
    start = time.monotonic()
    for i in range(count):
        publish("synthetic_load", "loadgen", seq=i, padding=padding)
        if i and i % 1000 == 0:
            sent_mib = i * PAYLOAD_BYTES / 1024 / 1024
            print(f"[loadgen] sent {i}/{count} (~{sent_mib:.0f}MiB) in {time.monotonic() - start:.1f}s", flush=True)

    flush()
    print(f"[loadgen] done: sent {count} events (~{count * PAYLOAD_BYTES / 1024 / 1024:.0f}MiB)", flush=True)


if __name__ == "__main__":
    main()
