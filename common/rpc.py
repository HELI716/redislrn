"""Internal service-to-service communication over RabbitMQ.

Every backend microservice (auth, profile, product, cart, history) runs an
RpcServer that owns one durable queue named after itself and never talks
HTTP to anyone. The api-gateway is the only thing that speaks HTTP to the
outside world; for every piece of work it needs done, it makes an rpc_call()
into the right service's queue and waits for the reply. This is the classic
RabbitMQ "RPC over AMQP" pattern: a private, exclusive reply-to queue per
call, correlated by a correlation_id.
"""
import datetime
import decimal
import json
import os
import time
import uuid

import pika

RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_PORT = int(os.environ.get("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.environ.get("RABBITMQ_USER", "redislrn")
RABBITMQ_PASSWORD = os.environ.get("RABBITMQ_PASSWORD", "redislrn")
RABBITMQ_VHOST = os.environ.get("RABBITMQ_VHOST", "/")


class RpcError(Exception):
    """Raised by a handler to send a specific error + status back to the caller."""

    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


class _JSONEncoder(json.JSONEncoder):
    def default(self, o):
        if isinstance(o, (datetime.datetime, datetime.date)):
            return o.isoformat()
        if isinstance(o, decimal.Decimal):
            return float(o)
        if isinstance(o, uuid.UUID):
            return str(o)
        return super().default(o)


def _dumps(obj):
    return json.dumps(obj, cls=_JSONEncoder)


def _connection_params():
    return pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        virtual_host=RABBITMQ_VHOST,
        credentials=pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASSWORD),
        heartbeat=30,
        blocked_connection_timeout=15,
    )


def rpc_call(queue, action, payload=None, timeout=10.0):
    """Client side: publish {action, payload} to `queue`, block for the reply."""
    connection = pika.BlockingConnection(_connection_params())
    try:
        channel = connection.channel()
        reply_queue = channel.queue_declare(queue="", exclusive=True).method.queue

        correlation_id = str(uuid.uuid4())
        received = {}

        def on_response(_ch, _method, properties, body):
            if properties.correlation_id == correlation_id:
                received["body"] = json.loads(body)

        channel.basic_consume(queue=reply_queue, on_message_callback=on_response, auto_ack=True)
        channel.basic_publish(
            exchange="",
            routing_key=queue,
            properties=pika.BasicProperties(
                reply_to=reply_queue,
                correlation_id=correlation_id,
                content_type="application/json",
            ),
            body=_dumps({"action": action, "payload": payload or {}}),
        )

        deadline = time.monotonic() + timeout
        while "body" not in received:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"RPC call to '{queue}' action '{action}' timed out after {timeout}s")
            connection.process_data_events(time_limit=min(remaining, 0.5))

        result = received["body"]
        if not result.get("ok"):
            raise RpcError(result.get("error", "internal error"), status=result.get("status", 500))
        return result.get("data")
    finally:
        connection.close()


class RpcServer:
    """Server side: one durable queue, dispatches {action, payload} to `handlers`."""

    def __init__(self, queue_name, handlers):
        self.queue_name = queue_name
        self.handlers = handlers

    def start(self):
        while True:
            try:
                self._connect_and_consume()
            except (pika.exceptions.AMQPConnectionError, pika.exceptions.StreamLostError) as exc:
                print(f"[rpc:{self.queue_name}] connection lost ({exc}); retrying in 3s", flush=True)
                time.sleep(3)

    def _connect_and_consume(self):
        connection = pika.BlockingConnection(_connection_params())
        channel = connection.channel()
        channel.queue_declare(queue=self.queue_name, durable=True)
        channel.basic_qos(prefetch_count=1)

        def on_request(ch, method, properties, body):
            try:
                message = json.loads(body)
                action = message.get("action")
                handler = self.handlers.get(action)
                if handler is None:
                    raise RpcError(f"unknown action '{action}'", status=400)
                data = handler(message.get("payload") or {})
                response = {"ok": True, "data": data}
            except RpcError as exc:
                response = {"ok": False, "error": str(exc), "status": exc.status}
            except Exception as exc:  # noqa: BLE001 - must never crash the consumer loop
                print(f"[rpc:{self.queue_name}] handler error: {exc}", flush=True)
                response = {"ok": False, "error": "internal error", "status": 500}

            ch.basic_publish(
                exchange="",
                routing_key=properties.reply_to,
                properties=pika.BasicProperties(correlation_id=properties.correlation_id),
                body=_dumps(response),
            )
            ch.basic_ack(delivery_tag=method.delivery_tag)

        channel.basic_consume(queue=self.queue_name, on_message_callback=on_request)
        print(f"[rpc:{self.queue_name}] listening", flush=True)
        channel.start_consuming()
