"""Opt-in regression against a real broker: python3 -m tests.rabbitmq_publisher_check."""
import os
from pathlib import Path
import threading
import time
import uuid

import pika

from common.middleware import (MessageMiddlewareExchangeRabbitMQ, MessageMiddlewareQueueRabbitMQ,
                               MessageMiddlewareMarkerRabbitMQ, declare_control_queues)
from common.middleware.middleware import MessageMiddlewareMessageError, MessageMiddlewareDisconnectedError
from common.publisher import ReconnectingPublisher
from tests.rabbitmq_classifier_check import check_classifier


def check_durable_control(host, prefix):
    exchange = prefix + "-durable"
    routes = [f"{exchange}.{i}" for i in range(2)]
    declare_control_queues(host, exchange, 2)
    publisher = MessageMiddlewareExchangeRabbitMQ(host, exchange, routes)
    admin = pika.BlockingConnection(pika.ConnectionParameters(host=host))
    channel = admin.channel()
    try:
        publisher.send(b"before-first-boot")
        consumer = MessageMiddlewareExchangeRabbitMQ(host, exchange, [routes[0]], queue_name=routes[0])
        received = []
        def unacked(body, ack, nack):
            received.append(body)
            consumer.stop_consuming()
        consumer._connection.call_later(5, consumer.stop_consuming)
        consumer.start_consuming(unacked)
        consumer.close()
        assert received == [b"before-first-boot"], received
        deadline = time.monotonic() + 5
        while True:
            method, properties, body = channel.basic_get(queue=routes[0], auto_ack=False)
            if method:
                break
            if time.monotonic() > deadline:
                raise AssertionError("Unacked control delivery was lost")
            time.sleep(0.01)
        assert method.redelivered and body == b"before-first-boot"
        assert properties.delivery_mode == pika.DeliveryMode.Persistent.value
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
        publisher.send(b"during-outage")
        declare_control_queues(host, exchange, 2)
        for route in routes:
            consumer = MessageMiddlewareExchangeRabbitMQ(host, exchange, [route], queue_name=route)
            received = []
            def consume(body, ack, nack):
                received.append(body)
                ack()
                if len(received) == 2:
                    consumer.stop_consuming()
            consumer._connection.call_later(5, consumer.stop_consuming)
            consumer.start_consuming(consume)
            consumer.close()
            assert received == [b"before-first-boot", b"during-outage"], (route, received)
        print("PASS: late first boot, offline replicas, unacked restart, persistent control, repeated topology setup", flush=True)
    finally:
        publisher.close()
        for route in routes:
            channel.queue_delete(queue=route)
        channel.exchange_delete(exchange=exchange)
        admin.close()


def check_broker_loss(host, directory):
    directory = Path(directory)
    queue = "publisher-recovery-" + uuid.uuid4().hex
    opened, discarded = [], threading.Event()

    def open_queue():
        opened.append(threading.get_ident())
        connection = MessageMiddlewareQueueRabbitMQ(host, queue, heartbeat=6)
        original_close = connection.close

        def close():
            try:
                original_close()
            finally:
                discarded.set()

        connection.close = close
        return connection

    publisher = ReconnectingPublisher(open_queue)
    try:
        publisher.send(b"before outage")
        (directory / "ready").touch()
        assert discarded.wait(45), "Owner did not detect broker loss while idle"
        assert len(opened) == 1, "Owner reconnected before another send"
        try:
            publisher.send(b"must not replay")
        except MessageMiddlewareDisconnectedError:
            pass
        else:
            raise AssertionError("Publication succeeded while broker was stopped")
        assert len(opened) == 2, "Failed publication was retried"
        (directory / "disconnected").touch()
        deadline = time.monotonic() + 120
        while not (directory / "resume").exists():
            if time.monotonic() >= deadline:
                raise TimeoutError("Runner did not restart broker")
            time.sleep(0.1)
        publisher.send(b"after outage")
        assert len(opened) == 3, opened
        admin = pika.BlockingConnection(pika.ConnectionParameters(host=host))
        try:
            channel = admin.channel()
            actual = [channel.basic_get(queue=queue, auto_ack=True)[2] for _ in range(2)]
            assert actual == [b"before outage", b"after outage"], actual
            assert channel.basic_get(queue=queue, auto_ack=True)[0] is None
            channel.queue_delete(queue=queue)
        finally:
            admin.close()
        print("PASS: idle broker loss, no eager reconnect or replay, and lazy recovery", flush=True)
    finally:
        owner = publisher._owner
        publisher.close()
        assert owner is None or not owner.is_alive(), "Recovery publisher owner leaked"


def main():
    host = os.environ.get("RABBITMQ_TEST_HOST", "rabbitmq")
    if directory := os.environ.get("PUBLISHER_FAILURE_DIR"):
        return check_broker_loss(host, directory)
    prefix = "publisher-regression-" + uuid.uuid4().hex
    exchange, queue = prefix + "-control", prefix + "-data"
    routes = [prefix + "-0", prefix + "-1"]
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=host))
    channel = connection.channel()
    channel.exchange_declare(exchange=exchange, exchange_type="direct", durable=True)
    for name in [queue, *routes]:
        channel.queue_declare(queue=name, durable=True)
    for route in routes:
        channel.queue_bind(queue=route, exchange=exchange, routing_key=route)
    connection.close()
    opened = []
    marker_exchange = prefix + "-markers"
    marker_results, marker_cache = prefix + "-marker-results", prefix + "-marker-cache"
    marker_queues = [marker_results + ".0", marker_cache]

    def open_queue():
        opened.append("data")
        return MessageMiddlewareQueueRabbitMQ(host, queue, heartbeat=6)

    def open_control():
        opened.append("control")
        return MessageMiddlewareExchangeRabbitMQ(host, exchange, routes, heartbeat=6)

    def open_marker():
        opened.append("marker")
        return MessageMiddlewareMarkerRabbitMQ(host, 0, exchange_name=marker_exchange,
                                              results_prefix=marker_results, cache_queue=marker_cache, heartbeat=6)

    data = ReconnectingPublisher(open_queue)
    control = ReconnectingPublisher(open_control)
    eof_only = ReconnectingPublisher(open_control)
    marker = ReconnectingPublisher(open_marker)
    try:
        data.send(b"article")
        control.send(b"first")
        marker.send(b"first marker")
        assert eof_only._owner is None, "Unused wrapper started an owner"
        print("Keeping queue/control/marker connections idle for three heartbeat timeouts...", flush=True)
        time.sleep(20)
        data.send(b"EOF")
        control.send(b"EOF")
        eof_only.send(b"first publication after idle")
        marker.send(b"last marker")
        assert opened.count("data") == 1 and opened.count("control") == 2 and opened.count("marker") == 1, opened
        connection = pika.BlockingConnection(pika.ConnectionParameters(host=host))
        channel = connection.channel()
        for name in [queue, *routes]:
            actual = []
            while True:
                method, _, body = channel.basic_get(queue=name, auto_ack=True)
                if method is None:
                    break
                actual.append(body)
            expected = [b"article", b"EOF"] if name == queue else [b"first", b"EOF", b"first publication after idle"]
            assert actual == expected, (name, actual)
        for name in marker_queues:
            actual = [channel.basic_get(queue=name, auto_ack=True)[2] for _ in range(2)]
            assert actual == [b"first marker", b"last marker"], (name, actual)
            assert channel.basic_get(queue=name, auto_ack=True)[0] is None
        # A partial broadcast must fail without replaying its already confirmed first route.
        partial = ReconnectingPublisher(lambda: MessageMiddlewareExchangeRabbitMQ(
            host, exchange, [routes[0], prefix + "-missing"], heartbeat=6))
        try:
            try:
                partial.send(b"partial")
            except MessageMiddlewareMessageError:
                pass
            else:
                raise AssertionError("Unroutable publication was accepted")
            assert channel.basic_get(queue=routes[0], auto_ack=True)[2] == b"partial"
            assert channel.basic_get(queue=routes[0], auto_ack=True)[0] is None, "Partial broadcast was replayed"
        finally:
            partial.close()
        print("PASS: healthy queue/control/marker reuse, lazy EOF, confirms, and no partial-broadcast replay", flush=True)
        check_durable_control(host, prefix)
        check_classifier(host, prefix, channel)
    finally:
        for publisher in (data, control, eof_only, marker):
            owner = publisher._owner
            publisher.close()
            assert owner is None or not owner.is_alive(), "Publisher owner leaked"
        if connection.is_closed:
            connection = pika.BlockingConnection(pika.ConnectionParameters(host=host))
            channel = connection.channel()
        for name in [queue, *routes, *marker_queues]:
            channel.queue_delete(queue=name)
        channel.exchange_delete(exchange=exchange)
        channel.exchange_delete(exchange=marker_exchange)
        connection.close()


if __name__ == "__main__":
    main()
