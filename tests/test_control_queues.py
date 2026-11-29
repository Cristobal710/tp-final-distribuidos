import unittest
from unittest.mock import Mock, patch

try:
    import pika
except ImportError:
    pika = None
else:
    from common.middleware import (MessageMiddlewareExchangeRabbitMQ, MessageMiddlewareQueueRabbitMQ,
                                   MessageMiddlewareMarkerRabbitMQ, declare_control_queues)
    from common.middleware.middleware import MessageMiddlewareMessageError, MessageMiddlewareDisconnectedError


@unittest.skipIf(pika is None, "requires the nodes' pika dependency")
class ControlQueuesTest(unittest.TestCase):
    def setUp(self):
        self.connection = Mock()
        self.channel = self.connection.channel.return_value
        self.patch = patch("pika.BlockingConnection", return_value=self.connection)
        self.patch.start()
        self.addCleanup(self.patch.stop)

    def test_bootstrap_declares_every_replica_and_is_repeatable(self):
        for _ in range(2):
            declare_control_queues("host", "control", 3)
        for replica in range(3):
            self.channel.queue_declare.assert_any_call(
                queue=f"control.{replica}", durable=True, exclusive=False, auto_delete=False)
            self.channel.queue_bind.assert_any_call(
                queue=f"control.{replica}", exchange="control", routing_key=f"control.{replica}")
        self.assertEqual(self.channel.queue_declare.call_count, 6)
        self.assertEqual(self.connection.close.call_count, 2)

    def test_consumer_uses_same_durable_name_and_ack_channel(self):
        consumer = MessageMiddlewareExchangeRabbitMQ("host", "control", ["control.1"], queue_name="control.1")
        callback = Mock()
        consumer.start_consuming(callback)
        self.channel.queue_declare.assert_called_once_with(
            queue="control.1", durable=True, exclusive=False, auto_delete=False)
        delivery = self.channel.basic_consume.call_args.kwargs["on_message_callback"]
        delivery(self.channel, Mock(delivery_tag=12), None, b"eof")
        callback.call_args.args[1]()
        self.channel.basic_ack.assert_called_once_with(delivery_tag=12)
        consumer.run_in_consumer_thread(callback)
        self.connection.add_callback_threadsafe.assert_called_once_with(callback)

    def test_publisher_does_not_create_a_route_and_requires_name_to_consume(self):
        publisher = MessageMiddlewareExchangeRabbitMQ("host", "control", ["control.1"])
        with self.assertRaises(MessageMiddlewareMessageError):
            publisher.start_consuming(Mock())
        publisher.send(b"eof")
        self.channel.queue_declare.assert_not_called()
        self.channel.confirm_delivery.assert_called_once_with()
        kwargs = self.channel.basic_publish.call_args.kwargs
        self.assertTrue(kwargs["mandatory"])
        self.assertEqual(kwargs["properties"].delivery_mode, pika.DeliveryMode.Persistent.value)

    def test_queue_exchange_and_marker_publishers_service_connection_events(self):
        for factory in (lambda: MessageMiddlewareQueueRabbitMQ("host", "data"),
                        lambda: MessageMiddlewareExchangeRabbitMQ("host", "control", ["control.1"]),
                        lambda: MessageMiddlewareMarkerRabbitMQ("host", 0)):
            with self.subTest(factory=factory):
                publisher = factory()
                self.connection.process_data_events.reset_mock()
                publisher.process_events(time_limit=0.2)
                self.connection.process_data_events.assert_called_once_with(time_limit=0.2)
                self.connection.process_data_events.side_effect = pika.exceptions.AMQPConnectionError("lost")
                with self.assertRaises(MessageMiddlewareDisconnectedError):
                    publisher.process_events()
                self.connection.process_data_events.side_effect = None
                publisher.close()
                with self.assertRaises(MessageMiddlewareDisconnectedError):
                    publisher.process_events()


if __name__ == "__main__":
    unittest.main()
