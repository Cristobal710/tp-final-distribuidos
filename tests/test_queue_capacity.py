import unittest
from unittest.mock import Mock, patch

try:
    import pika
except ImportError:
    pika = None
else:
    from common.middleware import MessageMiddlewareQueueRabbitMQ


@unittest.skipIf(pika is None, "requires pika")
class QueueCapacityTest(unittest.TestCase):
    def test_pauses_before_ack_services_events_and_resumes_then_stops(self):
        connection = Mock()
        channel = connection.channel.return_value
        channel.basic_consume.side_effect = ["first", "second"]
        capacity = [True]
        calls, deliveries = [], []
        with patch("pika.BlockingConnection", return_value=connection):
            queue = MessageMiddlewareQueueRabbitMQ("host", "images")
        channel.basic_cancel.side_effect = lambda tag: calls.append("cancel")
        channel.basic_ack.side_effect = lambda **kw: calls.append("ack")

        def callback(body, ack, nack):
            deliveries.append(body)
            capacity[0] = False
            ack()

        def events(**kwargs):
            count = connection.process_data_events.call_count
            if count == 1:
                delivery = channel.basic_consume.call_args.kwargs["on_message_callback"]
                delivery(channel, Mock(delivery_tag=1), None, b"one")
                delivery(channel, Mock(delivery_tag=2), None, b"buffered")
            elif count == 2:
                self.assertIsNone(queue._consumer_tag)
                capacity[0] = True
                queue.resume_consuming()
            else:
                self.assertEqual(queue._consumer_tag, "second")
                queue._stop_consuming_now()

        connection.add_callback_threadsafe.side_effect = lambda callback: callback()
        connection.process_data_events.side_effect = events
        queue.start_consuming(callback, can_accept=lambda: capacity[0])
        self.assertEqual(calls[:2], ["cancel", "ack"])
        self.assertEqual(deliveries, [b"one"])
        channel.basic_reject.assert_called_once_with(delivery_tag=2, requeue=True)
        self.assertEqual(channel.basic_consume.call_count, 2)

    def test_stop_while_paused_wakes_loop(self):
        connection = Mock()
        with patch("pika.BlockingConnection", return_value=connection):
            queue = MessageMiddlewareQueueRabbitMQ("host", "images")
        connection.add_callback_threadsafe.side_effect = lambda callback: callback()
        connection.process_data_events.side_effect = lambda **kwargs: queue.stop_consuming()
        queue.start_consuming(Mock(), can_accept=lambda: False)
        self.assertTrue(queue._stop_requested)
        connection.channel.return_value.basic_consume.assert_not_called()
