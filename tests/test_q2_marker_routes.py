import unittest
from unittest.mock import Mock, patch

try:
    import pika
except ImportError:
    pika = None
else:
    from common.middleware import MessageMiddlewareMarkerRabbitMQ, MessageMiddlewareQueueRabbitMQ


@unittest.skipIf(pika is None, 'requires pika')
class MarkerRoutesTest(unittest.TestCase):
    def setUp(self):
        self.connection = Mock()
        self.channel = self.connection.channel.return_value
        self.patcher = patch('pika.BlockingConnection', return_value=self.connection)
        self.patcher.start()
        self.addCleanup(self.patcher.stop)

    def test_one_publication_routes_to_both_existing_queues(self):
        publisher = MessageMiddlewareMarkerRabbitMQ('broker', 3)
        publisher.send(b'end')
        self.channel.exchange_declare.assert_called_once_with(
            exchange='q2_result_markers', exchange_type='direct', durable=True)
        for queue in ('resultados.3', 'q2_cache_requests'):
            self.channel.queue_declare.assert_any_call(queue=queue, durable=True, exclusive=False, auto_delete=False)
            self.channel.queue_bind.assert_any_call(queue=queue, exchange='q2_result_markers', routing_key='results.3')
        self.assertEqual(self.channel.basic_publish.call_count, 1)
        publication = self.channel.basic_publish.call_args.kwargs
        self.assertEqual(publication['routing_key'], 'results.3')
        self.assertTrue(publication['mandatory'])
        self.assertEqual(publication['properties'].delivery_mode, 2)
        self.channel.confirm_delivery.assert_called_once_with()

    def test_subscription_exclusion_is_opt_in_and_survives_capacity_resume(self):
        queue = MessageMiddlewareQueueRabbitMQ('broker', 'cache', exclusive=True)
        queue.start_consuming(Mock())
        self.assertTrue(self.channel.basic_consume.call_args.kwargs['exclusive'])
        self.channel.reset_mock()
        worker = MessageMiddlewareQueueRabbitMQ('broker', 'shared')
        worker.start_consuming(Mock())
        self.assertNotIn('exclusive', self.channel.basic_consume.call_args.kwargs)

    def test_failed_second_binding_never_yields_usable_marker_publisher(self):
        self.channel.queue_bind.side_effect = [None, pika.exceptions.AMQPConnectionError('disconnected')]
        with self.assertRaises(pika.exceptions.AMQPConnectionError):
            MessageMiddlewareMarkerRabbitMQ('broker', 0)
        self.channel.basic_publish.assert_not_called()
        self.connection.close.assert_called_once()
