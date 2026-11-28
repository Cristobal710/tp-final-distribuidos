"""One END publication, two durable queue deliveries; no gateway feedback."""

from .middleware_rabbitmq import MessageMiddlewareExchangeRabbitMQ


class MessageMiddlewareMarkerRabbitMQ(MessageMiddlewareExchangeRabbitMQ):
    def __init__(self, host, gateway_id, *, exchange_name='q2_result_markers',
                 results_prefix='resultados', cache_queue='q2_cache_requests', heartbeat=60):
        if type(gateway_id) is not int or gateway_id < 0:
            raise ValueError('Invalid marker gateway')
        routing_key = f'results.{gateway_id}'
        super().__init__(host, exchange_name, [routing_key], heartbeat)
        try:
            for queue in (f'{results_prefix}.{gateway_id}', cache_queue):
                self._channel.queue_declare(queue=queue, durable=True, exclusive=False, auto_delete=False)
                self._channel.queue_bind(queue=queue, exchange=exchange_name, routing_key=routing_key)
        except Exception:
            self._close_quietly()
            raise


def declare_q2_marker_routes(host, gateway_ids=(0,), **settings):
    for gateway_id in gateway_ids:
        publisher = MessageMiddlewareMarkerRabbitMQ(host, gateway_id, **settings)
        publisher.close()
