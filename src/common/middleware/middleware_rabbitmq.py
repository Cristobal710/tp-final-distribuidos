import pika
from .middleware import (
    MessageMiddlewareQueue,
    MessageMiddlewareExchange,
    MessageMiddlewareMessageError,
    MessageMiddlewareDisconnectedError,
    MessageMiddlewareCloseError,
)

PREFETCH_COUNT = 1
EXCHANGE_TYPE = "direct"


def declare_control_queues(host, exchange_name, replica_count):
    if replica_count < 1:
        raise ValueError("Se necesita al menos una replica de control")
    connection = pika.BlockingConnection(pika.ConnectionParameters(
        host=host, blocked_connection_timeout=30, socket_timeout=10, stack_timeout=30,
    ))
    try:
        channel = connection.channel()
        channel.exchange_declare(exchange=exchange_name, exchange_type=EXCHANGE_TYPE, durable=True)
        for replica in range(replica_count):
            name = f"{exchange_name}.{replica}"
            channel.queue_declare(queue=name, durable=True, exclusive=False, auto_delete=False)
            channel.queue_bind(exchange=exchange_name, queue=name, routing_key=name)
    finally:
        connection.close()


# Cola de RabbitMQ con nombre fijo, durable y con mensajes persistentes, que varios consumidores pueden compartir.
class MessageMiddlewareQueueRabbitMQ(MessageMiddlewareQueue):

    def __init__(self, host, queue_name, heartbeat=60, *, exclusive=False):
        self._queue_name = queue_name
        self._connection = None
        self._channel = None
        self._consumer_tag = None
        self._publishing_confirmed = False
        self._capacity_loop = False
        self._refresh_capacity = None
        self._stop_requested = False
        self._exclusive = exclusive

        try:
            self._connection = pika.BlockingConnection(
                pika.ConnectionParameters(host=host, heartbeat=heartbeat, blocked_connection_timeout=30,
                                          socket_timeout=10, stack_timeout=30)
            )
            self._channel = self._connection.channel()
            self._channel.basic_qos(prefetch_count=PREFETCH_COUNT)
            self._channel.queue_declare(queue=queue_name, durable=True)
        except (pika.exceptions.AMQPConnectionError, OSError) as e:
            self._close_quietly()
            raise MessageMiddlewareDisconnectedError(
                f"No se pudo establecer la conexión con el middleware en '{host}': {e}"
            ) from e
        except Exception as e:
            self._close_quietly()
            raise MessageMiddlewareMessageError(
                f"Error inicializando la cola '{queue_name}' en '{host}': {e}"
            ) from e

    # Escucha la cola y llama al callback con cada mensaje y sus funciones de ack y nack, hasta que se pida parar.
    def start_consuming(self, on_message_callback, *, can_accept=None):
        self._assert_connected()
        if can_accept is not None:
            return self._consume_with_capacity(on_message_callback, can_accept)

        if self._consumer_tag is not None:
            raise MessageMiddlewareMessageError(
                "Ya hay un consumo activo sobre esta instancia del middleware"
            )

        def _on_delivery(channel, method, properties, body):
            delivery_tag = method.delivery_tag

            def ack():
                channel.basic_ack(delivery_tag=delivery_tag)

            def nack():
                channel.basic_reject(delivery_tag=delivery_tag, requeue=True)

            on_message_callback(body, ack, nack)

        try:
            self._consumer_tag = self._channel.basic_consume(
                queue=self._queue_name, on_message_callback=_on_delivery,
                **({'exclusive': True} if self._exclusive else {})
            )
            self._channel.start_consuming()
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(
                f"Se perdió la conexión con el middleware mientras se consumía: {e}"
            ) from e
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareMessageError(
                f"Error consumiendo mensajes de la cola '{self._queue_name}': {e}"
            ) from e
        finally:
            self._consumer_tag = None

    def _consume_with_capacity(self, callback, can_accept):
        if self._consumer_tag is not None or self._capacity_loop:
            raise MessageMiddlewareMessageError("Ya hay un consumo activo")
        self._capacity_loop = True
        self._stop_requested = False

        def pause():
            if self._consumer_tag is not None:
                tag, self._consumer_tag = self._consumer_tag, None
                self._channel.basic_cancel(tag)

        def delivery(channel, method, properties, body):
            if self._stop_requested or not can_accept():
                pause()
                channel.basic_reject(delivery_tag=method.delivery_tag, requeue=True)
                return

            def ack():
                if self._stop_requested or not can_accept():
                    pause()
                channel.basic_ack(delivery_tag=method.delivery_tag)

            callback(body, ack, lambda: channel.basic_reject(delivery_tag=method.delivery_tag, requeue=True))

        def refresh():
            if self._stop_requested or not can_accept():
                pause()
            elif self._consumer_tag is None:
                self._consumer_tag = self._channel.basic_consume(
                    queue=self._queue_name, on_message_callback=delivery,
                    **({'exclusive': True} if self._exclusive else {}))

        self._refresh_capacity = refresh
        try:
            refresh()
            while not self._stop_requested:
                self._connection.process_data_events(time_limit=None)
        finally:
            try:
                pause()
            finally:
                self._capacity_loop = False
                self._refresh_capacity = None

    def resume_consuming(self):
        """Notify the connection owner after application capacity changes."""
        def refresh():
            if self._refresh_capacity is not None:
                self._refresh_capacity()
        self.run_in_consumer_thread(refresh)

    # Pide cortar el consumo de forma segura desde otro hilo o desde un handler de senal.
    def stop_consuming(self):
        if self._consumer_tag is None and not self._capacity_loop:
            return

        self._assert_connected()

        try:
            self._connection.add_callback_threadsafe(self._stop_consuming_now)
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(
                f"Se perdió la conexión con el middleware al detener el consumo: {e}"
            ) from e
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareMessageError(
                f"Error deteniendo el consumo de la cola '{self._queue_name}': {e}"
            ) from e

    # Corta el consumo desde el hilo que consume.
    def _stop_consuming_now(self):
        if self._capacity_loop:
            self._stop_requested = True
            return
        if self._consumer_tag is not None:
            self._channel.stop_consuming(self._consumer_tag)

    # Pide que una funcion corra en el hilo que consume, entre un mensaje y otro, desde cualquier hilo.
    def run_in_consumer_thread(self, callback):
        self._assert_connected()

        try:
            self._connection.add_callback_threadsafe(callback)
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(
                f"Se perdió la conexión con el middleware al programar una tarea: {e}"
            ) from e

    # Publica un mensaje persistente en la cola.
    def send(self, message):
        self._assert_connected()

        try:
            if not self._publishing_confirmed:
                self._channel.confirm_delivery()
                self._publishing_confirmed = True
            self._channel.basic_publish(
                exchange="",
                routing_key=self._queue_name,
                body=message,
                mandatory=True,
                properties=pika.BasicProperties(
                    delivery_mode=pika.DeliveryMode.Persistent
                ),
            )
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(
                f"Se perdió la conexión con el middleware al enviar el mensaje: {e}"
            ) from e
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareMessageError(
                f"Error enviando un mensaje a la cola '{self._queue_name}': {e}"
            ) from e

    def process_events(self, time_limit=0):
        self._assert_connected()
        try:
            self._connection.process_data_events(time_limit=time_limit)
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(
                f"Se perdió la conexión con el middleware al atender eventos: {e}"
            ) from e
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareMessageError(
                f"Error atendiendo eventos de la cola '{self._queue_name}': {e}"
            ) from e

    # Cierra la conexion con RabbitMQ.
    def close(self):
        if self._connection is None:
            return

        try:
            if self._connection.is_open:
                self._connection.close()
        except Exception as e:
            raise MessageMiddlewareCloseError(
                f"Error cerrando la conexión con el middleware: {e}"
            ) from e
        finally:
            self._connection = None
            self._channel = None
            self._consumer_tag = None

    # Falla si la conexion con RabbitMQ no esta abierta.
    def _assert_connected(self):
        if self._connection is None or not self._connection.is_open:
            raise MessageMiddlewareDisconnectedError(
                "La conexión con el middleware no está disponible"
            )

    # Cierra la conexion ignorando errores.
    def _close_quietly(self):
        try:
            self.close()
        except MessageMiddlewareCloseError:
            pass


# Exchange direct de RabbitMQ que publica y consume con un conjunto fijo de routing keys.
class MessageMiddlewareExchangeRabbitMQ(MessageMiddlewareExchange):

    def __init__(self, host, exchange_name, routing_keys, heartbeat=60, *, queue_name=None):
        self._exchange_name = exchange_name
        self._routing_keys = list(routing_keys)
        self._queue_name = queue_name
        self._connection = None
        self._channel = None
        self._consumer_tag = None
        self._publishing_confirmed = False

        if not self._routing_keys:
            raise MessageMiddlewareMessageError(
                "Se requiere al menos una routing key para operar sobre un exchange"
            )

        try:
            self._connection = pika.BlockingConnection(
                pika.ConnectionParameters(host=host, heartbeat=heartbeat, blocked_connection_timeout=30,
                                          socket_timeout=10, stack_timeout=30)
            )
            self._channel = self._connection.channel()
            self._channel.basic_qos(prefetch_count=PREFETCH_COUNT)
            self._channel.exchange_declare(
                exchange=exchange_name,
                exchange_type=EXCHANGE_TYPE,
                durable=True,
            )
        except (pika.exceptions.AMQPConnectionError, OSError) as e:
            self._close_quietly()
            raise MessageMiddlewareDisconnectedError(
                f"No se pudo establecer la conexión con el middleware en '{host}': {e}"
            ) from e
        except Exception as e:
            self._close_quietly()
            raise MessageMiddlewareMessageError(
                f"Error inicializando el exchange '{exchange_name}' en '{host}': {e}"
            ) from e

    def start_consuming(self, on_message_callback):
        self._assert_connected()

        if not self._queue_name:
            raise MessageMiddlewareMessageError("Consumir un exchange requiere queue_name estable")

        if self._consumer_tag is not None:
            raise MessageMiddlewareMessageError(
                "Ya hay un consumo activo sobre esta instancia del middleware"
            )

        def _on_delivery(channel, method, properties, body):
            delivery_tag = method.delivery_tag

            def ack():
                channel.basic_ack(delivery_tag=delivery_tag)

            def nack():
                channel.basic_reject(delivery_tag=delivery_tag, requeue=True)

            on_message_callback(body, ack, nack)

        try:
            self._channel.queue_declare(
                queue=self._queue_name, durable=True, exclusive=False, auto_delete=False,
            )
            for routing_key in self._routing_keys:
                self._channel.queue_bind(
                    exchange=self._exchange_name, queue=self._queue_name, routing_key=routing_key,
                )

            self._consumer_tag = self._channel.basic_consume(
                queue=self._queue_name, on_message_callback=_on_delivery
            )
            self._channel.start_consuming()
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(
                f"Se perdió la conexión con el middleware mientras se consumía: {e}"
            ) from e
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareMessageError(
                f"Error consumiendo mensajes del exchange '{self._exchange_name}': {e}"
            ) from e
        finally:
            self._consumer_tag = None

    # Pide cortar el consumo de forma segura desde otro hilo o desde un handler de senal.
    def stop_consuming(self):
        if self._consumer_tag is None:
            return

        self._assert_connected()

        try:
            self._connection.add_callback_threadsafe(self._stop_consuming_now)
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(
                f"Se perdió la conexión con el middleware al detener el consumo: {e}"
            ) from e
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareMessageError(
                f"Error deteniendo el consumo del exchange '{self._exchange_name}': {e}"
            ) from e

    # Corta el consumo desde el hilo que consume.
    def _stop_consuming_now(self):
        if self._consumer_tag is not None:
            self._channel.stop_consuming(self._consumer_tag)

    # Publica el mensaje en el exchange con cada una de sus routing keys.
    def send(self, message):
        self._assert_connected()

        try:
            if not self._publishing_confirmed:
                self._channel.confirm_delivery()
                self._publishing_confirmed = True
            for routing_key in self._routing_keys:
                self._channel.basic_publish(
                    exchange=self._exchange_name,
                    routing_key=routing_key,
                    body=message,
                    mandatory=True,
                    properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent),
                )
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(
                f"Se perdió la conexión con el middleware al enviar el mensaje: {e}"
            ) from e
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareMessageError(
                f"Error enviando un mensaje al exchange '{self._exchange_name}': {e}"
            ) from e

    def run_in_consumer_thread(self, callback):
        self._assert_connected()
        self._connection.add_callback_threadsafe(callback)

    def process_events(self, time_limit=0):
        self._assert_connected()
        try:
            self._connection.process_data_events(time_limit=time_limit)
        except pika.exceptions.AMQPConnectionError as e:
            raise MessageMiddlewareDisconnectedError(
                f"Se perdió la conexión con el middleware al atender eventos: {e}"
            ) from e
        except pika.exceptions.AMQPError as e:
            raise MessageMiddlewareMessageError(
                f"Error atendiendo eventos del exchange '{self._exchange_name}': {e}"
            ) from e

    # Cierra la conexion con RabbitMQ.
    def close(self):
        if self._connection is None:
            return

        try:
            if self._connection.is_open:
                self._connection.close()
        except Exception as e:
            raise MessageMiddlewareCloseError(
                f"Error cerrando la conexión con el middleware: {e}"
            ) from e
        finally:
            self._connection = None
            self._channel = None
            self._consumer_tag = None

    # Falla si la conexion con RabbitMQ no esta abierta.
    def _assert_connected(self):
        if self._connection is None or not self._connection.is_open:
            raise MessageMiddlewareDisconnectedError(
                "La conexión con el middleware no está disponible"
            )

    # Cierra la conexion ignorando errores.
    def _close_quietly(self):
        try:
            self.close()
        except MessageMiddlewareCloseError:
            pass
