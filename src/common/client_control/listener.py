import logging
import os
import threading

from common.heartbeat import OK
from common.protocol import external, internal

EXCHANGE = "control_clientes"
ROUTING_KEY = "cliente"
STOP_SECONDS = 5
READY_POLL_SECONDS = 0.2


def client_control_queue(node):
    return f"{EXCHANGE}.{node}"


def declare_client_control_queues(host, nodes):
    import pika
    connection = pika.BlockingConnection(pika.ConnectionParameters(
        host=host, blocked_connection_timeout=30, socket_timeout=10, stack_timeout=30,
    ))
    try:
        channel = connection.channel()
        channel.exchange_declare(exchange=EXCHANGE, exchange_type="direct", durable=True)
        for node in nodes:
            channel.queue_declare(queue=client_control_queue(node), durable=True, exclusive=False, auto_delete=False)
            channel.queue_bind(exchange=EXCHANGE, queue=client_control_queue(node), routing_key=ROUTING_KEY)
    finally:
        connection.close()


def open_client_control_input(host, node):
    from common.middleware import MessageMiddlewareExchangeRabbitMQ
    return MessageMiddlewareExchangeRabbitMQ(host, EXCHANGE, [ROUTING_KEY], queue_name=client_control_queue(node))


def open_client_control_output(host):
    from common.middleware import MessageMiddlewareExchangeRabbitMQ
    return MessageMiddlewareExchangeRabbitMQ(host, EXCHANGE, [ROUTING_KEY])


def listen_client_control(heartbeat, on_abort, on_error, on_done=None):
    host, node = os.environ["RABBITMQ_HOST"], os.environ["HEARTBEAT_NAME"]
    return ClientControlListener(lambda: open_client_control_input(host, node), on_abort, on_error,
                                 on_done=on_done, ready=lambda: heartbeat.state == OK).start()


class ClientControlListener:

    def __init__(self, open_input, on_abort, on_error, *, on_done=None, ready=lambda: True):
        self._open_input = open_input
        self._on_abort = on_abort
        self._on_done = on_done
        self._on_error = on_error
        self._ready = ready
        self._input = None
        self._stopping = threading.Event()
        self._thread = threading.Thread(target=self._run, name="client-control", daemon=True)

    def start(self):
        self._thread.start()
        return self

    def stop(self):
        self._stopping.set()
        if self._input is not None:
            try:
                self._input.stop_consuming()
            except Exception:
                logging.exception("No se pudo detener el consumidor de control de clientes")

    def close(self):
        self.stop()
        self.join(STOP_SECONDS)

    def join(self, timeout=None):
        if self._thread.ident is not None:
            self._thread.join(timeout)

    def _run(self):
        while not self._ready():
            if self._stopping.wait(READY_POLL_SECONDS):
                return
        try:
            self._input = self._open_input()
            if not self._stopping.is_set():
                self._input.start_consuming(self._on_message)
        except Exception as error:
            if not self._stopping.is_set():
                logging.error("Se corto el consumidor de control de clientes: %s", error)
                self._on_error(error)
        finally:
            if self._input is not None:
                self._input.close()

    def _on_message(self, message, ack, nack):
        try:
            kind, value = internal.decode(message)
            if kind not in (internal.MsgType.CLIENT_ABORT, internal.MsgType.CLIENT_DONE):
                raise external.ProtocolError("El control de clientes solo recibe CLIENT_ABORT y CLIENT_DONE")
        except external.ProtocolError as error:
            logging.error("Control de cliente invalido descartado: %s", error)
            ack()
            return
        client_id, done = value["client_id"], lambda: self._ack(ack)
        try:
            if kind == internal.MsgType.CLIENT_ABORT:
                logging.info("Cliente %s: CLIENT_ABORT recibido", client_id)
                self._on_abort(client_id, done)
            elif self._on_done is not None:
                logging.info("Cliente %s: CLIENT_DONE recibido", client_id)
                self._on_done(client_id, message, done)
            else:
                done()
        except Exception as error:
            self._stopping.set()
            self._input.stop_consuming()
            self._on_error(error)

    def _ack(self, ack):
        try:
            self._input.run_in_consumer_thread(ack)
        except Exception:
            logging.warning("No se pudo confirmar un control de cliente; se va a recibir de nuevo")
