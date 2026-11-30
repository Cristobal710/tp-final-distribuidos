import logging
import os
import signal
import sys

from classifier import Classifier
from common.client_control import listen_client_control
from common.heartbeat import HeartbeatServer
from common.heartbeat.heartbeat_server import OK, RECOVERING
from common.middleware import MessageMiddlewareExchangeRabbitMQ, MessageMiddlewareQueueRabbitMQ, declare_control_queues
from common.publisher import ReconnectingPublisher
from common.storage import JsonlRecoveryLog

CLASSIFIER_ID = int(os.environ["CLASSIFIER_ID"])
CLASSIFIER_AMOUNT = int(os.environ["CLASSIFIER_AMOUNT"])
RABBITMQ_HOST = os.environ["RABBITMQ_HOST"]
CLASSIFICATION_QUEUE = os.environ["CLASSIFICATION_QUEUE"]
CONTROL_EXCHANGE = os.environ["CONTROL_EXCHANGE"]
TEXT_QUEUE = os.environ["TEXT_QUEUE"]
BIO_QUEUE = os.environ["BIO_QUEUE"]
RESULTS_QUEUE_PREFIX = os.environ["RESULTS_QUEUE_PREFIX"]


# Arma un publicador que abre la cola de salida recien cuando la usa y mantiene sus heartbeats entre envios.
def publisher_of(queue_name):
    return ReconnectingPublisher(lambda: MessageMiddlewareQueueRabbitMQ(RABBITMQ_HOST, queue_name))


# Abre la cola de resultados de un gateway.
def open_results_queue(gateway_id):
    return publisher_of(f"{RESULTS_QUEUE_PREFIX}.{gateway_id}")


# Levanta el clasificador con sus colas y el exchange de control y lo apaga limpio ante SIGTERM.
def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
    if not 0 <= CLASSIFIER_ID < CLASSIFIER_AMOUNT:
        raise ValueError("Identidad del clasificador fuera del grupo configurado")
    heartbeat = HeartbeatServer(int(os.environ["HEARTBEAT_PORT"]))
    heartbeat.set_state(RECOVERING)
    heartbeat.start()
    declare_control_queues(RABBITMQ_HOST, CONTROL_EXCHANGE, CLASSIFIER_AMOUNT)
    open_classification_queue = lambda: MessageMiddlewareQueueRabbitMQ(RABBITMQ_HOST, CLASSIFICATION_QUEUE)
    open_control_input = lambda: MessageMiddlewareExchangeRabbitMQ(
        RABBITMQ_HOST, CONTROL_EXCHANGE, [f"{CONTROL_EXCHANGE}.{CLASSIFIER_ID}"],
        queue_name=f"{CONTROL_EXCHANGE}.{CLASSIFIER_ID}",
    )
    control_outputs = {
        f"{CONTROL_EXCHANGE}.{i}": ReconnectingPublisher(
            lambda i=i: MessageMiddlewareExchangeRabbitMQ(
                RABBITMQ_HOST, CONTROL_EXCHANGE, [f"{CONTROL_EXCHANGE}.{i}"])
        ) for i in range(CLASSIFIER_AMOUNT)
    }
    text_queue = publisher_of(TEXT_QUEUE)
    bio_queue = publisher_of(BIO_QUEUE)
    classifier = Classifier(
        CLASSIFIER_ID, open_classification_queue, open_control_input, control_outputs,
        text_queue, bio_queue, open_results_queue, JsonlRecoveryLog(os.environ["DATA_DIR"]),
        max_pending_bytes=int(os.environ["OUTBOX_MAX_PENDING_BYTES"]),
        recovered=lambda: heartbeat.set_state(OK),
    )
    signal.signal(signal.SIGTERM, lambda signum, frame: classifier.stop())
    client_control = listen_client_control(heartbeat, classifier.abort, classifier._fail, classifier.client_done)
    try:
        classifier.run()
    finally:
        client_control.close()
        heartbeat.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
