import logging
import os
import signal
import sys

from common.middleware import MessageMiddlewareQueueRabbitMQ, MessageMiddlewareExchangeRabbitMQ, declare_control_queues
from common.publisher import ReconnectingPublisher
from completion_notifier import CompletionNotifier
from server import Server
from results import Results

SERVER_HOST = os.environ["SERVER_HOST"]
SERVER_PORT = int(os.environ["SERVER_PORT"])
GATEWAY_ID = int(os.environ["GATEWAY_ID"])
RABBITMQ_HOST = os.environ["RABBITMQ_HOST"]
CLASSIFICATION_QUEUE = os.environ["CLASSIFICATION_QUEUE"]
RESULTS_QUEUE_PREFIX = os.environ["RESULTS_QUEUE_PREFIX"]


# Abre una conexion propia por cliente a la cola de clasificacion.
def open_classification_queue():
    return ReconnectingPublisher(
        lambda: MessageMiddlewareQueueRabbitMQ(RABBITMQ_HOST, CLASSIFICATION_QUEUE),
        float(os.environ.get("PUBLISHER_IDLE_SECONDS", "30")),
    )


# Levanta el gateway y lo apaga limpio ante SIGTERM.
def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
    classifier_amount = int(os.environ["CLASSIFIER_AMOUNT"])
    downloader_amount = int(os.environ["IMAGE_DOWNLOADER_AMOUNT"])
    groups = [(os.environ["CLASSIFIER_CONTROL_EXCHANGE"], classifier_amount),
              (os.environ["FILTER_CONTROL_EXCHANGE"], int(os.environ["FILTER_BIOGRAPHY_AMOUNT"])),
              (os.environ["DOWNLOADER_CONTROL_EXCHANGE"], downloader_amount)]
    publishers = {}
    for exchange, amount in groups:
        declare_control_queues(RABBITMQ_HOST, exchange, amount)
        for i in range(amount):
            route = f"{exchange}.{i}"
            publishers[route] = ReconnectingPublisher(
                lambda exchange=exchange, route=route: MessageMiddlewareExchangeRabbitMQ(RABBITMQ_HOST, exchange, [route]),
                float(os.environ.get("PUBLISHER_IDLE_SECONDS", "30")))
    notifier = CompletionNotifier(GATEWAY_ID, publishers,
                                  downloader_exchange=os.environ["DOWNLOADER_CONTROL_EXCHANGE"])
    results = Results(
        lambda: MessageMiddlewareQueueRabbitMQ(RABBITMQ_HOST, f"{RESULTS_QUEUE_PREFIX}.{GATEWAY_ID}"),
        {1: int(os.environ["CLASSIFIER_AMOUNT"]), 2: classifier_amount,
         3: 1, 4: 1, 5: int(os.environ["COMPARATOR_AMOUNT"])},
        completion_notifier=notifier, gateway_id=GATEWAY_ID, downloader_amount=downloader_amount,
    )
    server = Server(SERVER_HOST, SERVER_PORT, GATEWAY_ID, open_classification_queue, results)
    signal.signal(signal.SIGTERM, lambda signum, frame: server.stop())
    server.run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
