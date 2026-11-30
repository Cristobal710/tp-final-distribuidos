import logging
import os
import signal
import sys

from common.client_control import declare_client_control_queues, open_client_control_output
from common.middleware import MessageMiddlewareQueueRabbitMQ
from common.publisher import ReconnectingPublisher
from server import Server
from results import Results

SERVER_HOST = os.environ["SERVER_HOST"]
SERVER_PORT = int(os.environ["SERVER_PORT"])
GATEWAY_ID = int(os.environ["GATEWAY_ID"])
RABBITMQ_HOST = os.environ["RABBITMQ_HOST"]
CLASSIFICATION_QUEUE = os.environ["CLASSIFICATION_QUEUE"]
RESULTS_QUEUE_PREFIX = os.environ["RESULTS_QUEUE_PREFIX"]


def open_classification_queue():
    return ReconnectingPublisher(lambda: MessageMiddlewareQueueRabbitMQ(RABBITMQ_HOST, CLASSIFICATION_QUEUE))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
    classifier_amount = int(os.environ["CLASSIFIER_AMOUNT"])
    results = Results(
        lambda: MessageMiddlewareQueueRabbitMQ(RABBITMQ_HOST, f"{RESULTS_QUEUE_PREFIX}.{GATEWAY_ID}"),
        {1: classifier_amount, 2: classifier_amount,
         3: 1, 4: 1, 5: int(os.environ["COMPARATOR_AMOUNT"])},
        gateway_id=GATEWAY_ID,
        spool_directory=os.environ.get("Q2_SPOOL_DIR", "/data/q2_spool"),
        max_image_senders=int(os.environ.get("GATEWAY_MAX_IMAGE_SENDERS", "2")),
    )
    client_control_nodes = [name for name in os.environ["CLIENT_CONTROL_NODES"].split(",") if name]
    declare_client_control_queues(RABBITMQ_HOST, client_control_nodes)
    client_control = ReconnectingPublisher(lambda: open_client_control_output(RABBITMQ_HOST))
    server = Server(SERVER_HOST, SERVER_PORT, GATEWAY_ID, open_classification_queue, results, client_control)
    signal.signal(signal.SIGTERM, lambda signum, frame: server.stop())
    server.run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
