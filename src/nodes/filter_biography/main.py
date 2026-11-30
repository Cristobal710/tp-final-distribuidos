import logging
import os
import signal
import sys

from common.client_control import listen_client_control
from common.heartbeat import HeartbeatServer
from common.heartbeat.heartbeat_server import OK, RECOVERING
from common.middleware import MessageMiddlewareExchangeRabbitMQ, MessageMiddlewareQueueRabbitMQ, declare_control_queues
from common.publisher import ReconnectingPublisher
from common.storage import JsonlRecoveryLog
from filter_biography import FilterBiography


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
    filter_id = int(os.environ["FILTER_BIOGRAPHY_ID"])
    filter_amount = int(os.environ["FILTER_BIOGRAPHY_AMOUNT"])
    if not 0 <= filter_id < filter_amount:
        raise ValueError("Identidad del filtro invalida")
    heartbeat = HeartbeatServer(int(os.environ["HEARTBEAT_PORT"]))
    heartbeat.set_state(RECOVERING)
    heartbeat.start()
    try:
        host, exchange = os.environ["RABBITMQ_HOST"], os.environ["CONTROL_EXCHANGE"]
        declare_control_queues(host, exchange, filter_amount)

        def publisher(queue):
            return ReconnectingPublisher(lambda: MessageMiddlewareQueueRabbitMQ(host, queue))

        worker = FilterBiography(
            filter_id, lambda: MessageMiddlewareQueueRabbitMQ(host, os.environ["BIO_QUEUE"]),
            lambda: MessageMiddlewareExchangeRabbitMQ(host, exchange, [f"{exchange}.{filter_id}"],
                                                      queue_name=f"{exchange}.{filter_id}"),
            publisher(os.environ["IMAGES_QUEUE"]),
            lambda gateway: publisher(f"{os.environ['RESULTS_QUEUE_PREFIX']}.{gateway}"),
            JsonlRecoveryLog(os.environ["DATA_DIR"]),
            max_rows=int(os.environ["MAX_BATCH_ROWS"]), max_bytes=int(os.environ["MAX_BATCH_BYTES"]),
            max_pending_bytes=int(os.environ["OUTBOX_MAX_PENDING_BYTES"]),
            results_prefix=os.environ["RESULTS_QUEUE_PREFIX"], images_queue=os.environ["IMAGES_QUEUE"],
            recovered=lambda: heartbeat.set_state(OK),
        )
        signal.signal(signal.SIGTERM, lambda signum, frame: worker.stop())
        client_control = listen_client_control(heartbeat, worker.abort, worker._fail, worker.client_done)
        try:
            worker.run()
        finally:
            client_control.close()
    finally:
        heartbeat.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
