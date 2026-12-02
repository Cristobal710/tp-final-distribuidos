import logging
import os
import signal
import sys
from functools import partial
from pathlib import Path

from common.client_control import listen_client_control
from common.heartbeat import HeartbeatServer
from common.heartbeat.heartbeat_server import OK, RECOVERING
from common.middleware import (MessageMiddlewareExchangeRabbitMQ, MessageMiddlewareQueueRabbitMQ,
                               MessageMiddlewareMarkerRabbitMQ, declare_control_queues)
from common.publisher import ReconnectingPublisher
from common.request_throttle import RequestThrottle
from common.storage import JsonlRecoveryLog, ImageStore
from cache_client import CacheClient
from download import download_image
from image_downloader import ImageDownloader


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
    downloader_id = int(os.environ["IMAGE_DOWNLOADER_ID"])
    downloader_amount = int(os.environ["IMAGE_DOWNLOADER_AMOUNT"])
    if not 0 <= downloader_id < downloader_amount:
        raise ValueError("Identidad invalida del descargador")
    heartbeat = HeartbeatServer(int(os.environ.get("HEARTBEAT_PORT", "9000")))
    heartbeat.set_state(RECOVERING)
    heartbeat.start()
    cache = None
    try:
        host = os.environ["RABBITMQ_HOST"]
        exchange = os.environ.get("CONTROL_EXCHANGE", "control_image_downloader")
        declare_control_queues(host, exchange, downloader_amount)
        results_prefix = os.environ.get("RESULTS_QUEUE_PREFIX", "resultados")
        cache_queue = os.environ.get("Q2_CACHE_REQUEST_QUEUE", "q2_cache_requests")
        marker_exchange = os.environ.get("Q2_RESULT_MARKER_EXCHANGE", "q2_result_markers")
        directory = Path(os.environ.get("DATA_DIR", "/data"))
        images = ImageStore(directory / "images")
        cache_publisher = ReconnectingPublisher(lambda: MessageMiddlewareQueueRabbitMQ(host, cache_queue))
        cache = CacheClient(downloader_id, cache_publisher, images,
                            port=int(os.environ.get("IMAGE_TRANSFER_PORT", "9100")),
                            rpc_timeout=float(os.environ.get("CACHE_RPC_TIMEOUT_SECONDS", "5")),
                            idle_timeout=float(os.environ.get("IMAGE_TRANSFER_IDLE_SECONDS", "30")))

        def open_results_queue(gateway_id):
            return ReconnectingPublisher(lambda: MessageMiddlewareQueueRabbitMQ(host, f"{results_prefix}.{gateway_id}"))

        def open_marker_queue(gateway_id):
            return ReconnectingPublisher(
                lambda: MessageMiddlewareMarkerRabbitMQ(host, gateway_id, exchange_name=marker_exchange,
                                                        results_prefix=results_prefix, cache_queue=cache_queue))

        worker = ImageDownloader(
            downloader_id, lambda: MessageMiddlewareQueueRabbitMQ(host, os.environ.get("IMAGES_QUEUE", "imagenes")),
            lambda: MessageMiddlewareExchangeRabbitMQ(host, exchange, [f"{exchange}.{downloader_id}"],
                                                      queue_name=f"{exchange}.{downloader_id}"),
            open_results_queue,
            partial(download_image, connect_timeout=float(os.environ.get("HTTP_CONNECT_TIMEOUT_SECONDS", "10")),
                    read_idle_timeout=float(os.environ.get("HTTP_READ_IDLE_TIMEOUT_SECONDS", "30")),
                    throttle=RequestThrottle(float(os.environ.get("DOWNLOAD_INTERVAL_SECONDS", "0")))),
            JsonlRecoveryLog(directory / "journal"), images,
            cache=cache, open_marker_queue=open_marker_queue,
            max_pending_batches=int(os.environ.get("MAX_PENDING_BATCHES", "2")),
            chunk_bytes=int(os.environ.get("IMAGE_CHUNK_BYTES", "65536")),
            results_prefix=results_prefix, recovered=lambda: heartbeat.set_state(OK),
        )
        signal.signal(signal.SIGTERM, lambda signum, frame: worker.stop())
        signal.signal(signal.SIGINT, lambda signum, frame: worker.stop())
        client_control = listen_client_control(heartbeat, worker.abort, worker._fail, worker.client_done)
        try:
            worker.run()
        finally:
            client_control.close()
    finally:
        if cache is not None:
            cache.close()
        heartbeat.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
