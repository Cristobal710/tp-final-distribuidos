import logging
import math
import os
import signal
import sys
from functools import partial
from pathlib import Path

from common.heartbeat import HeartbeatServer
from common.heartbeat.heartbeat_server import OK, RECOVERING
from common.middleware import MessageMiddlewareExchangeRabbitMQ, MessageMiddlewareQueueRabbitMQ, declare_control_queues
from common.protocol.external import MAX_VALUE_SIZE
from common.publisher import ReconnectingPublisher
from common.request_throttle import RequestThrottle
from common.storage import JsonlRecoveryLog, PayloadStore
from download import download_image
from image_cache import ImageCache
from image_downloader import ImageDownloader


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
    downloader_id = int(os.environ["IMAGE_DOWNLOADER_ID"])
    downloader_amount = int(os.environ["IMAGE_DOWNLOADER_AMOUNT"])
    timeout = float(os.environ["DOWNLOAD_TIMEOUT_SECONDS"])
    retry_delay = float(os.environ["DOWNLOAD_RETRY_SECONDS"])
    max_result_bytes = int(os.environ["MAX_RESULT_BYTES"])
    if (not 0 <= downloader_id < downloader_amount or not 0 < max_result_bytes <= MAX_VALUE_SIZE
            or not math.isfinite(timeout) or timeout <= 0 or not math.isfinite(retry_delay) or retry_delay < 0):
        raise ValueError("Configuracion invalida del descargador")
    heartbeat = HeartbeatServer(int(os.environ["HEARTBEAT_PORT"]))
    heartbeat.set_state(RECOVERING)
    heartbeat.start()
    try:
        host, exchange = os.environ["RABBITMQ_HOST"], os.environ["CONTROL_EXCHANGE"]
        idle_seconds = float(os.environ["PUBLISHER_IDLE_SECONDS"])
        declare_control_queues(host, exchange, downloader_amount)
        results_prefix = os.environ["RESULTS_QUEUE_PREFIX"]
        cache_dir = os.environ.get("IMAGE_CACHE_DIR", "/cache/q2")
        directory = Path(os.environ["DATA_DIR"])

        def open_results_queue(gateway_id):
            return ReconnectingPublisher(
                lambda: MessageMiddlewareQueueRabbitMQ(host, f"{results_prefix}.{gateway_id}"), idle_seconds)

        worker = ImageDownloader(
            downloader_id, lambda: MessageMiddlewareQueueRabbitMQ(host, os.environ["IMAGES_QUEUE"]),
            lambda: MessageMiddlewareExchangeRabbitMQ(host, exchange, [f"{exchange}.{downloader_id}"],
                                                      queue_name=f"{exchange}.{downloader_id}"),
            open_results_queue,
            partial(download_image, timeout=timeout, retry_delay=retry_delay, max_bytes=max_result_bytes,
                    throttle=RequestThrottle(float(os.environ.get("DOWNLOAD_INTERVAL_SECONDS", "0"))),
                    cache=ImageCache(cache_dir) if cache_dir else None),
            JsonlRecoveryLog(directory / "journal"), PayloadStore(directory / "payloads", max_result_bytes),
            max_result_bytes=max_result_bytes, max_pending_batches=int(os.environ["MAX_PENDING_BATCHES"]),
            max_pending_bytes=int(os.environ["OUTBOX_MAX_PENDING_BYTES"]),
            status_retry_seconds=float(os.environ["Q2_STATUS_RETRY_SECONDS"]), results_prefix=results_prefix,
            recovered=lambda: heartbeat.set_state(OK),
        )
        signal.signal(signal.SIGTERM, lambda signum, frame: worker.stop())
        worker.run()
    finally:
        heartbeat.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
