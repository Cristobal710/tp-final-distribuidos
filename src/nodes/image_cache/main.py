import argparse
from contextlib import ExitStack
import logging
import math
import os
import signal
import threading

from common.election import Bully, UdpTransport
from common.heartbeat import HeartbeatServer, OK, RECOVERING
from common.middleware import MessageMiddlewareQueueRabbitMQ, declare_control_queues, declare_q2_marker_routes
from common.publisher import ReconnectingPublisher
from nodes.image_cache.cache_service import ImageCacheService
from nodes.image_cache.cache_state import CacheStorage


def _positive_float(name, default):
    value = float(os.environ.get(name, default))
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"Invalid {name}")
    return value


def main(argv=None):
    parser = argparse.ArgumentParser(description='Q2 shared-volume elected image cache')
    parser.add_argument('--initialize', action='store_true', help='check/initialize the shared cache volume and exit')
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    logging.getLogger('pika').setLevel(logging.WARNING)
    directory = os.environ.get('CACHE_DATA_DIR', '/data/cache')
    require_mount = os.environ.get('CACHE_REQUIRE_MOUNT', '1') != '0'
    created = CacheStorage.initialize(directory, require_mount=require_mount)
    if created:
        logging.info('Initialized Q2 cache volume %s', directory)
    if args.initialize:
        logging.info('Q2 cache volume is ready: %s', directory)
        return 0
    storage = CacheStorage(directory, require_mount=require_mount)
    cache_id = int(os.environ.get('IMAGE_CACHE_ID', '0'))
    amount = int(os.environ.get('IMAGE_CACHE_AMOUNT', '1'))
    downloaders = int(os.environ.get('IMAGE_DOWNLOADER_AMOUNT', '1'))
    if amount < 1 or not 0 <= cache_id < amount or downloaders < 1:
        raise ValueError('Invalid image cache membership')
    host = os.environ.get('RABBITMQ_HOST', 'rabbitmq')
    request_queue = os.environ.get('Q2_CACHE_REQUEST_QUEUE', 'q2_cache_requests')
    controls = os.environ.get('CONTROL_EXCHANGE', 'control_image_downloader')
    gateway_ids = {int(value) for value in os.environ.get('GATEWAY_IDS', '0').split(',')}
    if not gateway_ids or min(gateway_ids) < 0:
        raise ValueError('Invalid gateway destinations')
    idle = _positive_float('IMAGE_TRANSFER_IDLE_SECONDS', '30')
    watchdog_seconds = _positive_float('CACHE_WATCHDOG_SECONDS', str(max(60.0, idle * 2)))
    transfer_port = int(os.environ.get('IMAGE_TRANSFER_PORT', '9100'))
    publisher_idle = _positive_float('PUBLISHER_IDLE_SECONDS', '30')
    with ExitStack() as cleanup:
        elected = threading.Event()
        heartbeat = HeartbeatServer(int(os.environ.get('HEARTBEAT_PORT', '9000')))
        heartbeat.set_state(RECOVERING)
        cleanup.callback(heartbeat.stop)
        transport = UdpTransport(int(os.environ.get('CACHE_ELECTION_PORT', '9001')))
        cleanup.callback(transport.close)
        election = Bully(cache_id, [f'image_cache_{index}' for index in range(amount)], transport,
                         ping_interval=_positive_float('PING_INTERVAL_SECONDS', '1'),
                         missed_pings=int(os.environ.get('MISSED_PINGS', '3')),
                         election_timeout=_positive_float('ELECTION_TIMEOUT_SECONDS', '2'),
                         on_elected=elected.set, on_demoted=elected.clear)
        service = ImageCacheService(
            storage,
            lambda: MessageMiddlewareQueueRabbitMQ(host, request_queue, exclusive=True),
            lambda replica: ReconnectingPublisher(
                lambda: MessageMiddlewareQueueRabbitMQ(host, f'{controls}.{replica}'), publisher_idle),
            lambda replica: (f'image_downloader_{replica}', transfer_port), elected,
            downloader_amount=downloaders, gateway_ids=gateway_ids,
            max_transfers=int(os.environ.get('CACHE_MAX_TRANSFERS', '2')),
            max_pending=int(os.environ.get('CACHE_MAX_PENDING_COMMANDS', '64')),
            idle_seconds=idle, on_ready=lambda ready: heartbeat.set_state(OK if ready else RECOVERING),
        )
        watchdog_stop = threading.Event()

        def watchdog():
            while not watchdog_stop.wait(min(1.0, watchdog_seconds / 4)):
                if not service.healthy(watchdog_seconds):
                    logging.critical('Cache state/transfer loop stopped making progress; exiting')
                    # Do not release the lock while a wedged file writer could still execute.
                    os._exit(1)

        def election_loop():
            try:
                election.run()
            except Exception:
                logging.exception('Cache election failed')
                service.stop()

        election_thread = threading.Thread(target=election_loop, name='cache-election')
        watchdog_thread = threading.Thread(target=watchdog, name='cache-watchdog', daemon=True)

        def stop(signum=None, frame=None):
            election.stop()
            service.stop()

        def shutdown():
            stop()
            watchdog_stop.set()
            for thread in (election_thread, watchdog_thread):
                if thread.ident is not None:
                    thread.join()

        cleanup.callback(shutdown)
        # Configuration and local storage are valid. Remain responsive while the
        # existing bounded RabbitMQ bootstrap waits; cleanup also covers its errors.
        heartbeat.start()
        declare_control_queues(host, controls, downloaders)
        declare_q2_marker_routes(host, gateway_ids,
                                exchange_name=os.environ.get('Q2_RESULT_MARKER_EXCHANGE', 'q2_result_markers'),
                                results_prefix=os.environ.get('RESULTS_QUEUE_PREFIX', 'resultados'),
                                cache_queue=request_queue)
        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        election_thread.start()
        watchdog_thread.start()
        service.run()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
