import os
import socket
import tempfile
import threading
import unittest
from unittest.mock import patch

from common.heartbeat import HeartbeatServer
try:
    import pika
except ImportError:
    pika = None
else:
    from nodes.image_cache import main as cache_main


@unittest.skipIf(pika is None, "requires the cache's pika dependency")
class ImageCacheStartupTest(unittest.TestCase):
    def test_blocked_broker_bootstrap_answers_recovering_and_cleans_up_on_failure(self):
        entered, release = threading.Event(), threading.Event()
        servers, failures = [], []

        def heartbeat(port):
            server = HeartbeatServer(port, host='127.0.0.1')
            servers.append(server)
            return server

        def declare(*args, **kwargs):
            entered.set()
            if not release.wait(5):
                raise AssertionError('Test did not release broker bootstrap')
            raise ConnectionError('broker unavailable')

        def run():
            try:
                cache_main.main([])
            except Exception as error:
                failures.append(error)

        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {
            'CACHE_DATA_DIR': directory, 'CACHE_REQUIRE_MOUNT': '0',
            'HEARTBEAT_PORT': '0', 'CACHE_ELECTION_PORT': '0',
        }), patch.object(cache_main, 'HeartbeatServer', heartbeat), \
                patch.object(cache_main, 'declare_control_queues', declare):
            worker = threading.Thread(target=run)
            worker.start()
            try:
                self.assertTrue(entered.wait(5), failures)
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
                    probe.settimeout(2)
                    probe.sendto(b'PING startup', ('127.0.0.1', servers[0].port))
                    self.assertEqual(probe.recvfrom(1024)[0], b'PONG startup recuperando')
            finally:
                release.set()
                worker.join(5)
            self.assertFalse(worker.is_alive())
            self.assertEqual(len(failures), 1)
            self.assertIsInstance(failures[0], ConnectionError)
            self.assertFalse(servers[0]._thread.is_alive())
            self.assertEqual(servers[0]._socket.fileno(), -1)

    def test_invalid_local_configuration_never_starts_heartbeat_or_broker(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {
            'CACHE_DATA_DIR': directory, 'CACHE_REQUIRE_MOUNT': '0',
            'IMAGE_CACHE_AMOUNT': '0',
        }), patch.object(cache_main, 'HeartbeatServer') as heartbeat, \
                patch.object(cache_main, 'declare_control_queues') as broker:
            with self.assertRaises(ValueError):
                cache_main.main([])
            heartbeat.assert_not_called()
            broker.assert_not_called()
