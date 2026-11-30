import http.client
import json
import threading
import unittest
from unittest.mock import patch

from monitor import Monitor, FOLLOWER
from status_server import StatusServer
from tests.test_monitor import Clock, FakeTransport


class MonitorStatusTests(unittest.TestCase):
    def fixture(self):
        clock, transport, restarts = Clock(), FakeTransport(), []
        monitor = Monitor(0, ['monitor_0', 'monitor_1'], ['worker_0'], transport,
                          restarts.append, clock=clock, missed_pings=2, grace_seconds=0)
        return monitor, clock, transport, restarts

    def observe(self, monitor, state='ok'):
        monitor.handle(f'PONG worker_0:1 {state}'.encode(), ('127.0.0.1', 9000))
        monitor._publish_status(force=True)

    def test_existing_recovery_reply_is_retained_without_outbound_messages(self):
        monitor, clock, transport, _ = self.fixture()
        monitor._become_leader()
        before = list(transport.sent)
        self.observe(monitor, 'recuperando')
        worker = monitor.status_snapshot.read()['nodes']['worker_0']
        self.assertEqual(worker['state'], 'recuperando')
        self.assertTrue(worker['observed_in_generation'])
        self.assertEqual(worker['heartbeat_age_seconds'], 0)
        self.assertEqual(transport.sent, before)

    def test_new_leader_and_followers_do_not_reuse_old_worker_observations(self):
        monitor, clock, _, _ = self.fixture()
        monitor._become_leader()
        self.observe(monitor)
        first = monitor.status_snapshot.read()
        monitor._on_coordinator(1)
        monitor._publish_status(force=True)
        follower = monitor.status_snapshot.read()
        self.assertFalse(follower['nodes']['worker_0']['observed_in_generation'])
        self.assertIsNone(follower['nodes']['worker_0']['state'])
        clock.now += 1
        monitor._become_leader()
        second = monitor.status_snapshot.read()
        self.assertGreater(second['leadership_generation'], first['leadership_generation'])
        self.assertFalse(second['nodes']['worker_0']['observed_in_generation'])
        self.observe(monitor)
        self.assertTrue(monitor.status_snapshot.read()['nodes']['worker_0']['observed_in_generation'])

    def test_read_returns_detached_snapshot_and_rejects_unknown_nodes(self):
        monitor, _, _, _ = self.fixture()
        monitor._become_leader()
        self.observe(monitor)
        monitor.handle(b'PONG foreign:1 ok', ('127.0.0.1', 9000))
        value = monitor.status_snapshot.read()
        value['nodes']['worker_0']['state'] = 'changed'
        self.assertEqual(monitor.status_snapshot.read()['nodes']['worker_0']['state'], 'ok')
        self.assertNotIn('foreign', monitor.status_snapshot.read()['nodes'])

    def test_status_requests_preserve_heartbeat_output_and_restart_decisions(self):
        def scenario(read_status):
            monitor, clock, transport, restarts = self.fixture()
            monitor._become_leader()
            for offset in (0, 1, 2.1, 3.2, 4.3, 5.4):
                clock.now = 100 + offset
                if read_status:
                    for _ in range(20):
                        monitor.status_snapshot.read()
                monitor.tick()
            monitor.stop()
            return transport.sent, restarts
        baseline = scenario(False)
        self.assertTrue(baseline[0])
        self.assertTrue(baseline[1])
        self.assertEqual(scenario(True), baseline)

    def test_snapshot_failure_does_not_stop_supervision(self):
        monitor, _, transport, _ = self.fixture()
        monitor._become_leader()
        transport.take()
        with patch.object(monitor.status_snapshot, 'publish', side_effect=RuntimeError('fixture failure')):
            with self.assertLogs(level='ERROR'):
                monitor._publish_status(force=True)
            monitor.tick()
        self.assertTrue(transport.sent)

    def test_http_exposes_frozen_loop_age_and_is_read_only(self):
        monitor, clock, transport, _ = self.fixture()
        monitor._become_leader()
        self.observe(monitor)
        server = StatusServer(monitor.status_snapshot, host='127.0.0.1', port=0).start()
        before = list(transport.sent)
        try:
            clock.now += 12.5
            for method, path, expected in [('GET', '/status', 200), ('POST', '/status', 405),
                                           ('DELETE', '/status', 405), ('GET', '/missing', 404)]:
                connection = http.client.HTTPConnection('127.0.0.1', server.port, timeout=3)
                try:
                    connection.request(method, path)
                    response = connection.getresponse()
                    body = json.loads(response.read())
                    self.assertEqual(response.status, expected)
                    if expected == 200:
                        self.assertEqual(body['snapshot_age_seconds'], 12.5)
                        self.assertEqual(body['last_tick_age_seconds'], 12.5)
                        self.assertEqual(body['nodes']['worker_0']['heartbeat_age_seconds'], 12.5)
                    self.assertEqual(response.getheader('Cache-Control'), 'no-store')
                finally:
                    connection.close()
            self.assertEqual(transport.sent, before)
        finally:
            server.close()
            server.close()

    def test_stop_is_visible(self):
        monitor, _, _, _ = self.fixture()
        monitor.stop()
        self.assertTrue(monitor.status_snapshot.read()['stopping'])

    def test_stop_can_interrupt_snapshot_publication_without_deadlock(self):
        monitor, _, _, _ = self.fixture()
        finished = threading.Event()
        def interrupted_publication():
            with monitor.status_snapshot._lock:
                monitor.stop()
            finished.set()
        thread = threading.Thread(target=interrupted_publication, daemon=True)
        thread.start()
        self.assertTrue(finished.wait(1), 'Shutdown must support reentrant publication from a signal handler')
        thread.join(timeout=1)
