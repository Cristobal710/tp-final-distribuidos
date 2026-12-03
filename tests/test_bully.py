from collections import deque
import socket
import unittest
from unittest.mock import Mock

from common.election import Bully, FOLLOWER, LEADER
from common.election.bully import MAX_RECEIVE_BATCH
from common.election.transport import UdpTransport


class BullyHeartbeatTest(unittest.TestCase):
    def test_cache_peer_does_not_answer_for_a_reused_address(self):
        transport = Mock()
        election = Bully(1, ['image_cache_0', 'image_cache_1'], transport)
        address = ('127.0.0.1', 9001)

        election.handle(b'PING image_cache_0:7', address)
        transport.reply.assert_not_called()
        election.handle(b'PING image_cache_1:8', address)
        transport.reply.assert_called_once_with(address, b'PONG image_cache_1:8 ok')


class BullyGroupTest(unittest.TestCase):
    def group(self, count):
        self.now = 0.0
        self.nodes, self.messages, self.transitions, self.alive = {}, [], [], set(range(count))
        names = [f'node_{node}' for node in range(count)]
        test = self

        class Transport:
            def __init__(self, node):
                self.node = node

            def send(self, name, payload):
                test.messages.append((self.node, int(name.split('_')[1]), payload))

            def reply(self, address, payload):
                test.messages.append((self.node, address[0], payload))

            def wake(self):
                pass

        def create(node):
            election = Bully(node, names, Transport(node), clock=lambda: self.now,
                             on_elected=lambda: self.transitions.append(('elected', node)),
                             on_demoted=lambda: self.transitions.append(('demoted', node)))
            self.nodes[node] = election
            election.start()
            return election

        self.create = create
        for node in range(count):
            create(node)
        self.advance(5)

    def advance(self, seconds):
        for _ in range(seconds * 10):
            self.now += 0.1
            for node in sorted(self.alive):
                self.nodes[node].tick()
            while self.messages:
                source, destination, message = self.messages.pop(0)
                if source in self.alive and destination in self.alive:
                    self.nodes[destination].handle(message, (source, 9001))

    def test_configured_groups_elect_highest_and_replace_failed_leader(self):
        for amount in (1, 2, 3, 5):
            with self.subTest(amount=amount):
                self.group(amount)
                self.assertEqual([node for node in self.alive if self.nodes[node].role == LEADER], [amount - 1])
                if amount > 1:
                    self.alive.remove(amount - 1)
                    self.advance(12)
                    self.assertEqual([node for node in self.alive if self.nodes[node].role == LEADER], [amount - 2])
                    self.alive.add(amount - 1)
                    self.create(amount - 1)
                    self.advance(5)
                    self.assertEqual(self.nodes[amount - 2].role, FOLLOWER)
                    self.assertIn(('demoted', amount - 2), self.transitions)
                    self.assertEqual(self.nodes[amount - 1].role, LEADER)


class BullyReceiveLoopTest(unittest.TestCase):
    """Exercise the real receive/expiry loop rather than calling tick directly."""

    def election(self, transport, workers):
        self.now = 0.0
        test = self

        class ObservedBully(Bully):
            def __init__(self):
                super().__init__(0, ['node_0'], transport, clock=lambda: test.now)
                self.expired, self.ticks = [], 0
                self.decided = False

            def _became_leader(self, now):
                self._last_seen.update((name, now) for name in workers)

            def _leader_tick(self, now):
                if not self._receive_backlog:
                    self.expired = [name for name in workers if now - self._last_seen[name] > self._timeout]
                    self.decided = True

            def tick(self):
                self.ticks += 1
                super().tick()
                if self.decided:
                    self.stop()

        return ObservedBully()

    def queued_transport(self, replies):
        test = self

        class QueuedTransport:
            def __init__(self):
                self.queue = deque(replies)
                self.waits, self.polls = 0, 0

            def receive(self, timeout):
                self.waits += 1
                # Simulate being scheduled only after replies accumulated.
                test.now = 4.1 if self.waits == 1 else test.now + timeout
                return self.queue.popleft() if self.queue else None

            def receive_nowait(self):
                self.polls += 1
                return self.queue.popleft() if self.queue else None

            def send(self, name, payload):
                pass

            def reply(self, address, payload):
                pass

            def wake(self):
                pass

        return QueuedTransport()

    @staticmethod
    def replies(workers):
        return [(f'PONG {name}:1 ok'.encode(), ('127.0.0.1', 9000)) for name in workers]

    def test_healthy_backlog_is_drained_before_any_expiry(self):
        for count in (50, MAX_RECEIVE_BATCH, MAX_RECEIVE_BATCH + 50):
            with self.subTest(count=count):
                workers = [f'worker_{index}' for index in range(count)]
                transport = self.queued_transport(self.replies(workers))
                election = self.election(transport, workers)
                election.run()
                self.assertEqual(election.expired, [])
                self.assertGreaterEqual(election.ticks, 1)
                self.assertLessEqual(self.now, 5.1)
                self.assertFalse(transport.queue)

    def test_silent_worker_still_expires_after_healthy_backlog(self):
        workers = [f'worker_{index}' for index in range(MAX_RECEIVE_BATCH + 1)]
        election = self.election(self.queued_transport(self.replies(workers[:-1])), workers)
        election.run()
        self.assertEqual(election.expired, [workers[-1]])

    def test_stop_during_blocking_receive_never_runs_expiry(self):
        transport = self.queued_transport([])
        election = self.election(transport, ['worker'])

        def stop_while_waiting(timeout):
            self.now = 4.1
            election.stop()
            return None

        transport.receive = stop_while_waiting
        election.run()
        self.assertEqual(election.ticks, 0)

    def test_stop_during_nonblocking_drain_never_dispatches_the_next_message(self):
        transport = self.queued_transport(self.replies(['worker']))
        election = self.election(transport, ['worker'])

        def stop_while_polling():
            election.stop()
            return b'PONG should-not-be-handled:1 ok', ('127.0.0.1', 9000)

        transport.receive_nowait = stop_while_polling
        election.run()
        self.assertEqual(election.ticks, 0)
        self.assertNotIn('should-not-be-handled', election._last_seen)

    def test_sustained_backlog_keeps_probes_running_and_stop_responsive(self):
        self.now = 0.0
        test = self

        class BusyTransport:
            def __init__(self):
                self.polls, self.waits = 0, 0
                self.sent = []

            def receive(self, timeout):
                self.waits += 1
                return b'COORDINATOR 1', ('127.0.0.1', 9000)

            def receive_nowait(self):
                self.polls += 1
                test.now = self.polls / 100
                if self.polls == MAX_RECEIVE_BATCH * 3:
                    election.stop()
                # The queue never becomes empty, even after the leader's
                # deadline. Each batch must still run scheduled PINGs.
                return b'PING busy', ('127.0.0.1', 9000)

            def send(self, name, payload):
                self.sent.append((name, payload))

            def reply(self, address, payload):
                pass

            def wake(self):
                pass

        transport = BusyTransport()
        election = Bully(0, ['node_0', 'node_1'], transport, clock=lambda: self.now)
        election.run()
        probes = [payload for _, payload in transport.sent if payload.startswith(b'PING ')]
        elections = [payload for _, payload in transport.sent if payload.startswith(b'ELECTION ')]
        self.assertGreaterEqual(len(probes), 3)
        self.assertEqual(len(elections), 1)
        self.assertGreater(self.now, election._timeout)
        self.assertEqual(election.role, FOLLOWER)
        self.assertEqual(transport.waits, 1)
        self.assertEqual(transport.polls, MAX_RECEIVE_BATCH * 3)

    def test_real_udp_backlog_does_not_expire_healthy_workers(self):
        transport = UdpTransport(0, host='127.0.0.1')
        self.addCleanup(transport.close)
        peer = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(peer.close)
        workers = [f'worker_{index}' for index in range(50)]
        for body, _ in self.replies(workers):
            peer.sendto(body, transport._socket.getsockname())
        election = self.election(transport, workers)
        receive = transport.receive

        def delayed_receive(timeout):
            self.now = 4.1
            return receive(timeout)

        transport.receive = delayed_receive
        election.run()
        self.assertEqual(election.expired, [])
        self.assertEqual(election.ticks, 1)


if __name__ == '__main__':
    unittest.main()
