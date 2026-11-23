import socket
import threading
import unittest
from unittest.mock import Mock, patch

from common.protocol import external, internal
from results import Results
from tests.q2_fakes import noop, source_control


class Q2GatewayTest(unittest.TestCase):
    def setUp(self):
        self.gateway_socket, self.client = socket.socketpair()
        self.addCleanup(self.gateway_socket.close)
        self.addCleanup(self.client.close)
        self.client.settimeout(0.1)
        self.notifier = Mock()
        self.gateway = Results(lambda: None, {q: 1 for q in range(1, 6)}, self.notifier, downloader_amount=2)
        self.session = self.gateway.register("c", self.gateway_socket)

    def deliver(self, body):
        ack = Mock()
        self.gateway._on_message(body, ack, noop)
        ack.assert_called_once()

    def status(self, client="c", job="b0:b:i0", downloader=0):
        request = internal.encode_q2_status_request(client, 0, job, downloader, "boot:1")
        return internal.decode(self.gateway._q2_status(internal.decode(request)[1]))[1]

    def complete_q2(self):
        self.deliver(internal.encode_q2_manifest("c", 0, "b0:b", 1))
        self.deliver(source_control("c"))

    def test_first_success_bytes_win_before_after_done_and_unregister(self):
        first = internal.encode_q2_outcome("c", 0, "b0:b:i0", "success", [["name", "url", [1, 2]]])
        self.deliver(first)
        self.assertEqual(external.receive_message(self.client), (external.MsgType.RESULTS, {"query": 2, "rows": [["name", "url", [1, 2]]]}))
        self.deliver(internal.encode_q2_outcome("c", 0, "b0:b:i0", "skip", reason="404"))
        self.complete_q2()
        self.assertEqual(external.receive_message(self.client), (external.MsgType.QUERY_DONE, {"query": 2}))
        self.deliver(internal.encode_q2_outcome("c", 0, "b0:b:i0", "success", [["name", "url", [9]]]))
        self.assertEqual(self.status()["outcome"], "success")
        with self.session.lock:
            self.session.input_finished = True
            self.session.finished_queries.update((1, 3, 4, 5))
            self.gateway._maybe_finish(self.session)
        self.assertEqual(external.receive_message(self.client), (external.MsgType.ALL_DONE, None))
        self.gateway.unregister("c")
        self.deliver(first)
        self.assertEqual(self.status()["status"], "CLIENT_DONE")
        with self.assertRaises(socket.timeout):
            self.client.recv(1)
        self.notifier.submit.assert_called_once_with("c")

    def test_skip_wins_and_never_sends_empty_result(self):
        self.deliver(internal.encode_q2_outcome("c", 0, "b0:b:i0", "skip", reason="404"))
        self.deliver(internal.encode_q2_outcome("c", 0, "b0:b:i0", "success", [[None, None, [1]]]))
        self.complete_q2()
        self.assertEqual(external.receive_message(self.client), (external.MsgType.QUERY_DONE, {"query": 2}))
        self.assertEqual(self.status()["outcome"], "skip")
        with self.assertRaises(socket.timeout):
            self.client.recv(1)

    def test_invalid_bytes_do_not_resolve_job_and_failed_or_unknown_is_not_done(self):
        value = dict(type=5, client_id="c", gateway_id=0, query=2, msg_id="b0:b:i0:q2",
                     outcome="success", rows=[[None, None, [999]]])
        self.deliver(external.serialize(value))
        self.assertEqual(self.status()["status"], "MISSING")
        self.assertEqual(self.status("unknown")["status"], "UNKNOWN_CLIENT")
        self.gateway_socket.close()
        self.deliver(internal.encode_q2_outcome("c", 0, "b0:b:i0", "success", [[None, None, [1]]]))
        self.assertEqual(self.status()["status"], "FAILED")
        self.assertEqual(self.session.trackers[2].outcomes, {})
        self.gateway.unregister("c")
        self.assertEqual(self.status()["status"], "FAILED")

    def test_status_request_queues_reply_before_ack_and_validates_route(self):
        body = internal.encode_q2_status_request("c", 0, "b0:b:i0", 1, "boot:1")
        events = []
        self.notifier.submit_reply.side_effect = lambda *args: events.append("reply")
        self.gateway._on_message(body, lambda: events.append("ack"), noop)
        self.assertEqual(events, ["reply", "ack"])
        with self.assertRaises(external.ProtocolError):
            self.status(downloader=2)

    def test_status_observation_waits_for_atomic_client_send(self):
        entered, release, status_started, status_finished = [threading.Event() for _ in range(4)]
        observed = []
        original = external.send_message

        def send(*args):
            entered.set()
            release.wait(3)
            return original(*args)

        def lookup():
            status_started.set()
            observed.append(self.status())
            status_finished.set()

        body = internal.encode_q2_outcome("c", 0, "b0:b:i0", "success", [[None, None, [1]]])
        with patch.object(external, "send_message", side_effect=send):
            delivery = threading.Thread(target=self.deliver, args=(body,))
            delivery.start()
            self.assertTrue(entered.wait(1))
            query = threading.Thread(target=lookup)
            query.start()
            self.assertTrue(status_started.wait(1))
            self.assertFalse(status_finished.is_set())
            release.set()
            delivery.join(3)
            query.join(3)
        self.assertEqual(observed[0]["status"], "RESOLVED")
