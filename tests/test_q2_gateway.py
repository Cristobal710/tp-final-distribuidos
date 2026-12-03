import errno
import hashlib
import socket
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from common import safe_socket
from common.protocol import external, internal, image_stream, q2_stream
from results import Results
from tests.q2_fakes import noop, source_control


def frames(data=b"image", client="c", job="b0:b:i0", chunk_bytes=2):
    descriptor = q2_stream.make_descriptor(client, 0, job, 0, "name", "url", size=len(data),
                                           sha256=hashlib.sha256(data).hexdigest(), chunk_bytes=chunk_bytes)
    bodies = [q2_stream.encode_frame("BEGIN", descriptor)]
    for index, offset in enumerate(range(0, len(data), chunk_bytes)):
        bodies.append(q2_stream.encode_frame("CHUNK", descriptor, data[offset:offset + chunk_bytes], index))
    bodies.append(q2_stream.encode_frame("END", descriptor))
    return descriptor, bodies


class Q2GatewayTest(unittest.TestCase):
    def setUp(self):
        self.gateway_socket, self.client = socket.socketpair()
        self.addCleanup(self.gateway_socket.close)
        self.addCleanup(self.client.close)
        self.client.settimeout(1)
        self.gateway = Results(lambda: None, {q: 1 for q in range(1, 6)})
        self.addCleanup(self.gateway.close)
        self.session = self.gateway.register("c", self.gateway_socket)

    def deliver(self, body, wait=True):
        ack = Mock()
        self.gateway._on_message(body, ack, Mock(side_effect=AssertionError("Unexpected nack")))
        ack.assert_called_once()
        if wait:
            self.gateway.wait_idle()

    def read_image(self):
        kind, descriptor = external.receive_message(self.client)
        self.assertEqual(kind, external.MsgType.Q2_IMAGE)
        return descriptor, safe_socket.recv_all(self.client, descriptor["size"])

    def complete_q2(self):
        self.deliver(internal.encode_q2_manifest("c", 0, "b0:b", 1))
        self.deliver(source_control("c"))

    def test_streamed_image_wins_before_after_done_and_unregister(self):
        descriptor, bodies = frames(b"original")
        for body in bodies:
            self.deliver(body)
        self.assertEqual(self.read_image(), (descriptor, b"original"))
        skip = q2_stream.make_descriptor("c", 0, "b0:b:i0", 0, "name", "url", outcome="skip", reason="404")
        self.deliver(q2_stream.encode_frame("SKIP", skip))
        self.complete_q2()
        self.assertEqual(external.receive_message(self.client), (external.MsgType.QUERY_DONE, {"query": 2}))
        for body in bodies:
            self.deliver(body)
        self.assertEqual(self.session.trackers[2].outcome_for("b0:b:i0"), "success")
        with self.session.lock:
            self.session.input_finished = True
            self.session.finished_queries.update((1, 3, 4, 5))
            self.gateway._maybe_finish(self.session)
        self.assertEqual(external.receive_message(self.client), (external.MsgType.ALL_DONE, None))
        self.gateway.unregister("c")
        for body in bodies:
            self.deliver(body)
        self.client.settimeout(.03)
        with self.assertRaises(socket.timeout):
            self.client.recv(1)

    def test_skip_sends_no_empty_image(self):
        skip = q2_stream.make_descriptor("c", 0, "b0:b:i0", 0, None, None,
                                          outcome="skip", reason="wikimedia_attempts_exhausted")
        self.deliver(q2_stream.encode_frame("SKIP", skip))
        self.complete_q2()
        self.assertEqual(external.receive_message(self.client), (external.MsgType.QUERY_DONE, {"query": 2}))
        self.assertEqual(self.session.trackers[2].outcome_for("b0:b:i0"), "skip")

    def test_legacy_json_image_success_cannot_win_a_job(self):
        body = external.serialize(dict(type=internal.MsgType.RESULTS, client_id="c", gateway_id=0,
                                       query=2, msg_id="b0:b:i0:q2", outcome="success",
                                       rows=[["name", "url", [0, 255]]]))
        self.deliver(body)
        self.assertEqual(self.session.trackers[2].outcomes, {})
        self.assertFalse(self.session.failed)
        self.client.settimeout(.03)
        with self.assertRaises(socket.timeout):
            self.client.recv(1)

    def test_out_of_order_and_repeated_chunks_require_full_coverage(self):
        descriptor, bodies = frames(b"abcdefgh")
        for index in (5, 3, 3, 1, 0, 4):
            self.deliver(bodies[index])
        self.assertIsNone(self.session.trackers[2].outcome_for("b0:b:i0"))
        self.client.settimeout(.03)
        with self.assertRaises(socket.timeout):
            self.client.recv(1)
        self.deliver(bodies[2])
        self.assertEqual(self.read_image(), (descriptor, b"abcdefgh"))

    def test_unregister_releases_incomplete_images_and_ignores_late_chunks(self):
        paths = []
        for job in ("b0:b:i0", "b0:b:i1"):
            descriptor, bodies = frames(job=job)
            self.deliver(bodies[1])
            path = self.gateway._spool.path(self.gateway._spool.key("c", job))
            self.assertTrue(path.exists())
            paths.append(path)
        self.gateway.unregister("c")
        self.assertFalse(any(path.exists() for path in paths))
        for body in bodies:
            self.deliver(body)
        self.assertFalse(any(path.exists() for path in paths))

    def test_unregister_preserves_running_sender_file_until_it_exits(self):
        entered, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        _, partial = frames(job="b0:b:i1")
        self.deliver(partial[1])
        incomplete_path = self.gateway._spool.path(self.gateway._spool.key("c", "b0:b:i1"))
        descriptor, bodies = frames(b"streaming")
        active_path = self.gateway._spool.path(self.gateway._spool.key("c", descriptor["job_id"]))

        def interrupted(sock, path, size, **options):
            sock.send(b"s")
            entered.set()
            if not release.wait(2):
                raise AssertionError("Sender was not released")
            self.assertTrue(path.exists())
            raise ConnectionError("Client disconnected during image")

        with patch.object(image_stream, "send_file", interrupted):
            for body in bodies:
                self.deliver(body, wait=False)
            self.assertTrue(entered.wait(2))
            self.gateway.unregister("c")
            self.assertFalse(incomplete_path.exists())
            self.assertTrue(active_path.exists())
            release.set()
            self.gateway.wait_idle()
        self.assertFalse(active_path.exists())
        self.assertTrue(self.session.failed)

    def test_conflicting_chunk_fails_without_accepting_outcome(self):
        descriptor, bodies = frames(b"abcd")
        self.deliver(bodies[1])
        self.deliver(q2_stream.encode_frame("CHUNK", descriptor, b"xx", 0))
        self.assertTrue(self.session.failed)
        self.assertEqual(self.session.trackers[2].outcomes, {})

    def test_corrupt_complete_file_is_never_forwarded(self):
        descriptor, bodies = frames(b"abcd")
        bodies[1] = q2_stream.encode_frame("CHUNK", descriptor, b"zz", 0)
        for body in bodies:
            self.deliver(body)
        self.assertTrue(self.session.failed)
        self.assertEqual(self.session.trackers[2].outcomes, {})
        self.assertEqual(self.client.recv(1), b"")

    def test_retired_status_request_is_rejected(self):
        self.deliver(external.serialize(dict(type=16, client_id="c", gateway_id=0, query=2)))
        self.assertEqual(self.session.trackers[2].outcomes, {})

    def test_staging_error_requeues_without_ack(self):
        _, bodies = frames()
        ack, nack = Mock(), Mock()
        with patch.object(self.gateway._spool, "add_frame", side_effect=OSError("disk full")):
            self.gateway._on_message(bodies[0], ack, nack)
        ack.assert_not_called()
        nack.assert_called_once()

    def test_low_space_preserves_partial_and_allows_completion_before_retry(self):
        first, bodies = frames(b"abcd")
        other, more = frames(b"ready", job="b0:b:i1")
        self.deliver(bodies[0])
        self.deliver(bodies[1])
        for body in more[:-1]:
            self.deliver(body)
        first_path = self.gateway._spool.path(self.gateway._spool.key("c", first["job_id"]))
        other_path = self.gateway._spool.path(self.gateway._spool.key("c", other["job_id"]))
        ack, nack = Mock(), Mock()
        with patch("image_spool.require_space", side_effect=OSError(errno.ENOSPC, "Disk reserve reached")) as check:
            self.deliver(bodies[1])  # Duplicate coverage needs no new file space.
            check.assert_not_called()
            self.gateway._on_message(bodies[2], ack, nack)
            ack.assert_not_called()
            nack.assert_called_once()
            self.assertEqual(first_path.read_bytes(), b"ab")
            self.deliver(bodies[-1])
            self.deliver(more[-1])  # Already staged bytes can drain under pressure.
            self.assertEqual(self.read_image(), (other, b"ready"))
            self.assertFalse(other_path.exists())
            self.assertEqual(check.call_count, 1)
        self.deliver(bodies[2])
        self.assertEqual(self.read_image(), (first, b"abcd"))
        self.assertFalse(first_path.exists())
        self.assertFalse(self.session.failed)

    def test_slow_client_does_not_block_staging_and_queries_do_not_interleave(self):
        entered, release = threading.Event(), threading.Event()
        original = image_stream.send_file

        def slow_send(*args, **kwargs):
            entered.set()
            release.wait(3)
            return original(*args, **kwargs)

        first, bodies = frames(b"first")
        second, more = frames(b"second", job="b0:b:i1")
        with patch.object(image_stream, "send_file", side_effect=slow_send):
            for body in bodies:
                self.deliver(body, wait=False)
            self.assertTrue(entered.wait(1))
            self.deliver(internal.encode_results("c", 0, 3, [["word"]]), wait=False)
            for body in more:
                self.deliver(body, wait=False)
            self.assertGreaterEqual(self.gateway._spool.pending(), 3)
            release.set()
            self.gateway.wait_idle()
        self.assertEqual(self.read_image(), (first, b"first"))
        self.assertEqual(external.receive_message(self.client), (external.MsgType.RESULTS, {"query": 3, "rows": [["word"]]}))
        self.assertEqual(self.read_image(), (second, b"second"))

    def test_mid_body_error_closes_socket_without_an_error_frame(self):
        descriptor, bodies = frames(b"abcdefgh")

        def broken_send(sock, *args, **kwargs):
            sock.send(b"a")
            raise OSError("interrupted")

        with patch.object(image_stream, "send_file", side_effect=broken_send):
            for body in bodies:
                self.deliver(body)
        self.assertEqual(external.receive_message(self.client), (external.MsgType.Q2_IMAGE, descriptor))
        self.assertEqual(self.client.recv(100), b"a")
        self.assertEqual(self.client.recv(100), b"")
        self.assertTrue(self.session.failed)
        self.assertEqual(self.session.trackers[2].outcomes, {})
