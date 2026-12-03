import errno
import hashlib
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

from cache_client import CacheClient, CacheUnavailable
from common.protocol import cache_protocol, image_stream
from common.protocol.external import ProtocolError
from common.storage import ImageStore
from download import DownloadCancelled


class CacheClientTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.store = ImageStore(self.temporary.name)
        self.publisher = Mock()
        self.client = CacheClient(0, self.publisher, self.store, host="127.0.0.1", port=0,
                                  rpc_timeout=0.1, idle_timeout=0.5)
        self.client.start()
        self.addCleanup(self.client.close)

    def connection(self):
        return socket.create_connection(("127.0.0.1", self.client.port), timeout=1)

    @staticmethod
    def header(request, data):
        value = {key: request[key] for key in ("client_id", "job_id", "requester_id", "request_id")}
        value.update(version=2, direction=request["method"], size=len(data), sha256=hashlib.sha256(data).hexdigest())
        return value

    def test_get_tcp_can_finish_before_hit_reply(self):
        data = b"streamed image" * 10000

        def publish(body):
            request = cache_protocol.decode(body)
            header = self.header(request, data)
            with self.connection() as peer:
                image_stream.send_header(peer, header)
                peer.sendall(data)
            self.client.deliver(cache_protocol.reply(request, "HIT", size=header["size"], sha256=header["sha256"]))

        self.publisher.send.side_effect = publish
        reference = self.client.get_image("c1", "b0:b:i0", "http://image")
        self.assertEqual(self.store.path(reference).read_bytes(), data)

    def test_set_leader_pulls_and_set_ok_is_application_completion(self):
        data = b"upload source" * 100
        reference = self.store.write_chunks([data])
        received = []

        def publish(body):
            request = cache_protocol.decode(body)
            header = self.header(request, data)
            with self.connection() as peer:
                image_stream.send_header(peer, header)
                self.assertEqual(image_stream.receive_header(peer), header)
                body = bytearray()
                while len(body) < len(data):
                    body.extend(peer.recv(min(37, len(data) - len(body))))
                received.append(bytes(body))
            self.client.deliver(cache_protocol.reply(request, "SET_OK"))

        self.publisher.send.side_effect = publish
        self.assertEqual(self.client.set_image("c1", "b0:b:i0", "http://image", reference)["status"], "SET_OK")
        self.assertEqual(received, [data])
        self.assertTrue(self.store.path(reference).exists())

    def test_set_commit_reply_has_a_separate_wait_after_a_long_transfer(self):
        data = b"upload source"
        reference = self.store.write_chunks([data])
        self.client.rpc_timeout = 0.02
        self.client.idle_timeout = 0.5
        transfers, errors = [], []
        send_file = image_stream.send_file

        def slow_send(*args, **kwargs):
            time.sleep(0.06)
            return send_file(*args, **kwargs)

        def publish(body):
            request = cache_protocol.decode(body)
            header = self.header(request, data)

            def receive_then_commit():
                try:
                    with self.connection() as peer:
                        image_stream.send_header(peer, header)
                        image_stream.receive_header(peer)
                        remaining = len(data)
                        while remaining:
                            received = peer.recv(remaining)
                            if not received:
                                raise AssertionError("Source was closed before upload completed")
                            remaining -= len(received)
                    # The file arrived after the original RPC timeout. The
                    # cache must still be allowed to finish its durable commit.
                    time.sleep(0.06)
                    self.client.deliver(cache_protocol.reply(request, "SET_OK"))
                except Exception as error:
                    errors.append(error)

            thread = threading.Thread(target=receive_then_commit)
            transfers.append(thread)
            thread.start()

        self.publisher.send.side_effect = publish
        with patch("cache_client.image_stream.send_file", side_effect=slow_send):
            reply = self.client.set_image("c1", "b0:b:i0", "http://image", reference)
        for transfer in transfers:
            transfer.join(1)
        self.assertEqual(errors, [])
        self.assertEqual(reply["status"], "SET_OK")

    def test_low_space_get_rejects_before_temporary_and_can_retry(self):
        data = b"cache image"

        def publish_header_only(body):
            request = cache_protocol.decode(body)
            header = self.header(request, data)
            self.client.deliver(cache_protocol.reply(request, "HIT", size=header["size"], sha256=header["sha256"]))
            with self.connection() as peer:
                image_stream.send_header(peer, header)
                self.assertEqual(peer.recv(1), b"")

        self.publisher.send.side_effect = publish_header_only
        with patch.object(self.store, "check_space", side_effect=OSError(errno.ENOSPC, "reserve")) as check, \
                patch.object(self.store, "new_temp", wraps=self.store.new_temp) as allocate:
            with self.assertRaises(CacheUnavailable):
                self.client.get_image("c1", "b0:b:i0", "http://image")
            check.assert_called_once_with(len(data))
            allocate.assert_not_called()

        def publish_complete(body):
            request = cache_protocol.decode(body)
            header = self.header(request, data)
            self.client.deliver(cache_protocol.reply(request, "HIT", size=header["size"], sha256=header["sha256"]))
            with self.connection() as peer:
                image_stream.send_header(peer, header)
                peer.sendall(data)

        self.publisher.send.side_effect = publish_complete
        reference = self.client.get_image("c1", "b0:b:i0", "http://image")
        self.assertEqual(self.store.path(reference).read_bytes(), data)

    def test_unknown_old_request_cannot_replace_new_transfer(self):
        data = b"current image"

        def publish(body):
            request = cache_protocol.decode(body)
            stale = dict(request, request_id="old-request")
            with self.connection() as peer:
                image_stream.send_header(peer, self.header(stale, data))
                self.assertEqual(peer.recv(1), b"")
            self.assertFalse(self.client.deliver(cache_protocol.reply(stale, "MISS")))
            header = self.header(request, data)
            self.client.deliver(cache_protocol.reply(request, "HIT", size=header["size"], sha256=header["sha256"]))
            with self.connection() as peer:
                image_stream.send_header(peer, header)
                peer.sendall(data)

        self.publisher.send.side_effect = publish
        reference = self.client.get_image("c1", "b0:b:i0", "http://image")
        self.assertEqual(self.store.path(reference).read_bytes(), data)

    def test_truncated_transfer_never_commits_a_file(self):
        data = b"declared full image"

        def publish(body):
            request = cache_protocol.decode(body)
            header = self.header(request, data)
            self.client.deliver(cache_protocol.reply(request, "HIT", size=header["size"], sha256=header["sha256"]))
            with self.connection() as peer:
                image_stream.send_header(peer, header)
                peer.sendall(data[:3])

        self.publisher.send.side_effect = publish
        with self.assertRaises(CacheUnavailable):
            self.client.get_image("c1", "b0:b:i0", "http://image")
        self.assertFalse(list((self.store.directory / "blobs").iterdir()))
        self.assertFalse(list((self.store.directory / "tmp").iterdir()))

    def test_progressing_transfer_outlives_rpc_timeout(self):
        data = b"a" * 100
        self.client.rpc_timeout = 0.03
        transfers = []

        def publish(body):
            request = cache_protocol.decode(body)
            header = self.header(request, data)
            self.client.deliver(cache_protocol.reply(request, "HIT", size=header["size"], sha256=header["sha256"]))

            def stream():
                with self.connection() as peer:
                    image_stream.send_header(peer, header)
                    for offset in range(0, len(data), 10):
                        peer.sendall(data[offset:offset + 10])
                        time.sleep(0.02)

            thread = threading.Thread(target=stream)
            transfers.append(thread)
            thread.start()

        self.publisher.send.side_effect = publish
        reference = self.client.get_image("c1", "b0:b:i0", "http://image")
        for transfer in transfers:
            transfer.join()
        self.assertEqual(reference["size"], len(data))

    def test_timed_out_reply_is_ignored_and_retry_has_new_request_id(self):
        requests = []
        self.client.rpc_timeout = 0.03
        self.publisher.send.side_effect = lambda body: requests.append(cache_protocol.decode(body))
        with self.assertRaises(CacheUnavailable):
            self.client.get_job("c1", "b0:b:i0")
        self.assertFalse(self.client.deliver(cache_protocol.reply(requests[0], "JOB", owner_id=0,
                                                                 publication_state="UNCONFIRMED")))

        def publish(body):
            requests.append(cache_protocol.decode(body))
            self.client.deliver(cache_protocol.reply(requests[-1], "JOB", owner_id=0,
                                                    publication_state="UNCONFIRMED"))

        self.publisher.send.side_effect = publish
        self.client.get_job("c1", "b0:b:i0")
        self.assertNotEqual(requests[0]["request_id"], requests[1]["request_id"])

    def test_busy_is_an_infrastructure_retry(self):
        self.publisher.send.side_effect = lambda body: self.client.deliver(
            cache_protocol.reply(cache_protocol.decode(body), "BUSY"))
        with self.assertRaises(CacheUnavailable):
            self.client.get_job("c1", "b0:b:i0")

    def test_duplicate_tcp_connection_cannot_finish_the_active_transfer(self):
        data = b"x" * 100
        transfers, errors = [], []

        def publish(body):
            request = cache_protocol.decode(body)
            header = self.header(request, data)

            def stream():
                try:
                    with self.connection() as peer:
                        image_stream.send_header(peer, header)
                        peer.sendall(data[:50])
                        time.sleep(0.03)
                        with self.connection() as duplicate:
                            image_stream.send_header(duplicate, header)
                            self.assertEqual(duplicate.recv(1), b"")
                        self.client.deliver(cache_protocol.reply(request, "HIT", size=header["size"],
                                                                sha256=header["sha256"]))
                        time.sleep(0.03)
                        peer.sendall(data[50:])
                except Exception as error:
                    errors.append(error)

            thread = threading.Thread(target=stream)
            transfers.append(thread)
            thread.start()

        self.publisher.send.side_effect = publish
        reference = self.client.get_image("c1", "b0:b:i0", "http://image")
        for transfer in transfers:
            transfer.join(1)
        self.assertEqual(errors, [])
        self.assertEqual(self.store.path(reference).read_bytes(), data)

    def test_request_envelope_cannot_be_used_as_a_reply(self):
        request = cache_protocol.request("GET", "JOB", "c1", "b0:b:i0", 0)
        with self.assertRaises(ValueError):
            self.client.deliver(cache_protocol.encode(request))

    def test_oversized_multibyte_metadata_fails_before_publication(self):
        job = dict(name="🙂" * 16384, article_url="https://article", image_url="https://image")
        with self.assertRaises(ProtocolError):
            self.client.register("c1", "b0:b:i0", job)
        self.publisher.send.assert_not_called()

        # Validation failed before registering a live RPC; later valid work can
        # still use the client and is not blocked by an abandoned waiter.
        self.publisher.send.side_effect = lambda body: self.client.deliver(
            cache_protocol.reply(cache_protocol.decode(body), "JOB", owner_id=None,
                                 publication_state="UNCONFIRMED"))
        self.assertEqual(self.client.get_job("c1", "b0:b:i0")["status"], "JOB")

    def test_close_requested_immediately_before_rpc_wait(self):
        entered, closing = threading.Event(), threading.Event()
        errors = []
        self.publisher.send.side_effect = lambda _: None
        wait = self.client._condition.wait

        def before_wait(timeout=None):
            entered.set()
            if not closing.wait(2):
                raise AssertionError("close was not requested")
            return wait(timeout)

        def call():
            try:
                self.client.get_job("c1", "b0:b:i0")
            except Exception as error:
                errors.append(error)

        def close():
            closing.set()
            self.client.close()

        with patch.object(self.client._condition, "wait", side_effect=before_wait):
            caller = threading.Thread(target=call)
            caller.start()
            self.assertTrue(entered.wait(2))
            closer = threading.Thread(target=close)
            closer.start()
            caller.join(2)
            closer.join(2)
        self.assertFalse(caller.is_alive())
        self.assertFalse(closer.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], DownloadCancelled)

    def test_close_interrupts_an_unclaimed_tcp_header(self):
        with self.connection() as peer:
            accepted = threading.Event()
            # The accept thread registers connections before starting handlers;
            # the header read signals that this socket is now blocked in I/O.
            from common.protocol import image_stream as stream
            original = stream.receive_header

            def receive(connection):
                accepted.set()
                return original(connection)

            # Open a second connection inside the patch; the first also checks
            # that close interrupts sockets that have not claimed an RPC slot.
            with patch.object(stream, "receive_header", side_effect=receive):
                with self.connection():
                    self.assertTrue(accepted.wait(2))
                    closer = threading.Thread(target=self.client.close)
                    closer.start()
                    closer.join(2)
                    self.assertFalse(closer.is_alive())
        self.assertFalse(self.client._thread.is_alive())

    def test_stop_interrupts_wait_for_reply(self):
        entered, errors = threading.Event(), []
        self.publisher.send.side_effect = lambda _: entered.set()

        def call():
            try:
                self.client.get_job("c1", "b0:b:i0")
            except Exception as error:
                errors.append(error)

        thread = threading.Thread(target=call)
        thread.start()
        self.assertTrue(entered.wait(1))
        self.client.close()
        thread.join(1)
        self.assertFalse(thread.is_alive())
        self.assertIsInstance(errors[0], DownloadCancelled)
