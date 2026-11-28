import hashlib
import json
import socket
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock

from common import safe_socket
from common.protocol import external, q2_stream
from receiver import ResultReceiver


class BoundedSocket:
    def __init__(self, socket):
        self.socket = socket
        self.maximum_read = 0

    def recv_into(self, buffer):
        self.maximum_read = max(self.maximum_read, len(buffer))
        return self.socket.recv_into(buffer)


class Q2StreamingClientTest(unittest.TestCase):
    def test_more_than_64_mib_is_saved_as_png_with_bounded_reads(self):
        chunk = b"not-transcoded-png" * 4096
        count = (65 * 1024 * 1024) // len(chunk) + 1
        digest = hashlib.sha256()
        for _ in range(count):
            digest.update(chunk)
        size = len(chunk) * count
        descriptor = q2_stream.make_descriptor("c", 0, "b0:b:i0", 0, "name", "article",
                                               size=size, sha256=digest.hexdigest())
        with tempfile.TemporaryDirectory() as directory, _Sockets() as sockets:
            gateway, client = sockets
            bounded = BoundedSocket(client)
            receiver = ResultReceiver(bounded, directory, lambda: client.shutdown(socket.SHUT_RDWR))
            errors = []

            def send():
                try:
                    external.send_message(gateway, external.MsgType.Q2_IMAGE, external.serialize(descriptor))
                    for _ in range(count):
                        safe_socket.send_all(gateway, chunk)
                    external.send_message(gateway, external.MsgType.RESULTS,
                                          external.serialize({"query": 3, "rows": [["after-image"]]}))
                    for query in range(1, 6):
                        external.send_message(gateway, external.MsgType.QUERY_DONE, external.serialize({"query": query}))
                    external.send_message(gateway, external.MsgType.ALL_DONE)
                except Exception as error:
                    errors.append(error)
                finally:
                    gateway.shutdown(socket.SHUT_WR)

            sender = threading.Thread(target=send)
            receiver.start()
            sender.start()
            receiver.wait(20)
            sender.join(5)
            self.assertEqual(errors, [])
            self.assertFalse(sender.is_alive())
            self.assertLessEqual(bounded.maximum_read, 65536)
            target = Path(directory) / "images" / (digest.hexdigest() + ".png")
            self.assertEqual(target.stat().st_size, size)
            with target.open("rb") as file:
                self.assertEqual(file.read(len(chunk)), chunk)
            self.assertEqual(json.loads((Path(directory) / "q2.jsonl").read_text()),
                             ["name", "article", digest.hexdigest(), size])
            self.assertEqual(receiver.rows[3], 1)
            self.assertEqual(list(target.parent.glob("*.part")), [])

    def test_truncation_and_checksum_failure_leave_no_final_or_partial_file(self):
        for data in (b"ab", b"zzzz"):
            with self.subTest(data=data), tempfile.TemporaryDirectory() as directory, _Sockets() as sockets:
                gateway, client = sockets
                descriptor = q2_stream.make_descriptor("c", 0, "b0:b:i0", 0, None, None,
                    size=4, sha256=hashlib.sha256(b"abcd").hexdigest())
                failed = Mock()
                receiver = ResultReceiver(client, directory, failed)
                external.send_message(gateway, external.MsgType.Q2_IMAGE, external.serialize(descriptor))
                safe_socket.send_all(gateway, data)
                gateway.shutdown(socket.SHUT_WR)
                receiver.start()
                with self.assertRaises((external.ProtocolError, ConnectionError)):
                    receiver.wait(3)
                failed.assert_called_once()
                self.assertEqual(list((Path(directory) / "images").iterdir()), [])
                self.assertEqual((Path(directory) / "q2.jsonl").read_text(), "")

    def test_image_metadata_has_its_own_small_frame_limit(self):
        with self.assertRaises(external.ProtocolError):
            external.parse_header(external.HEADER.pack(external.MsgType.Q2_IMAGE, 65537))


class _Sockets:
    def __enter__(self):
        self.sockets = socket.socketpair()
        return self.sockets

    def __exit__(self, *_):
        for socket in self.sockets:
            socket.close()
