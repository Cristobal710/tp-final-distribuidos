import hashlib
import tempfile
import threading
import time
import unittest
from email.message import Message
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock, patch

from common.storage import ImageStore
from download import DownloadCancelled, DownloadError, RetryableDownloadError, download_image, CHUNK_BYTES

PNG = b"\x89PNG\r\n\x1a\n" + b"image-content" * 100


class HTTPAttemptTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.calls = {}

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                cls.calls[self.path] = cls.calls.get(self.path, 0) + 1
                if self.path in ("/429", "/503", "/404"):
                    self.send_response(int(self.path[1:]))
                    self.send_header("Retry-After", "600")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Type", "text/html" if self.path == "/html" else "image/png")
                data = b"" if self.path == "/empty" else PNG
                if self.path != "/no-length":
                    self.send_header("Content-Length", str(len(data) + (10 if self.path == "/truncated" else 0)))
                self.end_headers()
                try:
                    if self.path == "/slow":
                        time.sleep(0.2)
                    if self.path == "/trickle":
                        for offset in range(0, len(data), 200):
                            self.wfile.write(data[offset:offset + 200])
                            self.wfile.flush()
                            time.sleep(0.02)
                    else:
                        self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def log_message(self, *args):
                pass

        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = f"http://127.0.0.1:{cls.server.server_port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.store = ImageStore(self.temporary.name)

    def fetch(self, path, **options):
        return download_image(self.base + path, store=self.store, connect_timeout=1, **options)

    def test_streams_declared_and_unknown_length_to_durable_reference(self):
        for path in ("/image", "/no-length"):
            with self.subTest(path=path):
                reference = self.fetch(path)
                self.assertEqual(reference["size"], len(PNG))
                self.assertEqual(reference["sha256"], hashlib.sha256(PNG).hexdigest())
                self.assertEqual(self.store.path(reference).read_bytes(), PNG)
                self.assertFalse(list((Path(self.temporary.name) / "tmp").iterdir()))

    def test_retryable_response_performs_exactly_one_http_attempt(self):
        for path in ("/429", "/503", "/truncated"):
            before = self.calls.get(path, 0)
            with self.subTest(path=path), self.assertRaises(RetryableDownloadError):
                self.fetch(path)
            self.assertEqual(self.calls[path] - before, 1)

    def test_permanent_errors_and_invalid_urls_do_not_retry(self):
        for path in ("/404", "/html", "/empty"):
            with self.subTest(path=path), self.assertRaises(DownloadError) as error:
                self.fetch(path)
            self.assertFalse(error.exception.retryable)
        for value in (None, "", "file:///etc/passwd", "https://", "http://localhost:invalid/image"):
            with self.subTest(value=value), patch("download.urlopen") as opened, self.assertRaises(DownloadError):
                download_image(value, store=self.store)
            opened.assert_not_called()

    def test_progressing_body_has_no_whole_file_deadline(self):
        started = time.monotonic()
        reference = download_image(self.base + "/trickle", store=self.store,
                                   connect_timeout=0.05, read_idle_timeout=0.15)
        self.assertEqual(reference["size"], len(PNG))
        self.assertGreater(time.monotonic() - started, 0.05)

    def test_idle_read_timeout_is_retryable(self):
        with self.assertRaises(RetryableDownloadError):
            self.fetch("/slow", read_idle_timeout=0.03)
        self.assertFalse(list((Path(self.temporary.name) / "tmp").iterdir()))

    def test_cancelled_throttle_never_opens_http(self):
        throttle = Mock()
        throttle.wait.return_value = False
        with patch("download.urlopen") as opened, self.assertRaises(DownloadCancelled):
            self.fetch("/image", throttle=throttle)
        opened.assert_not_called()

    def test_local_storage_failure_is_not_an_origin_failure(self):
        with patch.object(self.store, "write_chunks", side_effect=OSError("disk full")), self.assertRaises(OSError):
            self.fetch("/image")

    def test_large_response_reads_only_bounded_chunks(self):
        headers = Message()
        headers["Content-Type"] = "image/png"
        pieces = 1025
        headers["Content-Length"] = str(pieces * CHUNK_BYTES)
        response = Mock()
        response.headers, response.fp = headers, None
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        count = 0

        def read(size):
            nonlocal count
            self.assertEqual(size, CHUNK_BYTES)
            count += 1
            return b"x" * CHUNK_BYTES if count <= pieces else b""

        response.read1.side_effect = read
        with patch("download.urlopen", return_value=response):
            reference = self.fetch("/large")
        self.assertGreater(reference["size"], 64 * 1024 * 1024)
        self.assertEqual(reference["size"], pieces * CHUNK_BYTES)

    def test_precancelled_attempt_does_not_open_http(self):
        stopped = threading.Event()
        stopped.set()
        with patch("download.urlopen") as opened, self.assertRaises(DownloadCancelled):
            self.fetch("/image", stop_event=stopped)
        opened.assert_not_called()
