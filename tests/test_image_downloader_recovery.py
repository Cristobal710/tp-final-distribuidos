import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from common.protocol import internal
from common.storage import JsonlRecoveryLog
from download import DownloadCancelled, DownloadError
from tests.q2_fakes import drain_downloader, image_request, make_downloader, noop


class DownloaderRecoveryTest(unittest.TestCase):
    def test_accept_ack_precedes_http_and_slots_wait_for_confirmation(self):
        worker = make_downloader(self)
        for index in range(2):
            worker.test_input.deliver(worker, image_request(bio=f"b{index}:b"))
        self.assertEqual(worker.test_input.acks, 2)
        self.assertFalse(worker.can_accept())
        worker._work_once()
        self.assertFalse(worker.can_accept())
        self.assertEqual(len(worker._outbox.items()), 1)
        worker._work_once()
        self.assertTrue(worker.can_accept())
        drain_downloader(worker)
        self.assertEqual(len(worker.test_output.messages), 2)

    def test_confirm_every_job_before_releasing_request_and_keep_distinct_duplicate_urls(self):
        worker = make_downloader(self, max_pending_batches=1)
        worker._on_message(image_request(positions=(2, 3)), noop, noop)
        worker._work_once()
        worker._work_once()
        self.assertFalse(worker.can_accept())
        drain_downloader(worker)
        self.assertTrue(worker.can_accept())
        self.assertEqual([v["msg_id"] for v in worker.test_output.decoded()], ["b0:b:i2:q2", "b0:b:i3:q2"])

    def test_recovered_unfinished_resolved_never_downloads_and_missing_downloads_after_lookup(self):
        for status in ("RESOLVED", "MISSING", "UNKNOWN_CLIENT", "FAILED"):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as directory:
                worker = make_downloader(self, directory)
                worker._on_message(image_request(), noop, noop)
                events = []
                recovered = make_downloader(self, directory, fetch=lambda url, **kw: (events.append("download"), b"new")[1])
                recovered._status.lookup = Mock(side_effect=lambda *a: (events.append("status"), dict(status=status, outcome="skip"))[1])
                drain_downloader(recovered)
                self.assertEqual(events, ["status", "download"] if status == "MISSING" else ["status"])
                records = [r for _, r in JsonlRecoveryLog(Path(directory) / "journal").recover()]
                if status == "RESOLVED":
                    self.assertEqual(records[-1]["type"], "JOB_RESOLVED")
                    self.assertEqual(recovered._clients["c1"].unsettled_requests, set())
                    self.assertTrue(recovered.can_accept())
                if status in ("UNKNOWN_CLIENT", "FAILED"):
                    self.assertTrue(recovered._clients["c1"].suspended)
                    self.assertNotIn("b0:b:i0", recovered._clients["c1"].decisions)

    def test_saved_success_and_skip_retry_directly_with_exact_bytes(self):
        for skip in (False, True):
            with self.subTest(skip=skip), tempfile.TemporaryDirectory() as directory:
                fetch = Mock(side_effect=DownloadError("http_404")) if skip else Mock(return_value=b"original")
                worker = make_downloader(self, directory, fetch=fetch)
                worker._on_message(image_request(), noop, noop)
                worker._work_once()
                item = worker._outbox.peek()
                saved = item.body if item.body is not None else worker._payloads.read(item.body_ref)
                restarted = make_downloader(self, directory, fetch=Mock(side_effect=AssertionError("HTTP")))
                restarted._status.lookup = Mock(side_effect=AssertionError("lookup"))
                drain_downloader(restarted)
                self.assertEqual(restarted.test_output.messages, [saved])
                restarted._download_image.assert_not_called()
                restarted._status.lookup.assert_not_called()
                self.assertTrue(restarted.can_accept())
                self.assertFalse(list((Path(directory) / "payloads").glob("*/*.json")))
                again = make_downloader(self, directory, fetch=Mock(side_effect=AssertionError("HTTP")))
                self.assertFalse(again._work_once())

    def test_confirmation_journal_failure_retries_saved_bytes_after_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            worker = make_downloader(self, directory)
            worker._on_message(image_request(), noop, noop)
            worker._work_once()
            item = worker._outbox.peek()
            saved = worker._payloads.read(item.body_ref)
            with patch.object(worker._log, "append", side_effect=OSError("fsync")), self.assertRaises(OSError):
                worker._work_once()
            self.assertEqual(worker._payloads.read(item.body_ref), saved)
            restarted = make_downloader(self, directory)
            drain_downloader(restarted)
            self.assertEqual(worker.test_output.messages, restarted.test_output.messages)

    def test_confirmed_payload_left_by_crash_is_reclaimed_without_resend(self):
        with tempfile.TemporaryDirectory() as directory:
            worker = make_downloader(self, directory)
            worker._on_message(image_request(), noop, noop)
            worker._work_once()
            with patch.object(worker._payloads, "delete", side_effect=OSError("unlink")), self.assertRaises(OSError):
                worker._work_once()
            restarted = make_downloader(self, directory)
            self.assertFalse(restarted._work_once())
            self.assertFalse(list((Path(directory) / "payloads").glob("*/*.json")))

    def test_missing_or_corrupt_pending_payload_stops_recovery(self):
        for corrupt in (False, True):
            with self.subTest(corrupt=corrupt), tempfile.TemporaryDirectory() as directory:
                worker = make_downloader(self, directory)
                worker._on_message(image_request(), noop, noop)
                worker._work_once()
                path = worker._payloads._path(worker._outbox.peek().body_ref)
                if corrupt:
                    path.write_bytes(b"changed")
                else:
                    path.unlink()
                with self.assertRaises((ValueError, FileNotFoundError)):
                    make_downloader(self, directory)

    def test_output_failure_blocks_next_http_and_controls_retire_pending_output(self):
        fetch = Mock(return_value=b"image")
        worker = make_downloader(self, fetch=fetch)
        worker._on_message(image_request(positions=(0, 1)), noop, noop)
        worker._work_once()
        with patch.object(worker.test_output, "send", side_effect=ConnectionError("offline")):
            for _ in range(3):
                worker._work_once()
        fetch.assert_called_once()
        self.assertEqual(len(worker._outbox.items()), 1)
        worker._on_control_message(internal.encode_client_done("c1", 0), noop, noop)
        self.assertFalse(worker._work_once())
        self.assertIn("c1", worker._finished)

    def test_client_done_during_http_read_or_publish_defers_cleanup(self):
        for operation in ("download", "read", "publish"):
            with self.subTest(operation=operation), tempfile.TemporaryDirectory() as directory:
                worker = make_downloader(self, directory)
                worker._on_message(image_request(), noop, noop)
                entered, release = threading.Event(), threading.Event()
                errors = []
                if operation != "download":
                    worker._work_once()
                target = {"download": (worker, "_download_image"), "read": (worker._payloads, "read"),
                          "publish": (worker.test_output, "send")}[operation]
                original = getattr(*target)

                def block(*args, **kwargs):
                    entered.set()
                    release.wait(3)
                    return original(*args, **kwargs)

                def run():
                    try:
                        worker._work_once()
                    except Exception as error:
                        errors.append(error)

                with patch.object(*target, side_effect=block):
                    thread = threading.Thread(target=run)
                    thread.start()
                    self.assertTrue(entered.wait(1))
                    try:
                        worker._on_control_message(internal.encode_client_done("c1", 0), noop, noop)
                        self.assertNotIn("c1", worker._finished)
                        self.assertTrue(worker._cancelled.is_set())
                    finally:
                        release.set()
                        thread.join(3)
                self.assertFalse(errors)
                worker._work_once()
                self.assertEqual(list(JsonlRecoveryLog(Path(directory) / "journal").recover()), [("c1", None)])
                self.assertFalse(list((Path(directory) / "payloads").iterdir()))

    def test_stop_cancel_does_not_create_skip_and_unexpected_errors_are_fatal(self):
        for error in (DownloadCancelled(), RuntimeError("bug")):
            worker = make_downloader(self, fetch=Mock(side_effect=error))
            worker._on_message(image_request(), noop, noop)
            with self.assertRaises(type(error)):
                worker._work_once()
            self.assertEqual(worker._clients["c1"].decisions, {})
            self.assertIsNone(worker._outbox.peek())

    def test_append_failure_never_acknowledges_and_conflicting_jobs_are_rejected(self):
        worker = make_downloader(self)
        ack = Mock()
        with patch.object(worker._log, "append", side_effect=OSError("disk")), self.assertRaises(OSError):
            worker._on_message(image_request(), ack, noop)
        ack.assert_not_called()
        worker = make_downloader(self)
        worker._on_message(image_request(), noop, noop)
        with self.assertRaises(ValueError):
            worker._on_message(image_request(part=1, url="different"), noop, noop)

    def test_one_work_thread_owns_http_and_publication_and_waits_for_confirm(self):
        entered, release, second_download = threading.Event(), threading.Event(), threading.Event()
        owners, calls = [], []

        def fetch(url, **kwargs):
            owners.append(threading.get_ident())
            calls.append(url)
            if len(calls) == 2:
                second_download.set()
            return b"image"

        worker = make_downloader(self, fetch=fetch)
        original = worker.test_output.send

        def publish(body):
            owners.append(threading.get_ident())
            entered.set()
            release.wait(3)
            original(body)

        worker.test_output.send = publish
        worker._on_message(image_request(positions=(0, 1)), noop, noop)
        worker._work_thread.start()
        try:
            self.assertTrue(entered.wait(1))
            self.assertEqual(len(worker._outbox.items()), 1)
            self.assertFalse(second_download.is_set())
            self.assertTrue(worker._clients["c1"].unsettled_requests)
            release.set()
            self.assertTrue(second_download.wait(1))
        finally:
            release.set()
            worker.stop()
            worker._work_thread.join(3)
        self.assertFalse(worker._work_thread.is_alive())
        self.assertEqual(len(set(owners)), 1)
        self.assertNotEqual(owners[0], threading.get_ident())

    def test_oversized_result_is_durable_skip(self):
        worker = make_downloader(self, max_result_bytes=300, fetch=lambda *a, **kw: b"x" * 300)
        worker._on_message(image_request(), noop, noop)
        drain_downloader(worker)
        [value] = worker.test_output.decoded()
        self.assertEqual((value["outcome"], value["rows"]), ("skip", []))
