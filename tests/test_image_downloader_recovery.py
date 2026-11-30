import errno
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from cache_client import CacheUnavailable
from common.protocol import internal, q2_stream
from common.storage import JsonlRecoveryLog
from download import DownloadCancelled, DownloadError, RetryableDownloadError
from tests.q2_fakes import drain_downloader, image_request, make_downloader, noop


class Clock:
    def __init__(self):
        self.now = 1000

    def __call__(self):
        return self.now

    def advance(self, value):
        self.now += value


class DownloaderRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()

    def make(self, directory=None, **options):
        return make_downloader(self, directory, clock=self.clock, **options)

    def frames(self, worker):
        return [q2_stream.decode_frame(body) for body in worker.test_output.messages]

    def job(self, worker, job_id="b0:b:i0"):
        return worker._clients["c1"].jobs[job_id]

    def prepare_result(self, worker):
        worker._on_message(image_request(), noop, noop)
        worker._work_once()
        worker._work_once()
        self.assertIsNotNone(self.job(worker).selected)

    def test_accept_ack_precedes_http_and_slot_waits_for_final_cache_commit(self):
        fetch = Mock(return_value=b"image")
        worker = self.make(fetch=fetch, max_pending_batches=1)
        worker.test_input.deliver(worker, image_request())
        self.assertEqual(worker.test_input.acks, 1)
        fetch.assert_not_called()
        self.assertFalse(worker.can_accept())
        worker._work_once()
        worker._work_once()
        with patch.object(worker.test_cache, "published", side_effect=CacheUnavailable("cache offline")):
            worker._work_once()
        self.assertFalse(worker.can_accept())
        self.assertTrue(self.job(worker).output_published)
        reference = self.job(worker).raw
        self.clock.advance(1)
        worker._work_once()
        self.assertTrue(worker.can_accept())
        self.assertTrue(self.job(worker).settled)
        self.assertFalse(worker._images.path(reference).exists())

    def test_same_url_jobs_each_publish_a_result_with_one_http_fetch(self):
        fetch = Mock(return_value=b"image")
        worker = self.make(fetch=fetch)
        worker._on_message(image_request(positions=(2, 3)), noop, noop)
        drain_downloader(worker)
        fetch.assert_called_once()
        ends = [d["job_id"] for kind, d, _, _ in self.frames(worker) if kind == "END"]
        self.assertEqual(ends, ["b0:b:i2", "b0:b:i3"])

    def test_exactly_five_http_attempts_and_four_persisted_delays(self):
        fetch = Mock(side_effect=RetryableDownloadError("503"))
        worker = self.make(fetch=fetch)
        worker._on_message(image_request(), noop, noop)
        for attempt in range(1, 6):
            self.assertTrue(worker._work_once())
            self.assertEqual(fetch.call_count, attempt)
            if attempt < 5:
                wait = (15, 30, 45, 60)[attempt - 1]
                self.assertEqual(self.job(worker).next_attempt_at, self.clock() + wait)
                self.assertFalse(worker._work_once())
                self.clock.advance(wait)
        drain_downloader(worker)
        self.assertEqual(fetch.call_count, 5)
        [(kind, descriptor, _, _)] = self.frames(worker)
        self.assertEqual((kind, descriptor["reason"]), ("SKIP", "wikimedia_attempts_exhausted"))

    def test_backoff_allows_another_eligible_job(self):
        fetch = Mock(side_effect=[RetryableDownloadError("503"), b"second"])
        worker = self.make(fetch=fetch)
        worker._on_message(image_request(positions=(0, 1)), noop, noop)
        worker._work_once()
        worker._work_once()
        self.assertEqual(fetch.call_count, 2)
        self.assertEqual(self.job(worker).attempts, 1)
        self.assertIsNotNone(self.job(worker, "b0:b:i1").raw)

    def test_cache_failures_never_consume_wikimedia_budget(self):
        fetch = Mock(return_value=b"image")
        worker = self.make(fetch=fetch)
        worker._on_message(image_request(), noop, noop)
        with patch.object(worker.test_cache, "get_image", side_effect=CacheUnavailable("offline")):
            for _ in range(8):
                worker._work_once()
                self.clock.advance(1)
        self.assertEqual(self.job(worker).attempts, 0)
        fetch.assert_not_called()
        drain_downloader(worker)
        fetch.assert_called_once()

    def test_disk_watermark_before_http_preserves_budget_and_resumes(self):
        fetch = Mock(return_value=b"image")
        worker = self.make(fetch=fetch)
        worker._on_message(image_request(), noop, noop)
        with patch.object(worker._images, "check_space", side_effect=OSError(errno.ENOSPC, "reserve")):
            for _ in range(6):
                worker._work_once()
                self.clock.advance(1)
        fetch.assert_not_called()
        self.assertEqual(self.job(worker).attempts, 0)
        self.assertIsNone(self.job(worker).selected)
        drain_downloader(worker)
        fetch.assert_called_once()
        self.assertEqual(self.job(worker).attempts, 1)
        self.assertTrue(self.job(worker).settled)

    def test_successful_fifth_attempt_survives_repeated_set_failures(self):
        fetch = Mock(side_effect=[RetryableDownloadError("503")] * 4 + [b"image"])
        worker = self.make(fetch=fetch)
        worker._on_message(image_request(), noop, noop)
        for delay in (15, 30, 45, 60):
            worker._work_once()
            self.clock.advance(delay)
        worker._work_once()
        with patch.object(worker.test_cache, "set_image", side_effect=CacheUnavailable("cache offline")):
            for _ in range(7):
                worker._work_once()
                self.clock.advance(1)
        self.assertEqual(self.job(worker).attempts, 5)
        self.assertIsNotNone(self.job(worker).raw)
        drain_downloader(worker)
        self.assertEqual(fetch.call_count, 5)
        self.assertEqual(self.job(worker).selected["outcome"], "success")

    def test_interrupted_start_is_counted_once_and_backoff_survives_restarts(self):
        with tempfile.TemporaryDirectory() as directory:
            worker = self.make(directory, fetch=Mock(side_effect=SystemExit("crash")))
            worker._on_message(image_request(), noop, noop)
            with self.assertRaises(SystemExit):
                worker._work_once()
            recovered = self.make(directory, cache=worker.test_cache)
            self.assertEqual(self.job(recovered).attempts, 1)
            self.assertEqual(self.job(recovered).next_attempt_at, self.clock() + 15)
            self.clock.advance(5)
            again = self.make(directory, cache=worker.test_cache)
            self.assertFalse(again._work_once())
            self.assertEqual(self.job(again).next_attempt_at, self.clock() + 10)
            self.clock.advance(10)
            drain_downloader(again)
            self.assertEqual(self.job(again).attempts, 2)

    def test_cache_crash_after_set_ack_retries_retained_source_without_http(self):
        with tempfile.TemporaryDirectory() as directory:
            fetch = Mock(return_value=b"retained")
            worker = self.make(directory, fetch=fetch)
            worker._on_message(image_request(), noop, noop)
            worker._work_once()
            with patch.object(worker.test_cache, "set_image", side_effect=CacheUnavailable("ACK then crash")):
                worker._work_once()
            recovered = self.make(directory, fetch=Mock(side_effect=AssertionError("HTTP")), cache=worker.test_cache)
            drain_downloader(recovered)
            self.assertTrue(self.job(recovered).settled)
            self.assertEqual(self.job(recovered).attempts, 1)

    def test_body_evidence_replays_only_end_after_publication_log_crash(self):
        with tempfile.TemporaryDirectory() as directory:
            worker = self.make(directory)
            self.prepare_result(worker)
            original = worker._log.append

            def crash(client_id, record):
                if record["type"] == "OUTPUT_PUBLISHED":
                    evidence = q2_stream.publication_evidence(self.job(worker).selected)
                    worker.test_cache.jobs[client_id, record["job_id"]].update(
                        publication_state="BODY_PUBLISHED", evidence=evidence)
                    raise OSError("crash before journal")
                original(client_id, record)

            with patch.object(worker._log, "append", side_effect=crash), self.assertRaises(OSError):
                worker._work_once()
            recovered = self.make(directory, cache=worker.test_cache, fetch=Mock(side_effect=AssertionError("HTTP")))
            drain_downloader(recovered)
            self.assertEqual([kind for kind, _, _, _ in self.frames(recovered)], ["END"])

    def test_missing_marker_replays_identical_immutable_frames(self):
        with tempfile.TemporaryDirectory() as directory:
            worker = self.make(directory)
            self.prepare_result(worker)
            with patch.object(worker._log, "append", side_effect=OSError("crash")), self.assertRaises(OSError):
                worker._work_once()
            recovered = self.make(directory, cache=worker.test_cache, chunk_bytes=128,
                                   fetch=Mock(side_effect=AssertionError("HTTP")))
            drain_downloader(recovered)
            self.assertEqual(worker.test_output.messages, recovered.test_output.messages)

    def test_local_output_confirmation_repairs_cache_without_any_resend(self):
        with tempfile.TemporaryDirectory() as directory:
            worker = self.make(directory)
            self.prepare_result(worker)
            with patch.object(worker.test_cache, "published", side_effect=CacheUnavailable("lost SET")):
                worker._work_once()
            recovered = self.make(directory, cache=worker.test_cache)
            drain_downloader(recovered)
            self.assertEqual(recovered.test_output.messages, [])
            self.assertTrue(self.job(recovered).settled)

    def test_conflicting_body_evidence_is_not_used(self):
        worker = self.make()
        self.prepare_result(worker)
        evidence = q2_stream.publication_evidence(self.job(worker).selected)
        evidence["fingerprint"] = "0" * 64
        worker.test_cache.jobs["c1", "b0:b:i0"].update(publication_state="BODY_PUBLISHED", evidence=evidence)
        with self.assertRaises(ValueError):
            worker._work_once()
        self.assertEqual(worker.test_output.messages, [])

    def test_other_owner_does_not_create_a_second_attempt_budget(self):
        fetch = Mock(return_value=b"image")
        worker = self.make(fetch=fetch)
        worker._on_message(image_request(), noop, noop)
        description = {key: self.job(worker).description[key] for key in ("name", "article_url", "image_url")}
        worker.test_cache.jobs["c1", "b0:b:i0"] = dict(owner_id=9, description=description,
                                                        publication_state="UNCONFIRMED")
        for _ in range(6):
            worker._work_once()
            self.clock.advance(1)
        fetch.assert_not_called()
        self.assertEqual(self.job(worker).attempts, 0)

    def test_known_storage_failure_on_fifth_attempt_never_becomes_skip(self):
        with tempfile.TemporaryDirectory() as directory:
            fetch = Mock(side_effect=[RetryableDownloadError("503")] * 4 + [OSError("disk full")])
            worker = self.make(directory, fetch=fetch)
            worker._on_message(image_request(), noop, noop)
            for delay in (15, 30, 45, 60):
                worker._work_once()
                self.clock.advance(delay)
            with self.assertRaises(OSError):
                worker._work_once()
            self.assertIsNone(self.job(worker).selected)
            with self.assertRaises(OSError):
                self.make(directory, cache=worker.test_cache, fetch=Mock(side_effect=AssertionError("HTTP six")))
            self.assertEqual(fetch.call_count, 5)
            records = [record for _, record in JsonlRecoveryLog(Path(directory) / "journal").recover()]
            self.assertEqual(records[-1]["type"], "INFRASTRUCTURE_FAILED")

    def test_append_failure_does_not_ack_input_and_conflicting_job_is_rejected(self):
        worker = self.make()
        ack = Mock()
        with patch.object(worker._log, "append", side_effect=OSError("disk")), self.assertRaises(OSError):
            worker._on_message(image_request(), ack, noop)
        ack.assert_not_called()
        worker = self.make()
        worker._on_message(image_request(), noop, noop)
        with self.assertRaises(ValueError):
            worker._on_message(image_request(part=1, url="changed"), noop, noop)

    def test_metadata_retained_and_old_client_done_cannot_remove_it(self):
        worker = self.make()
        worker._on_message(image_request(), noop, noop)
        drain_downloader(worker)
        worker._on_control_message(internal.encode_client_done("c1", 0), noop, noop)
        self.assertIn("c1", worker._clients)
        self.assertTrue(self.job(worker).settled)
        self.assertNotIn("c1", worker._finished)

    def test_cancellation_is_not_skip(self):
        worker = self.make(fetch=Mock(side_effect=DownloadCancelled()))
        worker._on_message(image_request(), noop, noop)
        with self.assertRaises(DownloadCancelled):
            worker._work_once()
        self.assertIsNone(self.job(worker).selected)

    def test_an_aborted_client_frees_its_slot_deletes_its_images_and_publishes_nothing(self):
        with tempfile.TemporaryDirectory() as directory:
            worker = self.make(directory, max_pending_batches=1)
            worker._on_message(image_request(), noop, noop)
            worker._work_once()
            reference = self.job(worker).raw
            self.assertIsNotNone(reference)
            self.assertFalse(worker.can_accept())
            done = Mock()
            worker.abort("c1", done)
            done.assert_called_once_with()
            self.assertTrue(worker.can_accept())
            self.assertFalse(worker._images.path(reference).exists())
            ack = Mock()
            worker._on_message(image_request(bio="b1:b"), ack, noop)
            ack.assert_called_once_with()
            drain_downloader(worker)
            self.assertEqual(worker.test_output.messages, [])
            self.assertIn("c1", self.make(directory)._finished)

    def test_the_end_of_a_client_deletes_its_journal_after_its_results_were_published(self):
        with tempfile.TemporaryDirectory() as directory:
            worker = self.make(directory)
            worker._on_message(image_request(), noop, noop)
            drain_downloader(worker)
            self.assertTrue(self.job(worker).settled)
            done = Mock()
            worker.client_done("c1", internal.encode_client_done("c1", 0), done)
            done.assert_called_once_with()
            self.assertEqual(worker._clients, {})
            self.assertEqual(list(JsonlRecoveryLog(Path(directory) / "journal").recover()), [("c1", None)])
            self.assertEqual(list((Path(directory) / "images").rglob("*.bin")), [])

    def test_a_job_whose_client_is_aborted_while_downloading_does_not_stop_the_worker(self):
        worker = None

        def fetch(url, **kwargs):
            worker.abort("c1", Mock())
            return b"image"

        worker = self.make(fetch=fetch)
        worker._on_message(image_request(), noop, noop)
        self.assertTrue(worker._work_once())
        self.assertEqual(worker._clients, {})
        self.assertFalse(worker._work_once())
        self.assertEqual(worker.test_output.messages, [])
