"""Workers sleep until durable work or shutdown makes their predicate true."""
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from classifier import Classifier
from common.protocol import external, internal
from common.storage import JsonlRecoveryLog
from filter_biography import FilterBiography
from join_q3 import JoinQ3
from tests.q2_fakes import ConsumerQueue, OutputQueue, noop
from tests.test_classifier import article
from text_processor import TextProcessor
from words_output import WordsOutput


class WorkerWaitTest(unittest.TestCase):
    kinds = ("classifier", "filter", "text", "stage")

    def worker(self, kind):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        log = JsonlRecoveryLog(directory.name)
        output = OutputQueue()
        if kind == "classifier":
            worker = Classifier(0, ConsumerQueue, ConsumerQueue, {}, output, output, lambda _: output, log)
        elif kind == "filter":
            worker = FilterBiography(0, ConsumerQueue, ConsumerQueue, output, lambda _: output, log)
        elif kind == "text":
            words = WordsOutput("words", [output], 100, 10000)
            worker = TextProcessor(0, ConsumerQueue, ConsumerQueue, {}, [words], 1, set(), log)
        else:
            worker = JoinQ3(0, ConsumerQueue, lambda _: output, "results", 1, 100, 10000, log, None)
        worker.recover()
        return worker, output

    def deliver(self, kind, worker, number=0):
        client = f"client{number}"
        if kind == "classifier":
            body = internal.encode_articles(client, 0, [article(number)], f"b{number}")
        elif kind == "filter":
            body = internal.encode_bios(client, 0, [internal.Bio("Ada", "article", "Biography", "image")],
                                        f"b{number}:b")
        elif kind == "text":
            body = internal.encode_texts(client, 0, [internal.Text("article", "sun moon", True, "en")],
                                         f"b{number}:t")
        else:
            body = internal.encode_results(client, 0, 3, [["sun"]], f"word_counter_0:s{number}")
            value = external.deserialize(body)
            value.pop("query")
            value["type"] = internal.MsgType.SHARED_WORDS
            body = external.serialize(value)
        worker._on_message(body, noop, noop)
        if kind == "stage":
            worker._on_message(internal.encode_eof(client, 0, "word_counter_0", 1, 1, 1,
                                                   msg_id=f"word_counter_0:eof:{number}"), noop, noop)

    def start(self, kind, worker):
        waiting = threading.Event()
        timeouts = []
        original = worker._wake.wait

        def wait(timeout=None):
            timeouts.append(timeout)
            waiting.set()
            return original(timeout)

        patcher = patch.object(worker._wake, "wait", side_effect=wait)
        patcher.start()
        self.addCleanup(patcher.stop)
        target = worker._work if kind == "stage" else worker._send_outputs
        thread = threading.Thread(target=target, daemon=True)
        self.addCleanup(self.stop, worker, thread)
        thread.start()
        return thread, waiting, timeouts

    def stop(self, worker, thread):
        worker.stop()
        thread.join(2)
        self.assertFalse(thread.is_alive(), "worker missed shutdown notification")
        self.assertIsNone(worker._error)

    def test_idle_workers_wait_without_a_timeout_and_wake_for_input(self):
        for kind in self.kinds:
            with self.subTest(kind=kind):
                worker, output = self.worker(kind)
                sent = threading.Event()
                send = output.send
                output.send = lambda body: (send(body), sent.set())
                thread, waiting, timeouts = self.start(kind, worker)
                self.assertTrue(waiting.wait(2))
                self.deliver(kind, worker)
                self.assertTrue(sent.wait(2), "input did not wake the worker")
                self.stop(worker, thread)
                self.assertTrue(timeouts)
                self.assertTrue(all(timeout is None for timeout in timeouts))

    def test_work_queued_before_the_worker_starts_is_not_lost(self):
        for kind in self.kinds:
            with self.subTest(kind=kind):
                worker, output = self.worker(kind)
                self.deliver(kind, worker)
                sent = threading.Event()
                send = output.send
                output.send = lambda body: (send(body), sent.set())
                thread, _, _ = self.start(kind, worker)
                self.assertTrue(sent.wait(2))
                self.stop(worker, thread)

    def test_stop_before_the_worker_waits_does_not_hang(self):
        for kind in self.kinds:
            with self.subTest(kind=kind):
                worker, _ = self.worker(kind)
                worker.stop()
                thread, _, timeouts = self.start(kind, worker)
                self.stop(worker, thread)
                self.assertEqual(timeouts, [])

    def test_work_arriving_during_publication_is_not_lost(self):
        for kind in self.kinds:
            with self.subTest(kind=kind):
                worker, output = self.worker(kind)
                entered, release, second = threading.Event(), threading.Event(), threading.Event()
                self.addCleanup(release.set)
                send = output.send

                def blocked(body):
                    if not entered.is_set():
                        entered.set()
                        if not release.wait(2):
                            raise TimeoutError("test did not release publication")
                    send(body)
                    if internal.decode(body)[1]["client_id"] == "client1":
                        second.set()

                output.send = blocked
                self.deliver(kind, worker)
                thread, _, _ = self.start(kind, worker)
                self.assertTrue(entered.wait(2))
                self.deliver(kind, worker, 1)
                release.set()
                self.assertTrue(second.wait(2))
                self.stop(worker, thread)

    def test_new_input_does_not_bypass_publish_retry_backoff(self):
        for kind in self.kinds:
            with self.subTest(kind=kind):
                worker, output = self.worker(kind)
                worker._retry_seconds = 60
                output.send = Mock(side_effect=ConnectionError("broker unavailable"))
                retrying = threading.Event()
                wait = worker._stopping.wait

                def backoff(timeout=None):
                    retrying.set()
                    return wait(timeout)

                with patch.object(worker._stopping, "wait", side_effect=backoff):
                    self.deliver(kind, worker)
                    thread, _, _ = self.start(kind, worker)
                    self.assertTrue(retrying.wait(2))
                    self.deliver(kind, worker, 1)
                    self.assertEqual(output.send.call_count, 1)
                    self.stop(worker, thread)

    def test_filter_client_done_wakes_idle_sender_to_retire_its_journal(self):
        worker, _ = self.worker("filter")
        retired = threading.Event()
        finish = worker._log.finish

        def finish_client(client):
            finish(client)
            retired.set()

        with patch.object(worker._log, "finish", side_effect=finish_client):
            thread, waiting, _ = self.start("filter", worker)
            self.assertTrue(waiting.wait(2))
            worker.client_done("client", internal.encode_client_done("client", 0), noop)
            self.assertTrue(retired.wait(2))
            self.stop(worker, thread)
        self.assertIn("client", worker._finished)


if __name__ == "__main__":
    unittest.main()
