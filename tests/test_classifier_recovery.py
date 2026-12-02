import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from classifier import Classifier
from common.protocol import internal
from common.storage import JsonlRecoveryLog
from tests.test_classifier import FakeControlInput, FakeOutputQueue, article, gateway_eof


class ClassifierRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.workers = []

    def worker(self, replica=0, directory=None, limit=2 ** 20):
        worker = Classifier(replica, Mock(), Mock(), {"control.0": FakeOutputQueue(), "control.1": FakeOutputQueue()},
                            FakeOutputQueue(), FakeOutputQueue(), lambda _: FakeOutputQueue(),
                            JsonlRecoveryLog(directory or self.directory.name), max_pending_bytes=limit, retry_seconds=0)
        worker._classification_queue = Mock()
        worker._control_input = Mock()
        worker.recover()
        self.workers.append(worker)
        return worker

    def batch(self, number=0, language="en"):
        return internal.encode_articles("c", 0, [article(number, language)], f"b{number}")

    def deliver(self, worker, message, control=False):
        ack = Mock()
        callback = worker._on_control_message if control else worker._on_message
        callback(message, ack, Mock(side_effect=AssertionError("unexpected nack")))
        return ack

    def drain(self, worker):
        while (item := worker._outbox.peek()) is not None:
            worker._publisher(item.destination).send(item.body)
            worker._outbox.confirm(item.client_id, item.message_id, item.destination)
            worker._finish_if_drained(item.client_id)
        worker._resume_inputs()

    def test_commit_contains_state_and_all_outputs_before_ack(self):
        worker = self.worker()
        def ack():
            records = list(JsonlRecoveryLog(self.directory.name).recover())
            [(_, event)] = records
            self.assertEqual(event["input"], ["data", "b0"])
            self.assertEqual(event["state"]["batch_id"], "b0")
            self.assertEqual([o["msg_id"] for o in event["outputs"]], ["b0:t", "b0:b", "b0:q1"])
            self.assertEqual(worker._text_queue.sent, [])
        worker._on_message(self.batch(), ack, Mock())

    def test_crash_after_commit_before_ack_recovers_without_reclassification(self):
        worker = self.worker()
        with self.assertRaises(ConnectionError):
            worker._on_message(self.batch(), Mock(side_effect=ConnectionError("channel lost")), Mock())
        rebooted = self.worker()
        with patch("classifier.classify", side_effect=AssertionError("duplicate reclassified")):
            self.deliver(rebooted, self.batch()).assert_called_once_with()
        self.assertEqual(rebooted._clients["c"].batches, {"b0"})
        self.drain(rebooted)
        self.assertEqual(len(rebooted._text_queue.data()), 1)

    def test_same_batch_on_another_replica_has_identical_output_ids_and_bodies(self):
        first = self.worker()
        self.deliver(first, self.batch())
        with tempfile.TemporaryDirectory() as other:
            second = self.worker(replica=1, directory=other)
            self.deliver(second, self.batch())
            a = [v for _, r in first._log.recover() for v in r["outputs"]]
            b = [v for _, r in second._log.recover() for v in r["outputs"]]
            self.assertEqual(a, b)

    def test_confirm_record_failure_replays_exact_already_published_body(self):
        worker = self.worker()
        self.deliver(worker, self.batch())
        body = worker._outbox.peek().body
        with patch.object(worker._log, "append", side_effect=OSError("crash after publish")):
            worker._send_outputs()
        self.assertEqual(len(worker._text_queue.data()), 1)
        self.assertEqual(self.worker()._outbox.peek().body, body)

    def test_broadcast_confirms_each_destination_separately(self):
        worker = self.worker()
        self.deliver(worker, gateway_eof("c", 0))
        item = worker._outbox.peek()
        self.assertEqual(item.destination, "control.0")
        worker._outbox.confirm(item.client_id, item.message_id, item.destination)
        rebooted = self.worker()
        self.assertEqual(rebooted._outbox.peek().destination, "control.1")
        self.deliver(rebooted, gateway_eof("c", 0), control=True).assert_called_once_with()
        self.assertTrue(rebooted._clients["c"].eof_prepared)

    def test_eof_counts_committed_unsent_outputs_and_late_batch_keeps_snapshot(self):
        worker = self.worker()
        self.deliver(worker, self.batch(0, "fr"))
        self.deliver(worker, gateway_eof("c", 2), control=True)
        self.deliver(worker, self.batch(1))
        self.drain(worker)
        [(kind, first), (late_kind, late)] = worker._results_queues[0].eofs()
        self.assertEqual((kind, first["processed_ids"], first["sent_ids"]), (internal.MsgType.EOF, ["b0"], []))
        self.assertEqual((late_kind, late["processed_ids"], late["sent_ids"]),
                         (internal.MsgType.LATE_EOF, ["b1"], ["b1:q1"]))
        self.assertIn("c", worker._clients)  
        self.assertTrue(list(worker._log.recover()))

    def test_done_is_recovered_and_only_deletes_after_outbox_drains(self):
        worker = self.worker()
        self.deliver(worker, self.batch())
        self.deliver(worker, internal.encode_client_done("c", 0), control=True)
        self.assertTrue(worker._clients["c"].closing)
        rebooted = self.worker()
        self.assertTrue(rebooted._clients["c"].closing)
        self.drain(rebooted)
        self.assertEqual(list(rebooted._log.recover()), [("c", None)])
        final = self.worker()
        self.deliver(final, self.batch()).assert_called_once_with()
        self.deliver(final, gateway_eof("c", 1), control=True).assert_called_once_with()
        self.assertIsNone(final._outbox.peek())

    def test_control_ack_waits_for_durable_acceptance(self):
        worker = self.worker()
        ack = Mock()
        with patch.object(worker._log, "append", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                worker._on_control_message(gateway_eof("c", 0), ack, Mock())
        ack.assert_not_called()

    def test_capacity_defers_input_without_blocking_consumer_and_resumes_on_its_thread(self):
        worker = self.worker(limit=1)
        self.deliver(worker, self.batch()).assert_called_once_with()
        ack = self.deliver(worker, self.batch(1))
        ack.assert_not_called()
        self.assertEqual(set(worker._deferred), {"data"})
        self.drain(worker)
        worker._classification_queue.run_in_consumer_thread.assert_called_once()
        worker._classification_queue.run_in_consumer_thread.call_args.args[0]()
        ack.assert_called_once_with()
        self.assertEqual(worker._clients["c"].batches, {"b0", "b1"})

    def test_sender_restarts_without_new_inputs_and_consumers_open_after_replay(self):
        worker = self.worker()
        self.deliver(worker, self.batch())
        control = FakeControlInput()
        data = FakeControlInput()
        sent = threading.Event()
        results = FakeOutputQueue()
        results.send = lambda message: sent.set()
        rebooted = Classifier(0, lambda: data, lambda: control, {}, FakeOutputQueue(), FakeOutputQueue(),
                              lambda _: results, JsonlRecoveryLog(self.directory.name))
        replay_done = Mock()
        rebooted._recovered = replay_done
        def open_data():
            replay_done.assert_called_once_with()
            return data
        rebooted._open_classification_queue = open_data
        thread = threading.Thread(target=rebooted.run)
        thread.start()
        try:
            self.assertTrue(sent.wait(3), "Recovered outputs were not sent")
        finally:
            rebooted.stop()
            thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertIsNone(rebooted._error)

    def test_an_aborted_client_is_forgotten_and_its_pending_outputs_are_dropped(self):
        worker = self.worker()
        self.deliver(worker, self.batch())
        done = Mock()
        worker.abort("c", done)
        done.assert_called_once_with()
        self.drain(worker)
        self.assertEqual(worker._text_queue.sent, [])
        self.deliver(worker, self.batch(1)).assert_called_once_with()
        self.assertEqual(worker._clients, {})
        self.assertEqual(list(JsonlRecoveryLog(self.directory.name).recover()), [("c", None)])
        self.assertIn("c", self.worker()._finished)

    def test_the_end_of_a_client_waits_for_its_pending_outputs_and_then_deletes_its_journal(self):
        worker = self.worker()
        self.deliver(worker, self.batch())
        done = Mock()
        worker.client_done("c", internal.encode_client_done("c", 0), done)
        done.assert_called_once_with()
        self.assertTrue(worker._clients["c"].closing)
        self.assertNotIn("c", worker._finished)
        self.drain(worker)
        self.assertEqual(len(worker._text_queue.data()), 1)
        self.assertIn("c", worker._finished)
        self.assertEqual(list(JsonlRecoveryLog(self.directory.name).recover()), [("c", None)])
        self.deliver(worker, self.batch(1)).assert_called_once_with()
        self.assertEqual(worker._clients, {})

    def test_an_output_sent_while_its_client_was_aborted_is_not_confirmed(self):
        worker = self.worker()
        self.deliver(worker, self.batch())
        aborted = threading.Event()
        worker._text_queue.send = lambda body: (worker.abort("c", Mock()), aborted.set())
        sender = threading.Thread(target=worker._send_outputs)
        sender.start()
        self.assertTrue(aborted.wait(3))
        worker._stopping.wait(0.3)
        worker.stop()
        sender.join(3)
        self.assertFalse(sender.is_alive())
        self.assertIsNone(worker._error)
        self.assertIsNone(worker._outbox.peek())


if __name__ == "__main__":
    unittest.main()
