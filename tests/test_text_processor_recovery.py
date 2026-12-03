import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from common.protocol import internal
from common.storage import JsonlRecoveryLog
from q5_output import Q5Output
from tests.q2_fakes import ConsumerQueue, OutputQueue, noop
from tests.test_id_tracker import control
from text_processor import TextProcessor
from words_output import WordsOutput


def texts(batch=0, client="c1", gateway=0, abstract="The sun moon", period=True):
    return internal.encode_texts(client, gateway, [internal.Text("url", abstract, period, "en")], f"b{batch}:t")


def source(origin=0, processed=("b0",), sent=("b0:t",), total=1, late=False):
    value = control(f"classifier_{origin}", processed, sent, total, late=late)
    return internal.encode_late_eof(**{k: v for k, v in value.items() if k != "type"}) if late else internal.encode_eof(
        **{k: v for k, v in value.items() if k != "type"})


class TextProcessorRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.queues = {name: OutputQueue() for name in ("palabras.0", "palabras.1", "promedio.0", "comparacion.0", "comparacion.1")}
        self.controls = {f"control.{i}": OutputQueue() for i in range(2)}
        self.worker = self.make()

    def make(self, processor=0, classifiers=1, recovered=None, max_pending_bytes=1024 * 1024):
        words = WordsOutput("palabras", [self.queues[f"palabras.{i}"] for i in range(2)], 2, 10000)
        q5 = Q5Output("promedio", [self.queues["promedio.0"]], "comparacion",
                      [self.queues[f"comparacion.{i}"] for i in range(2)], 2, 10000)
        worker = TextProcessor(processor, ConsumerQueue, ConsumerQueue, self.controls, [words, q5], classifiers,
                               {"the"}, JsonlRecoveryLog(Path(self.directory.name) / f"tp{processor}"),
                               retry_seconds=0, recovered=recovered, max_pending_bytes=max_pending_bytes)
        worker.recover()
        return worker

    def deliver(self, message, worker=None, control=False, ack=None):
        worker = worker or self.worker
        callback = worker._on_control_message if control else worker._on_message
        ack = ack or Mock()
        callback(message, ack, noop)
        return ack

    def received(self, kind=None):
        return [value for queue in self.queues.values() for value in queue.decoded(kind)]

    def test_commit_precedes_ack_and_publication(self):
        def ack():
            records = list(JsonlRecoveryLog(Path(self.directory.name) / "tp0").recover())
            self.assertEqual(records[0][1]["input"], ["data", "b0:t"])
            self.assertTrue(records[0][1]["outputs"])
            self.assertEqual(self.received(), [])
        self.deliver(texts(), ack=ack)
        self.worker.drain()
        words = {word.word for value in self.received(internal.MsgType.WORDS) for word in value["words"]}
        self.assertEqual(words, {"sun", "moon"})

    def test_redelivery_after_commit_before_ack_does_not_duplicate_state_or_outputs(self):
        with self.assertRaises(ConnectionError):
            self.deliver(texts(), ack=Mock(side_effect=ConnectionError("lost ACK")))
        self.worker = self.make()
        self.deliver(texts()).assert_called_once()
        self.worker.drain()
        self.assertEqual(self.worker._clients["c1"].processed, {"b0:t"})
        ids = [v["msg_id"] for v in self.received()]
        self.assertEqual(len(ids), len(set(ids)))

    def test_commit_failure_leaves_input_unacked_and_nothing_published(self):
        ack = Mock()
        with patch.object(self.worker._log, "append", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                self.deliver(texts(), ack=ack)
        ack.assert_not_called()
        self.assertEqual(self.received(), [])
        self.assertEqual(self.worker._clients, {})

    def test_saved_outputs_replay_without_new_input_and_confirmed_ones_stay_retired(self):
        self.deliver(texts())
        self.worker._send_one()
        first_count = len(self.received())
        self.worker = self.make()
        self.worker.drain()
        self.assertEqual(len(self.received()), first_count + 2)
        before = self.received()
        self.worker = self.make()
        self.worker.drain()
        self.assertEqual(self.received(), before)

    def test_publish_before_confirmation_retries_identical_bytes(self):
        self.deliver(texts())
        item = self.worker._outbox.peek()
        with patch.object(self.worker._outbox, "confirm", side_effect=OSError("crash")):
            with self.assertRaises(OSError):
                self.worker._send_one()
        self.worker = self.make()
        self.worker.drain()
        bodies = self.queues[item.destination].messages
        self.assertEqual(bodies[0], bodies[1])
        self.assertEqual(bodies[0], item.body)

    def test_transient_publisher_failure_keeps_output_pending(self):
        self.deliver(texts())
        item = self.worker._outbox.peek()
        with patch.object(self.queues[item.destination], "send", side_effect=OSError("broker")):
            self.worker._send_one()
        self.assertEqual(self.worker._outbox.peek(), item)
        self.worker.drain()
        self.assertIsNone(self.worker._outbox.peek())

    def test_partial_control_fanout_recovers_each_destination_independently(self):
        message = source()
        self.deliver(message)
        self.worker._send_one()
        self.worker = self.make()
        self.deliver(message)
        self.worker.drain()
        self.assertEqual([q.messages for q in self.controls.values()], [[message], [message]])

    def test_control_is_committed_before_ack_and_its_eof_survives_restart(self):
        message = source()
        with self.assertRaises(ConnectionError):
            self.deliver(message, control=True, ack=Mock(side_effect=ConnectionError("ACK")))
        self.worker = self.make()
        self.deliver(message, control=True)
        self.worker.drain()
        initial = self.received(internal.MsgType.EOF)
        self.assertEqual(len(initial), 5)
        self.assertTrue(all(v["processed_ids"] == [] and v["total"] == 1 for v in initial))
        self.assertEqual(len({v["msg_id"] for v in initial}), 5)

    def test_late_text_after_restart_has_durable_late_eof_and_is_counted_once(self):
        self.deliver(source(), control=True)
        self.worker.drain()
        self.worker = self.make()
        self.deliver(texts())
        self.worker = self.make()
        self.deliver(texts())
        self.worker.drain()
        late = self.received(internal.MsgType.LATE_EOF)
        self.assertEqual(len(late), 5)
        self.assertTrue(all(v["processed_ids"] == ["b0:t"] for v in late))
        self.assertTrue(all(v["msg_id"].startswith("text_processor_0:late:b0:t:") for v in late))

    def test_zero_text_branch_waits_for_all_classifier_coverage(self):
        worker = self.make(processor=1, classifiers=2)
        self.deliver(source(0, ["b0"], [], 2), worker, control=True)
        worker.drain()
        self.assertEqual(self.received(), [])
        self.deliver(source(1, ["b1"], [], 2), worker, control=True)
        worker.drain()
        self.assertTrue(all(v["total"] == 0 and v["sent_ids"] == [] for v in self.received()))
        self.assertEqual(len(self.received()), 5)

    def test_classifier_overlap_and_duplicate_late_controls_do_not_inflate_total(self):
        worker = self.make(processor=1, classifiers=2)
        for origin in (0, 1):
            self.deliver(source(origin, ["b0"], ["b0:t"], 2), worker, control=True)
        late = source(0, ["b1"], [], 2, late=True)
        self.deliver(late, worker, control=True)
        self.deliver(late, worker, control=True)
        worker.drain()
        self.assertTrue(all(v["total"] == 1 for v in self.received()))
        self.assertEqual(len(self.received()), 5)

    def test_finished_metadata_is_retained_after_other_clients_and_restart(self):
        self.deliver(source(), control=True)
        for i in range(5):
            self.deliver(texts(client=f"other{i}"))
        self.worker.drain()
        self.worker = self.make()
        self.deliver(texts())
        self.worker.drain()
        self.assertEqual(len(self.received(internal.MsgType.LATE_EOF)), 5)

    def test_duplicate_content_conflict_is_rejected_before_commit(self):
        self.deliver(texts())
        before = list(JsonlRecoveryLog(Path(self.directory.name) / "tp0").recover())
        with self.assertRaises(ValueError):
            self.deliver(texts(abstract="different"))
        self.assertEqual(list(JsonlRecoveryLog(Path(self.directory.name) / "tp0").recover()), before)

    def test_data_and_control_copies_have_independent_deduplication(self):
        message = source()
        self.deliver(message)
        self.deliver(message, control=True)
        self.worker.drain()
        self.assertEqual([q.messages for q in self.controls.values()], [[message], [message]])
        self.assertEqual(len(self.received(internal.MsgType.EOF)), 5)

    def test_outbox_capacity_recovers_without_blocking_the_consumer_loop(self):
        worker = self.make(processor=1, max_pending_bytes=1)
        self.deliver(texts(), worker)
        self.assertFalse(worker.can_accept())
        worker.drain()
        self.assertTrue(worker.can_accept())

    def test_invalid_messages_are_discarded(self):
        for message in (b"invalid", internal.encode_texts("c1", 0, [])):
            self.deliver(message).assert_called_once()
        self.assertEqual(self.worker._clients, {})

    def test_consumers_open_only_after_recovery_and_thread_failure_propagates(self):
        calls = []
        class BrokenControl:
            def run_in_consumer_thread(self, callback):
                callback()
            def start_consuming(self, callback):
                raise OSError("control failed")
            def stop_consuming(self):
                pass
            def close(self):
                pass

            def resume_consuming(self):
                pass
        worker = self.make(processor=1, recovered=lambda: calls.append("recovered"))
        worker._open_control_input = lambda: calls.append("control") or BrokenControl()
        worker._open_text_queue = lambda: calls.append("data") or ConsumerQueue()
        with self.assertRaises(OSError):
            worker.run()
        self.assertLess(calls.index("recovered"), calls.index("control"))
        self.assertNotIn("data", calls)

    def test_preparation_is_pure_and_deterministic(self):
        from text_processor import ProcessedText
        value = [ProcessedText("url", False, "en", ["sun", "moon"])]
        for output in self.worker._outputs:
            first = output.prepare_batch("c1", 0, value, "b7:t")
            self.assertEqual(first, output.prepare_batch("c1", 0, value, "b7:t"))
            self.assertEqual(self.received(), [])
            with self.assertRaises(ValueError):
                output.prepare_batch("c1", 0, value, None)

    def test_an_aborted_client_is_forgotten_its_outputs_dropped_and_it_survives_a_restart(self):
        self.deliver(texts())
        self.deliver(texts(client="c2"))
        done = Mock()
        self.worker.abort("c1", done)
        done.assert_called_once()
        self.worker.drain()
        self.assertTrue(self.received())
        self.assertEqual({value["client_id"] for value in self.received()}, {"c2"})
        self.deliver(texts(batch=1)).assert_called_once()
        self.assertEqual(set(self.worker._clients), {"c2"})
        self.worker = self.make()
        self.assertIn("c1", self.worker._finished)
        self.assertEqual(set(self.worker._clients), {"c2"})

    def test_the_end_of_a_client_deletes_its_journal_and_ignores_what_arrives_later(self):
        self.deliver(texts())
        self.worker.drain()
        done = Mock()
        self.worker.client_done("c1", internal.encode_client_done("c1", 0), done)
        done.assert_called_once()
        self.assertEqual(list(JsonlRecoveryLog(Path(self.directory.name) / "tp0").recover()), [("c1", None)])
        before = len(self.received())
        self.deliver(texts()).assert_called_once()
        self.worker.drain()
        self.assertEqual(len(self.received()), before)
        self.assertEqual(self.make()._clients, {})
