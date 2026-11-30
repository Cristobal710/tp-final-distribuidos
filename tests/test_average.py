import tempfile
import unittest
from unittest.mock import Mock, patch

from average import Average
from common.protocol import external, internal
from common.storage import JsonlRecoveryLog
from tests.q2_fakes import ConsumerQueue, OutputQueue, noop


class AverageTest(unittest.TestCase):

    def setUp(self):
        self.data_numbers = {}
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.outputs = [OutputQueue(), OutputQueue()]
        self.worker = self.start()

    def start(self, outputs=None):
        self.input = ConsumerQueue()
        if outputs is not None:
            self.outputs = outputs
        worker = Average(0, self.input, self.outputs, 2, JsonlRecoveryLog(self.directory.name))
        worker.recover()
        return worker

    def restart(self):
        self.worker = self.start([OutputQueue(), OutputQueue()])

    def stats(self, words, articles, client="c1", gateway=3, msg_id=None):
        if msg_id is None:
            index = self.data_numbers.get(client, 0)
            self.data_numbers[client] = index + 1
            msg_id = f"b{index}:t:a"
        self.input.deliver(self.worker, internal.encode_partial_average(
            client, gateway, internal.PartialAverage(words, articles), msg_id,
        ))

    def eof(self, origin, processed=1, total=2, sent=1, client="c1", gateway=3):
        start = 0 if origin == "text_processor_0" else total - processed
        processed_ids = [f"b{i}:t" for i in range(start, start + processed)]
        sent_ids = [f"b{i}:t:a" for i in range(start, start + sent)]
        self.input.deliver(self.worker, internal.encode_eof(
            client, gateway, origin, processed, total, sent, msg_id=f"{origin}:eof:a",
            processed_ids=processed_ids, sent_ids=sent_ids))

    def finals(self, output=0):
        return [value["average"] for value in self.outputs[output].decoded(internal.MsgType.FINAL_AVERAGE)]

    def test_uses_weighted_average_and_broadcasts_exact_totals(self):
        self.stats(10, 1)
        self.stats(18, 9)
        self.eof("text_processor_0")
        self.assertTrue(all(not output.messages for output in self.outputs))
        self.eof("text_processor_1")
        self.assertEqual(self.outputs[0].messages, self.outputs[1].messages)
        [value] = self.outputs[0].decoded(internal.MsgType.FINAL_AVERAGE)
        self.assertEqual(value["average"], internal.FinalAverage(28, 10))
        self.assertEqual((value["client_id"], value["gateway_id"], value["msg_id"]), ("c1", 3, "average_0:avg"))
        self.assertEqual(self.worker._clients, {})
        self.assertIn("c1", self.worker._finished)

    def test_waits_for_advertised_statistics_after_eofs(self):
        self.eof("text_processor_0")
        self.eof("text_processor_1")
        self.stats(2, 1)
        self.assertEqual(self.outputs[0].messages, [])
        self.stats(4, 1)
        self.assertEqual(self.finals(), [internal.FinalAverage(6, 2)])

    def test_waits_for_late_eof_to_complete_processed_total(self):
        self.stats(5, 2)
        self.eof("text_processor_0", processed=0, total=1, sent=0)
        self.eof("text_processor_1", processed=0, total=1, sent=0)
        self.assertEqual(self.outputs[0].messages, [])
        self.input.deliver(self.worker, internal.encode_late_eof("c1", 3, "text_processor_0", 1, 1,
                msg_id="text_processor_0:late:b0:t:a", processed_ids=["b0:t"], sent_ids=["b0:t:a"]))
        self.assertEqual(self.finals(), [internal.FinalAverage(5, 2)])

    def test_no_historical_articles_still_broadcasts_empty_baseline(self):
        self.eof("text_processor_0", processed=0, total=0, sent=0)
        self.eof("text_processor_1", processed=0, total=0, sent=0)
        for output in range(2):
            self.assertEqual(self.finals(output), [internal.FinalAverage(0, 0)])

    def test_zero_words_preserves_positive_article_count(self):
        self.stats(0, 4)
        self.eof("text_processor_0", processed=1, total=1, sent=1)
        self.eof("text_processor_1", processed=0, total=1, sent=0)
        self.assertEqual(self.finals(), [internal.FinalAverage(0, 4)])

    def test_clients_and_gateways_are_isolated(self):
        for client, gateway, words in (("a", 0, 5), ("b", 7, 10)):
            self.stats(words, 2, client, gateway)
            self.eof("text_processor_0", 1, 1, 1, client, gateway)
            self.eof("text_processor_1", 0, 1, 0, client, gateway)
        self.assertEqual([(v["client_id"], v["gateway_id"], v["average"]) for v in self.outputs[0].decoded()],
                         [("a", 0, internal.FinalAverage(5, 2)), ("b", 7, internal.FinalAverage(10, 2))])

    def test_completed_client_is_not_broadcast_again_even_after_restart(self):
        for _ in range(2):
            self.eof("text_processor_0", 0, 0, 0)
            self.eof("text_processor_1", 0, 0, 0)
        self.assertEqual(len(self.outputs[0].messages), 1)
        self.restart()
        self.eof("text_processor_0", 0, 0, 0)
        self.eof("text_processor_1", 0, 0, 0)
        self.assertEqual(self.outputs[0].messages, [])

    def test_repeated_statistics_with_the_same_id_are_counted_once(self):
        self.stats(10, 1, msg_id="b0:t:a")
        self.stats(10, 1, msg_id="b0:t:a")
        self.stats(4, 1, msg_id="b1:t:a")
        self.eof("text_processor_0", 2, 2, 2)
        self.eof("text_processor_1", 0, 2, 0)
        self.assertEqual(self.finals(), [internal.FinalAverage(14, 2)])

    def test_totals_and_seen_ids_survive_a_restart(self):
        self.stats(10, 1, msg_id="b0:t:a")
        self.eof("text_processor_0", 2, 2, 2)
        self.restart()
        self.stats(10, 1, msg_id="b0:t:a")
        self.stats(4, 1, msg_id="b1:t:a")
        self.assertEqual(self.finals(), [])
        self.eof("text_processor_1", 0, 2, 0)
        self.assertEqual(self.finals(), [internal.FinalAverage(14, 2)])

    def test_crash_after_commit_before_ack_does_not_count_the_redelivery(self):
        message = internal.encode_partial_average("c1", 3, internal.PartialAverage(10, 1), "b0:t:a")
        with self.assertRaises(ConnectionError):
            self.worker._on_message(message, Mock(side_effect=ConnectionError("channel lost")), noop)
        self.restart()
        self.input.deliver(self.worker, message)
        self.assertEqual(self.input.acks, 1)
        self.eof("text_processor_0", 1, 1, 1)
        self.eof("text_processor_1", 0, 1, 0)
        self.assertEqual(self.finals(), [internal.FinalAverage(10, 1)])

    def test_final_average_that_was_not_published_is_sent_after_restart(self):
        self.stats(5, 1)
        self.eof("text_processor_0", 1, 1, 1)
        with patch.object(self.outputs[1], "send", side_effect=OSError("broker unavailable")):
            with self.assertRaises(OSError):
                self.eof("text_processor_1", 0, 1, 0)
        self.assertEqual(self.input.acks, 3)
        first = self.outputs[0].messages[0]
        self.restart()
        self.assertEqual(self.outputs[0].messages, [])
        self.assertEqual(self.outputs[1].messages, [first])
        self.assertEqual(list(JsonlRecoveryLog(self.directory.name).recover()), [("c1", None)])

    def test_invalid_statistics_are_discarded_without_changing_totals(self):
        message = external.serialize({"type": internal.MsgType.PARTIAL_AVERAGE, "client_id": "c1",
                                      "gateway_id": 3, "rows": [[-1, 2]]})
        self.input.deliver(self.worker, message)
        self.assertEqual(self.input.acks, 1)
        self.assertEqual(self.worker._clients, {})

    def test_stop_and_close(self):
        self.worker.stop()
        self.worker.close()
        self.assertTrue(self.input.stopped)
        self.assertTrue(all(output.closed for output in self.outputs))

    def abort(self, client="c1"):
        done = Mock()
        self.worker.abort(client, done)
        self.input.pump()
        done.assert_called_once()

    def test_an_aborted_client_is_forgotten_and_its_late_messages_are_dropped(self):
        self.stats(10, 1)
        self.stats(4, 1, client="c2")
        self.abort()
        self.assertEqual(set(self.worker._clients), {"c2"})
        self.stats(18, 9)
        self.eof("text_processor_0")
        self.eof("text_processor_1")
        self.assertEqual(self.outputs[0].messages, [])
        self.restart()
        self.assertEqual(set(self.worker._clients), {"c2"})
        self.assertIn("c1", self.worker._finished)
        self.abort()

    def test_an_aborted_client_does_not_send_its_pending_final_average(self):
        failing = OutputQueue()
        failing.send = Mock(side_effect=OSError("caida"))
        self.worker = self.start([failing, OutputQueue()])
        self.stats(10, 1)
        self.stats(18, 9)
        self.eof("text_processor_0")
        with self.assertRaises(OSError):
            self.eof("text_processor_1")
        self.abort()
        self.restart()
        self.assertEqual(self.worker._clients, {})
        self.assertTrue(all(not output.messages for output in self.outputs))


if __name__ == "__main__":
    unittest.main()
