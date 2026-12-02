import tempfile
import unittest
from unittest.mock import Mock, patch

from common.protocol import internal
from common.storage import JsonlRecoveryLog
from comparator import Comparator, exceeds_average
from tests.q2_fakes import ConsumerQueue, OutputQueue, noop


class ComparatorTest(unittest.TestCase):

    def setUp(self):
        self.data_numbers = {}
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.results = {}
        self.worker = self.start()
        self.sent_ids = 0

    def start(self):
        self.input, self.averages = ConsumerQueue(), ConsumerQueue()

        def open_results(gateway_id):
            return self.results.setdefault(gateway_id, OutputQueue())

        worker = Comparator(0, self.input, self.averages, open_results, 2, 2, 1000,
                            JsonlRecoveryLog(self.directory.name))
        self.addCleanup(worker.close)
        worker.recover()
        return worker

    def restart(self):
        self.results = {}
        self.worker = self.start()

    def send(self, *counts, client="c1", gateway=3, msg_id=None):
        if msg_id is None:
            msg_id = f"b{self.sent_ids}:t:c0"
            self.sent_ids += 1
        rows = [internal.CandidateArticle(f"url-{msg_id}-{i}", count) for i, count in enumerate(counts)]
        self.input.deliver(self.worker, internal.encode_candidates(client, gateway, rows, msg_id))
        return rows

    def average(self, words, articles, client="c1", gateway=3, pump=True):
        self.worker._on_average_message(
            internal.encode_average(client, gateway, internal.FinalAverage(words, articles), "average_0:avg"),
            self.averages.ack, noop,
        )
        if pump:
            self.input.pump()
            self.averages.pump()

    def eof(self, origin, processed=1, total=2, sent=1, client="c1", gateway=3):
        start = 0 if origin == "text_processor_0" else total - processed
        processed_ids = [f"b{i}:t" for i in range(start, start + processed)]
        sent_ids = [f"b{i}:t:c0" for i in range(start, start + sent)]
        self.input.deliver(self.worker, internal.encode_eof(
            client, gateway, origin, processed, total, sent, msg_id=f"{origin}:eof:c0",
            processed_ids=processed_ids, sent_ids=sent_ids))

    def result_rows(self, gateway=3):
        if gateway not in self.results:
            return []
        return [row for value in self.results[gateway].decoded(internal.MsgType.RESULTS) for row in value["rows"]]

    def test_strict_exact_comparison_and_empty_baseline(self):
        baseline = internal.FinalAverage(5, 2)
        self.assertFalse(exceeds_average(2, baseline))
        self.assertTrue(exceeds_average(3, baseline))
        self.assertFalse(exceeds_average(3, internal.FinalAverage(6, 2)))
        self.assertFalse(exceeds_average(100, internal.FinalAverage(0, 0)))
        self.assertFalse(exceeds_average(0, internal.FinalAverage(0, 2)))
        self.assertTrue(exceeds_average(1, internal.FinalAverage(0, 2)))
        self.assertFalse(exceeds_average(2 ** 60, internal.FinalAverage(2 ** 60 + 1, 1)))

    def test_candidates_are_journaled_before_ack_while_waiting_for_average(self):
        rows = self.send(2, 3, 4)
        [(client, record)] = JsonlRecoveryLog(self.directory.name).recover()
        self.assertEqual((client, record["type"], record["rows"]), ("c1", "CANDIDATES", [list(r) for r in rows]))
        self.assertEqual(self.results, {})
        self.assertEqual(self.input.acks, 1)

    def test_drains_pending_candidates_and_publishes_only_matches_with_derived_ids(self):
        rows = self.send(2, 3, 4)
        self.average(6, 2)
        self.assertEqual(self.result_rows(), [list(rows[2])])
        self.assertEqual([v["msg_id"] for v in self.results[3].decoded(internal.MsgType.RESULTS)], ["b0:t:c0:r0"])
        self.assertEqual(self.worker._clients["c1"].pending, {})
        self.assertEqual(self.averages.acks, 1)

    def test_average_ack_is_scheduled_on_its_connection_thread(self):
        self.average(0, 1, pump=False)
        self.input.pump()
        self.assertEqual(self.averages.acks, 0)
        self.averages.pump()
        self.assertEqual(self.averages.acks, 1)

    def test_candidates_after_average_are_compared_without_waiting(self):
        self.average(2, 1)
        rows = self.send(2, 3)
        self.assertEqual(self.result_rows(), [list(rows[1])])
        self.assertEqual(self.worker._clients["c1"].pending, {})

    def test_eofs_before_average_wait_until_pending_results_are_published(self):
        self.send(4)
        self.eof("text_processor_0", 1, 1, 1)
        self.eof("text_processor_1", 0, 1, 0)
        self.assertEqual(self.results, {})
        self.average(2, 1)
        kinds = [internal.decode(message)[0] for message in self.results[3].messages]
        self.assertEqual(kinds, [internal.MsgType.RESULTS, internal.MsgType.EOF])
        [eof] = self.results[3].decoded(internal.MsgType.EOF)
        self.assertEqual((eof["query"], eof["processed"], eof["total"], eof["sent"]), (5, 1, 1, 1))
        self.assertEqual(eof["msg_id"], "comparator_0:eof:q5")
        self.assertEqual(self.worker._clients, {})

    def test_eofs_before_candidate_wait_for_advertised_messages(self):
        self.average(0, 1)
        self.eof("text_processor_0", 1, 1, 1)
        self.eof("text_processor_1", 0, 1, 0)
        self.assertEqual(self.results, {})
        self.send(1)
        self.assertEqual(len(self.results[3].decoded(internal.MsgType.EOF)), 1)

    def test_late_upstream_accounting_is_required_before_completion(self):
        self.average(0, 1)
        self.send(1)
        self.eof("text_processor_0", 0, 1, 0)
        self.eof("text_processor_1", 0, 1, 0)
        self.assertEqual(self.results[3].decoded(internal.MsgType.EOF), [])
        self.input.deliver(self.worker, internal.encode_late_eof("c1", 3, "text_processor_0", 1, 1,
                msg_id="text_processor_0:late:b0:t:c0", processed_ids=["b0:t"], sent_ids=["b0:t:c0"]))
        self.assertEqual(len(self.results[3].decoded(internal.MsgType.EOF)), 1)

    def test_draining_takes_one_pending_message_per_step(self):
        for _ in range(3):
            self.send(0)
        self.average(10, 1, pump=False)
        self.input.pending.get_nowait()()
        self.input.pending.get_nowait()()
        self.assertEqual(len(self.worker._clients["c1"].pending), 2)
        self.input.pump()
        self.assertEqual(self.worker._clients["c1"].pending, {})

    def test_new_candidates_can_arrive_during_drain(self):
        old = self.send(2, 3, 4)
        self.average(1, 1, pump=False)
        self.input.pending.get_nowait()()
        new = self.send(5)
        self.input.pump()
        self.averages.pump()
        self.assertCountEqual(self.result_rows(), [list(row) for row in old + new])

    def test_repeated_candidates_with_the_same_id_are_compared_once(self):
        self.send(4, msg_id="b0:t:c0")
        self.send(4, msg_id="b0:t:c0")
        self.average(2, 1)
        self.send(5, msg_id="b1:t:c0")
        self.send(5, msg_id="b1:t:c0")
        self.assertEqual(len(self.result_rows()), 2)
        self.eof("text_processor_0", 2, 2, 2)
        self.eof("text_processor_1", 0, 2, 0)
        [eof] = self.results[3].decoded(internal.MsgType.EOF)
        self.assertEqual((eof["processed"], eof["sent"]), (2, 2))

    def test_duplicate_baseline_does_not_replay_pending_results(self):
        self.send(4)
        self.average(2, 1, pump=False)
        self.average(2, 1, pump=False)
        self.input.pump()
        self.averages.pump()
        self.assertEqual(len(self.result_rows()), 1)
        self.assertEqual(self.averages.acks, 2)
        self.average(2, 1)
        self.assertEqual(len(self.result_rows()), 1)

    def test_conflicting_baseline_is_discarded(self):
        self.send(4)
        self.average(2, 1, pump=False)
        self.average(100, 1, pump=False)
        self.input.pump()
        self.averages.pump()
        self.assertEqual(len(self.result_rows()), 1)
        self.assertEqual(self.worker._clients["c1"].baseline, internal.FinalAverage(2, 1))

    def test_no_historical_articles_produces_no_matches_and_completes(self):
        self.send(10, 20)
        self.average(0, 0)
        self.eof("text_processor_0", 1, 1, 1)
        self.eof("text_processor_1", 0, 1, 0)
        self.assertEqual(self.result_rows(), [])
        self.assertEqual(self.results[3].decoded(internal.MsgType.EOF)[0]["sent"], 0)

    def test_empty_candidate_input_still_completes(self):
        self.average(5, 2)
        self.eof("text_processor_0", 0, 0, 0)
        self.eof("text_processor_1", 0, 0, 0)
        [eof] = self.results[3].decoded(internal.MsgType.EOF)
        self.assertEqual((eof["processed"], eof["total"], eof["sent"]), (0, 0, 0))

    def test_clients_have_separate_state_and_gateways(self):
        a = self.send(3, client="a", gateway=0)
        b = self.send(3, client="b", gateway=7)
        self.average(2, 1, client="a", gateway=0)
        self.average(4, 1, client="b", gateway=7)
        self.assertEqual(self.result_rows(0), [list(a[0])])
        self.assertEqual(self.result_rows(7), [])
        self.assertEqual(b[0].word_count, 3)

    def test_result_limits_include_envelope_and_batch_row_limit(self):
        self.average(0, 1)
        self.send(1, 2, 3, 4, 5)
        values = self.results[3].decoded()
        self.assertEqual([len(v["rows"]) for v in values], [2, 2, 1])
        self.assertEqual([v["msg_id"] for v in values], ["b0:t:c0:r0", "b0:t:c0:r1", "b0:t:c0:r2"])
        self.results[3].messages.clear()
        row = internal.CandidateArticle("url", 1)
        limit = len(internal.encode_results("c1", 3, 5, [row], "b1:t:c0:r0"))
        self.worker._max_bytes = limit
        rows = [row, internal.CandidateArticle("X" * 1000, 10), row]
        self.input.deliver(self.worker, internal.encode_candidates("c1", 3, rows, "b1:t:c0"))
        self.assertEqual(self.result_rows(), [list(row), list(row)])
        self.assertTrue(all(len(message) <= limit for message in self.results[3].messages))

    def test_journal_write_failure_leaves_candidate_unacknowledged(self):
        with patch.object(self.worker._log, "append", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                self.send(1)
        self.assertEqual(self.input.acks, 0)

    def test_journal_write_failure_leaves_average_unacknowledged(self):
        with patch.object(self.worker._log, "append", side_effect=OSError("disk full")):
            self.average(0, 1, pump=False)
            with self.assertRaises(OSError):
                self.input.pump()
        self.averages.pump()
        self.assertEqual(self.averages.acks, 0)

    def test_pending_candidates_and_average_survive_a_restart_and_drain_again(self):
        rows = self.send(2, 3, 4)
        self.average(1, 1, pump=False)
        self.input.pending.get_nowait()()
        self.restart()
        self.assertEqual(self.worker._clients["c1"].baseline, internal.FinalAverage(1, 1))
        self.input.pump()
        self.assertEqual(self.result_rows(), [list(row) for row in rows])

    def test_crash_after_commit_before_ack_does_not_compare_the_redelivery_again(self):
        self.average(0, 1)
        message = internal.encode_candidates("c1", 3, [internal.CandidateArticle("u", 1)], "b0:t:c0")
        with patch.object(self.worker, "_send_pending"):
            with self.assertRaises(ConnectionError):
                self.worker._on_message(message, Mock(side_effect=ConnectionError("channel lost")), noop)
        self.restart()
        first = list(self.results[3].messages)
        self.input.deliver(self.worker, message)
        self.assertEqual(self.input.acks, 1)
        self.assertEqual(self.results[3].messages, first)
        self.assertEqual([v["msg_id"] for v in self.results[3].decoded()], ["b0:t:c0:r0"])

    def test_publication_failure_is_retried_with_the_same_body_after_restart(self):
        self.average(0, 1)
        output = OutputQueue()
        self.results[3] = output
        with patch.object(output, "send", side_effect=OSError("broker unavailable")):
            with self.assertRaises(OSError):
                self.send(1, msg_id="b0:t:c0")
        self.assertEqual(self.input.acks, 1)
        self.restart()
        [value] = self.results[3].decoded(internal.MsgType.RESULTS)
        self.assertEqual(value["msg_id"], "b0:t:c0:r0")

    def test_completed_client_is_finished_and_ignores_late_inputs_after_restart(self):
        self.average(0, 0)
        self.eof("text_processor_0", 0, 0, 0)
        self.eof("text_processor_1", 0, 0, 0)
        self.assertEqual(list(JsonlRecoveryLog(self.directory.name).recover()), [("c1", None)])
        self.restart()
        self.average(0, 0)
        self.send(5)
        self.assertEqual(self.worker._clients, {})
        self.assertEqual(self.results, {})

    def test_stop_leaves_average_unacknowledged(self):
        self.send(4)
        self.average(2, 1, pump=False)
        self.worker.stop()
        self.input.pump()
        self.worker.close()
        self.assertTrue(self.input.stopped)
        self.assertEqual(self.averages.acks, 0)

    def test_malformed_inputs_are_discarded(self):
        self.input.deliver(self.worker, b"invalid")
        self.worker._on_average_message(b"invalid", self.averages.ack, noop)
        self.assertEqual((self.input.acks, self.averages.acks), (1, 1))


    def abort(self, client="c1"):
        done = Mock()
        self.worker.abort(client, done)
        self.input.pump()
        done.assert_called_once()

    def test_an_aborted_client_drops_its_pending_candidates_and_never_answers(self):
        self.send(5, 1)
        self.send(9, client="c2")
        self.abort()
        self.assertEqual(set(self.worker._clients), {"c2"})
        self.average(4, 2)
        self.send(7)
        self.eof("text_processor_0")
        self.eof("text_processor_1")
        self.assertEqual(self.result_rows(), [])
        self.assertEqual(self.averages.acks, 1)
        self.restart()
        self.assertEqual(set(self.worker._clients), {"c2"})
        self.assertIn("c1", self.worker._finished)

    def test_a_drain_scheduled_before_the_abort_does_nothing(self):
        self.send(5, 1)
        self.send(6)
        self.average(4, 2, pump=False)
        self.worker.abort("c1", Mock())
        self.input.pump()
        self.averages.pump()
        self.assertEqual(self.worker._clients, {})
        self.assertEqual(self.result_rows(), [])


if __name__ == "__main__":
    unittest.main()
