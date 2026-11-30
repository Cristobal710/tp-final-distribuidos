import logging
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from common import partition
from common.eof import UpstreamTracker
from common.protocol import articles, external, internal
from common.protocol.internal import MsgType
from common.storage import ClientFiles
from q3q4.outputs import RowOutputs
from q3q4.stage import INLINE_BODY_LIMIT, Stage
from tests.q3q4_fakes import FakeInputQueue, NodeEnvironment, noop, run_stage, unique_id
from word_buckets import WordBuckets


def shared_message(client_id, *words, gateway_id=0, msg_id=None):
    rows = [articles.encode_row(internal.SharedWord(word)) for word in words]
    fields = {"msg_id": external.serialize(msg_id or unique_id("s"))}
    return internal.encode_serialized_rows(MsgType.SHARED_WORDS, client_id, gateway_id, rows, fields)


def eof_message(client_id, origin, received, gateway_id=0, msg_id=None):
    return internal.encode_eof(client_id, gateway_id, origin, received, received, received,
                               msg_id=msg_id or unique_id("eof"))


# Nodo de prueba: junta las palabras que le llegan y, cuando la etapa anterior termina un cliente, las manda ordenadas
# como resultados a "salida.<gateway>".
class CollectorStage(Stage):

    def __init__(self, environment, input_queue, origins=1, big_rows=0, max_rows=2, **options):
        upstream = UpstreamTracker(origins, check_total=False, check_received=True)
        options.setdefault("retry_seconds", 0)
        super().__init__("Nodo de prueba", "collector_0", lambda: input_queue, environment.open_output, upstream,
                         MsgType.SHARED_WORDS, environment.journal(), payloads=environment.payloads(), **options)
        self.words = {}
        self.closings = []
        self.big_rows = big_rows
        self.max_rows = max_rows
        self.fail_after_outputs = None

    def _prepare_data(self, client_id, value):
        return [row[0] for row in value["rows"]]

    def _apply_data(self, client_id, delta):
        self.words.setdefault(client_id, []).extend(delta)

    def _close_client(self, client_id, gateway_id, received):
        self.closings.append(client_id)
        rows = [articles.encode_row(internal.SharedWord(word)) for word in sorted(self.words[client_id])]
        rows += [articles.encode_row(internal.SharedWord("x" * 1000)) for _ in range(self.big_rows)]
        messages = RowOutputs("collector_0", self.max_rows, 1_000_000, query=3).messages(
            MsgType.RESULTS, client_id, gateway_id, rows, received, "r", "collector_0:eof")
        outputs = []
        for msg_id, message in messages:
            outputs.append(self._output(client_id, f"salida.{gateway_id}", msg_id, message))
            if self.fail_after_outputs == len(outputs):
                raise RuntimeError("caida durante el cierre")
        return outputs

    def _forget_client(self, client_id):
        self.words.pop(client_id, None)


class StageTest(unittest.TestCase):

    def setUp(self):
        self.env = NodeEnvironment()
        self.addCleanup(self.env.cleanup)
        self.input = FakeInputQueue()

    def stage(self, **options):
        return CollectorStage(self.env, self.input, **options)

    def deliver(self, stage, *messages):
        acks = []
        for message in messages:
            stage._on_message(message, lambda: acks.append(1), noop)
        return len(acks)

    def received(self, destination="salida.0"):
        return self.env.output(destination)

    def result_words(self, destination="salida.0"):
        return [row[0] for value in self.received(destination).data() for row in value["rows"]]

    def started(self, **options):
        stage = self.stage(**options)
        stage.recover()
        return stage

    # ---- entrada

    def test_data_is_kept_and_acked_and_the_client_is_not_closed_until_the_previous_stage_says_so(self):
        stage = self.started()
        self.assertEqual(self.deliver(stage, shared_message("c1", "sol", "luna"), shared_message("c1", "mar")), 2)
        stage.drain()
        self.assertEqual(stage.words["c1"], ["sol", "luna", "mar"])
        self.assertEqual(stage.closings, [])
        self.assertEqual(self.received().sent, [])

    def test_when_the_previous_stage_finished_the_client_is_closed_and_its_results_are_sent_with_their_eof(self):
        stage = self.started()
        self.deliver(stage, shared_message("c1", "sol", gateway_id=3), shared_message("c1", "mar", gateway_id=3),
                     eof_message("c1", "word_counter_0", 2, gateway_id=3))
        stage.drain()
        self.assertEqual(stage.closings, ["c1"])
        self.assertEqual(self.result_words("salida.3"), ["mar", "sol"])
        kinds = [kind for kind, _ in self.received("salida.3").sent]
        self.assertEqual(kinds, [MsgType.RESULTS, MsgType.EOF])
        self.assertEqual(self.received("salida.3").sent[-1][1]["sent"], 1)

    def test_it_waits_for_the_eof_of_every_origin_and_for_every_message_they_say_they_sent(self):
        stage = self.started(origins=2)
        self.deliver(stage, shared_message("c1", "sol"), eof_message("c1", "word_counter_0", 1),
                     eof_message("c1", "word_counter_1", 1))
        stage.drain()
        self.assertEqual(stage.closings, [])
        self.deliver(stage, shared_message("c1", "mar"))
        stage.drain()
        self.assertEqual(stage.closings, ["c1"])

    def test_each_client_is_closed_on_its_own(self):
        stage = self.started()
        self.deliver(stage, shared_message("c1", "sol"), shared_message("c2", "mar", gateway_id=1),
                     eof_message("c2", "word_counter_0", 1, gateway_id=1))
        stage.drain()
        self.assertEqual(stage.closings, ["c2"])
        self.assertEqual(self.result_words("salida.1"), ["mar"])

    def test_once_everything_was_sent_nothing_is_left_stored_for_the_client(self):
        stage = self.started()
        self.deliver(stage, shared_message("c1", "sol", gateway_id=2), eof_message("c1", "word_counter_0", 1, gateway_id=2))
        stage.drain()
        self.assertEqual(self.env.leftovers(), [])
        self.assertEqual(stage.words, {})

    def test_a_message_that_is_not_valid_is_discarded_and_acked(self):
        stage = self.started()
        no_id = internal.encode_serialized_rows(MsgType.SHARED_WORDS, "c1", 0, [articles.encode_row(internal.SharedWord("sol"))])
        other_type = internal.encode_serialized_rows(MsgType.WORDS, "c1", 0, [], {"msg_id": external.serialize("w1")})
        with self.assertLogs(level="ERROR") as logs:
            acks = self.deliver(stage, b"basura", no_id, other_type)
        self.assertEqual(acks, 3)
        self.assertEqual(len(logs.output), 3)
        self.assertEqual(stage.words, {})

    # ---- repetidos

    def test_a_repeated_message_is_acked_and_counted_once(self):
        stage = self.started()
        message = shared_message("c1", "sol", msg_id="s1")
        self.assertEqual(self.deliver(stage, message, message, message), 3)
        self.assertEqual(stage.words["c1"], ["sol"])
        self.deliver(stage, eof_message("c1", "word_counter_0", 1))
        stage.drain()
        self.assertEqual(self.result_words(), ["sol"])

    def test_a_repeated_eof_does_not_change_the_count(self):
        stage = self.started(origins=2)
        eof = eof_message("c1", "word_counter_0", 1, msg_id="e1")
        self.deliver(stage, shared_message("c1", "sol"), eof, eof, eof_message("c1", "word_counter_1", 0))
        stage.drain()
        self.assertEqual(stage.closings, ["c1"])

    def test_a_message_for_a_client_that_already_closed_is_acked_with_a_warning(self):
        stage = self.started()
        self.deliver(stage, shared_message("c1", "sol"), eof_message("c1", "word_counter_0", 1))
        stage.drain()
        with self.assertLogs(level="WARNING"):
            self.assertEqual(self.deliver(stage, shared_message("c1", "otra")), 1)
        stage.drain()
        self.assertEqual(self.result_words(), ["sol"])

    def test_the_gateway_of_a_client_cannot_change(self):
        stage = self.started()
        self.deliver(stage, shared_message("c1", "sol", gateway_id=0))
        with self.assertLogs(level="ERROR"), self.assertRaises(ValueError):
            self.deliver(stage, shared_message("c1", "mar", gateway_id=1))

    # ---- caidas

    def test_a_crash_after_saving_a_message_and_before_its_ack_does_not_count_it_twice(self):
        first = self.started()
        message = shared_message("c1", "sol", msg_id="s1")

        def failing_ack():
            raise ConnectionError("se cayo la conexion")

        with self.assertLogs(level="ERROR"), self.assertRaises(ConnectionError):
            first._on_message(message, failing_ack, noop)
        second = self.started()
        self.assertEqual(second.words["c1"], ["sol"])
        self.assertEqual(self.deliver(second, message, eof_message("c1", "word_counter_0", 1)), 2)
        second.drain()
        self.assertEqual(self.result_words(), ["sol"])

    def test_the_state_comes_back_from_the_journal_after_a_restart(self):
        first = self.started(origins=2)
        self.deliver(first, shared_message("c1", "sol"), eof_message("c1", "word_counter_0", 1))
        second = self.started(origins=2)
        self.assertEqual(second.words["c1"], ["sol"])
        self.deliver(second, eof_message("c1", "word_counter_1", 0))
        second.drain()
        self.assertEqual(self.result_words(), ["sol"])

    def test_a_client_that_was_complete_but_not_closed_when_the_node_crashed_is_closed_on_restart(self):
        first = self.started()
        self.deliver(first, shared_message("c1", "sol"), eof_message("c1", "word_counter_0", 1))
        self.assertEqual(first.closings, [])
        second = self.started()
        second.drain()
        self.assertEqual(second.closings, ["c1"])
        self.assertEqual(self.result_words(), ["sol"])

    def test_results_that_were_saved_and_not_sent_are_sent_after_a_restart(self):
        first = self.started()
        self.deliver(first, shared_message("c1", "sol"), eof_message("c1", "word_counter_0", 1))
        first.work_once()
        self.assertEqual(first.closings, ["c1"])
        self.assertEqual(self.received().sent, [])
        second = self.started()
        second.drain()
        self.assertEqual([kind for kind, _ in self.received().sent], [MsgType.RESULTS, MsgType.EOF])
        self.assertEqual(second.closings, [])

    def test_only_what_was_not_confirmed_is_sent_again_after_a_restart(self):
        first = self.started()
        self.deliver(first, shared_message("c1", *[f"p{i}" for i in range(5)]), eof_message("c1", "word_counter_0", 1))
        first.work_once()
        first.work_once()
        self.assertEqual(len(self.received().sent), 1)
        second = self.started()
        second.drain()
        sent = self.received().sent
        self.assertEqual([kind for kind, _ in sent], [MsgType.RESULTS] * 3 + [MsgType.EOF])
        self.assertEqual([value["msg_id"] for _, value in sent], ["r0", "r1", "r2", "collector_0:eof"])

    def test_an_output_that_was_sent_but_not_confirmed_is_sent_again_with_the_same_id(self):
        first = self.started()
        self.deliver(first, shared_message("c1", "sol"), eof_message("c1", "word_counter_0", 1))
        first.work_once()
        real_append = first._log.append

        def append(client_id, record):
            if record["type"] == "OUTPUT_CONFIRMED":
                raise OSError("se cayo antes de confirmar")
            return real_append(client_id, record)

        with mock.patch.object(first._log, "append", side_effect=append), self.assertRaises(OSError):
            first.work_once()
        self.assertEqual(len(self.received().sent), 1)
        second = self.started()
        second.drain()
        ids = [value["msg_id"] for _, value in self.received().sent]
        self.assertEqual(ids, ["r0", "r0", "collector_0:eof"])

    def test_a_crash_while_closing_a_client_leaves_no_orphan_payload_and_the_client_is_closed_again(self):
        first = self.started(big_rows=40, max_rows=50)
        self.deliver(first, shared_message("c1", "sol"), eof_message("c1", "word_counter_0", 1))
        first.fail_after_outputs = 1
        with self.assertRaises(RuntimeError):
            first.work_once()
        self.assertTrue([path for path in self.env.leftovers() if "payloads" in path])
        second = self.started(big_rows=40, max_rows=50)
        self.assertEqual([path for path in self.env.leftovers() if "payloads" in path], [])
        second.drain()
        self.assertEqual(second.closings, ["c1"])
        self.assertEqual(self.received().sent[-1][1]["sent"], len(self.received().data()))
        self.assertEqual(self.env.leftovers(), [])

    def test_big_outputs_are_kept_by_reference_and_small_ones_inline(self):
        stage = self.started(big_rows=40, max_rows=50)
        self.deliver(stage, shared_message("c1", "sol"), eof_message("c1", "word_counter_0", 1))
        stage.work_once()
        outputs = [item for item in stage._outbox.items()]
        self.assertTrue(any(item.body_ref for item in outputs))
        self.assertTrue(any(item.body is not None for item in outputs))
        self.assertTrue(all(len(item.body) <= INLINE_BODY_LIMIT for item in outputs if item.body is not None))

    def test_a_client_that_finished_is_remembered_after_a_restart(self):
        first = self.started()
        self.deliver(first, shared_message("c1", "sol"), eof_message("c1", "word_counter_0", 1))
        first.drain()
        second = self.started()
        with self.assertLogs(level="WARNING"):
            self.assertEqual(self.deliver(second, shared_message("c1", "otra")), 1)
        second.drain()
        self.assertEqual(second.words, {})
        self.assertEqual(self.result_words(), ["sol"])

    def test_the_heartbeat_hook_is_called_once_the_state_is_recovered(self):
        calls = []
        stage = self.stage(recovered=lambda: calls.append(1))
        self.assertEqual(calls, [])
        stage.recover()
        self.assertEqual(calls, [1])

    # ---- capacidad

    def test_while_the_outbox_is_full_the_next_input_waits_without_ack_and_is_taken_when_there_is_room(self):
        stage = self.started(max_pending_bytes=1)
        stage._input_queue = self.input
        self.deliver(stage, shared_message("c1", "sol"), eof_message("c1", "word_counter_0", 1))
        stage.work_once()
        acks = []
        stage._on_message(shared_message("c2", "mar"), lambda: acks.append(1), noop)
        self.assertEqual(acks, [])
        self.assertNotIn("c2", stage.words)
        stage.drain()
        self.input._run_pending()
        self.assertEqual(acks, [1])
        self.assertEqual(stage.words["c2"], ["mar"])

    # ---- ciclo de vida

    def test_an_unexpected_error_stops_the_node_so_that_it_gets_restarted(self):
        self.input = FakeInputQueue([shared_message("c1", "sol")])
        stage = self.stage()
        with mock.patch.object(stage, "_prepare_data", side_effect=RuntimeError("error inesperado")):
            with self.assertLogs(level="ERROR"), self.assertRaises(RuntimeError):
                stage.run()

    def test_run_consumes_until_stopped_and_closes_the_input_queue(self):
        self.input = FakeInputQueue([shared_message("c1", "sol")])
        stage = self.stage()
        with self.assertLogs(level="INFO"):
            stage.run()
        self.assertTrue(self.input.closed)
        self.assertEqual(stage.words["c1"], ["sol"])

    def test_the_input_queue_is_not_opened_before_recovering(self):
        opened = []
        stage = self.stage()
        stage._open_input_queue = lambda: opened.append(1) or self.input
        self.assertEqual(opened, [])
        with self.assertLogs(level="INFO"):
            stage.run()
        self.assertEqual(opened, [1])

    # ---- abortos

    def abort(self, stage, client_id="c1"):
        done = mock.Mock()
        stage.abort(client_id, done)
        done.assert_called_once()

    def test_an_aborted_client_is_forgotten_and_what_arrives_later_is_dropped(self):
        stage = self.started()
        self.deliver(stage, shared_message("c1", "sol"), shared_message("c2", "mar"))
        self.abort(stage)
        self.assertEqual(self.deliver(stage, shared_message("c1", "luna"), eof_message("c1", "word_counter_0", 2)), 2)
        stage.drain()
        self.assertEqual(stage.closings, [])
        self.assertNotIn("c1", stage.words)
        self.assertEqual(self.received().sent, [])
        restarted = self.started()
        self.assertEqual(set(restarted._clients), {"c2"})
        self.assertIn("c1", restarted._finished)

    def test_an_aborted_client_does_not_send_what_it_had_pending_and_leaves_no_files(self):
        stage = self.started(big_rows=40)
        self.deliver(stage, shared_message("c1", "sol"), eof_message("c1", "word_counter_0", 1))
        stage.work_once()
        self.assertTrue(stage._outbox.has_pending("c1"))
        self.abort(stage)
        stage.drain()
        self.assertEqual(self.received().sent, [])
        self.assertEqual(self.env.leftovers(), [])

    def test_an_abort_while_the_client_is_being_closed_drops_what_the_close_built(self):
        stage = self.started(big_rows=40)
        self.deliver(stage, shared_message("c1", "sol"), eof_message("c1", "word_counter_0", 1))
        close_client = stage._close_client

        def close_and_abort(*args):
            outputs = close_client(*args)
            self.abort(stage)
            return outputs

        stage._close_client = close_and_abort
        stage.drain()
        self.assertEqual(self.received().sent, [])
        self.assertEqual(self.env.leftovers(), [])
        self.assertIn("c1", stage._finished)


class WordBucketsTest(unittest.TestCase):

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.files = [ClientFiles(self.directory.name, f"shard_{bucket}") for bucket in range(4)]
        self.buckets = WordBuckets(self.files)

    def tearDown(self):
        self.directory.cleanup()

    def test_every_word_is_stored_in_the_file_of_its_bucket(self):
        words = ["sol", "luna", "mar", "aire", "fuego", "tierra", "agua", "viento"]
        self.buckets.append("c1", [[word, 1, True, False] for word in words])
        for index, file in enumerate(self.files):
            stored = {row[0] for row in file.read("c1")}
            self.assertEqual(stored, {word for word in words if partition.bucket_of(word, 4) == index})

    def test_counts_per_file_adds_what_arrived_in_different_messages(self):
        self.buckets.append("c1", [["sol", 1, True, False]])
        self.buckets.append("c1", [["sol", 2, False, True], ["luna", 1, True, False]])
        merged = {}
        for counts in self.buckets.counts_per_file("c1"):
            merged.update(counts)
        self.assertEqual(merged, {"sol": [3, True, True], "luna": [1, True, False]})

    def test_counts_per_file_gives_one_item_per_file_even_if_it_is_empty(self):
        self.assertEqual(list(self.buckets.counts_per_file("c1")), [{}, {}, {}, {}])

    def test_the_files_of_each_client_are_kept_apart_and_deleted_together(self):
        self.buckets.append("c1", [["sol", 1, True, False]])
        self.buckets.append("c2", [["mar", 1, True, False]])
        self.buckets.delete("c1")
        self.assertEqual(sum(len(counts) for counts in self.buckets.counts_per_file("c1")), 0)
        self.assertEqual(sum(len(counts) for counts in self.buckets.counts_per_file("c2")), 1)


if __name__ == "__main__":
    unittest.main()
