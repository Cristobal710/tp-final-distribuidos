import queue
import os
import tempfile
import threading
import unittest
from unittest.mock import patch

from common import partition
from common.batching import chunk_rows
from common.eof import UpstreamTracker
from common.protocol import articles, external, internal
from common.publisher import ReconnectingPublisher
from common.storage import ClientFiles


def eof(client_id, origin, processed, total, sent):
    return external.deserialize(internal.encode_eof(client_id, 0, origin, processed, total, sent))


def late_eof(client_id, origin, processed, sent):
    return external.deserialize(internal.encode_late_eof(client_id, 0, origin, processed, sent))


class PartitionTest(unittest.TestCase):

    def test_same_key_always_goes_to_the_same_shard(self):
        self.assertEqual(partition.shard_of("hola", 5), partition.shard_of("hola", 5))

    def test_shard_is_stable_across_processes(self):
        # El valor esta fijo para detectar si el hash dejara de ser el mismo en todos los procesos.
        self.assertEqual(partition.shard_of("wikipedia", 7), 4)

    def test_shard_is_inside_the_range_and_uses_all_shards(self):
        shards = {partition.shard_of(f"palabra{i}", 4) for i in range(200)}
        self.assertEqual(shards, {0, 1, 2, 3})

    def test_bucket_is_stable_and_inside_the_range(self):
        self.assertEqual(partition.bucket_of("hola", 16), partition.bucket_of("hola", 16))
        self.assertTrue(all(0 <= partition.bucket_of(f"palabra{i}", 16) < 16 for i in range(200)))

    def test_the_words_of_one_shard_use_every_bucket(self):
        words = [f"palabra{i}" for i in range(2000) if partition.shard_of(f"palabra{i}", 2) == 0]
        self.assertEqual({partition.bucket_of(word, 16) for word in words}, set(range(16)))


class ClientFilesTest(unittest.TestCase):

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.files = ClientFiles(os.path.join(self.directory.name, "datos"), "nodo")

    def test_rows_come_back_in_order_and_per_client(self):
        self.files.append("c1", [external.serialize(["a", 1]), external.serialize(["b", 2])])
        self.files.append("c2", [external.serialize(["z", 9])])
        self.files.append("c1", [external.serialize(["c", 3])])
        self.assertEqual(list(self.files.read("c1")), [["a", 1], ["b", 2], ["c", 3]])
        self.assertEqual(list(self.files.read("c2")), [["z", 9]])

    def test_rows_with_new_lines_and_accents_survive(self):
        self.files.append("c1", [external.serialize(["a\nb", "café"])])
        self.assertEqual(list(self.files.read("c1")), [["a\nb", "café"]])

    def test_raw_rows_are_the_serialized_ones(self):
        row = external.serialize(["a", 1])
        self.files.append("c1", [row])
        self.assertEqual(list(self.files.read_raw("c1")), [row])

    def test_missing_client_is_empty_and_delete_removes_the_file(self):
        self.assertEqual(list(self.files.read("nadie")), [])
        self.files.append("c1", [external.serialize([1])])
        self.files.delete("c1")
        self.files.delete("c1")
        self.assertEqual(list(self.files.read("c1")), [])
        self.assertEqual(os.listdir(os.path.join(self.directory.name, "datos")), [])


class ChunkRowsTest(unittest.TestCase):

    def test_chunks_respect_the_row_and_byte_limits_and_keep_every_row(self):
        rows = [articles.encode_row([f"palabra{i}", i]) for i in range(25)]
        chunks = list(chunk_rows(rows, 10, 10_000))
        self.assertEqual([len(chunk) for chunk in chunks], [10, 10, 5])
        self.assertEqual([row for chunk in chunks for row in chunk], rows)
        by_bytes = list(chunk_rows(rows, 100, 60))
        self.assertTrue(all(sum(len(row) for row in chunk) <= 60 for chunk in by_bytes))
        self.assertEqual([row for chunk in by_bytes for row in chunk], rows)

    def test_no_rows_means_no_chunks(self):
        self.assertEqual(list(chunk_rows([], 10, 100)), [])


class UpstreamTrackerTest(unittest.TestCase):

    def test_needs_the_eof_of_every_origin(self):
        tracker = UpstreamTracker(2)
        tracker.add_eof(eof("c1", "a", 3, 5, 1))
        self.assertFalse(tracker.is_complete("c1"))
        tracker.add_eof(eof("c1", "b", 2, 5, 1))
        self.assertTrue(tracker.is_complete("c1"))
        self.assertEqual(tracker.total_sent("c1"), 2)

    def test_a_repeated_eof_of_the_same_origin_is_counted_once(self):
        tracker = UpstreamTracker(2)
        tracker.add_eof(eof("c1", "a", 3, 5, 1))
        tracker.add_eof(eof("c1", "a", 3, 5, 1))
        tracker.add_eof(eof("c1", "b", 2, 5, 1))
        self.assertTrue(tracker.is_complete("c1"))
        self.assertEqual(tracker.total_sent("c1"), 2)

    def test_waits_until_everything_was_processed_with_late_eofs(self):
        tracker = UpstreamTracker(2)
        tracker.add_eof(eof("c1", "a", 3, 6, 1))
        tracker.add_eof(eof("c1", "b", 2, 6, 1))
        self.assertFalse(tracker.is_complete("c1"))
        tracker.add_late_eof(late_eof("c1", "b", 1, 4))
        self.assertTrue(tracker.is_complete("c1"))
        self.assertEqual(tracker.total_sent("c1"), 6)

    def test_late_eof_can_arrive_before_the_eof_of_its_origin(self):
        tracker = UpstreamTracker(1)
        tracker.add_late_eof(late_eof("c1", "a", 1, 2))
        self.assertFalse(tracker.is_complete("c1"))
        tracker.add_eof(eof("c1", "a", 2, 3, 1))
        self.assertTrue(tracker.is_complete("c1"))

    def test_without_total_check_only_origins_and_received_messages_matter(self):
        tracker = UpstreamTracker(1, check_total=False, check_received=True)
        tracker.add_eof(eof("c1", "a", 7, 7, 2))
        self.assertFalse(tracker.is_complete("c1"))
        tracker.add_message("c1")
        self.assertFalse(tracker.is_complete("c1"))
        tracker.add_message("c1")
        self.assertTrue(tracker.is_complete("c1"))
        self.assertEqual(tracker.received("c1"), 2)

    def test_messages_before_the_eof_are_counted(self):
        tracker = UpstreamTracker(1, check_total=False, check_received=True)
        tracker.add_message("c1")
        tracker.add_eof(eof("c1", "a", 1, 1, 1))
        self.assertTrue(tracker.is_complete("c1"))

    def test_clients_are_independent_and_can_be_forgotten(self):
        tracker = UpstreamTracker(1)
        tracker.add_eof(eof("c1", "a", 1, 1, 1))
        self.assertTrue(tracker.is_complete("c1"))
        self.assertFalse(tracker.is_complete("c2"))
        tracker.forget("c1")
        self.assertFalse(tracker.is_complete("c1"))
        self.assertEqual(tracker.received("c1"), 0)

    def test_client_with_no_data_is_complete_with_zeros(self):
        tracker = UpstreamTracker(2)
        tracker.add_eof(eof("c1", "a", 0, 0, 0))
        tracker.add_eof(eof("c1", "b", 0, 0, 0))
        self.assertTrue(tracker.is_complete("c1"))


class FakePublisher:

    def __init__(self, failure=None):
        self.sent = []
        self.closed = False
        self.failure = failure
        self._service_error = None
        self._callbacks = queue.Queue()
        self.operations = [("open", threading.get_ident())]
        self.serviced = threading.Event()
        self.closed_event = threading.Event()
        self.send_started = threading.Event()
        self.release_send = None

    def send(self, message):
        self.operations.append(("send", threading.get_ident()))
        self.send_started.set()
        if self.release_send is not None and not self.release_send.wait(5):
            raise AssertionError("Test did not release publication")
        if self.failure is not None:
            raise self.failure
        self.sent.append(message)

    @property
    def service_error(self):
        return self._service_error

    @service_error.setter
    def service_error(self, error):
        self._service_error = error
        self._callbacks.put(lambda: None)

    def run_in_consumer_thread(self, callback):
        self._callbacks.put(callback)

    def process_events(self, time_limit=None):
        self.operations.append(("events", threading.get_ident()))
        self.serviced.set()
        self._callbacks.get()()
        if self.service_error is not None:
            raise self.service_error

    def close(self):
        self.operations.append(("close", threading.get_ident()))
        self.closed = True
        self.closed_event.set()


class ReconnectingPublisherTest(unittest.TestCase):

    def setUp(self):
        self.opened = []
        self.fail_next = None

    def open_publisher(self):
        publisher = FakePublisher(self.fail_next)
        self.fail_next = None
        self.opened.append(publisher)
        return publisher

    def make(self, factory=None):
        publisher = ReconnectingPublisher(factory or self.open_publisher)
        self.addCleanup(publisher.close)
        return publisher

    def test_opens_lazily_and_reuses_the_connection(self):
        publisher = self.make()
        self.assertEqual(self.opened, [])
        self.assertIsNone(publisher._owner)
        publisher.send(b"1")
        publisher.send(b"2")
        self.assertEqual(len(self.opened), 1)
        self.assertEqual(self.opened[0].sent, [b"1", b"2"])

    def test_services_idle_connection_and_keeps_it_for_the_next_batch(self):
        publisher = self.make()
        publisher.send(b"first batch")
        self.assertTrue(self.opened[0].serviced.wait(2))
        publisher.send(b"next batch")
        self.assertEqual(len(self.opened), 1)
        self.assertFalse(self.opened[0].closed)
        self.assertEqual(self.opened[0].sent, [b"first batch", b"next batch"])

    def test_all_connection_operations_stay_on_the_owner_thread(self):
        publisher = self.make()
        publisher.send(b"1")
        self.assertTrue(self.opened[0].serviced.wait(2))
        owner = publisher._owner
        publisher.close()
        self.assertFalse(owner.is_alive())
        self.assertEqual({thread for _, thread in self.opened[0].operations}, {owner.ident})
        self.assertNotEqual(owner.ident, threading.get_ident())
        self.assertEqual({operation for operation, _ in self.opened[0].operations},
                         {"open", "send", "events", "close"})

    def test_uncertain_publication_is_not_retried(self):
        publisher = self.make()
        publisher.send(b"1")
        error = ConnectionError("publication may have reached broker")
        self.opened[0].failure = error
        with self.assertRaises(ConnectionError) as caught:
            publisher.send(b"2")
        self.assertIs(caught.exception, error)
        self.assertEqual(len(self.opened), 1)
        self.assertEqual(self.opened[0].sent, [b"1"])
        self.assertTrue(self.opened[0].closed)
        publisher.send(b"3")
        self.assertEqual(len(self.opened), 2)
        self.assertEqual(self.opened[1].sent, [b"3"])

    def test_callback_failure_rejects_request_without_publishing(self):
        publisher = self.make()
        publisher.send(b"setup")
        connection = self.opened[0]
        self.assertTrue(connection.serviced.wait(2))
        with patch.object(connection, "run_in_consumer_thread", side_effect=RuntimeError("callback failed")):
            with self.assertRaisesRegex(RuntimeError, "callback failed"):
                publisher.send(b"rejected")
        publisher.send(b"after")
        self.assertEqual(connection.sent, [b"setup", b"after"])

    def test_fatal_idle_failure_allows_a_new_owner(self):
        publisher = self.make()
        publisher.send(b"setup")
        connection = self.opened[0]
        self.assertTrue(connection.serviced.wait(2))
        connection.service_error = SystemExit("owner failed while idle")
        self.assertTrue(connection.closed_event.wait(2))
        publisher._owner.join(2)
        self.assertFalse(publisher._owner.is_alive())
        publisher.send(b"after")
        self.assertEqual(len(self.opened), 2)
        self.assertEqual(self.opened[1].sent, [b"after"])

    def test_initial_publication_failure_propagates(self):
        error = TimeoutError("confirmation timed out")
        self.fail_next = error
        publisher = self.make()
        with self.assertRaises(TimeoutError) as caught:
            publisher.send(b"1")
        self.assertIs(caught.exception, error)
        self.assertEqual(len(self.opened), 1)
        self.assertTrue(self.opened[0].closed)

    def test_open_failure_propagates_without_retry(self):
        attempts = []
        error = ConnectionError("broker unavailable")

        def fail():
            attempts.append(threading.get_ident())
            raise error

        publisher = self.make(fail)
        with self.assertRaises(ConnectionError) as caught:
            publisher.send(b"1")
        self.assertIs(caught.exception, error)
        self.assertEqual(len(attempts), 1)

    def test_owner_start_failure_leaves_wrapper_closable_and_reusable(self):
        publisher = self.make()
        error = RuntimeError("cannot start new thread")
        with patch.object(threading.Thread, "start", side_effect=error):
            with self.assertRaises(RuntimeError) as caught:
                publisher.send(b"1")
        self.assertIs(caught.exception, error)
        self.assertIsNone(publisher._owner)
        publisher.close()
        publisher.send(b"2")
        self.assertEqual(self.opened[0].sent, [b"2"])

    def test_close_drains_request_left_by_an_interrupted_caller(self):
        from common.publisher.reconnecting_publisher import _Request, _STOP

        release_owner = threading.Event()

        class DelayedPublisher(ReconnectingPublisher):
            def _run(self):
                if not release_owner.wait(5):
                    raise AssertionError("Test did not release owner")
                super()._run()

        publisher = DelayedPublisher(self.open_publisher)
        self.addCleanup(publisher.close)
        with patch.object(publisher, "_wait", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                publisher.send(b"accepted before interruption")
        failures, closing = [], threading.Event()
        requests = publisher._requests
        owner = publisher._owner

        def close():
            closing.set()
            try:
                publisher.close()
            except BaseException as error:
                failures.append(error)

        closer = threading.Thread(target=close)
        closer.start()
        try:
            self.assertTrue(closing.wait(2))
        finally:
            release_owner.set()
            closer.join(2)
            if closer.is_alive():
                # Rescue cleanup if a regression failed to enqueue the stop behind the pending request.
                publisher._submit(_Request(_STOP))
                closer.join(2)
        self.assertFalse(closer.is_alive())
        self.assertFalse(owner.is_alive())
        self.assertEqual(failures, [])
        self.assertEqual(self.opened[0].sent, [b"accepted before interruption"])

    def test_idle_failure_discards_without_eagerly_reopening(self):
        publisher = self.make()
        publisher.send(b"1")
        self.opened[0].service_error = ConnectionError("broker lost while idle")
        self.assertTrue(self.opened[0].closed_event.wait(2))
        self.assertEqual(len(self.opened), 1)
        publisher.send(b"2")
        self.assertEqual(len(self.opened), 2)
        self.assertEqual(self.opened[1].sent, [b"2"])

    def test_interrupted_stop_submission_keeps_owner_available_for_cleanup(self):
        from common.publisher.reconnecting_publisher import _Request, _STOP

        publisher = self.make()
        publisher.send(b"1")
        owner = publisher._owner
        original_submit = publisher._submit
        failures, done = [], threading.Event()

        def close():
            try:
                publisher.close()
            except BaseException as error:
                failures.append(error)
            finally:
                done.set()

        with patch.object(publisher, "_submit", side_effect=KeyboardInterrupt):
            closer = threading.Thread(target=close)
            closer.start()
            completed = done.wait(2)
            if not completed:
                original_submit(_Request(_STOP))
            closer.join(2)
        self.assertTrue(completed, "close joined an owner without submitting STOP")
        self.assertEqual(len(failures), 1)
        self.assertIsInstance(failures[0], KeyboardInterrupt)
        self.assertIs(publisher._owner, owner)
        self.assertTrue(owner.is_alive())
        publisher.close()
        self.assertFalse(owner.is_alive())

    def test_close_is_idempotent_and_next_send_can_start_a_new_owner(self):
        publisher = self.make()
        publisher.close()
        self.assertIsNone(publisher._owner)
        publisher.send(b"1")
        owner = publisher._owner
        publisher.close()
        publisher.close()
        self.assertTrue(self.opened[0].closed)
        self.assertFalse(owner.is_alive())
        publisher.send(b"2")
        self.assertIsNot(owner, publisher._owner)
        self.assertEqual(self.opened[1].sent, [b"2"])

    def test_close_errors_do_not_replace_publication_failure(self):
        publisher = self.make()
        publisher.send(b"1")
        error = ConnectionError("uncertain publication")
        self.opened[0].failure = error

        def fail_close():
            raise OSError("broken socket")

        self.opened[0].close = fail_close
        with self.assertRaises(ConnectionError) as caught:
            publisher.send(b"2")
        self.assertIs(caught.exception, error)

    def test_unexpected_owner_exit_releases_waiter_and_closes_connection(self):
        error = SystemExit("owner failed")
        self.fail_next = error
        publisher = self.make()
        with self.assertRaises(SystemExit) as caught:
            publisher.send(b"1")
        self.assertIs(caught.exception, error)
        publisher._owner.join(2)
        self.assertFalse(publisher._owner.is_alive())
        self.assertTrue(self.opened[0].closed)
        publisher.send(b"2")
        self.assertEqual(self.opened[1].sent, [b"2"])

    def test_concurrent_sends_are_serialized_and_wait_for_confirmation(self):
        publisher = self.make()
        publisher.send(b"setup")
        connection = self.opened[0]
        connection.send_started.clear()
        release = connection.release_send = threading.Event()
        results = []
        failures = []

        def send(body):
            try:
                publisher.send(body)
                results.append(body)
            except BaseException as error:
                failures.append(error)

        first = threading.Thread(target=send, args=(b"1",))
        second = threading.Thread(target=send, args=(b"2",))
        first.start()
        try:
            self.assertTrue(connection.send_started.wait(2))
            second.start()
            self.assertEqual(results, [])
            self.assertEqual(connection.sent, [b"setup"])
        finally:
            release.set()
            first.join(2)
            if second.ident is not None:
                second.join(2)
        self.assertFalse(first.is_alive())
        self.assertFalse(second.is_alive())
        self.assertEqual(failures, [])
        self.assertCountEqual(results, [b"1", b"2"])
        self.assertEqual(connection.sent, [b"setup", b"1", b"2"])
        self.assertEqual(len(self.opened), 1)

    def test_shutdown_waits_for_pending_send_and_joins_owner(self):
        publisher = self.make()
        publisher.send(b"setup")
        connection = self.opened[0]
        connection.send_started.clear()
        release = connection.release_send = threading.Event()
        sent, closed = threading.Event(), threading.Event()
        owner = publisher._owner

        def send():
            publisher.send(b"pending")
            sent.set()

        def close():
            publisher.close()
            closed.set()

        sender, closer = threading.Thread(target=send), threading.Thread(target=close)
        sender.start()
        try:
            self.assertTrue(connection.send_started.wait(2))
            closer.start()
            self.assertFalse(sent.is_set())
            self.assertFalse(closed.is_set())
            self.assertFalse(connection.closed)
        finally:
            release.set()
            sender.join(2)
            if closer.ident is not None:
                closer.join(2)
        self.assertFalse(sender.is_alive())
        self.assertFalse(closer.is_alive())
        self.assertTrue(sent.is_set())
        self.assertTrue(closed.is_set())
        self.assertFalse(owner.is_alive())
        self.assertEqual(connection.sent, [b"setup", b"pending"])


class WordsProtocolTest(unittest.TestCase):

    def test_words_round_trip(self):
        rows = [articles.encode_row(internal.Word("hola", 3, True, False))]
        msg_type, value = internal.decode(internal.encode_serialized_rows(internal.MsgType.WORDS, "c1", 2, rows))
        self.assertEqual(msg_type, internal.MsgType.WORDS)
        self.assertEqual((value["client_id"], value["gateway_id"]), ("c1", 2))
        self.assertEqual(value["words"], [internal.Word("hola", 3, True, False)])

    def test_shared_words_and_top_words_round_trip(self):
        shared = [articles.encode_row(internal.SharedWord("casa"))]
        top = [articles.encode_row(internal.WordCount("casa", 9))]
        _, value = internal.decode(internal.encode_serialized_rows(internal.MsgType.SHARED_WORDS, "c1", 0, shared))
        self.assertEqual(value["shared_words"], [internal.SharedWord("casa")])
        _, value = internal.decode(internal.encode_serialized_rows(internal.MsgType.TOP_WORDS, "c1", 0, top))
        self.assertEqual(value["top_words"], [internal.WordCount("casa", 9)])

    def test_words_without_gateway_id_are_invalid(self):
        message = external.serialize({"type": int(internal.MsgType.WORDS), "client_id": "c1", "rows": []})
        with self.assertRaises(external.ProtocolError):
            internal.decode(message)

    def test_word_row_with_wrong_size_is_invalid(self):
        message = internal.encode_serialized_rows(internal.MsgType.WORDS, "c1", 0, [external.serialize(["a", 1])])
        with self.assertRaises(external.ProtocolError):
            internal.decode(message)

    def test_serialized_results_have_the_same_shape_as_results(self):
        rows = [articles.encode_row(internal.WordCount("casa", 9))]
        message = internal.encode_serialized_rows(
            internal.MsgType.RESULTS, "c1", 0, rows, {"query": external.serialize(4)}
        )
        self.assertEqual(
            external.deserialize(message),
            external.deserialize(internal.encode_results("c1", 0, 4, [internal.WordCount("casa", 9)])),
        )


if __name__ == "__main__":
    unittest.main()
