import threading
import unittest
from unittest.mock import Mock, patch

from completion_notifier import CompletionNotifier
from common.protocol import internal
from results import Results
from tests.test_q1_tracker import eof
from tests.q2_fakes import source_control


class CompletionNotifierTest(unittest.TestCase):
    def test_retry_keeps_its_copy_after_session_removal_and_does_not_repeat_confirmed_routes(self):
        first, second = Mock(), Mock()
        delivered = threading.Event()
        attempts = []
        def send(message):
            attempts.append(message)
            if len(attempts) == 1:
                raise ConnectionError("uncertain confirm")
            delivered.set()
        second.send.side_effect = send
        notifier = CompletionNotifier(0, {"control.0": first, "control.1": second}, retry_seconds=0)
        notifier.submit("c")
        notifier.start()
        try:
            self.assertTrue(delivered.wait(3))
        finally:
            notifier.close()
        first.send.assert_called_once()
        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[0], attempts[1])
        kind, value = internal.decode(attempts[0])
        self.assertEqual((kind, value["client_id"]), (internal.MsgType.CLIENT_DONE, "c"))
        self.assertFalse(notifier._pending)

    def test_failed_route_does_not_block_other_worker_groups(self):
        delivered = threading.Event()
        broken = Mock()
        broken.send.side_effect = ConnectionError("offline")
        healthy = Mock()
        healthy.send.side_effect = lambda body: delivered.set()
        notifier = CompletionNotifier(0, {"control_classifier.0": broken,
                                          "control_filter_biography.0": healthy}, retry_seconds=10)
        notifier.submit("c")
        notifier.start()
        try:
            self.assertTrue(delivered.wait(1))
        finally:
            notifier.close()
        healthy.send.assert_called_once()
        self.assertEqual(len(notifier._pending), 1)

    def test_response_replacement_during_send_keeps_newer_version(self):
        entered, release, sent_new = threading.Event(), threading.Event(), threading.Event()
        output = Mock()
        delivered = []
        request = internal.decode(internal.encode_q2_status_request("c", 0, "b0:b:i0", 0, "boot:1"))[1]
        old = internal.encode_q2_status_reply(request, "MISSING")
        new = internal.encode_q2_status_reply(request, "RESOLVED", "skip")

        def send(body):
            delivered.append(body)
            if body == old:
                entered.set()
                release.wait(3)
            else:
                sent_new.set()

        output.send.side_effect = send
        notifier = CompletionNotifier(0, {"control_image_downloader.0": output})
        notifier.submit_reply(request, old)
        notifier.submit_reply(request, old)
        notifier.start()
        try:
            self.assertTrue(entered.wait(1))
            notifier.submit_reply(request, new)
            release.set()
            self.assertTrue(sent_new.wait(1))
        finally:
            release.set()
            notifier.close()
        self.assertEqual(delivered, [old, new])
        self.assertFalse(notifier._pending)

    @patch("common.protocol.external.send_message")
    def test_completion_of_all_queries_does_not_publish_worker_messages(self, send):
        notifier = Mock()
        results = Results(lambda: None, {q: 1 for q in range(1, 6)}, notifier)
        self.addCleanup(results.close)
        session = results.register("c", Mock())
        results.finish_input("c", 0)
        for query in range(1, 6):
            extra = dict(msg_id="classifier_0:eof:q1", processed_ids=[], sent_ids=[]) if query == 1 else {}
            body = (source_control("c", processed=(), bios=(), total=0) if query == 2 else
                    internal.encode_eof("c", 0, "classifier_0", 0, 0, 0, query, **extra))
            results._on_message(body, Mock(), Mock())
            results.wait_idle()
            if query < 5:
                notifier.submit.assert_not_called()
        notifier.submit.assert_not_called()
        self.assertTrue(session.done.is_set())
        results.unregister("c")
        self.assertFalse(results._sessions)

    @patch("common.protocol.external.send_message", side_effect=ConnectionError("socket lost"))
    def test_delivery_failure_never_notifies(self, send):
        notifier = Mock()
        results = Results(lambda: None, {q: 1 for q in range(1, 6)}, notifier)
        self.addCleanup(results.close)
        session = results.register("c", Mock())
        results._on_message(internal.encode_results("c", 0, 1, [["url", 1]], "b0:q1"), Mock(), Mock())
        results.wait_idle()
        self.assertTrue(session.done.is_set())
        notifier.submit.assert_not_called()

    @patch("common.protocol.external.send_message")
    def test_repeated_and_redundant_control_after_q1_done_do_not_reopen_or_fail_query(self, send):
        from common.protocol.external import serialize
        results = Results(lambda: None, {q: 1 for q in range(1, 6)})
        self.addCleanup(results.close)
        session = results.register("c", Mock())
        results._on_message(internal.encode_results("c", 0, 1, [["url", 1]], "b0:q1"), Mock(), Mock())
        results.wait_idle()
        message = serialize(eof(0, ["b0"], ["b0:q1"], total=1))
        results._on_message(message, Mock(), Mock())
        results.wait_idle()
        calls = send.call_count
        results._on_message(message, Mock(), Mock())
        results.wait_idle()
        late = internal.encode_late_eof("c", 0, "classifier_0", 1, 1, 1,
                                       msg_id="late", processed_ids=["b0"], sent_ids=["b0:q1"])
        results._on_message(late, Mock(), Mock())
        results.wait_idle()
        self.assertEqual(send.call_count, calls)
        self.assertEqual(session.finished_queries, {1})
        self.assertFalse(session.done.is_set())


if __name__ == "__main__":
    unittest.main()
