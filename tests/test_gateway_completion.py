import unittest
from unittest.mock import Mock, patch

from common.protocol import internal
from results import Results
from tests.test_q1_tracker import eof
from tests.q2_fakes import source_control


class GatewayCompletionTest(unittest.TestCase):
    @patch("common.protocol.external.send_message")
    def test_all_queries_finish_and_unregister_the_session(self, send):
        results = Results(lambda: None, {q: 1 for q in range(1, 6)})
        self.addCleanup(results.close)
        session = results.register("c", Mock())
        results.finish_input("c", 0)
        for query in range(1, 6):
            extra = dict(msg_id="classifier_0:eof:q1", processed_ids=[], sent_ids=[]) if query == 1 else {}
            body = (source_control("c", processed=(), bios=(), total=0) if query == 2 else
                    internal.encode_eof("c", 0, "classifier_0", 0, 0, 0, query, **extra))
            results._on_message(body, Mock(), Mock())
            results.wait_idle()
        self.assertTrue(session.done.is_set())
        results.unregister("c")
        self.assertFalse(results._sessions)

    @patch("common.protocol.external.send_message", side_effect=ConnectionError("socket lost"))
    def test_delivery_failure_finishes_the_session(self, send):
        results = Results(lambda: None, {q: 1 for q in range(1, 6)})
        self.addCleanup(results.close)
        session = results.register("c", Mock())
        results._on_message(internal.encode_results("c", 0, 1, [["url", 1]], "b0:q1"), Mock(), Mock())
        results.wait_idle()
        self.assertTrue(session.done.is_set())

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
