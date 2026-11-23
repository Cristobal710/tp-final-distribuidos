import unittest

from common.eof.q1_tracker import Q1Tracker
from common.protocol import internal
from common.protocol.external import ProtocolError


def eof(replica, processed, sent, total=2):
    return internal.decode(internal.encode_eof(
        "c", 0, f"classifier_{replica}", len(processed), total, len(sent), 1,
        msg_id=f"classifier_{replica}:eof:q1", processed_ids=processed, sent_ids=sent,
    ))[1]


class Q1TrackerTest(unittest.TestCase):
    def test_replica_redelivery_does_not_replace_a_missing_batch(self):
        tracker = Q1Tracker(2)
        tracker.add_message("c", "b0:q1")
        tracker.add_message("c", "b0:q1")
        tracker.add_eof(eof(0, ["b0"], ["b0:q1"]))
        tracker.add_eof(eof(1, ["b0"], ["b0:q1"]))
        self.assertFalse(tracker.is_complete("c"))
        late = internal.decode(internal.encode_late_eof(
            "c", 0, "classifier_1", 1, 0, 1, msg_id="classifier_1:late:b1:q1",
            processed_ids=["b1"], sent_ids=[],
        ))[1]
        tracker.add_late_eof(late)
        tracker.add_late_eof(late)
        self.assertTrue(tracker.is_complete("c"))

    def test_announced_but_unsent_output_blocks_completion(self):
        tracker = Q1Tracker(1)
        tracker.add_eof(eof(0, ["b0"], ["b0:q1"], total=1))
        self.assertFalse(tracker.is_complete("c"))
        tracker.add_message("c", "b0:q1")
        self.assertTrue(tracker.is_complete("c"))

    def test_late_before_eof_is_valid_but_wrong_total_and_changed_payload_are_errors(self):
        tracker = Q1Tracker(1)
        tracker.add_late_eof(dict(client_id="c", origin="classifier_0", msg_id="late", processed_ids=["b0"], sent_ids=[]))
        initial = eof(0, [], [], total=1)
        tracker.add_eof(initial)
        self.assertTrue(tracker.is_complete("c"))
        tracker.add_eof(initial)
        with self.assertRaises(ProtocolError):
            tracker.add_eof(eof(0, ["b0"], [], total=1))
        with self.assertRaises(ProtocolError):
            tracker.set_total(0)

    def test_requires_all_origins_even_for_empty_query(self):
        tracker = Q1Tracker(2)
        tracker.add_eof(eof(0, [], [], total=0))
        self.assertFalse(tracker.is_complete("c"))
        tracker.add_eof(eof(1, [], [], total=0))
        self.assertTrue(tracker.is_complete("c"))

    def test_invalid_or_unannounced_ids_fail_closed(self):
        for value in (eof(0, ["b2"], [], total=2), eof(0, ["b0"], ["b1:q1"], total=2),
                      eof(0, ["b01"], [], total=2), eof(9, [], [], total=0)):
            with self.subTest(value=value), self.assertRaises(ProtocolError):
                Q1Tracker(1).add_eof(value)


if __name__ == "__main__":
    unittest.main()
