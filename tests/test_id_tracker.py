import unittest

from common.eof.id_tracker import IdTracker
from common.protocol import internal
from common.protocol.external import ProtocolError


def control(origin, processed=(), sent=(), total=2, *, late=False, msg_id=None):
    encode = internal.encode_late_eof if late else internal.encode_eof
    args = ("c1", 0, origin, len(processed)) + (() if late else (total,)) + (len(sent),)
    return internal.decode(encode(*args, msg_id=msg_id or f"{origin}:{'late' if late else 'eof'}",
                                  processed_ids=list(processed), sent_ids=list(sent)))[1]


class IdTrackerTest(unittest.TestCase):
    def tracker(self, source="text_processor", check_received=True):
        return IdTracker({"p0", "p1"}, source=source, check_received=check_received)

    def test_sparse_ids_and_overlap_between_replicas(self):
        tracker = self.tracker()
        tracker.add_eof(control("p0", ["b2:t", "b8:t"], ["b2:t:a", "b8:t:a"]))
        tracker.add_eof(control("p1", ["b8:t"], ["b8:t:a"]))
        self.assertFalse(tracker.is_complete("c1"))
        tracker.add_message("c1", "b8:t:a")
        tracker.add_message("c1", "b8:t:a")
        tracker.add_message("c1", "b2:t:a")
        self.assertTrue(tracker.is_complete("c1"))
        self.assertEqual((tracker.received("c1"), tracker.total_sent("c1")), (2, 2))

    def test_late_before_initial_eof_and_empty_branch(self):
        tracker = self.tracker("classifier", False)
        late = control("p0", ["b2"], ["b2:t"], late=True)
        tracker.add_late_eof(late)
        self.assertFalse(tracker.add_late_eof(late))
        tracker.add_eof(control("p0", ["b0"], [], 3))
        tracker.add_eof(control("p1", ["b1"], ["b1:t"], 3))
        self.assertTrue(tracker.is_complete("c1"))
        self.assertEqual(tracker.sent_ids("c1"), {"b1:t", "b2:t"})

    def test_empty_client_still_requires_every_origin(self):
        tracker = self.tracker()
        tracker.add_eof(control("p0", total=0))
        self.assertFalse(tracker.is_complete("c1"))
        tracker.add_eof(control("p1", total=0))
        self.assertTrue(tracker.is_complete("c1"))
        tracker.forget("c1")
        self.assertFalse(tracker.is_complete("c1"))

    def test_conflicting_control_and_total_leave_state_unchanged(self):
        tracker = self.tracker()
        first = control("p0", ["b8:t"], ["b8:t:a"])
        tracker.add_eof(first)
        self.assertFalse(tracker.add_eof(first))
        for changed in (dict(first, sent_ids=[], sent=0), control("p1", ["b2:t"], [], 1)):
            with self.assertRaises(ProtocolError):
                tracker.add_eof(changed)
        self.assertEqual(tracker.sent_ids("c1"), {"b8:t:a"})
        tracker.add_eof(control("p1", ["b2:t"], []))
        tracker.add_message("c1", "b8:t:a")
        self.assertTrue(tracker.is_complete("c1"))

    def test_classifier_range_is_checked_even_for_late_before_eof(self):
        tracker = self.tracker("classifier", False)
        tracker.add_late_eof(control("p0", ["b2"], [], late=True))
        with self.assertRaises(ProtocolError):
            tracker.add_eof(control("p1", total=2))
        self.assertFalse(tracker.is_complete("c1"))

    def test_invalid_identity_count_origin_and_output_parent(self):
        original = control("p0", ["b2:t"], ["b2:t:w0.0"])
        for changes in ({"origin": "unknown"}, {"msg_id": None}, {"processed": 0}, {"total": True},
                        {"processed_ids": ["b02:t"]}, {"sent_ids": ["b8:t:a"]},
                        {"processed_ids": ["b2:t", "b2:t"], "processed": 2}):
            with self.subTest(changes=changes):
                tracker = self.tracker()
                with self.assertRaises(ProtocolError):
                    tracker.add_eof(dict(original, **changes))
                self.assertEqual(tracker.total_sent("c1"), 0)

    def test_received_messages_must_exactly_match_advertised_outputs(self):
        tracker = self.tracker()
        tracker.add_eof(control("p0", ["b8:t"], ["b8:t:c0"], 1))
        tracker.add_eof(control("p1", total=1))
        tracker.add_message("c1", "b8:t:c0")
        tracker.add_message("c1", "b9:t:c0")
        self.assertFalse(tracker.is_complete("c1"))
