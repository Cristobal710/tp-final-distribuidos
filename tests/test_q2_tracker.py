import copy
import itertools
import unittest

from common.eof.q2_tracker import Q2Tracker
from common.protocol import external, internal, q2
from tests.q2_fakes import image_request, source_control


def decoded(body):
    return internal.decode(body)[1]


class Q2TrackerTest(unittest.TestCase):
    def test_every_order_and_duplicate_requires_complete_identity_coverage(self):
        for order in itertools.permutations(range(5)):
            tracker = Q2Tracker(2)
            actions = [lambda: tracker.add_source_control(internal.MsgType.EOF, decoded(source_control())),
                       lambda: tracker.add_source_control(internal.MsgType.EOF, decoded(source_control(origin=1, processed=(), bios=()))),
                       lambda: tracker.add_manifest(decoded(internal.encode_q2_manifest("c1", 0, "b0:b", 2))),
                       lambda: tracker.accept_outcome("b0:b:i0", "success"),
                       lambda: tracker.accept_outcome("b0:b:i1", "skip")]
            for index, action in enumerate(order):
                actions[action]()
                actions[action]()
                self.assertEqual(tracker.is_complete(), index == 4)

    def test_duplicate_outcomes_never_replace_winner(self):
        tracker = Q2Tracker(1)
        tracker.accept_outcome("b0:b:i0", "skip")
        self.assertFalse(tracker.accept_outcome("b0:b:i0", "success"))
        self.assertEqual(tracker.outcome_for("b0:b:i0"), "skip")

    def test_invalid_source_does_not_partially_mutate(self):
        tracker = Q2Tracker(1)
        bad = decoded(source_control())
        bad["processed_ids"] = ["b2"]
        before = copy.deepcopy(tracker.__dict__)
        with self.assertRaises(external.ProtocolError):
            tracker.add_source_control(internal.MsgType.EOF, bad)
        self.assertEqual(tracker.__dict__, before)

    def test_pre_manifest_outcome_bounds_and_extra_bios_are_checked_atomically(self):
        tracker = Q2Tracker(1)
        tracker.accept_outcome("b0:b:i3", "success")
        with self.assertRaises(external.ProtocolError):
            tracker.add_manifest(decoded(internal.encode_q2_manifest("c1", 0, "b0:b", 3)))
        self.assertEqual(tracker.manifest_jobs, {})
        tracker.add_manifest(decoded(internal.encode_q2_manifest("c1", 0, "b0:b", 4)))
        with self.assertRaises(external.ProtocolError):
            tracker.add_source_control(internal.MsgType.EOF, decoded(source_control(bios=())))
        self.assertEqual(tracker.origins, set())
        tracker.add_source_control(internal.MsgType.EOF, decoded(source_control()))
        with self.assertRaises(external.ProtocolError):
            tracker.accept_outcome("b1:b:i0", "success")
        with self.assertRaises(external.ProtocolError):
            tracker.accept_outcome("b0:b:i4", "success")
        self.assertFalse(tracker.is_complete())

    def test_zero_input_and_zero_jobs_and_large_count(self):
        tracker = Q2Tracker(1)
        tracker.add_source_control(internal.MsgType.EOF, decoded(source_control(processed=(), bios=(), total=0)))
        self.assertTrue(tracker.is_complete())
        tracker = Q2Tracker(1)
        tracker.add_source_control(internal.MsgType.EOF, decoded(source_control()))
        self.assertFalse(tracker.is_complete())
        tracker.add_manifest(decoded(internal.encode_q2_manifest("c1", 0, "b0:b", 0)))
        self.assertTrue(tracker.is_complete())
        tracker = Q2Tracker(1)
        tracker.add_manifest(decoded(internal.encode_q2_manifest("c1", 0, "b0:b", 10**12)))
        self.assertEqual(tracker.positions, {})

    def test_matching_prefix_and_conflicting_manifest_do_not_finish(self):
        tracker = Q2Tracker(1)
        tracker.add_source_control(internal.MsgType.EOF, decoded(source_control(total=2)))
        tracker.add_manifest(decoded(internal.encode_q2_manifest("c1", 0, "b0:b", 0)))
        self.assertFalse(tracker.is_complete())
        with self.assertRaises(external.ProtocolError):
            tracker.add_manifest(decoded(internal.encode_q2_manifest("c1", 0, "b0:b", 1)))
        with self.assertRaises(external.ProtocolError):
            tracker.set_total(1)
        late = internal.encode_late_eof("c1", 0, "classifier_0", 1, 0,
                                        msg_id="classifier_0:late:b1:bio", processed_ids=["b1"], sent_ids=[])
        kind, value = internal.decode(late)
        tracker.add_source_control(kind, value)
        self.assertTrue(tracker.is_complete())


class Q2ProtocolTest(unittest.TestCase):
    def test_request_requires_nonempty_aligned_canonical_job_ids(self):
        value = decoded(image_request(positions=(2, 4)))
        q2.images(value)
        for fields in ({"job_ids": ["b0:b:i2"]}, {"job_ids": ["b0:b:i2", "b0:b:i2"]},
                       {"job_ids": ["b1:b:i2", "b0:b:i4"]}, {"job_ids": ["b0:b:i02", "b0:b:i4"]},
                       {"rows": [], "job_ids": []}, {"bio_id": "b00:b"}, {"msg_id": "b0:b:p01"}):
            with self.subTest(fields=fields), self.assertRaises(external.ProtocolError):
                q2.images(dict(value, **fields))

    def test_invalid_outcome_cannot_win(self):
        value = decoded(internal.encode_q2_outcome("c1", 0, "b0:b:i0", "success", [[None, None, [0, 255]]]))
        for fields in ({"rows": [[None, None, [True]]]}, {"rows": [[None, None, [256]]]},
                       {"rows": []}, {"rows": [[None, None, []]]}, {"outcome": "unknown"},
                       {"msg_id": "b0:b:i-1:q2"}, {"gateway_id": True}):
            with self.subTest(fields=fields), self.assertRaises(external.ProtocolError):
                internal.decode(external.serialize(dict(value, **fields)))
        for jobs in (True, -1, 1.2):
            with self.assertRaises(external.ProtocolError):
                internal.encode_q2_manifest("c1", 0, "b0:b", jobs)

    def test_status_roundtrip_and_old_worker_eof_is_rejected(self):
        request = decoded(internal.encode_q2_status_request("c1", 0, "b0:b:i0", 2, "boot:1"))
        reply = decoded(internal.encode_q2_status_reply(request, "RESOLVED", "skip"))
        self.assertEqual(reply["correlation_id"], "boot:1")
        self.assertEqual(reply["outcome"], "skip")
        with self.assertRaises(external.ProtocolError):
            internal.decode(internal.encode_eof("c1", 0, "image_downloader_0", 1, 1, 1, 2))
