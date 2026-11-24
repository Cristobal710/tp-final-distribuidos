import unittest
from unittest.mock import patch

from common.protocol import external, internal
from filter_biography import is_biography
from tests.q2_fakes import drain_filter, make_filter, source_control


def bio(name="Ada", sections='[{"name":"Biography"}]'):
    return internal.Bio(name, f"https://wiki/{name}", sections, f"https://images/{name}.png")


class FilterBiographyTest(unittest.TestCase):
    def setUp(self):
        self.worker = make_filter(self)

    def send(self, *bios, client_id="c1", gateway_id=3, bio_id="b0:b"):
        self.worker.test_input.deliver(self.worker, internal.encode_bios(client_id, gateway_id, bios, bio_id))

    def test_case_insensitive_search_in_full_sections_string(self):
        for sections in ('[{"name":"BIOGRAPHY"}]', '[{"name":"Biographie"}]', "a biography section"):
            self.assertTrue(is_biography(sections))
        for sections in (None, "", "[]", '[{"name":"History"}]', {}, ["Biography"]):
            self.assertFalse(is_biography(sections))

    def test_filters_preserving_metadata_and_commits_before_ack(self):
        self.send(bio(), bio("Emilie", "Biographie"), bio("Other", "History"))
        self.assertEqual(self.worker.test_input.acks, 1)
        self.assertFalse(self.worker.test_images.messages)
        drain_filter(self.worker)
        [request] = self.worker.test_images.decoded()
        self.assertEqual((request["client_id"], request["gateway_id"]), ("c1", 3))
        self.assertEqual(request["job_ids"], ["b0:b:i0", "b0:b:i1"])
        self.assertEqual([r.name for r in request["images"]], ["Ada", "Emilie"])
        self.assertEqual(self.worker.test_results.decoded()[0]["jobs"], 2)

    def test_empty_and_no_matches_each_have_one_zero_manifest(self):
        self.send(bio(sections="History"))
        self.send(bio_id="b1:b")
        drain_filter(self.worker)
        self.assertEqual(self.worker.test_images.messages, [])
        self.assertEqual([v["jobs"] for v in self.worker.test_results.decoded()], [0, 0])

    def test_chunk_limits_include_ids_and_leave_job_ids_independent_of_chunking(self):
        identities = []
        for rows, size in ((1, 1000), (2, 1000), (200, 250)):
            worker = make_filter(self, max_rows=rows, max_bytes=size)
            worker.test_input.deliver(worker, internal.encode_bios("c1", 3, [bio()] * 5, "b7:b"))
            drain_filter(worker)
            requests = worker.test_images.decoded()
            identities.append([job for request in requests for job in request["job_ids"]])
            self.assertTrue(all(len(body) <= size for body in worker.test_images.messages))
            self.assertTrue(all(len(request["rows"]) <= rows for request in requests))
            self.assertEqual(worker.test_results.decoded()[0]["jobs"], 5)
        self.assertEqual(identities, [[f"b7:b:i{i}" for i in range(5)]] * 3)

    def test_unrepresentable_job_stops_without_partial_commit(self):
        self.worker = make_filter(self, max_bytes=200)
        with self.assertRaises(ValueError):
            self.send(bio("x" * 1000))
        self.assertEqual(self.worker.test_input.acks, 0)
        self.assertIsNone(self.worker._outbox.peek())

    def test_source_controls_preserve_classifier_identity_and_relay_once(self):
        body = source_control()
        for _ in range(2):
            self.worker.test_input.deliver(self.worker, body)
        drain_filter(self.worker)
        [value] = self.worker.test_results.decoded()
        self.assertEqual(value["msg_id"], "classifier_0:eof:bio")
        self.assertEqual(value["stage"], "classifier")
        self.assertEqual(value["query"], 2)
        self.assertFalse(self.worker.test_images.messages)

    def test_source_coverage_is_not_limited_by_image_request_batch_size(self):
        self.worker = make_filter(self, max_bytes=200)
        message = source_control(processed=tuple(f"b{i}" for i in range(100)), bios=(), total=100)
        self.assertGreater(len(message), 200)
        self.worker.test_input.deliver(self.worker, message)
        drain_filter(self.worker)
        self.assertEqual(self.worker.test_results.messages, [message])

    def test_malformed_input_is_discarded(self):
        for message in (b"invalid", internal.encode_bios("c1", 0, [bio()]), external.serialize({"type": 4, "client_id": "x"})):
            self.worker.test_input.deliver(self.worker, message)
        self.assertEqual(self.worker.test_input.acks, 3)
        self.assertIsNone(self.worker._outbox.peek())

    def test_publish_failure_preserves_committed_output(self):
        self.send(bio())
        item = self.worker._outbox.peek()
        with patch.object(self.worker.test_images, "send", side_effect=ConnectionError("offline")):
            self.worker._send_one()
        self.assertEqual(self.worker._outbox.peek(), item)
        self.assertEqual(self.worker.test_input.acks, 1)
        drain_filter(self.worker)
        self.assertIsNone(self.worker._outbox.peek())
