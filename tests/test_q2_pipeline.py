import random
import socket
import unittest

from classifier import classify
from common import safe_socket
from common.protocol import external, internal
from common.protocol.articles import Article
from download import DownloadError
from results import Results
from tests.q2_fakes import drain_downloader, drain_filter, make_downloader, make_filter, noop, source_control


def make_articles():
    return [
        Article("Ada", "https://wiki/Ada", {"identifier": "en"}, 1000, 2000, "Ada...",
                '[{"name":"Biography"}]', {"content_url": "https://images/ada"}),
        Article("Emilie", "https://wiki/Emilie", {"identifier": "fr"}, 1000, 2000, "Emilie...",
                '[{"name":"BIOGRAPHIE"}]', {"content_url": "https://images/emilie"}),
        Article("History", "https://wiki/History", {}, 1000, 2000, "History...",
                '[{"name":"History"}]', {"content_url": "https://images/history"}),
        Article("Recent", "https://wiki/Recent", {}, 1700000000000, 1700000000000, "Recent...",
                "Biography", {"content_url": "https://images/recent"}),
        Article("No image", "https://wiki/NoImage", {}, 1000, 2000, "No image...", "Biography", None),
        Article("Broken", "https://wiki/Broken", {}, 1000, 2000, "Broken...",
                "Biography", {"content_url": "broken"}),
    ]


class Q2PipelineTest(unittest.TestCase):
    def run_pipeline(self, articles, filters, downloaders, seed):
        rng = random.Random(seed)
        filters = [make_filter(self, max_rows=1) for _ in range(filters)]
        messages = []
        batches = [articles[i:i + 2] for i in range(0, len(articles), 2)]
        processed, sent = [[], []], [[], []]
        for index, batch in enumerate(batches):
            origin = index % 2
            processed[origin].append(f"b{index}")
            bios = classify(batch)[1]
            if bios:
                sent[origin].append(f"b{index}:b")
                messages.append(internal.encode_bios("c1", 0, bios, f"b{index}:b"))
        for origin in range(2):
            messages.append(source_control(origin=origin, processed=processed[origin], bios=sent[origin], total=len(batches)))
        messages += messages[:]
        rng.shuffle(messages)
        for body in messages:
            worker = rng.choice(filters)
            worker._on_message(body, noop, noop)
        for worker in filters:
            drain_filter(worker)

        def fetch(url, **kwargs):
            if url == "broken":
                raise DownloadError("http_404")
            return url.encode() + bytes(range(256))

        workers = [make_downloader(self, fetch=fetch, requester_id=index) for index in range(downloaders)]
        for worker in workers[1:]:
            worker.test_cache.jobs = workers[0].test_cache.jobs
            worker.test_cache.images = workers[0].test_cache.images
            worker.test_cache.blobs = workers[0].test_cache.blobs
        requests = [body for worker in filters for body in worker.test_images.messages]
        rng.shuffle(requests)
        for body in requests:
            worker = rng.choice(workers)
            worker._on_message(body, noop, noop)
            drain_downloader(worker)
        for worker in workers:
            drain_downloader(worker)
        outputs = [body for worker in filters for body in worker.test_results.messages]
        outputs += [body for worker in workers for body in worker.test_output.messages]
        outputs += outputs[:]
        rng.shuffle(outputs)
        gateway = Results(lambda: None, {1: 2, 2: 2, 3: 1, 4: 1, 5: 1})
        gateway_socket, client = socket.socketpair()
        self.addCleanup(gateway_socket.close)
        self.addCleanup(client.close)
        self.addCleanup(gateway.close)
        client.settimeout(5)
        session = gateway.register("c1", gateway_socket)
        gateway.finish_input("c1", len(batches))
        for body in outputs:
            gateway._on_message(body, noop, noop)
        gateway.wait_idle()
        self.assertFalse(session.failed)
        self.assertEqual(session.finished_queries, {2})
        rows = []
        while True:
            kind, value = external.receive_message(client)
            if kind == external.MsgType.QUERY_DONE:
                self.assertEqual(value, {'query': 2})
                break
            self.assertEqual(kind, external.MsgType.Q2_IMAGE)
            rows.append((value['name'], value['article_url'], safe_socket.recv_all(client, value['size'])))
        expected = [(a.name, a.url, a.image["content_url"].encode() + bytes(range(256)))
                    for a in articles if a.name in ("Ada", "Emilie")]
        self.assertCountEqual(rows, expected)
        client.settimeout(.01)
        with self.assertRaises(socket.timeout):
            client.recv(1)

    def test_reordered_cross_replica_duplicates_and_empty_or_all_skip_inputs(self):
        for filters, downloaders in ((1, 1), (2, 3), (3, 2)):
            for seed, articles in enumerate((make_articles() * 2, [], make_articles()[2:])):
                with self.subTest(filters=filters, downloaders=downloaders, seed=seed):
                    self.run_pipeline(articles, filters, downloaders, seed)
