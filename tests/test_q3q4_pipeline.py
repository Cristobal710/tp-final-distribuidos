import random
import tempfile
import unittest
from pathlib import Path
from common.storage import JsonlRecoveryLog
from collections import Counter

from common.protocol import internal
from common.protocol.internal import MsgType
from join_q3 import JoinQ3
from tests.q3q4_fakes import FakeControlInput, FakeInputQueue, FakeTextQueue, NodeEnvironment, noop, run_stage
from text_processor import TextProcessor
from top20 import Top20
from word_buckets import WordBuckets
from word_counter import WordCounter
from words import extract_words
from words_output import WordsOutput

STOP_WORDS = {"the", "a", "of", "le", "la", "de", "et"}
VOCABULARY = [f"palabra{i}" for i in range(60)] + sorted(STOP_WORDS) + ["2020", "1.5", "été", "Éclair"]
TEXT_PROCESSORS, WORD_COUNTERS, TOP_SIZE = 2, 3, 20


# Cola que guarda los mensajes tal como se mandaron, para dárselos despues al nodo que sigue.
class RawQueue:

    def __init__(self):
        self.messages = []

    def send(self, message):
        self.messages.append(message)

    def close(self):
        pass


# Salida de control que le entrega cada mensaje a todos los Text processor, como el exchange de control.
class GroupControl:

    def __init__(self):
        self.processors = []

    def send(self, message):
        for processor in self.processors:
            processor._on_control_message(message, noop, noop)

    def close(self):
        pass


def make_articles(rng, amount):
    articles = []
    for _ in range(amount):
        words = [rng.choice(VOCABULARY) for _ in range(rng.randint(0, 12))]
        articles.append((" ".join(words).capitalize() + ".", rng.choice(["en", "fr", "en", "fr", "es"])))
    return articles


# Calcula Q3 y Q4 directo sobre los articulos, como el notebook de referencia.
def oracle(articles):
    english, french, counter = set(), set(), Counter()
    for abstract, language in articles:
        words = set(extract_words(abstract, STOP_WORDS))
        if language == "en":
            english |= words
        elif language == "fr":
            french |= words
        counter.update(words)
    top = sorted(counter.items(), key=lambda item: (-item[1], item[0]))[:TOP_SIZE]
    return sorted(english & french), top


# Arma lo que mandarian dos clasificadores a la cola de texto para un cliente: sus textos y su EOF cada uno. Cada texto
# lleva el id del batch del que salio, como lo pone el clasificador, por ejemplo b3:t.
def classifier_streams(client_id, gateway_id, articles, batch_size):
    batches = [articles[i:i + batch_size] for i in range(0, len(articles), batch_size)]
    streams = []
    for classifier in range(2):
        mine = batches[classifier::2]
        stream = [
            internal.encode_texts(client_id, gateway_id, [
                internal.Text(f"https://wiki/{classifier}/{i}", abstract, True, language) for abstract, language in batch
            ], msg_id=f"b{classifier + 2 * i}:t")
            for i, batch in enumerate(mine)
        ]
        stream.append(internal.encode_eof(
            client_id, gateway_id, f"classifier_{classifier}", len(mine), len(batches), len(mine),
            msg_id=f"classifier_{classifier}:eof:texto",
            processed_ids=[f"b{classifier + 2 * i}" for i in range(len(mine))],
            sent_ids=[f"b{classifier + 2 * i}:t" for i in range(len(mine))],
        ))
        streams.append(stream)
    return streams


# Junta varios flujos en uno al azar, respetando el orden de cada flujo.
def interleave(streams, rng):
    streams = [list(stream) for stream in streams]
    merged = []
    while any(streams):
        stream = rng.choice([s for s in streams if s])
        merged.append(stream.pop(0))
    return merged


class PipelineTest(unittest.TestCase):

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)

    def run_pipeline(self, texto_messages, delay_last_data_message=False, duplicate_text=False, restart_text=False):
        self.run_number = getattr(self, "run_number", 0) + 1
        shard_queues = self.shard_queues = [RawQueue() for _ in range(WORD_COUNTERS)]
        control = GroupControl()
        self.processors = []
        for processor_id in range(TEXT_PROCESSORS):
            output = WordsOutput("palabras", shard_queues, 7, 1_000_000)
            queue = FakeTextQueue([], FakeControlInput())
            processor = TextProcessor(processor_id, lambda: queue, lambda: None,
                                      {"control": control}, [output], 2, STOP_WORDS,
                                      JsonlRecoveryLog(Path(self.directory.name) / f"tp{processor_id}-{self.run_number}"))
            processor.recover()
            processor._text_queue = queue
            self.processors.append(processor)
        control.processors = self.processors
        delayed = None
        messages = list(texto_messages)
        if delay_last_data_message:
            index = max(i for i, m in enumerate(messages) if internal.decode(m)[0] == MsgType.TEXTS)
            delayed = messages.pop(index)
        for i, message in enumerate(messages):
            processor = self.processors[i % TEXT_PROCESSORS]
            processor._text_queue._run_pending()
            processor._on_message(message, noop, noop)
            if duplicate_text and internal.decode(message)[0] == MsgType.TEXTS:
                self.processors[(i + 1) % TEXT_PROCESSORS]._on_message(message, noop, noop)
            if restart_text:
                index = i % TEXT_PROCESSORS
                restarted = TextProcessor(index, lambda: queue, lambda: None, {"control": control}, processor._outputs,
                                          2, STOP_WORDS,
                                          JsonlRecoveryLog(Path(self.directory.name) / f"tp{index}-{self.run_number}"))
                restarted.recover()
                restarted._text_queue = processor._text_queue
                self.processors[index] = restarted
            for peer in self.processors:
                peer.drain()
        for processor in self.processors:
            processor._text_queue._run_pending()
        if delayed is not None:
            late_processor = self.processors[0]
            late_processor._on_message(delayed, noop, noop)
        for processor in self.processors:
            processor.drain()
        outputs = {"join_q3.0": RawQueue(), "top20.0": RawQueue()}
        results = {}

        def open_output(destination):
            return outputs[destination]

        def open_results(destination):
            return results.setdefault(int(destination.rpartition(".")[2]), RawQueue())

        def node_environment():
            environment = NodeEnvironment()
            self.addCleanup(environment.cleanup)
            return environment

        for counter_id in range(WORD_COUNTERS):
            environment = node_environment()
            queue = FakeInputQueue(shard_queues[counter_id].messages)
            counter = WordCounter(
                counter_id, lambda: queue, open_output, WordBuckets(environment.bucket_files(f"wc{counter_id}", 4)),
                "join_q3", 1, "top20", 1, TEXT_PROCESSORS, TOP_SIZE, 5, 1_000_000,
                environment.journal(), environment.payloads(), retry_seconds=0,
            )
            with self.assertLogs(level="INFO"):
                run_stage(counter, queue)
        join_environment, top_environment = node_environment(), node_environment()
        join_queue, top_queue = FakeInputQueue(outputs["join_q3.0"].messages), FakeInputQueue(outputs["top20.0"].messages)
        join = JoinQ3(0, lambda: join_queue, open_results, "resultados", WORD_COUNTERS, 4, 1_000_000,
                      join_environment.journal(), join_environment.payloads(), retry_seconds=0)
        top = Top20(0, lambda: top_queue, open_results, "resultados", WORD_COUNTERS, TOP_SIZE,
                    top_environment.journal(), retry_seconds=0)
        with self.assertLogs(level="INFO"):
            run_stage(join, join_queue)
            run_stage(top, top_queue)
        return results

    # Devuelve, por cliente, las palabras de Q3 y el top de Q4 que llegaron y los EOF de cada consulta.
    def collect(self, results, gateway_id):
        q3, q4, eofs = [], [], {}
        for message in results[gateway_id].messages:
            msg_type, value = internal.decode(message)
            if msg_type == MsgType.RESULTS:
                (q3 if value["query"] == 3 else q4).append(value)
            else:
                eofs.setdefault(value["query"], []).append(value)
        words = sorted(row[0] for value in q3 for row in value["rows"])
        top = [tuple(row) for value in q4 for row in value["rows"]]
        return words, top, eofs, len(q3), len(q4)

    def check_client(self, results, gateway_id, articles):
        words, top, eofs, q3_messages, q4_messages = self.collect(results, gateway_id)
        expected_words, expected_top = oracle(articles)
        self.assertEqual(words, expected_words)
        self.assertEqual(top, expected_top)
        self.assertEqual([e["sent"] for e in eofs[3]], [q3_messages])
        self.assertEqual([e["sent"] for e in eofs[4]], [q4_messages])

    def test_restarts_and_redelivery_to_another_processor_preserve_q3_q4(self):
        rng = random.Random(42)
        articles = make_articles(rng, 80)
        streams = classifier_streams("c1", 0, articles, 3)
        results = self.run_pipeline(interleave(streams, rng), duplicate_text=True, restart_text=True,
                                    delay_last_data_message=True)
        self.check_client(results, 0, articles)

    def test_one_client_matches_the_direct_computation(self):
        rng = random.Random(1)
        articles = make_articles(rng, 80)
        streams = classifier_streams("c1", 0, articles, 3)
        results = self.run_pipeline(interleave(streams, rng))
        self.check_client(results, 0, articles)
        self.assertTrue(oracle(articles)[0])

    def test_several_clients_at_the_same_time_do_not_mix(self):
        rng = random.Random(2)
        corpus = {gateway: make_articles(rng, 50 + 10 * gateway) for gateway in range(3)}
        streams = []
        for gateway, articles in corpus.items():
            streams += classifier_streams(f"c{gateway}", gateway, articles, 4)
        results = self.run_pipeline(interleave(streams, rng))
        for gateway, articles in corpus.items():
            self.check_client(results, gateway, articles)

    def test_a_text_processed_after_its_group_announced_the_end_is_still_counted(self):
        rng = random.Random(3)
        articles = make_articles(rng, 40)
        streams = classifier_streams("c1", 0, articles, 3)
        results = self.run_pipeline(interleave(streams, rng), delay_last_data_message=True)
        kinds = [internal.decode(m)[0] for queue in self.shard_queues for m in queue.messages]
        self.assertIn(MsgType.LATE_EOF, kinds)
        self.check_client(results, 0, articles)

    def test_a_client_without_articles_still_gets_both_eofs(self):
        streams = classifier_streams("c1", 0, [], 3)
        results = self.run_pipeline(streams[0] + streams[1])
        words, top, eofs, _, _ = self.collect(results, 0)
        self.assertEqual((words, top), ([], []))
        self.assertEqual(sorted(eofs), [3, 4])

    def test_the_result_does_not_depend_on_how_many_instances_or_the_arrival_order(self):
        rng = random.Random(4)
        articles = make_articles(rng, 60)
        for seed in range(5):
            streams = classifier_streams("c1", 0, articles, 2 + seed)
            results = self.run_pipeline(interleave(streams, random.Random(seed)))
            self.check_client(results, 0, articles)


if __name__ == "__main__":
    unittest.main()
