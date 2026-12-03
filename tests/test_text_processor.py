import unittest

from common import partition
from common.protocol import internal
from tests.q3q4_fakes import publish_batch, publish_eofs
from common.protocol.internal import MsgType
from tests.q3q4_fakes import FakeOutputQueue
from words import extract_words
from words_output import WordsOutput

STOP_WORDS = {"the", "a", "le", "la", "de"}


class ExtractWordsTest(unittest.TestCase):

    def test_lowercases_and_splits_on_anything_that_is_not_a_word(self):
        self.assertEqual(extract_words("Hello, World! Hello-again", set()), ["hello", "world", "hello", "again"])

    def test_removes_stop_words_and_numbers(self):
        self.assertEqual(extract_words("The 2020 war of 1.5 and +3 a3d", {"the", "of", "and"}), ["war", "a3d"])

    def test_keeps_accents_and_repeated_words(self):
        self.assertEqual(extract_words("Été été ÉTÉ", set()), ["été", "été", "été"])

    def test_missing_abstract_has_no_words(self):
        self.assertEqual(extract_words(None, set()), [])
        self.assertEqual(extract_words("", set()), [])


class WordsOutputTest(unittest.TestCase):

    def make(self, shards=2, max_rows=100, max_bytes=1_000_000):
        self.queues = [FakeOutputQueue() for _ in range(shards)]
        return WordsOutput("palabras", self.queues, max_rows, max_bytes)

    def processed(self, language, words):
        from text_processor import ProcessedText
        return ProcessedText("url", True, language, words)

    def words_by_shard(self):
        return {
            shard: {row.word: row for value in queue.data() for row in value["words"]}
            for shard, queue in enumerate(self.queues)
        }

    def test_each_word_goes_to_the_shard_of_its_hash_with_article_count_and_languages(self):
        output = self.make()
        publish_batch(output, "c1", 0, [
            self.processed("en", ["sun", "sun", "moon"]),
            self.processed("fr", ["sun", "lune"]),
            self.processed("en", ["moon"]),
        ])
        found = {}
        for shard, words in self.words_by_shard().items():
            for word, row in words.items():
                self.assertEqual(partition.shard_of(word, 2), shard)
                found[word] = row
        self.assertEqual(found, {
            "sun": internal.Word("sun", 2, True, True),
            "moon": internal.Word("moon", 2, True, False),
            "lune": internal.Word("lune", 1, False, True),
        })

    def test_other_languages_count_as_articles_but_have_no_language_flag(self):
        output = self.make(shards=1)
        publish_batch(output, "c1", 0, [self.processed("es", ["hola"]), self.processed(None, ["hola"])])
        self.assertEqual(self.words_by_shard()[0], {"hola": internal.Word("hola", 2, False, False)})

    def test_returns_how_many_messages_it_sent_to_each_queue(self):
        output = self.make(shards=2, max_rows=2)
        sent = publish_batch(output, "c1", 0, [self.processed("en", [f"palabra{i}" for i in range(30)])])
        for shard, queue in enumerate(self.queues):
            self.assertEqual(sent.get(f"palabras.{shard}", 0), len(queue.data()))
            self.assertTrue(all(len(value["words"]) <= 2 for value in queue.data()))
        self.assertEqual(sum(len(value["words"]) for queue in self.queues for value in queue.data()), 30)

    def test_sends_no_message_without_words(self):
        output = self.make()
        self.assertEqual(publish_batch(output, "c1", 0, [self.processed("en", [])]), {})
        self.assertEqual([queue.sent for queue in self.queues], [[], []])

    def test_eofs_go_to_every_shard_with_what_each_one_received(self):
        output = self.make(shards=3)
        publish_eofs(output, "c1", {"palabras.1": 4}, lambda count, query=None, name=None: internal.encode_eof("c1", 0, "tp", 5, 6, count, query))
        self.assertEqual(
            [[value["sent"] for _, value in queue.eofs()] for queue in self.queues], [[0], [4], [0]]
        )

    def test_eofs_are_asked_to_name_the_queue_they_go_to_so_that_their_ids_can_tell_them_apart(self):
        output = self.make(shards=2)
        names = []
        publish_eofs(output, "c1", {}, lambda count, query=None, name=None: names.append(name) or internal.encode_eof(
            "c1", 0, "tp", 0, 0, count, query, msg_id=f"tp:eof:{name}"))
        self.assertEqual(names, ["palabras.0", "palabras.1"])
        self.assertEqual([[value["msg_id"] for _, value in queue.eofs()] for queue in self.queues],
                         [["tp:eof:palabras.0"], ["tp:eof:palabras.1"]])

    def test_every_message_has_an_id_made_of_the_batch_the_shard_and_the_message_number(self):
        output = self.make(shards=2, max_rows=2)
        publish_batch(output, "c1", 0, [self.processed("en", [f"palabra{i}" for i in range(12)])], "b7:t")
        for shard, queue in enumerate(self.queues):
            ids = [value["msg_id"] for value in queue.data()]
            self.assertEqual(ids, [f"b7:t:w{shard}.{part}" for part in range(len(ids))])
            self.assertTrue(ids)

    def test_a_batch_that_is_processed_again_makes_the_same_messages_with_the_same_ids(self):
        words = ["sol", "luna", "mar", "tierra", "aire", "fuego"]
        made = []
        for order in (words, list(reversed(words))):
            output = self.make(shards=2, max_rows=1)
            publish_batch(output, "c1", 0, [self.processed("en", order)], "b3:t")
            made.append([[(value["msg_id"], [row.word for row in value["words"]]) for value in queue.data()]
                         for queue in self.queues])
        self.assertEqual(made[0], made[1])
        self.assertEqual(sorted(word for shard in made[0] for _, group in shard for word in group), sorted(words))

    def test_preparing_a_batch_requires_an_explicit_id(self):
        output = self.make(shards=1)
        for msg_id in (None, ""):
            with self.subTest(msg_id=msg_id), self.assertRaises(ValueError):
                output.prepare_batch("c1", 0, [self.processed("en", ["sol"])], msg_id)
        self.assertEqual(self.queues[0].sent, [])


if __name__ == "__main__":
    unittest.main()
