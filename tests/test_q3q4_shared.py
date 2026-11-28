import unittest

from common.protocol import articles, internal
from common.protocol.internal import MsgType
from q3q4.outputs import RowOutputs
from q3q4.ranking import best_words, rank_key
from shard_summary import ShardSummary, total_counts


def serialized_rows(*words):
    return [articles.encode_row(internal.SharedWord(word)) for word in words]


class RankingTest(unittest.TestCase):

    def test_more_articles_first_and_ties_break_alphabetically(self):
        candidates = [("luna", 2), ("sol", 5), ("mar", 2), ("aire", 5)]
        self.assertEqual(best_words(candidates, 4), [("aire", 5), ("sol", 5), ("luna", 2), ("mar", 2)])

    def test_keeps_only_the_best_ones(self):
        candidates = [("a", 1), ("b", 3), ("c", 2)]
        self.assertEqual(best_words(candidates, 2), [("b", 3), ("c", 2)])

    def test_works_with_word_count_rows_and_gives_back_the_same_rows(self):
        rows = [internal.WordCount("luna", 2), internal.WordCount("sol", 5)]
        self.assertEqual(best_words(rows, 1), [rows[1]])

    def test_size_zero_or_no_candidates_give_nothing(self):
        self.assertEqual(best_words([("a", 1)], 0), [])
        self.assertEqual(best_words([], 3), [])

    def test_rank_key_is_the_one_used_to_order(self):
        self.assertLess(rank_key(("zeta", 9)), rank_key(("alfa", 8)))
        self.assertLess(rank_key(("alfa", 8)), rank_key(("beta", 8)))


class ShardSummaryTest(unittest.TestCase):

    def test_total_counts_adds_articles_and_joins_the_languages(self):
        counts = total_counts([("sol", 1, True, False), ("sol", 2, False, True), ("luna", 1, True, False)])
        self.assertEqual(counts, {"sol": [3, True, True], "luna": [1, True, False]})

    def test_gives_the_shared_words_of_every_file_and_the_top_over_all_of_them(self):
        first = {"sol": [4, True, True], "luna": [1, True, False]}
        second = {"mar": [3, False, True], "aire": [3, True, True]}
        summary = ShardSummary(top_size=2)
        self.assertEqual(list(summary.shared_words(iter([first, second]))), ["sol", "aire"])
        self.assertEqual(summary.top, [("sol", 4), ("aire", 3)])

    def test_the_top_is_complete_only_after_going_through_every_file(self):
        summary = ShardSummary(top_size=3)
        words = summary.shared_words(iter([{"sol": [1, True, True]}, {"mar": [5, True, True]}]))
        self.assertEqual(next(words), "sol")
        self.assertEqual(summary.top, [])
        self.assertEqual(list(words), ["mar"])
        self.assertEqual(summary.top, [("mar", 5), ("sol", 1)])

    def test_no_files_means_no_words(self):
        summary = ShardSummary(top_size=3)
        self.assertEqual(list(summary.shared_words(iter([]))), [])
        self.assertEqual(summary.top, [])


class RowOutputsTest(unittest.TestCase):

    def made(self, outputs, rows, received=7, msg_type=MsgType.SHARED_WORDS, gateway_id=3):
        return [(msg_id, internal.decode(message)) for msg_id, message in
                outputs.messages(msg_type, "c1", gateway_id, rows, received, "s", "eof")]

    def test_splits_the_rows_and_closes_with_an_eof_that_counts_the_messages(self):
        made = self.made(RowOutputs("word_counter_1", 2, 1_000_000), serialized_rows("a", "b", "c"))
        self.assertEqual([msg_id for msg_id, _ in made], ["s0", "s1", "eof"])
        self.assertEqual([[row.word for row in value["shared_words"]] for _, (_, value) in made[:2]], [["a", "b"], ["c"]])
        _, (kind, eof) = made[-1]
        self.assertEqual(kind, MsgType.EOF)
        self.assertEqual((eof["origin"], eof["processed"], eof["total"], eof["sent"], eof["gateway_id"]),
                         ("word_counter_1", 7, 7, 2, 3))
        self.assertNotIn("query", eof)

    def test_every_message_carries_the_id_it_was_given(self):
        for msg_id, (_, value) in self.made(RowOutputs("x", 1, 1_000_000), serialized_rows("a", "b")):
            self.assertEqual(value["msg_id"], msg_id)

    def test_without_rows_it_only_makes_the_eof(self):
        made = self.made(RowOutputs("x", 2, 100), [], received=4)
        self.assertEqual([(msg_id, kind) for msg_id, (kind, _) in made], [("eof", MsgType.EOF)])
        self.assertEqual(made[0][1][1]["sent"], 0)

    def test_without_limits_all_the_rows_go_in_one_message(self):
        made = self.made(RowOutputs("x"), iter(serialized_rows("a", "b", "c")), received=1)
        self.assertEqual([msg_id for msg_id, _ in made], ["s0", "eof"])
        self.assertEqual(len(made[0][1][1]["shared_words"]), 3)

    def test_with_a_query_the_messages_and_the_eof_belong_to_it(self):
        made = self.made(RowOutputs("join_q3_0", 10, 1_000_000, query=3), serialized_rows("a"), received=2,
                         msg_type=MsgType.RESULTS)
        self.assertEqual(made[0][1][1]["query"], 3)
        self.assertEqual(made[-1][1][1]["query"], 3)

    def test_the_messages_are_the_same_every_time_they_are_made(self):
        outputs = RowOutputs("x", 2, 1_000_000)
        rows = serialized_rows("a", "b", "c", "d", "e")
        self.assertEqual(list(outputs.messages(MsgType.SHARED_WORDS, "c1", 0, rows, 5, "s", "eof")),
                         list(outputs.messages(MsgType.SHARED_WORDS, "c1", 0, rows, 5, "s", "eof")))


if __name__ == "__main__":
    unittest.main()
