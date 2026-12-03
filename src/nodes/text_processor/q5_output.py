import logging

from common import partition
from common.batching import chunk_rows
from common.protocol import articles, external, internal


def distinct_word_count(words):
    return len(set(words))


class Q5Output:

    def __init__(self, average_prefix, average_queues, comparison_prefix, comparison_queues, max_rows, max_bytes):
        if not average_queues or not comparison_queues or max_rows < 1 or max_bytes < 1:
            raise ValueError("Q5 necesita colas y limites positivos")
        self._averages = list(average_queues)
        self._comparators = list(comparison_queues)
        self._average_names = [f"{average_prefix}.{i}" for i in range(len(self._averages))]
        self._comparison_names = [f"{comparison_prefix}.{i}" for i in range(len(self._comparators))]
        self._max_rows = max_rows
        self._max_bytes = max_bytes

    def prepare_batch(self, client_id, gateway_id, texts, msg_id):
        if not msg_id:
            raise ValueError("La salida de Q5 requiere msg_id")
        return self._prepare_batch(client_id, gateway_id, texts, msg_id)

    def _prepare_batch(self, client_id, gateway_id, texts, msg_id):
        total_words, article_count = 0, 0
        candidates = []
        for text in texts:
            count = distinct_word_count(text.words)
            if text.until_2020 is True:
                total_words += count
                article_count += 1
            elif text.until_2020 is False:
                candidates.append(articles.encode_row(internal.CandidateArticle(text.url, count)))
        outputs = []
        if article_count:
            shard = partition.shard_of(client_id, len(self._averages))
            message = internal.encode_partial_average(
                client_id, gateway_id, internal.PartialAverage(total_words, article_count),
                f"{msg_id}:a",
            )
            if len(message) > self._max_bytes:
                raise ValueError("El mensaje de estadisticas de Q5 supera MAX_BATCH_BYTES")
            outputs.append(self._output(self._average_names[shard], message))
        parts = []
        for rows in chunk_rows(candidates, self._max_rows, self._max_bytes):
            self._prepare_candidates(client_id, gateway_id, rows, outputs, msg_id, parts)
        return outputs

    def _prepare_candidates(self, client_id, gateway_id, rows, outputs, msg_id, parts):
        candidates_id = f"{msg_id}:c{len(parts)}"
        extra = {"msg_id": external.serialize(candidates_id)}
        message = internal.encode_serialized_rows(internal.MsgType.CANDIDATES, client_id, gateway_id, rows, extra)
        if len(message) > self._max_bytes:
            if len(rows) == 1:
                logging.warning("Cliente %s: candidato Q5 demasiado grande descartado", client_id)
                return
            middle = len(rows) // 2
            self._prepare_candidates(client_id, gateway_id, rows[:middle], outputs, msg_id, parts)
            self._prepare_candidates(client_id, gateway_id, rows[middle:], outputs, msg_id, parts)
            return
        target = partition.shard_of(candidates_id, len(self._comparators))
        parts.append(candidates_id)
        outputs.append(self._output(self._comparison_names[target], message))

    @staticmethod
    def _output(destination, message):
        return dict(destination=destination, msg_id=external.deserialize(message).get("msg_id"),
                    body=message.decode("utf-8"))

    def publisher(self, destination):
        if destination in self._average_names:
            return self._averages[self._average_names.index(destination)]
        return self._comparators[self._comparison_names.index(destination)]

    def prepare_eofs(self, client_id, sent, encode):
        shard = partition.shard_of(client_id, len(self._averages))
        names = [self._average_names[shard], *self._comparison_names]
        return [self._output(name, encode(sent.get(name, 0), name=name)) for name in names]

    def close(self):
        for queue in self._averages + self._comparators:
            queue.close()
