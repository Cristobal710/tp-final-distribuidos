import logging

from common.eof import UpstreamTracker
from common.protocol import articles, internal
from q3q4.outputs import RowOutputs
from q3q4.ranking import best_words
from q3q4.stage import Stage

Q4 = 4


# Junta los tops locales de todos los contadores de palabras y, cuando terminaron todos, manda las primeras palabras
# como resultado de Q4 al gateway del cliente.
class Top20(Stage):

    def __init__(self, top_id, open_input_queue, open_output, results_prefix, word_counter_amount, top_size,
                 recovery_log, **options):
        origin = f"top20_{top_id}"
        upstream = UpstreamTracker(word_counter_amount, check_total=False, check_received=True)
        super().__init__(f"Top 20 final {top_id}", origin, open_input_queue, open_output, upstream,
                         internal.MsgType.TOP_WORDS, recovery_log, **options)
        self._results_prefix = results_prefix
        self._top_size = top_size
        self._results = RowOutputs(origin, query=Q4)
        self._candidates = {}

    # Guarda en el journal los tops locales que manda un contador.
    def _prepare_data(self, client_id, value):
        return [[row.word, row.articles] for row in value["top_words"]]

    # Junta los candidatos del cliente. Por palabra se guarda un solo conteo, asi repetir un mensaje no la repite.
    def _apply_data(self, client_id, delta):
        candidates = self._candidates.setdefault(client_id, {})
        for word, article_count in delta:
            candidates[word] = article_count

    # Elige las palabras que aparecen en mas articulos, con empate por orden alfabetico, y arma el resultado de Q4.
    def _close_client(self, client_id, gateway_id, received):
        candidates = self._candidates.get(client_id, {})
        top = best_words(candidates.items(), self._top_size)
        rows = [articles.encode_row(internal.WordCount(word, article_count)) for word, article_count in top]
        messages = self._results.messages(internal.MsgType.RESULTS, client_id, gateway_id, rows, received,
                                          "q4:", f"{self._origin}:eof:q4")
        logging.info(f"Cliente {client_id}: Q4 con {len(top)} palabras de {len(candidates)} candidatas")
        return self._outputs_of(client_id, f"{self._results_prefix}.{gateway_id}", messages)

    def _forget_client(self, client_id):
        self._candidates.pop(client_id, None)
