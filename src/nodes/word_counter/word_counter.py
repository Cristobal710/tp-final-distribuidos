import logging

from common import partition
from common.eof.id_tracker import IdTracker
from common.protocol import articles, internal
from q3q4.outputs import RowOutputs
from q3q4.stage import Stage
from shard_summary import ShardSummary


# Cuenta las palabras de su shard, guardando en el journal lo que le llega de los Text processor y, cuando terminaron los
# datos de un cliente, los reparte de a un archivo temporal por bucket, procesa los archivos de a uno y manda las
# palabras compartidas al Join Q3 y su top local al Top 20 final.
class WordCounter(Stage):

    def __init__(self, counter_id, open_input_queue, open_output, buckets, join_prefix, join_amount, top_prefix,
                 top_amount, text_processor_amount, top_size, max_rows, max_bytes, recovery_log, payloads, **options):
        origin = f"word_counter_{counter_id}"
        upstream = IdTracker({f"text_processor_{i}" for i in range(text_processor_amount)}, source="text_processor")
        super().__init__(f"Contador de palabras {counter_id}", origin, open_input_queue, open_output, upstream,
                         internal.MsgType.WORDS, recovery_log, payloads=payloads, **options)
        self._buckets = buckets
        self._join_prefix = join_prefix
        self._join_amount = join_amount
        self._top_prefix = top_prefix
        self._top_amount = top_amount
        self._top_size = top_size
        self._to_join = RowOutputs(origin, max_rows, max_bytes)
        self._to_top = RowOutputs(origin, max_rows, max_bytes)

    # Guarda en el journal las palabras que llegan de un Text processor.
    def _prepare_data(self, client_id, value):
        return value["rows"]

    # Reparte lo guardado en archivos por bucket, arma las palabras compartidas y el top local de a un archivo por vez
    # y devuelve las salidas hacia el Join y el Top 20.
    def _close_client(self, client_id, gateway_id, received):
        self._buckets.delete(client_id)
        for rows in self._stored_data(client_id):
            self._buckets.append(client_id, rows)
        summary = ShardSummary(self._top_size)
        shared_words = summary.shared_words(self._buckets.counts_per_file(client_id))
        shared = (articles.encode_row(internal.SharedWord(word)) for word in shared_words)
        join_messages = self._to_join.messages(internal.MsgType.SHARED_WORDS, client_id, gateway_id, shared, received,
                                               f"{self._origin}:s", f"{self._origin}:eof:join_q3")
        join_destination = f"{self._join_prefix}.{partition.shard_of(client_id, self._join_amount)}"
        outputs = self._outputs_of(client_id, join_destination, join_messages)
        top = [articles.encode_row(internal.WordCount(word, article_count)) for word, article_count in summary.top]
        top_messages = self._to_top.messages(internal.MsgType.TOP_WORDS, client_id, gateway_id, top, received,
                                             f"{self._origin}:top", f"{self._origin}:eof:top20")
        top_destination = f"{self._top_prefix}.{partition.shard_of(client_id, self._top_amount)}"
        outputs += self._outputs_of(client_id, top_destination, top_messages)
        self._buckets.delete(client_id)
        logging.info(f"Cliente {client_id}: palabras compartidas y top local preparados")
        return outputs

    # Borra los archivos temporales del cliente, si quedaron de un cierre interrumpido.
    def _forget_client(self, client_id):
        self._buckets.delete(client_id)
