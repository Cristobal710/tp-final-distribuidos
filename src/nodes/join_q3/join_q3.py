import logging

from common.eof import UpstreamTracker
from common.protocol import external, internal
from q3q4.outputs import RowOutputs
from q3q4.stage import Stage

Q3 = 3


# Junta las palabras compartidas que mandan todos los contadores de palabras y, cuando terminaron todos, las manda
# como resultado de Q3 al gateway del cliente.
class JoinQ3(Stage):

    def __init__(self, join_id, open_input_queue, open_output, results_prefix, word_counter_amount, max_rows,
                 max_bytes, recovery_log, payloads, **options):
        origin = f"join_q3_{join_id}"
        upstream = UpstreamTracker(word_counter_amount, check_total=False, check_received=True)
        super().__init__(f"Join Q3 {join_id}", origin, open_input_queue, open_output, upstream,
                         internal.MsgType.SHARED_WORDS, recovery_log, payloads=payloads, **options)
        self._results_prefix = results_prefix
        self._results = RowOutputs(origin, max_rows, max_bytes, query=Q3)

    # Guarda en el journal las palabras compartidas que manda un contador.
    def _prepare_data(self, client_id, value):
        return value["rows"]

    # Arma el resultado de Q3 con las palabras guardadas del cliente, partido en mensajes.
    def _close_client(self, client_id, gateway_id, received):
        rows = (external.serialize(row) for rows in self._stored_data(client_id) for row in rows)
        messages = self._results.messages(internal.MsgType.RESULTS, client_id, gateway_id, rows, received,
                                          "q3:", f"{self._origin}:eof:q3")
        outputs = self._outputs_of(client_id, f"{self._results_prefix}.{gateway_id}", messages)
        logging.info(f"Cliente {client_id}: resultado Q3 preparado en {len(outputs) - 1} mensajes")
        return outputs
