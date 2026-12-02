import logging
import threading
from dataclasses import dataclass, field

from common.batching import chunk_rows
from common.client_control.cleanup import ClientCleanup
from common.eof.id_tracker import IdTracker
from common.protocol import external, internal
from common.publisher.output_queue import OutputQueue

Q5 = 5
STOP_POLL_SECONDS = 1


def exceeds_average(word_count, baseline):
    return baseline.article_count > 0 and word_count * baseline.article_count > baseline.total_words


@dataclass
class _ClientState:
    gateway_id: int
    baseline: object = None
    pending: dict = field(default_factory=dict)
    seen: set = field(default_factory=set)
    sent: int = 0
    done: bool = False


class Comparator(ClientCleanup):

    def __init__(self, comparator_id, input_queue, average_input, open_results_queue, text_processor_amount,
                 max_rows, max_bytes, recovery_log, *, recovered=None):
        if min(text_processor_amount, max_rows, max_bytes) < 1:
            raise ValueError("Las cantidades y los limites tienen que ser positivos")
        self._origin = f"comparator_{comparator_id}"
        self._input_queue = input_queue
        self._average_input = average_input
        self._open_results_queue = open_results_queue
        self._text_processor_amount = text_processor_amount
        self._max_rows = max_rows
        self._max_bytes = max_bytes
        self._log = recovery_log
        self._recovered = recovered
        self._upstream = IdTracker({f"text_processor_{i}" for i in range(text_processor_amount)}, source="text_processor")
        self._outbox = OutputQueue(recovery_log)
        self._clients = {}
        self._finished = set()
        self._draining = set()
        self._results_queues = {}
        self._stopping = False
        self._average_thread = threading.Thread(target=self._consume_averages)

    def recover(self):
        self._upstream = IdTracker({f"text_processor_{i}" for i in range(self._text_processor_amount)}, source="text_processor")
        self._outbox = OutputQueue(self._log)
        self._clients.clear()
        self._finished.clear()
        self._draining.clear()
        for client_id, record in self._log.recover():
            if record is None:
                self._finished.add(client_id)
            else:
                self._apply(client_id, record)
        for client_id in list(self._clients):
            self._schedule_drain(client_id)
            self._complete_if_ready(client_id)
            self._finish_if_drained(client_id)
        self._send_pending()
        if self._recovered:
            self._recovered()

    def run(self):
        self.recover()
        logging.info("%s consumiendo candidatos Q5", self._origin)
        self._average_thread.start()
        try:
            if not self._stopping:
                self._input_queue.start_consuming(self._on_message)
        finally:
            self._stopping = True
            while self._average_thread.is_alive():
                self._average_input.stop_consuming()
                self._average_thread.join(timeout=STOP_POLL_SECONDS)

    def stop(self):
        self._stopping = True
        self._input_queue.stop_consuming()

    def _clean_in_node(self, client_id, reason, done):
        def clean():
            self._drop_client(client_id, reason)
            done()
        self._input_queue.run_in_consumer_thread(clean)

    def _drop_extra(self, client_id, state):
        self._upstream.forget(client_id)
        self._draining.discard(client_id)

    def close(self):
        self._stopping = True
        for queue in self._results_queues.values():
            try:
                queue.close()
            except Exception:
                logging.exception("No se pudo cerrar una salida de %s", self._origin)
        self._results_queues.clear()

    def _consume_averages(self):
        try:
            if not self._stopping:
                self._average_input.start_consuming(self._on_average_message)
        except Exception:
            logging.exception("Se corto la entrada de promedios de %s", self._origin)
            self.stop()

    def _on_message(self, message, ack, nack):
        try:
            msg_type, value = internal.decode(message)
            if msg_type not in (internal.MsgType.CANDIDATES, internal.MsgType.EOF, internal.MsgType.LATE_EOF):
                raise external.ProtocolError(f"Mensaje {msg_type.name} inesperado en {self._origin}")
        except external.ProtocolError as e:
            logging.error("Mensaje Q5 invalido descartado: %s", e)
            ack()
            return
        client_id = value["client_id"]
        state = self._accepting(client_id, value["gateway_id"])
        if state is False:
            ack()
            return
        record = self._record(client_id, msg_type, value, state)
        if record is not None:
            self._commit(client_id, record)
            self._complete_if_ready(client_id)
        ack()
        self._send_pending()

    def _accepting(self, client_id, gateway_id):
        state = self._clients.get(client_id)
        if client_id in self._finished or state is not None and state.done:
            return False
        if state is not None and state.gateway_id != gateway_id:
            logging.error("Cliente %s: mensaje Q5 de otro gateway descartado", client_id)
            return False
        return state

    def _record(self, client_id, msg_type, value, state):
        gateway_id = value["gateway_id"]
        if msg_type == internal.MsgType.CANDIDATES:
            msg_id = value.get("msg_id")
            self._upstream.validate_message(msg_id)
            if state is not None and msg_id in state.seen:
                return None
            key = msg_id
            rows = [list(candidate) for candidate in value["candidates"]]
            record = dict(type="CANDIDATES", input=key, real_id=True, gateway_id=gateway_id,
                          rows=rows, matched=False, outputs=[])
            if state is not None and state.baseline is not None:
                record.update(rows=[], matched=True, outputs=self._matches(client_id, gateway_id, key, rows,
                                                                           state.baseline))
            return record
        if not self._upstream.validate_control(value, msg_type == internal.MsgType.EOF):
            return None
        upstream = {key: value[key] for key in ("gateway_id", "origin", "processed", "sent", "msg_id", "processed_ids", "sent_ids")}
        if msg_type == internal.MsgType.EOF:
            upstream["total"] = value["total"]
        return dict(type=msg_type.name, gateway_id=gateway_id, upstream=upstream, outputs=[])

    def _on_average_message(self, message, ack, nack):
        try:
            msg_type, value = internal.decode(message)
            if msg_type != internal.MsgType.FINAL_AVERAGE:
                raise external.ProtocolError("Se esperaba FINAL_AVERAGE")
        except external.ProtocolError as e:
            logging.error("Promedio Q5 invalido descartado: %s", e)
            ack()
            return
        self._input_queue.run_in_consumer_thread(
            lambda: self._accept_average(value["client_id"], value["gateway_id"], value["average"], ack),
        )

    def _ack_average(self, ack):
        self._average_input.run_in_consumer_thread(ack)

    def _accept_average(self, client_id, gateway_id, baseline, ack):
        if self._stopping:
            return
        state = self._accepting(client_id, gateway_id)
        if state is False:
            self._ack_average(ack)
            return
        if state is not None and state.baseline is not None:
            if state.baseline != baseline:
                logging.error("Cliente %s: promedio Q5 contradictorio descartado", client_id)
            self._ack_average(ack)
            return
        self._commit(client_id, dict(type="AVERAGE", gateway_id=gateway_id,
                                     baseline=[baseline.total_words, baseline.article_count], outputs=[]))
        self._ack_average(ack)
        self._schedule_drain(client_id)
        self._complete_if_ready(client_id)
        self._send_pending()

    def _schedule_drain(self, client_id):
        state = self._clients.get(client_id)
        if (state is None or state.baseline is None or not state.pending or state.done
                or client_id in self._draining):
            return
        self._draining.add(client_id)
        self._input_queue.run_in_consumer_thread(lambda: self._drain_one(client_id))

    def _drain_one(self, client_id):
        self._draining.discard(client_id)
        if self._stopping:
            return
        state = self._clients.get(client_id)
        if state is None or not state.pending:
            return
        key, rows = next(iter(state.pending.items()))
        outputs = self._matches(client_id, state.gateway_id, key, rows, state.baseline)
        self._commit(client_id, dict(type="MATCHED", gateway_id=state.gateway_id, input=key, outputs=outputs))
        self._complete_if_ready(client_id)
        self._send_pending()
        self._schedule_drain(client_id)

    def _matches(self, client_id, gateway_id, key, rows, baseline):
        matches = (external.serialize(internal.Q5Result(url, word_count))
                   for url, word_count in rows if exceeds_average(word_count, baseline))
        outputs = []
        for chunk in chunk_rows(matches, self._max_rows, self._max_bytes):
            self._result_outputs(client_id, gateway_id, key, chunk, outputs)
        return outputs

    def _result_outputs(self, client_id, gateway_id, key, rows, outputs):
        msg_id = f"{key}:r{len(outputs)}"
        message = internal.encode_serialized_rows(
            internal.MsgType.RESULTS, client_id, gateway_id, rows,
            {"query": external.serialize(Q5), "msg_id": external.serialize(msg_id)},
        )
        if len(message) > self._max_bytes:
            if len(rows) == 1:
                logging.warning("Cliente %s: resultado Q5 demasiado grande descartado", client_id)
                return
            middle = len(rows) // 2
            self._result_outputs(client_id, gateway_id, key, rows[:middle], outputs)
            self._result_outputs(client_id, gateway_id, key, rows[middle:], outputs)
            return
        outputs.append(dict(destination=f"results.{gateway_id}", msg_id=msg_id, body=message.decode("utf-8")))

    def _commit(self, client_id, record):
        self._log.append(client_id, record)
        self._apply(client_id, record)

    def _apply(self, client_id, record):
        kind = record["type"]
        if kind == "OUTPUT_CONFIRMED":
            self._outbox.apply(client_id, record)
            return
        state = self._clients.setdefault(client_id, _ClientState(record["gateway_id"]))
        if kind == "CANDIDATES":
            if record["real_id"]:
                state.seen.add(record["input"])
            if record["matched"]:
                state.sent += len(record["outputs"])
            else:
                state.pending[record["input"]] = record["rows"]
            self._upstream.add_message(client_id, record["input"])
        elif kind == "AVERAGE":
            state.baseline = internal.FinalAverage(*record["baseline"])
        elif kind == "MATCHED":
            state.pending.pop(record["input"])
            state.sent += len(record["outputs"])
        elif kind == "EOF":
            self._upstream.add_eof(dict(client_id=client_id, **record["upstream"]))
        elif kind == "LATE_EOF":
            self._upstream.add_late_eof(dict(client_id=client_id, **record["upstream"]))
        elif kind == "DONE":
            state.done = True
        else:
            raise ValueError(f"Registro desconocido de {self._origin}: {kind}")
        self._outbox.apply(client_id, record)

    def _complete_if_ready(self, client_id):
        state = self._clients[client_id]
        if state.done or state.baseline is None or state.pending or not self._upstream.is_complete(client_id):
            return
        msg_id = f"{self._origin}:eof:q5"
        eof = internal.encode_eof(
            client_id, state.gateway_id, self._origin, self._upstream.received(client_id),
            self._upstream.total_sent(client_id), state.sent, Q5, msg_id=msg_id,
        )
        self._commit(client_id, dict(type="DONE", gateway_id=state.gateway_id, outputs=[
            dict(destination=f"results.{state.gateway_id}", msg_id=msg_id, body=eof.decode("utf-8")),
        ]))

    def _send_pending(self):
        while (item := self._outbox.peek()) is not None:
            gateway_id = int(item.destination.rpartition(".")[2])
            self._results_queue(gateway_id).send(item.body)
            self._outbox.confirm(item.client_id, item.message_id, item.destination)
            self._finish_if_drained(item.client_id)

    def _finish_if_drained(self, client_id):
        state = self._clients.get(client_id)
        if state is not None and state.done and not self._outbox.has_pending(client_id):
            self._log.finish(client_id)
            self._upstream.forget(client_id)
            del self._clients[client_id]
            self._finished.add(client_id)

    def _results_queue(self, gateway_id):
        if gateway_id not in self._results_queues:
            self._results_queues[gateway_id] = self._open_results_queue(gateway_id)
        return self._results_queues[gateway_id]
