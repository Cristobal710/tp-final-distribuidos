import logging
from dataclasses import dataclass, field

from common.client_control.cleanup import ClientCleanup
from common.eof.id_tracker import IdTracker
from common.protocol import external, internal
from common.publisher.output_queue import OutputQueue

FINAL_KIND = "avg"


@dataclass
class _ClientState:
    gateway_id: int
    total_words: int = 0
    article_count: int = 0
    seen: set = field(default_factory=set)
    done: bool = False


# Junta resultados parciales de los articulos para calcular el promedio, se comunica con el comparator una vez que recibe el EOF
class Average(ClientCleanup):

    def __init__(self, average_id, input_queue, comparator_queues, text_processor_amount, recovery_log, *,
                 recovered=None):
        if not comparator_queues or text_processor_amount < 1:
            raise ValueError("Se necesitan comparadores y Text processors")
        self._origin = f"average_{average_id}"
        self._input_queue = input_queue
        self._comparator_queues = list(comparator_queues)
        self._text_processor_amount = text_processor_amount
        self._log = recovery_log
        self._recovered = recovered
        self._upstream = IdTracker({f"text_processor_{i}" for i in range(text_processor_amount)}, source="text_processor")
        self._outbox = OutputQueue(recovery_log)
        self._clients = {}
        self._finished = set()
        self._stopping = False

    def recover(self):
        self._upstream = IdTracker({f"text_processor_{i}" for i in range(self._text_processor_amount)}, source="text_processor")
        self._outbox = OutputQueue(self._log)
        self._clients.clear()
        self._finished.clear()
        for client_id, record in self._log.recover():
            if record is None:
                self._finished.add(client_id)
            else:
                self._apply(client_id, record)
        for client_id in list(self._clients):
            self._complete_if_ready(client_id)
            self._finish_if_drained(client_id)
        self._send_pending()
        if self._recovered:
            self._recovered()

    def run(self):
        self.recover()
        logging.info("%s consumiendo estadisticas de Q5", self._origin)
        if not self._stopping:
            self._input_queue.start_consuming(self._on_message)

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

    def close(self):
        for queue in self._comparator_queues:
            try:
                queue.close()
            except Exception:
                logging.exception("No se pudo cerrar una salida de %s", self._origin)

    def _on_message(self, message, ack, nack):
        try:
            msg_type, value = internal.decode(message)
            if msg_type not in (internal.MsgType.PARTIAL_AVERAGE, internal.MsgType.EOF, internal.MsgType.LATE_EOF):
                raise external.ProtocolError(f"Mensaje {msg_type.name} inesperado en {self._origin}")
        except external.ProtocolError as e:
            logging.error("Mensaje Q5 invalido descartado: %s", e)
            ack()
            return
        client_id = value["client_id"]
        state = self._clients.get(client_id)
        if client_id in self._finished or state is not None and state.done:
            ack()
            return
        if state is not None and state.gateway_id != value["gateway_id"]:
            logging.error("Cliente %s: mensaje Q5 de otro gateway descartado", client_id)
            ack()
            return
        record = self._record(msg_type, value, state)
        if record is not None:
            self._commit(client_id, record)
            self._complete_if_ready(client_id)
        ack()
        self._send_pending()

    def _record(self, msg_type, value, state):
        gateway_id = value["gateway_id"]
        if msg_type == internal.MsgType.PARTIAL_AVERAGE:
            msg_id = value.get("msg_id")
            self._upstream.validate_message(msg_id)
            if state is not None and msg_id in state.seen:
                return None
            partial = value["partial_average"]
            return dict(type="PARTIAL", input=msg_id, gateway_id=gateway_id,
                        partial=[partial.total_words, partial.article_count], outputs=[])
        if not self._upstream.validate_control(value, msg_type == internal.MsgType.EOF):
            return None
        upstream = {key: value[key] for key in ("gateway_id", "origin", "processed", "sent", "msg_id", "processed_ids", "sent_ids")}
        if msg_type == internal.MsgType.EOF:
            upstream["total"] = value["total"]
        return dict(type=msg_type.name, gateway_id=gateway_id, upstream=upstream, outputs=[])

    def _commit(self, client_id, record):
        self._log.append(client_id, record)
        self._apply(client_id, record)

    def _apply(self, client_id, record):
        kind = record["type"]
        if kind == "OUTPUT_CONFIRMED":
            self._outbox.apply(client_id, record)
            return
        state = self._clients.setdefault(client_id, _ClientState(record["gateway_id"]))
        if kind == "PARTIAL":
            state.total_words += record["partial"][0]
            state.article_count += record["partial"][1]
            if record["input"] is not None:
                state.seen.add(record["input"])
            self._upstream.add_message(client_id, record["input"])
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
        if state.done or not self._upstream.is_complete(client_id):
            return
        average = internal.FinalAverage(state.total_words, state.article_count)
        message = internal.encode_average(client_id, state.gateway_id, average, f"{self._origin}:{FINAL_KIND}")
        outputs = [dict(destination=f"comparator.{target}", msg_id=f"{self._origin}:{FINAL_KIND}",
                        body=message.decode("utf-8")) for target in range(len(self._comparator_queues))]
        self._commit(client_id, dict(type="DONE", gateway_id=state.gateway_id, outputs=outputs))
        logging.info("Cliente %s: estadisticas finales Q5: %s palabras en %s articulos", client_id, *average)

    def _send_pending(self):
        while (item := self._outbox.peek()) is not None:
            target = int(item.destination.rpartition(".")[2])
            self._comparator_queues[target].send(item.body)
            self._outbox.confirm(item.client_id, item.message_id, item.destination)
            self._finish_if_drained(item.client_id)

    def _finish_if_drained(self, client_id):
        state = self._clients.get(client_id)
        if state is not None and state.done and not self._outbox.has_pending(client_id):
            self._log.finish(client_id)
            self._upstream.forget(client_id)
            del self._clients[client_id]
            self._finished.add(client_id)
